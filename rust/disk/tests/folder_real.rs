//! C420 through [`LocalFolder`] on the host's own filesystem: a person's change
//! that lands between the engine's check and its call, and `kill -9` at each
//! crash point.
#![expect(
    clippy::disallowed_methods,
    reason = "the person and the killed engine act on the real disk"
)]

use std::collections::BTreeMap;
use std::future::Future;
use std::io::{BufRead, BufReader, Write};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::task::Poll;

use attnsync_clock::{Clock, Random, RealClock};
use attnsync_disk::{
    ApplyMeta, CrashPoint, Disk, FolderConfig, FolderError, FolderStatus, IgnoreList, LocalFolder,
    RESCAN_EVERY, RealDisk, StagedContent, SwapHook, SwapOutcome, TrashConfig,
};
use attnsync_kernel::MachineTag;
use attnsync_store::{EntryKind, Hash, NfcPath, Role, Store};
use tempfile::TempDir;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

type Folder = LocalFolder<RealDisk, RealClock>;

fn hash(b: &[u8]) -> Hash {
    Hash(*blake3::hash(b).as_bytes())
}

fn file_kind(b: &[u8]) -> EntryKind {
    EntryKind::File {
        hash: hash(b),
        exec: false,
    }
}

fn path(s: &str) -> NfcPath {
    NfcPath::parse(s).unwrap()
}

fn bytes(content: &[u8]) -> StagedContent {
    StagedContent::Bytes {
        bytes: content.to_vec(),
        hash: hash(content),
        exec: false,
        mtime: RealClock.now(),
    }
}

/// A machine's folder, trash and table under one temporary directory.
struct Machine {
    base: PathBuf,
    root: PathBuf,
}

impl Machine {
    fn at(base: &Path) -> Self {
        let base = std::fs::canonicalize(base).unwrap();
        Self {
            root: base.join("folder"),
            base,
        }
    }

    fn create(base: &Path) -> Self {
        let m = Self::at(base);
        std::fs::create_dir_all(m.root.join(".attn")).unwrap();
        std::fs::write(m.root.join(".attn/marker"), b"m").unwrap();
        std::fs::write(m.root.join("a.md"), b"OLD").unwrap();
        m
    }

    async fn open(&self, hook: Option<Arc<dyn SwapHook>>) -> Result<Folder, FolderError> {
        self.open_tracked(hook, &TaskTracker::new()).await
    }

    async fn open_tracked(
        &self,
        hook: Option<Arc<dyn SwapHook>>,
        tracker: &TaskTracker,
    ) -> Result<Folder, FolderError> {
        LocalFolder::open_with_hook(
            RealDisk::new(),
            RealClock,
            FolderConfig {
                root: self.root.clone(),
                marker: ".attn/marker".into(),
                database: self.base.join("folder.sqlite"),
                trash: TrashConfig::new(self.base.join("trash")),
                rescan_every: RESCAN_EVERY,
                ignores: IgnoreList::empty(),
                machine: MachineTag::parse("mac").unwrap(),
                role: Role::Home,
                after: None,
                random: Random::system(),
            },
            hook,
            tracker,
            CancellationToken::new(),
        )
        .await
    }

    /// What a person sees in the folder.
    fn tree(&self) -> BTreeMap<String, EntryKind> {
        let mut out = BTreeMap::new();
        walk(&self.root, "", &mut out);
        out.retain(|p, _| p != ".attn" && !p.starts_with(".attn/"));
        out
    }

    fn holds(&self, dir: &str, content: &[u8]) -> bool {
        let mut out = BTreeMap::new();
        walk(&self.base.join(dir), "", &mut out);
        out.values().any(|k| *k == file_kind(content))
    }
}

fn walk(dir: &Path, prefix: &str, out: &mut BTreeMap<String, EntryKind>) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries {
        let entry = entry.unwrap();
        let rel = format!("{prefix}{}", entry.file_name().to_str().unwrap());
        let kind = entry.file_type().unwrap();
        let kind = if kind.is_dir() {
            walk(&entry.path(), &format!("{rel}/"), out);
            EntryKind::Folder
        } else if kind.is_symlink() {
            let target = std::fs::read_link(entry.path()).unwrap();
            EntryKind::Symlink {
                target: target.to_str().unwrap().into(),
            }
        } else {
            file_kind(&std::fs::read(entry.path()).unwrap())
        };
        out.insert(rel, kind);
    }
}

async fn table(folder: &Folder) -> BTreeMap<String, EntryKind> {
    folder.wait_scan_current().await.unwrap();
    let rows = folder.snapshot().await.unwrap().1;
    rows.into_iter()
        .map(|r| (r.path.as_str().to_owned(), r.kind))
        .collect()
}

/// A person who acts at one crash point.
struct Person<F> {
    at: CrashPoint,
    act: F,
}

impl<F: Fn() + Send + Sync + 'static> SwapHook for Person<F> {
    fn on_point(&self, point: CrashPoint) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        if point == self.at {
            (self.act)();
        }
        Box::pin(async {})
    }
}

/// Opens a folder in which `act` runs at `at`, the instant before the engine's
/// one change to the disk.
async fn raced(m: &Machine, at: CrashPoint, act: impl Fn(&Path) + Send + Sync + 'static) -> Folder {
    let root = m.root.clone();
    let hook = Person {
        at,
        act: move || act(&root),
    };
    let folder = m.open(Some(Arc::new(hook))).await.unwrap();
    folder.wait_scan_current().await.unwrap();
    folder
}

fn save_by_rename(root: &Path) {
    let tmp = root.join(".a.md.saving");
    std::fs::write(&tmp, b"SAVED").unwrap();
    std::fs::rename(&tmp, root.join("a.md")).unwrap();
}

#[tokio::test]
async fn a_save_before_the_swap_is_a_conflict_copy() {
    let tmp = TempDir::new().unwrap();
    let m = Machine::create(tmp.path());
    let folder = raced(&m, CrashPoint::BeforeSwap, save_by_rename).await;
    let done = folder
        .apply_replace(
            path("a.md"),
            file_kind(b"OLD"),
            bytes(b"NEW"),
            ApplyMeta::default(),
        )
        .await
        .unwrap();
    let SwapOutcome::ReplacedWithConflict {
        conflict_row: Some(copy),
        ..
    } = done
    else {
        panic!("{done:?}")
    };
    assert_eq!(
        m.tree(),
        BTreeMap::from([
            ("a.md".into(), file_kind(b"NEW")),
            (copy.path.as_str().into(), file_kind(b"SAVED")),
        ])
    );
    assert_eq!(table(&folder).await, m.tree());
    folder.close().await.unwrap();
}

#[tokio::test]
async fn a_save_before_a_delete_is_put_back() {
    let tmp = TempDir::new().unwrap();
    let m = Machine::create(tmp.path());
    let folder = raced(&m, CrashPoint::BeforeDeleteRename, save_by_rename).await;
    let done = folder
        .apply_delete(path("a.md"), file_kind(b"OLD"), ApplyMeta::default())
        .await
        .unwrap();
    assert!(
        matches!(done, SwapOutcome::TargetChanged { .. }),
        "{done:?}"
    );
    assert_eq!(
        m.tree(),
        BTreeMap::from([("a.md".into(), file_kind(b"SAVED"))])
    );
    assert_eq!(table(&folder).await, m.tree());
    folder.close().await.unwrap();
}

#[tokio::test]
async fn a_folder_that_appears_before_the_swap_is_swapped_back() {
    let tmp = TempDir::new().unwrap();
    let m = Machine::create(tmp.path());
    let folder = raced(&m, CrashPoint::BeforeSwap, folder_takes_the_name).await;
    let done = folder
        .apply_replace(
            path("a.md"),
            file_kind(b"OLD"),
            bytes(b"NEW"),
            ApplyMeta::default(),
        )
        .await
        .unwrap();
    assert_eq!(done, SwapOutcome::UnexpectedDir);
    assert_eq!(
        m.tree(),
        BTreeMap::from([
            ("a.md".into(), EntryKind::Folder),
            ("a.md/child.md".into(), file_kind(b"CHILD")),
        ])
    );
    assert_eq!(table(&folder).await, m.tree());
    folder.close().await.unwrap();
}

fn folder_takes_the_name(root: &Path) {
    std::fs::remove_file(root.join("a.md")).unwrap();
    std::fs::create_dir(root.join("a.md")).unwrap();
    std::fs::write(root.join("a.md/child.md"), b"CHILD").unwrap();
}

#[tokio::test]
async fn a_file_that_appears_at_a_free_name_is_not_overwritten() {
    let tmp = TempDir::new().unwrap();
    let m = Machine::create(tmp.path());
    let folder = raced(&m, CrashPoint::BeforeCreateRename, |root| {
        std::fs::write(root.join("b.md"), b"THEIRS").unwrap();
    })
    .await;
    let done = folder
        .apply_create(path("b.md"), bytes(b"NEW"), ApplyMeta::default())
        .await
        .unwrap();
    assert_eq!(done, SwapOutcome::AlreadyExists);
    assert_eq!(
        m.tree(),
        BTreeMap::from([
            ("a.md".into(), file_kind(b"OLD")),
            ("b.md".into(), file_kind(b"THEIRS")),
        ])
    );
    assert_eq!(table(&folder).await, m.tree());
    folder.close().await.unwrap();
}

#[tokio::test]
async fn a_symlink_that_takes_the_name_is_not_followed() {
    let tmp = TempDir::new().unwrap();
    let m = Machine::create(tmp.path());
    let outside = m.base.join("outside.md");
    std::fs::write(&outside, b"OUTSIDE").unwrap();
    let target = outside.clone();
    let folder = raced(&m, CrashPoint::BeforeSwap, move |root| {
        std::fs::remove_file(root.join("a.md")).unwrap();
        std::os::unix::fs::symlink(&target, root.join("a.md")).unwrap();
    })
    .await;
    folder
        .apply_replace(
            path("a.md"),
            file_kind(b"OLD"),
            bytes(b"NEW"),
            ApplyMeta::default(),
        )
        .await
        .unwrap();
    assert_eq!(std::fs::read(&outside).unwrap(), b"OUTSIDE");
    let tree = m.tree();
    assert_eq!(tree["a.md"], file_kind(b"NEW"));
    let link = EntryKind::Symlink {
        target: outside.to_str().unwrap().into(),
    };
    assert!(
        tree.values().any(|k| *k == link),
        "the link is gone: {tree:?}"
    );
    assert_eq!(table(&folder).await, tree);
    folder.close().await.unwrap();
}

fn mode(path: &Path) -> u32 {
    std::fs::symlink_metadata(path)
        .unwrap()
        .permissions()
        .mode()
        & 0o777
}

fn set_mode(path: &Path, mode: u32) {
    std::fs::set_permissions(path, PermissionsExt::from_mode(mode)).unwrap();
}

/// A replaced file keeps its permissions. Only the peer's executable bit
/// changes them, where the file can be read.
#[tokio::test]
async fn a_replace_keeps_the_permissions_of_the_file() {
    let tmp = TempDir::new().unwrap();
    let m = Machine::create(tmp.path());
    let folder = m.open(None).await.unwrap();
    let cases = [
        (0o644, false, 0o644),
        (0o600, false, 0o600),
        (0o664, false, 0o664),
        (0o444, false, 0o444),
        (0o644, true, 0o755),
        (0o600, true, 0o700),
        (0o755, false, 0o644),
        (0o744, true, 0o744),
    ];
    for (index, (before, exec, after)) in cases.into_iter().enumerate() {
        for downloaded in [false, true] {
            let case = format!("{before:o}, exec {exec}, downloaded {downloaded}");
            let rel = format!("{index}-{downloaded}.md");
            let abs = m.root.join(&rel);
            std::fs::write(&abs, b"OLD").unwrap();
            set_mode(&abs, before);
            let expected = table(&folder).await[&rel].clone();
            let content = if downloaded {
                let mut w = folder.begin_stage(3).await.unwrap();
                w.write_chunk(b"NEW").await.unwrap();
                let staged = w.finish(hash(b"NEW"), exec, RealClock.now()).await;
                StagedContent::StagedFile(staged.unwrap())
            } else {
                StagedContent::Bytes {
                    bytes: b"NEW".to_vec(),
                    hash: hash(b"NEW"),
                    exec,
                    mtime: RealClock.now(),
                }
            };
            let done = folder
                .apply_replace(path(&rel), expected, content, ApplyMeta::default())
                .await
                .unwrap();
            assert!(
                matches!(done, SwapOutcome::Applied { .. }),
                "{case}: {done:?}"
            );
            assert_eq!(std::fs::read(&abs).unwrap(), b"NEW", "{case}");
            assert_eq!(mode(&abs), after, "{case}: {:o}", mode(&abs));
            let new = EntryKind::File {
                hash: hash(b"NEW"),
                exec,
            };
            assert_eq!(table(&folder).await[&rel], new, "{case}");
        }
    }
    folder.close().await.unwrap();
}

/// New files and folders look like those of any other program, and nobody else
/// can look into the stage.
#[tokio::test]
async fn new_entries_get_the_permissions_that_any_new_entry_gets() {
    let tmp = TempDir::new().unwrap();
    let m = Machine::create(tmp.path());
    let stage = m.root.join(".attn/stage");
    std::fs::create_dir(&stage).unwrap();
    set_mode(&stage, 0o755);
    let folder = m.open(None).await.unwrap();
    assert_eq!(mode(&stage), 0o700);
    folder
        .apply_create(path("b.md"), bytes(b"NEW"), ApplyMeta::default())
        .await
        .unwrap();
    folder
        .apply_create_dir(path("d"), ApplyMeta::default())
        .await
        .unwrap();
    std::fs::create_dir(m.base.join("any")).unwrap();
    assert_eq!(mode(&m.root.join("b.md")), mode(&m.root.join("a.md")));
    assert_eq!(mode(&m.root.join("d")), mode(&m.base.join("any")));
    folder.close().await.unwrap();
}

/// A note that only its owner could read stays that way once it is deleted.
#[tokio::test]
async fn nobody_else_can_look_into_the_trash() {
    let tmp = TempDir::new().unwrap();
    let m = Machine::create(tmp.path());
    let trashes = [m.base.join("trash"), m.root.join(".attn/trash")];
    for trash in &trashes {
        std::fs::create_dir(trash).unwrap();
        set_mode(trash, 0o755);
    }
    let folder = m.open(None).await.unwrap();
    for trash in &trashes {
        assert_eq!(mode(trash), 0o700, "{}", trash.display());
    }
    // Someone empties the trash by deleting it.
    std::fs::remove_dir(&trashes[0]).unwrap();
    folder
        .apply_delete(path("a.md"), file_kind(b"OLD"), ApplyMeta::default())
        .await
        .unwrap();
    assert!(m.holds("trash", b"OLD"));
    assert_eq!(mode(&trashes[0]), 0o700);
    folder.close().await.unwrap();
}

/// `mv folder old && cp -a old folder`, or a restore from a backup. What happens
/// in the new folder is still reported.
#[tokio::test]
async fn a_folder_that_is_replaced_by_a_copy_is_still_watched() {
    let tmp = TempDir::new().unwrap();
    let m = Machine::create(tmp.path());
    let folder = m.open(None).await.unwrap();
    folder.wait_scan_current().await.unwrap();
    let mut status = folder.status();
    let FolderStatus::Running {
        scan_gen: before, ..
    } = *status.borrow_and_update()
    else {
        panic!("stopped")
    };

    let new = m.base.join("new");
    std::fs::create_dir_all(new.join(".attn/stage")).unwrap();
    for file in [".attn/marker", ".attn/folder-id", "a.md"] {
        std::fs::copy(m.root.join(file), new.join(file)).unwrap();
    }
    std::fs::rename(&m.root, m.base.join("old")).unwrap();
    std::fs::rename(&new, &m.root).unwrap();
    // The move itself is reported.
    status
        .wait_for(|s| matches!(s, FolderStatus::Running { scan_gen, .. } if *scan_gen > before))
        .await
        .unwrap();

    std::fs::write(m.root.join("b.md"), b"in the new folder").unwrap();
    folder.wait_scan_current().await.unwrap();
    // The hourly scan is far away, so only the watcher can report this one.
    std::fs::write(m.root.join("c.md"), b"later").unwrap();
    loop {
        status.changed().await.unwrap();
        let (_, rows, _) = folder.snapshot().await.unwrap();
        if rows.iter().any(|r| r.path.as_str() == "c.md") {
            break;
        }
    }
    folder.close().await.unwrap();
}

/// Whoever gives up on opening a folder can open it again once the tracker is
/// empty: no thread holds the table any longer. This can miss a thread that is off
/// the tracker, which is then a race with the test. It never fails without one.
#[tokio::test]
async fn a_dropped_open_leaves_the_table_free() {
    let tmp = TempDir::new().unwrap();
    for polls in 1.. {
        let base = tmp.path().join(polls.to_string());
        std::fs::create_dir(&base).unwrap();
        let m = Machine::create(&base);
        let tracker = TaskTracker::new();
        let opened = {
            let mut open = std::pin::pin!(m.open_tracked(None, &tracker));
            let mut left = polls;
            std::future::poll_fn(|cx| {
                // Dropped with the last step it began still under way.
                left -= 1;
                match open.as_mut().poll(cx).map(Some) {
                    Poll::Pending if left == 0 => Poll::Ready(None),
                    opened => opened,
                }
            })
            .await
        };
        let done = opened.is_some();
        if let Some(folder) = opened {
            folder.unwrap().close().await.unwrap();
        }
        tracker.close();
        tracker.wait().await;
        let database = m.base.join("folder.sqlite");
        let table = Store::open(
            &database,
            RealDisk::new().db_backend(),
            Role::Home,
            CancellationToken::new(),
        );
        table.await.unwrap().close().await.unwrap();
        if done {
            break;
        }
    }
}

const KILLED: &str = "ATTNSYNC_KILLED_ENGINE";
const REACHED: &str = "reached the crash point";

/// The change an engine is killed in, and the point it is killed at.
const KILLS: &[(&str, CrashPoint)] = &[
    ("replace", CrashPoint::BeforeSwap),
    ("replace", CrashPoint::AfterSwapBeforeDispose),
    ("replace a folder", CrashPoint::AfterSwapBeforeSwapBack),
    ("replace a folder", CrashPoint::BeforeSwapBack),
    ("create", CrashPoint::BeforeCreateRename),
    ("create", CrashPoint::AfterCreateRenameBeforeComplete),
    ("delete", CrashPoint::BeforeDeleteRename),
    ("delete", CrashPoint::AfterDeleteRenameBeforeDispose),
    ("rename", CrashPoint::BeforeRenameCase),
    ("rename", CrashPoint::AfterRenameCaseBeforeComplete),
];

/// Stops at its crash point until the process is killed.
struct StopAt {
    point: CrashPoint,
    folder_appears: bool,
    root: PathBuf,
}

impl SwapHook for StopAt {
    fn on_point(&self, point: CrashPoint) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        if point == CrashPoint::BeforeSwap && self.folder_appears {
            folder_takes_the_name(&self.root);
        }
        if point != self.point {
            return Box::pin(async {});
        }
        let mut out = std::io::stdout();
        writeln!(out, "\n{REACHED}").unwrap();
        out.flush().unwrap();
        Box::pin(std::future::pending())
    }
}

/// The engine that gets killed: this test binary, run again by the test below.
/// It does nothing in an ordinary run.
#[tokio::test]
async fn killed_engine() {
    let Ok(arg) = std::env::var(KILLED) else {
        return;
    };
    let (index, base) = arg.split_once(' ').unwrap();
    let (change, point) = KILLS[index.parse::<usize>().unwrap()];
    let m = Machine::at(Path::new(base));
    let hook = StopAt {
        point,
        folder_appears: change == "replace a folder",
        root: m.root.clone(),
    };
    let folder = m.open(Some(Arc::new(hook))).await.unwrap();
    let old = file_kind(b"OLD");
    let meta = ApplyMeta::default();
    let done = match change {
        "create" => folder.apply_create(path("b.md"), bytes(b"NEW"), meta).await,
        "delete" => folder.apply_delete(path("a.md"), old, meta).await,
        "rename" => {
            folder
                .apply_rename_case(path("a.md"), path("A.md"), None, meta)
                .await
        }
        _ => {
            folder
                .apply_replace(path("a.md"), old, bytes(b"NEW"), meta)
                .await
        }
    };
    panic!("{change} never reached {point:?}: {done:?}");
}

/// `kill -9` leaves the old or the new file at the name, and opening the folder
/// again finishes the change or undoes it.
#[tokio::test]
async fn kill_9_at_every_crash_point_leaves_the_old_or_the_new() {
    for (index, (change, point)) in KILLS.iter().enumerate() {
        let tmp = TempDir::new().unwrap();
        let m = Machine::create(tmp.path());
        let default = mode(&m.root.join("a.md"));
        set_mode(&m.root.join("a.md"), 0o640);
        let modes_kept = || {
            for (name, kind) in m.tree() {
                let want = match name.as_str() {
                    "b.md" | "a.md/child.md" => default,
                    _ => 0o640,
                };
                if kind != EntryKind::Folder {
                    let got = mode(&m.root.join(&name));
                    assert_eq!(got, want, "{change} killed at {point:?}: {name} is {got:o}");
                }
            }
        };
        let mut engine = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "killed_engine", "--nocapture"])
            .env(KILLED, format!("{index} {}", m.base.display()))
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let reached = BufReader::new(engine.stdout.take().unwrap())
            .lines()
            .any(|line| line.unwrap() == REACHED);
        engine.kill().unwrap();
        engine.wait().unwrap();
        assert!(reached, "{change} did not reach {point:?}");

        // Before recovery, a name never holds anything but one or the other.
        let case = format!("{change} killed at {point:?}");
        let at_death = m.tree();
        let (old, new) = (file_kind(b"OLD"), file_kind(b"NEW"));
        let ok = match *change {
            "create" => at_death.get("b.md").is_none_or(|k| *k == new),
            "delete" => at_death.get("a.md").is_none_or(|k| *k == old),
            "rename" => at_death.get("a.md").or(at_death.get("A.md")) == Some(&old),
            "replace a folder" => at_death["a.md"] == new || at_death["a.md"] == EntryKind::Folder,
            _ => at_death["a.md"] == old || at_death["a.md"] == new,
        };
        assert!(ok, "{case}: {at_death:?}");
        modes_kept();

        let folder = m.open(None).await.unwrap();
        assert_eq!(table(&folder).await, m.tree(), "{case}");
        let stage = std::fs::read_dir(m.root.join(".attn/stage")).unwrap();
        assert_eq!(stage.count(), 0, "{case}: the stage is not empty");
        folder.close().await.unwrap();

        modes_kept();
        let tree = m.tree();
        match *change {
            "create" => assert!(tree.get("b.md").is_none_or(|k| *k == new), "{case}"),
            "rename" => assert_eq!(tree.len(), 1, "{case}: {tree:?}"),
            "replace a folder" => {
                assert_eq!(
                    tree["a.md/child.md"],
                    file_kind(b"CHILD"),
                    "{case}: {tree:?}"
                );
            }
            _ => assert!(
                m.holds("folder", b"OLD") || m.holds("trash", b"OLD"),
                "{case}: the old content is gone"
            ),
        }
        println!(
            "{case}: at death {:?}, recovered {:?}",
            at_death.keys(),
            tree.keys()
        );
    }
}

const KILLED_GROUP: &str = "ATTNSYNC_KILLED_GROUP_ENGINE";

/// Group crash cases: `(kind, point, kill_on_call_number)`.
const KILLS_GROUP: &[(&str, CrashPoint, usize)] = &[
    ("replaces", CrashPoint::BeforeSwap, 2),
    ("replaces", CrashPoint::AfterSwapBeforeDispose, 2),
    ("replaces_folder", CrashPoint::AfterSwapBeforeSwapBack, 1),
    ("replaces_folder", CrashPoint::BeforeSwapBack, 1),
    ("deletes", CrashPoint::BeforeDeleteRename, 2),
    ("deletes", CrashPoint::AfterDeleteRenameBeforeDispose, 2),
    ("mixed", CrashPoint::AfterCreateRenameBeforeComplete, 2),
    ("mixed", CrashPoint::AfterSwapBeforeDispose, 2),
    ("mixed", CrashPoint::AfterDeleteRenameBeforeDispose, 2),
];

struct StopAtCall {
    point: CrashPoint,
    left: std::sync::atomic::AtomicUsize,
    folder_target: Option<PathBuf>,
    folder_made: std::sync::atomic::AtomicBool,
}

impl SwapHook for StopAtCall {
    fn on_point(&self, point: CrashPoint) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        if point == CrashPoint::BeforeSwap
            && let Some(target) = &self.folder_target
            && !self
                .folder_made
                .swap(true, std::sync::atomic::Ordering::Relaxed)
        {
            std::fs::remove_file(target).unwrap();
            std::fs::create_dir(target).unwrap();
            std::fs::write(target.join("child.md"), b"CHILD").unwrap();
        }
        if point != self.point {
            return Box::pin(async {});
        }
        if self.left.fetch_sub(1, std::sync::atomic::Ordering::Relaxed) != 1 {
            return Box::pin(async {});
        }
        let mut out = std::io::stdout();
        writeln!(out, "\n{REACHED}").unwrap();
        out.flush().unwrap();
        Box::pin(std::future::pending())
    }
}

#[tokio::test]
async fn killed_group_engine() {
    let Ok(arg) = std::env::var(KILLED_GROUP) else {
        return;
    };
    let (index, base) = arg.split_once(' ').unwrap();
    let (change, point, call) = KILLS_GROUP[index.parse::<usize>().unwrap()];
    let m = Machine::at(Path::new(base));
    let hook = StopAtCall {
        point,
        left: std::sync::atomic::AtomicUsize::new(call),
        folder_target: (change == "replaces_folder").then(|| m.root.join("d/b.md")),
        folder_made: std::sync::atomic::AtomicBool::new(false),
    };
    let folder = m.open(Some(Arc::new(hook))).await.unwrap();
    let meta = ApplyMeta::default();
    match change {
        "replaces" | "replaces_folder" => {
            let _ = tokio::join!(
                folder.apply_replace(
                    path("a.md"),
                    file_kind(b"OLD:a"),
                    bytes(b"NEW:a"),
                    meta.clone()
                ),
                folder.apply_replace(
                    path("d/b.md"),
                    file_kind(b"OLD:b"),
                    bytes(b"NEW:b"),
                    meta.clone()
                ),
                folder.apply_replace(
                    path("d/c.md"),
                    file_kind(b"OLD:c"),
                    bytes(b"NEW:c"),
                    meta.clone()
                ),
                folder.apply_replace(path("e.md"), file_kind(b"OLD:e"), bytes(b"NEW:e"), meta),
            );
        }
        "deletes" => {
            let _ = tokio::join!(
                folder.apply_delete(path("a.md"), file_kind(b"OLD:a"), meta.clone()),
                folder.apply_delete(path("d/b.md"), file_kind(b"OLD:b"), meta.clone()),
                folder.apply_delete(path("d/c.md"), file_kind(b"OLD:c"), meta.clone()),
                folder.apply_delete(path("e.md"), file_kind(b"OLD:e"), meta),
            );
        }
        "mixed" => {
            let _ = tokio::join!(
                folder.apply_create(path("n1.md"), bytes(b"NEW:n1"), meta.clone()),
                folder.apply_create(path("d/n2.md"), bytes(b"NEW:n2"), meta.clone()),
                folder.apply_replace(
                    path("a.md"),
                    file_kind(b"OLD:a"),
                    bytes(b"NEW:a"),
                    meta.clone()
                ),
                folder.apply_replace(
                    path("d/b.md"),
                    file_kind(b"OLD:b"),
                    bytes(b"NEW:b"),
                    meta.clone()
                ),
                folder.apply_delete(path("d/c.md"), file_kind(b"OLD:c"), meta.clone()),
                folder.apply_delete(path("e.md"), file_kind(b"OLD:e"), meta),
            );
        }
        other => panic!("unknown group kill case: {other}"),
    }
    panic!("{change} never reached {point:?} (#{call})");
}

/// `kill -9` on real disks at each crash point inside groups of replaces, deletes, and a mixed
/// queue leaves every path at the old or new content, preserves modes, and recovers cleanly.
#[tokio::test]
async fn kill_9_in_a_group_at_every_crash_point_leaves_the_old_or_the_new() {
    for (index, (change, point, call)) in KILLS_GROUP.iter().enumerate() {
        let tmp = TempDir::new().unwrap();
        let m = Machine::create(tmp.path());
        std::fs::create_dir_all(m.root.join("d")).unwrap();
        for (rel, body) in [
            ("a.md", b"OLD:a".as_slice()),
            ("d/b.md", b"OLD:b"),
            ("d/c.md", b"OLD:c"),
            ("e.md", b"OLD:e"),
        ] {
            std::fs::write(m.root.join(rel), body).unwrap();
            set_mode(&m.root.join(rel), 0o640);
        }

        let mut engine = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "killed_group_engine", "--nocapture"])
            .env(KILLED_GROUP, format!("{index} {}", m.base.display()))
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let reached = BufReader::new(engine.stdout.take().unwrap())
            .lines()
            .any(|line| line.unwrap() == REACHED);
        engine.kill().unwrap();
        engine.wait().unwrap();
        assert!(reached, "{change} did not reach {point:?} (#{call})");

        let case = format!("{change} killed at {point:?} (#{call})");
        let check_tree = |tree: &BTreeMap<String, EntryKind>, phase: &str| {
            let check_replace = |rel: &str, old: &[u8], new: &[u8]| {
                let got = tree.get(rel);
                assert!(
                    got == Some(&file_kind(old)) || got == Some(&file_kind(new)),
                    "{case} ({phase}): {rel} is {got:?}"
                );
            };
            let check_delete = |rel: &str, old: &[u8]| {
                let got = tree.get(rel);
                assert!(
                    got.is_none() || got == Some(&file_kind(old)),
                    "{case} ({phase}): {rel} is {got:?}"
                );
            };
            match *change {
                "replaces" => {
                    check_replace("a.md", b"OLD:a", b"NEW:a");
                    check_replace("d/b.md", b"OLD:b", b"NEW:b");
                    check_replace("d/c.md", b"OLD:c", b"NEW:c");
                    check_replace("e.md", b"OLD:e", b"NEW:e");
                }
                "replaces_folder" => {
                    check_replace("a.md", b"OLD:a", b"NEW:a");
                    assert!(
                        tree.get("d/b.md") == Some(&EntryKind::Folder)
                            || tree.get("d/b.md") == Some(&file_kind(b"NEW:b")),
                        "{case} ({phase}): d/b.md is {:?}",
                        tree.get("d/b.md")
                    );
                    check_replace("d/c.md", b"OLD:c", b"NEW:c");
                    check_replace("e.md", b"OLD:e", b"NEW:e");
                }
                "deletes" => {
                    check_delete("a.md", b"OLD:a");
                    check_delete("d/b.md", b"OLD:b");
                    check_delete("d/c.md", b"OLD:c");
                    check_delete("e.md", b"OLD:e");
                }
                "mixed" => {
                    assert!(
                        tree.get("n1.md").is_none()
                            || tree.get("n1.md") == Some(&file_kind(b"NEW:n1")),
                        "{case} ({phase}): n1.md is {:?}",
                        tree.get("n1.md")
                    );
                    assert!(
                        tree.get("d/n2.md").is_none()
                            || tree.get("d/n2.md") == Some(&file_kind(b"NEW:n2")),
                        "{case} ({phase}): d/n2.md is {:?}",
                        tree.get("d/n2.md")
                    );
                    check_replace("a.md", b"OLD:a", b"NEW:a");
                    check_replace("d/b.md", b"OLD:b", b"NEW:b");
                    check_delete("d/c.md", b"OLD:c");
                    check_delete("e.md", b"OLD:e");
                }
                _ => unreachable!(),
            }
        };

        let at_death = m.tree();
        check_tree(&at_death, "at death");

        let folder = m.open(None).await.unwrap();
        assert_eq!(table(&folder).await, m.tree(), "{case}");
        let stage = std::fs::read_dir(m.root.join(".attn/stage")).unwrap();
        assert_eq!(stage.count(), 0, "{case}: the stage is not empty");
        folder.close().await.unwrap();

        let after = m.tree();
        check_tree(&after, "recovered");
        if *change == "replaces_folder" {
            assert_eq!(
                after.get("d/b.md/child.md"),
                Some(&file_kind(b"CHILD")),
                "{case}: user folder child lost"
            );
        } else {
            for body in [b"OLD:a".as_slice(), b"OLD:b", b"OLD:c", b"OLD:e"] {
                assert!(
                    m.holds("folder", body) || m.holds("trash", body),
                    "{case}: old content {body:?} lost"
                );
            }
        }
        for rel in ["a.md", "d/b.md", "d/c.md", "e.md"] {
            if matches!(after.get(rel), Some(EntryKind::File { .. })) {
                assert_eq!(
                    mode(&m.root.join(rel)),
                    0o640,
                    "{case}: {rel} lost its mode"
                );
            }
        }
        println!(
            "{case}: at death {:?}, recovered {:?}",
            at_death.keys(),
            after.keys()
        );
    }
}
