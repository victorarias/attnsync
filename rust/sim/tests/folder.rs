//! One folder on one machine, through [`LocalFolder`]: what it promises to the
//! rest of the engine while people edit, downloads stage and applies run.

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::path::Path;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use attnsync_clock::Clock;
use attnsync_disk::{
    ApplyMeta, CrashPoint, Disk, FolderConfig, FolderError, FolderStatus, IgnoreList, LocalFolder,
    StagedContent, SwapError, SwapHook, SwapOutcome, TrashConfig,
};
use attnsync_kernel::MachineTag;
use attnsync_sim::{
    Fault, FaultKind, Item, MemDisk, Rng, SimClock, Storage, StorageConfig, Tree, block_on,
    for_each_seed,
};
use attnsync_store::{EntryKind, Hash, NfcPath, Role, Store};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

const FOLDER: &str = "/folder";
const TRASH: &str = "/trash";

type Folder = LocalFolder<MemDisk, SimClock>;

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

/// A machine with a folder, and the folder's current life.
struct Machine {
    st: Storage,
    clock: SimClock,
    tracker: TaskTracker,
    cancel: CancellationToken,
}

impl Machine {
    fn new(cfg: &StorageConfig, seed: u64) -> Self {
        let st = Storage::new(cfg, seed);
        for dir in ["/data", TRASH, "/folder/.attn"] {
            st.user_mkdir(Path::new(dir)).unwrap();
        }
        st.user_write(Path::new("/folder/.attn/marker"), b"m", false)
            .unwrap();
        Self {
            clock: st.clock(),
            st,
            tracker: TaskTracker::new(),
            cancel: CancellationToken::new(),
        }
    }

    async fn open_on(&self, disk: MemDisk) -> Result<Folder, FolderError> {
        self.open_with(disk, None).await
    }

    async fn open_with(
        &self,
        disk: MemDisk,
        hook: Option<Arc<dyn SwapHook>>,
    ) -> Result<Folder, FolderError> {
        LocalFolder::open_with_hook(
            disk,
            self.clock.clone(),
            FolderConfig {
                root: FOLDER.into(),
                marker: ".attn/marker".into(),
                database: "/data/folder.sqlite".into(),
                trash: TrashConfig::new(TRASH),
                ignores: IgnoreList::empty(),
                machine: MachineTag::parse("mac").unwrap(),
                initial_role: Role::Home,
            },
            hook,
            &self.tracker,
            self.cancel.clone(),
        )
        .await
    }

    async fn open(&self) -> Folder {
        self.open_on(self.st.disk()).await.unwrap()
    }

    fn write(&self, rel: &str, content: &[u8]) {
        self.st
            .user_write(&Path::new(FOLDER).join(rel), content, false)
            .unwrap();
    }

    fn tree(&self) -> Tree {
        self.st.tree(Path::new(FOLDER), &[".attn"])
    }

    async fn sleep(&self, d: Duration) {
        self.clock.sleep_until(self.clock.instant() + d).await;
    }

    /// Every task of the folder ended, so nothing runs without an owner.
    async fn all_tasks_end(&self) {
        self.tracker.close();
        self.tracker.wait().await;
    }
}

fn bytes(content: &[u8], clock: &SimClock) -> StagedContent {
    StagedContent::Bytes {
        bytes: content.to_vec(),
        hash: hash(content),
        exec: false,
        mtime: clock.now(),
    }
}

async fn table(folder: &Folder) -> Result<BTreeMap<String, EntryKind>, FolderError> {
    Ok(folder
        .snapshot()
        .await?
        .1
        .into_iter()
        .map(|r| (r.path.as_str().to_owned(), r.kind))
        .collect())
}

fn kinds(tree: &Tree) -> BTreeMap<String, EntryKind> {
    tree.iter()
        .map(|(p, item)| {
            let kind = match item {
                Item::File { content, exec } => EntryKind::File {
                    hash: hash(content),
                    exec: *exec,
                },
                Item::Dir => EntryKind::Folder,
                Item::Symlink(_) => unreachable!("no test makes a symlink"),
            };
            (p.clone(), kind)
        })
        .collect()
}

fn generation(folder: &Folder) -> (u64, u64, bool) {
    match &*folder.status().borrow() {
        FolderStatus::Running {
            counter,
            scan_gen,
            current,
            ..
        } => (*counter, *scan_gen, *current),
        FolderStatus::Stopped { reason } => panic!("the folder stopped: {reason}"),
    }
}

#[test]
fn a_change_is_announced_without_being_asked_for() {
    block_on(1, async {
        let m = Machine::new(&StorageConfig::default(), 1);
        m.write("a.md", b"one");
        let folder = m.open().await;
        let first = folder.wait_scan_current().await.unwrap();
        assert_eq!(table(&folder).await.unwrap(), kinds(&m.tree()));

        let mut status = folder.status();
        m.write("a.md", b"two");
        status
            .wait_for(|s| matches!(s, FolderStatus::Running { current: false, .. }))
            .await
            .unwrap();
        status
            .wait_for(|s| matches!(s, FolderStatus::Running { current: true, .. }))
            .await
            .unwrap();
        let (counter, scan_gen, _) = generation(&folder);
        assert!(counter > first.counter && scan_gen > first.scan_gen);
        assert_eq!(table(&folder).await.unwrap(), kinds(&m.tree()));

        // Asked for at once, before the watcher has reported it.
        m.write("a.md", b"three");
        folder.wait_scan_current().await.unwrap();
        assert_eq!(table(&folder).await.unwrap(), kinds(&m.tree()));
        folder.close().await.unwrap();
        m.all_tasks_end().await;
    });
}

/// The first announcement after the folder opens, with one edit at some moment
/// of the first scan. The scan may have read the file already.
#[test]
fn an_edit_during_a_scan_holds_back_the_announcement() {
    // The first scan takes about 680 ms of simulated time.
    for edit_after_ms in (0..700).step_by(10) {
        block_on(7, async {
            let m = Machine::new(&StorageConfig::default(), 7);
            for i in 0..50 {
                m.write(&format!("{i:02}.md"), b"one");
            }
            let folder = m.open().await;
            let mut status = folder.status();
            let edit = async {
                m.sleep(Duration::from_millis(edit_after_ms)).await;
                m.write("00.md", b"two");
                // Give the watcher time to report it.
                m.sleep(Duration::from_millis(5)).await;
                std::future::pending::<()>().await;
            };
            tokio::select! {
                () = edit => unreachable!(),
                s = status.wait_for(|s| matches!(s, FolderStatus::Running { scan_gen: 1.., .. })) => {
                    s.unwrap();
                }
            }
            let on_disk = kinds(&m.tree());
            assert_eq!(
                table(&folder).await.unwrap(),
                on_disk,
                "edit at {edit_after_ms} ms"
            );
            folder.close().await.unwrap();
            m.all_tasks_end().await;
        });
    }
}

/// The scan saw the file change under it, and the watcher has not said so yet.
#[test]
fn a_file_that_changes_while_it_is_read_holds_back_the_announcement() {
    for from_ms in 0..40 {
        block_on(8, async {
            let cfg = StorageConfig {
                watch_lag_us: 500_000,
                ..StorageConfig::default()
            };
            let m = Machine::new(&cfg, 8);
            m.write("big.log", &[0; 1 << 18]);
            let folder = m.open().await;
            m.sleep(Duration::from_millis(from_ms)).await;
            for i in 1..20 {
                m.sleep(Duration::from_micros(500)).await;
                m.write("big.log", &[i; 1 << 18]);
            }
            let mut status = folder.status();
            status
                .wait_for(|s| matches!(s, FolderStatus::Running { current: true, .. }))
                .await
                .unwrap();
            // Which version is there depends on when it was read.
            let rows = table(&folder).await.unwrap();
            assert!(rows.contains_key("big.log"), "from {from_ms} ms: no row");
            folder.close().await.unwrap();
            m.all_tasks_end().await;
        });
    }
}

/// Without the atomic swap an apply could lose a save, so the folder stops.
#[test]
fn a_disk_without_swap_stops_the_folder() {
    block_on(9, async {
        let cfg = StorageConfig {
            swap_supported: false,
            ..StorageConfig::default()
        };
        let m = Machine::new(&cfg, 9);
        m.write("a.md", b"old");
        let folder = m.open().await;
        folder.wait_scan_current().await.unwrap();
        let done = folder
            .apply_replace(
                path("a.md"),
                Some(file_kind(b"old")),
                bytes(b"new", &m.clock),
                ApplyMeta::default(),
            )
            .await;
        assert!(
            matches!(done, Err(FolderError::Swap(SwapError::SwapUnsupported))),
            "{done:?}"
        );
        assert!(matches!(
            folder.wait_scan_current().await,
            Err(FolderError::Stopped(_))
        ));
        assert_eq!(kinds(&m.tree())["a.md"], file_kind(b"old"));
        m.all_tasks_end().await;
    });
}

/// Downloads write under `.attn` all the time, and the watcher reports it.
#[test]
fn staging_does_not_hold_back_the_announcement() {
    block_on(2, async {
        let m = Machine::new(&StorageConfig::default(), 2);
        let folder = m.open().await;
        folder.wait_scan_current().await.unwrap();
        m.write("a.md", b"one");
        let download = async || {
            loop {
                let mut w = folder.begin_stage(512).await.unwrap();
                w.write_chunk(&[7; 512]).await.unwrap();
                w.abort().await;
            }
        };
        // Together they leave no moment without a change under `.attn`.
        let downloads = async {
            tokio::join!(
                download(),
                download(),
                download(),
                download(),
                download(),
                download(),
                download(),
                download(),
            )
        };
        let deadline = m.clock.instant() + Duration::from_secs(1);
        tokio::select! {
            now = folder.wait_scan_current() => { now.unwrap(); }
            _ = downloads => unreachable!(),
            () = m.clock.sleep_until(deadline) => panic!("never current while downloads stage"),
        }
        assert_eq!(table(&folder).await.unwrap(), kinds(&m.tree()));
        folder.close().await.unwrap();
        m.all_tasks_end().await;
    });
}

#[test]
fn a_lost_marker_stops_the_folder_and_deletes_nothing() {
    block_on(3, async {
        let m = Machine::new(&StorageConfig::default(), 3);
        m.write("a.md", b"one");
        let folder = m.open().await;
        folder.wait_scan_current().await.unwrap();
        m.st.user_remove(Path::new("/folder/.attn/marker")).unwrap();
        let mut status = folder.status();
        let stopped = status
            .wait_for(|s| matches!(s, FolderStatus::Stopped { .. }))
            .await
            .unwrap()
            .clone();
        let FolderStatus::Stopped { reason } = stopped else {
            unreachable!()
        };
        assert!(reason.contains("marker missing"), "{reason}");
        match folder.wait_scan_current().await {
            Err(FolderError::Stopped(why)) => assert_eq!(why, reason),
            other => panic!("{other:?}"),
        }
        assert!(m.open_on(m.st.disk()).await.is_err());

        m.st.user_write(Path::new("/folder/.attn/marker"), b"m", false)
            .unwrap();
        let folder = m.open().await;
        assert_eq!(table(&folder).await.unwrap(), kinds(&m.tree()));
        folder.close().await.unwrap();
        m.all_tasks_end().await;
    });
}

#[test]
fn a_failed_table_write_stops_the_folder_with_an_error() {
    block_on(4, async {
        let m = Machine::new(&StorageConfig::default(), 4);
        let folder = m.open().await;
        folder.wait_scan_current().await.unwrap();
        m.st.arm(Fault {
            after: 0,
            kind: FaultKind::Fail,
            under: Some("/data".into()),
        });
        m.write("a.md", b"one");
        let err = folder.wait_scan_current().await.unwrap_err();
        assert!(matches!(err, FolderError::Stopped(_)), "{err}");
        // The table is free again, and the next life finds the edit.
        let folder = m.open().await;
        folder.wait_scan_current().await.unwrap();
        assert_eq!(table(&folder).await.unwrap(), kinds(&m.tree()));
        folder.close().await.unwrap();
        m.all_tasks_end().await;
    });
}

/// The failed apply leaves its intent. The folder ends it by itself, before
/// anything else touches the folder.
#[test]
fn a_failed_apply_is_settled_before_the_next_scan_or_apply() {
    for after in 0..40 {
        block_on(5, async {
            let m = Machine::new(&StorageConfig::default(), 5);
            m.write("a.md", b"old");
            let folder = m.open().await;
            folder.wait_scan_current().await.unwrap();
            m.st.arm(Fault {
                after,
                kind: FaultKind::Fail,
                under: Some(FOLDER.into()),
            });
            let first = folder
                .apply_replace(
                    path("a.md"),
                    Some(file_kind(b"old")),
                    bytes(b"new", &m.clock),
                    ApplyMeta::default(),
                )
                .await;
            m.st.disarm();
            let done = folder
                .apply_create(path("b.md"), bytes(b"b", &m.clock), ApplyMeta::default())
                .await;
            assert!(done.is_ok(), "after={after}: {first:?} then {done:?}");
            folder.wait_scan_current().await.unwrap();
            let on_disk = kinds(&m.tree());
            assert_eq!(table(&folder).await.unwrap(), on_disk, "after={after}");
            let a = &on_disk["a.md"];
            assert!(*a == file_kind(b"old") || *a == file_kind(b"new"));
            if first.is_ok() {
                assert_eq!(*a, file_kind(b"new"));
            }
            folder.close().await.unwrap();
            m.all_tasks_end().await;
        });
    }
}

/// A private file stays private wherever a power loss cuts its replace.
#[test]
fn a_replace_cut_by_a_power_loss_never_changes_the_permissions() {
    let mut replaced = BTreeSet::new();
    for after in 0..60 {
        block_on(8, async {
            let m = Machine::new(&StorageConfig::default(), 8);
            m.write("a.md", b"old");
            let a = Path::new("/folder/a.md");
            m.st.user_set_mode(a, 0o600).unwrap();
            let folder = m.open().await;
            folder.wait_scan_current().await.unwrap();
            m.st.arm(Fault {
                after,
                kind: FaultKind::CrashBefore {
                    lose_unsynced: true,
                },
                under: None,
            });
            let _ = folder
                .apply_replace(
                    path("a.md"),
                    Some(file_kind(b"old")),
                    bytes(b"new", &m.clock),
                    ApplyMeta::default(),
                )
                .await;
            let _ = folder.close().await;
            m.st.disarm();
            let disk = m.st.restart();
            assert_eq!(disk.lstat(a).await.unwrap().mode, 0o600, "after={after}");
            let folder = m.open_on(disk.clone()).await.unwrap();
            folder.wait_scan_current().await.unwrap();
            assert_eq!(disk.lstat(a).await.unwrap().mode, 0o600, "after={after}");
            replaced.insert(kinds(&m.tree())["a.md"] == file_kind(b"new"));
            folder.close().await.unwrap();
            m.all_tasks_end().await;
        });
    }
    assert_eq!(replaced, BTreeSet::from([false, true]));
}

/// Holds an apply just after its swap, until it is told to go on.
#[derive(Default)]
struct Hold {
    reached: Notify,
    go_on: Notify,
}

impl SwapHook for Hold {
    fn on_point(&self, point: CrashPoint) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        Box::pin(async move {
            if point == CrashPoint::AfterSwapBeforeDispose {
                self.reached.notify_one();
                self.go_on.notified().await;
            }
        })
    }
}

/// While an apply is under way, an edit elsewhere waits: no scan, no other
/// apply and no announcement. The caller giving up changes nothing about that.
#[test]
fn a_scan_waits_for_the_apply_even_when_its_caller_gave_up() {
    block_on(6, async {
        let m = Machine::new(&StorageConfig::default(), 6);
        m.write("a.md", b"old");
        let hold = Arc::new(Hold::default());
        let folder = m.open_with(m.st.disk(), Some(hold.clone())).await.unwrap();
        let before = folder.wait_scan_current().await.unwrap();
        tokio::select! {
            _ = folder.apply_replace(
                path("a.md"),
                Some(file_kind(b"old")),
                bytes(b"new", &m.clock),
                ApplyMeta::default(),
            ) => panic!("the apply was not held"),
            () = hold.reached.notified() => {}
        }
        m.write("b.md", b"edit");
        // Long past the watch delay and the hourly scan.
        m.sleep(Duration::from_secs(7_200)).await;
        let (counter, scan_gen, _) = generation(&folder);
        assert_eq!((counter, scan_gen), (before.counter, before.scan_gen));

        hold.go_on.notify_one();
        folder.wait_scan_current().await.unwrap();
        assert_eq!(
            table(&folder).await.unwrap(),
            BTreeMap::from([
                ("a.md".into(), file_kind(b"new")),
                ("b.md".into(), file_kind(b"edit")),
            ])
        );
        folder.close().await.unwrap();
        m.all_tasks_end().await;
    });
}

/// A watcher can miss a change without knowing it. The hourly scan finds it.
#[test]
fn a_change_the_watcher_never_reports_is_found_within_the_hour() {
    block_on(9, async {
        let cfg = StorageConfig {
            // Its events are years away.
            watch_lag_us: 1 << 50,
            ..StorageConfig::default()
        };
        let m = Machine::new(&cfg, 9);
        let folder = m.open().await;
        let mut status = folder.status();
        status
            .wait_for(|s| matches!(s, FolderStatus::Running { scan_gen: 1, .. }))
            .await
            .unwrap();
        m.write("a.md", b"missed");
        let written = m.clock.instant();
        status
            .wait_for(|s| matches!(s, FolderStatus::Running { scan_gen: 2, .. }))
            .await
            .unwrap();
        assert!(m.clock.instant() - written < Duration::from_secs(3_601));
        assert_eq!(table(&folder).await.unwrap(), kinds(&m.tree()));
        folder.close().await.unwrap();
        m.all_tasks_end().await;
    });
}

/// The watcher has failed, as when the system has no more watches to give, and
/// says so. Whoever waits still gets a table that holds every edit.
#[test]
fn a_wait_finds_what_a_failed_watcher_does_not_report() {
    block_on(14, async {
        let cfg = StorageConfig {
            // Its events are years away.
            watch_lag_us: 1 << 50,
            ..StorageConfig::default()
        };
        let m = Machine::new(&cfg, 14);
        let folder = m.open().await;
        let mut status = folder.status();
        status
            .wait_for(|s| matches!(s, FolderStatus::Running { scan_gen: 1, .. }))
            .await
            .unwrap();
        m.st.degrade_watches("no watches left");
        // The failure itself brings a full scan. The edit comes after it.
        status
            .wait_for(|s| matches!(s, FolderStatus::Running { scan_gen: 2, .. }))
            .await
            .unwrap();
        m.write("a.md", b"unreported");
        folder.wait_scan_current().await.unwrap();
        assert_eq!(table(&folder).await.unwrap(), kinds(&m.tree()));
        assert!(matches!(
            &*folder.status().borrow(),
            FolderStatus::Running {
                watch_degraded: Some(_),
                ..
            }
        ));
        folder.close().await.unwrap();
        m.all_tasks_end().await;
    });
}

/// The watcher went silent without saying so. The wait ends all the same, with a
/// table that holds every edit.
#[test]
fn a_wait_finds_what_a_silent_watcher_does_not_report() {
    block_on(15, async {
        let cfg = StorageConfig {
            // Its events are years away.
            watch_lag_us: 1 << 50,
            ..StorageConfig::default()
        };
        let m = Machine::new(&cfg, 15);
        let folder = m.open().await;
        let mut status = folder.status();
        status
            .wait_for(|s| matches!(s, FolderStatus::Running { scan_gen: 1, .. }))
            .await
            .unwrap();
        m.write("a.md", b"unreported");
        m.st.lose_next_barrier();
        let asked = m.clock.instant();
        folder.wait_scan_current().await.unwrap();
        assert!(m.clock.instant() - asked < Duration::from_secs(60));
        assert_eq!(table(&folder).await.unwrap(), kinds(&m.tree()));
        folder.close().await.unwrap();
        m.all_tasks_end().await;
    });
}

/// The peer's change arrives as soon as the folder opens, for a file that was
/// edited while the engine was not running.
#[test]
fn an_edit_made_while_the_engine_was_down_survives_the_first_apply() {
    block_on(10, async {
        let m = Machine::new(&StorageConfig::default(), 10);
        m.write("a.md", b"old");
        m.write("b.md", b"old");
        let folder = m.open().await;
        folder.wait_scan_current().await.unwrap();
        folder.close().await.unwrap();

        m.write("a.md", b"edit of a");
        m.write("b.md", b"edit of b");
        let folder = m.open().await;
        let replaced = folder
            .apply_replace(
                path("a.md"),
                Some(file_kind(b"old")),
                bytes(b"new", &m.clock),
                ApplyMeta::default(),
            )
            .await
            .unwrap();
        assert!(
            matches!(replaced, SwapOutcome::ReplacedWithConflict { .. }),
            "{replaced:?}"
        );
        let deleted = folder
            .apply_delete(path("b.md"), file_kind(b"old"), ApplyMeta::default())
            .await
            .unwrap();
        assert!(
            matches!(deleted, SwapOutcome::TargetChanged { .. }),
            "{deleted:?}"
        );
        let on_disk = kinds(&m.tree());
        assert_eq!(on_disk["a.md"], file_kind(b"new"));
        assert_eq!(on_disk["b.md"], file_kind(b"edit of b"));
        assert!(on_disk.values().any(|k| *k == file_kind(b"edit of a")));
        folder.wait_scan_current().await.unwrap();
        assert_eq!(table(&folder).await.unwrap(), on_disk);
        folder.close().await.unwrap();
        m.all_tasks_end().await;
    });
}

/// The watcher reports what the engine itself wrote. That is no new change, or
/// two machines would send each other the same file for ever.
#[test]
fn the_engines_own_writes_are_not_announced_as_changes() {
    block_on(11, async {
        let m = Machine::new(&StorageConfig::default(), 11);
        m.write("a.md", b"old");
        m.write("b.md", b"old");
        let folder = m.open().await;
        let before = folder.wait_scan_current().await.unwrap();
        let meta = || ApplyMeta {
            bump_counter: true,
            ..ApplyMeta::default()
        };
        let old = || file_kind(b"old");
        let new = || bytes(b"new", &m.clock);
        folder
            .apply_replace(path("a.md"), Some(old()), new(), meta())
            .await
            .unwrap();
        folder.apply_create_dir(path("d"), meta()).await.unwrap();
        folder
            .apply_create(path("d/c.md"), new(), meta())
            .await
            .unwrap();
        folder
            .apply_delete(path("b.md"), old(), meta())
            .await
            .unwrap();
        // Two hourly scans too.
        m.sleep(Duration::from_secs(7_300)).await;
        let after = folder.wait_scan_current().await.unwrap();
        assert_eq!(after.counter, before.counter + 4, "one for each apply");
        assert_eq!(table(&folder).await.unwrap(), kinds(&m.tree()));
        folder.close().await.unwrap();
        m.all_tasks_end().await;
    });
}

/// A volume is unmounted at some moment of a scan: every file is gone at once,
/// and so is the marker.
#[test]
fn a_folder_that_vanishes_during_a_scan_deletes_no_rows() {
    // The scan takes about 300 ms of simulated time.
    for vanish_after_ms in (0..400).step_by(10) {
        block_on(12, async {
            let m = Machine::new(&StorageConfig::default(), 12);
            let names: Vec<String> = (0..20).map(|i| format!("{i:02}.md")).collect();
            for name in &names {
                m.write(name, b"one");
            }
            let folder = m.open().await;
            folder.wait_scan_current().await.unwrap();
            let rows = table(&folder).await.unwrap();
            folder.close().await.unwrap();

            let folder = m.open().await;
            let mut status = folder.status();
            m.sleep(Duration::from_millis(vanish_after_ms)).await;
            m.st.user_remove(Path::new("/folder/.attn/marker")).unwrap();
            for name in &names {
                m.st.user_remove(&Path::new(FOLDER).join(name)).unwrap();
            }
            status
                .wait_for(|s| matches!(s, FolderStatus::Stopped { .. }))
                .await
                .unwrap();
            m.all_tasks_end().await;
            let store = Store::open(
                Path::new("/data/folder.sqlite"),
                m.st.disk().db_backend(),
                Role::Home,
                CancellationToken::new(),
            )
            .await
            .unwrap();
            let kept: BTreeMap<String, EntryKind> = (store.list_paths(None).await.unwrap())
                .into_iter()
                .map(|r| (r.path.as_str().to_owned(), r.kind))
                .collect();
            assert_eq!(kept, rows, "vanished after {vanish_after_ms} ms");
            store.close().await.unwrap();
        });
    }
}

/// Neither has a byte that a download could tell from an empty stage.
#[test]
fn an_empty_file_and_one_of_zeros_arrive_whole() {
    block_on(13, async {
        let m = Machine::new(&StorageConfig::default(), 13);
        let folder = m.open().await;
        for (rel, content) in [("empty.md", vec![]), ("zeros.bin", vec![0; 300_000])] {
            let mut w = folder.begin_stage(content.len() as u64).await.unwrap();
            for chunk in content.chunks(128 * 1024) {
                w.write_chunk(chunk).await.unwrap();
            }
            let staged = w.finish(hash(&content), false, m.clock.now()).await;
            folder
                .apply_create(
                    path(rel),
                    StagedContent::StagedFile(staged.unwrap()),
                    ApplyMeta::default(),
                )
                .await
                .unwrap();
            assert_eq!(kinds(&m.tree())[rel], file_kind(&content));
        }
        folder.wait_scan_current().await.unwrap();
        assert_eq!(table(&folder).await.unwrap(), kinds(&m.tree()));
        folder.close().await.unwrap();
        m.all_tasks_end().await;
    });
}

const NAMES: &[&str] = &["a.md", "b.md", "d/a.md", "d/b.md", "e/f/a.md"];

/// What the people on this machine wrote and did not themselves replace.
#[derive(Default)]
struct Ledger {
    alive: BTreeSet<Vec<u8>>,
    /// Contents an apply expected at its path, so the trash may hold them.
    expected: BTreeSet<Vec<u8>>,
    next: u64,
}

struct Run {
    m: Machine,
    ledger: RefCell<Ledger>,
}

impl Run {
    fn content(&self, who: &str) -> Vec<u8> {
        let mut l = self.ledger.borrow_mut();
        l.next += 1;
        format!("{who}-{}", l.next).into_bytes()
    }

    fn at(&self, rel: &str) -> Option<Vec<u8>> {
        match self.m.tree().remove(rel) {
            Some(Item::File { content, .. }) => Some(content),
            _ => None,
        }
    }

    /// A person writes, moves away or deletes files, now and then.
    async fn edits(&self, mut rng: Rng, steps: u64) {
        for _ in 0..steps {
            self.m
                .sleep(Duration::from_micros(rng.below(120_000)))
                .await;
            let rel = NAMES[rng.index(NAMES.len())];
            let abs = Path::new(FOLDER).join(rel);
            let before = self.at(rel);
            if rng.chance(25) {
                if self.m.st.user_remove(&abs).is_err() {
                    continue;
                }
            } else {
                let content = self.content("user");
                if self
                    .m
                    .st
                    .user_write(&abs, &content, rng.chance(50))
                    .is_err()
                {
                    continue;
                }
                self.ledger.borrow_mut().alive.insert(content);
            }
            if let Some(b) = before {
                self.ledger.borrow_mut().alive.remove(&b);
            }
        }
    }

    /// The peer's changes, made against what the table says.
    async fn applies(&self, folder: &Folder, mut rng: Rng, steps: u64) {
        for _ in 0..steps {
            self.m.sleep(Duration::from_micros(rng.below(60_000))).await;
            let rel = NAMES[rng.index(NAMES.len())];
            let Ok(rows) = table(folder).await else {
                return;
            };
            let meta = ApplyMeta {
                bump_counter: true,
                ..ApplyMeta::default()
            };
            let new = bytes(&self.content("engine"), &self.m.clock);
            let done = match rows.get(rel) {
                Some(expected @ EntryKind::File { .. }) => {
                    // Remember the bytes the table speaks of, if they are there.
                    if let Some(b) = self.at(rel)
                        && file_kind(&b) == *expected
                    {
                        self.ledger.borrow_mut().expected.insert(b);
                    }
                    if rng.chance(30) {
                        folder.apply_delete(path(rel), expected.clone(), meta).await
                    } else {
                        folder
                            .apply_replace(path(rel), Some(expected.clone()), new, meta)
                            .await
                    }
                }
                _ => match path(rel).parent() {
                    Some(dir) if !rows.contains_key(dir.as_str()) => {
                        folder.apply_create_dir(dir, meta).await
                    }
                    _ => folder.apply_create(path(rel), new, meta).await,
                },
            };
            match done {
                Err(FolderError::Stopped(_)) => return,
                // A person who removes a file while the apply looks at it is an
                // outcome, not an error.
                Err(FolderError::Swap(SwapError::Io(e))) => {
                    assert_ne!(e.kind(), std::io::ErrorKind::NotFound, "{rel}: {e}");
                }
                _ => {}
            }
        }
    }

    /// Whatever stood still from before the wait until after it is in the table.
    async fn waits(&self, folder: &Folder, mut rng: Rng, steps: u64) {
        for _ in 0..steps {
            self.m.sleep(Duration::from_micros(rng.below(90_000))).await;
            let before = kinds(&self.m.tree());
            if folder.wait_scan_current().await.is_err() {
                return;
            }
            let Ok(rows) = table(folder).await else {
                return;
            };
            let after = kinds(&self.m.tree());
            for (p, kind) in &before {
                if after.get(p) == Some(kind) {
                    assert_eq!(rows.get(p), Some(kind), "{p} was there before the wait");
                }
            }
        }
    }

    async fn downloads(&self, folder: &Folder, mut rng: Rng, steps: u64) {
        for _ in 0..steps {
            self.m.sleep(Duration::from_micros(rng.below(50_000))).await;
            let Ok(mut w) = folder.begin_stage(64).await else {
                return;
            };
            if w.write_chunk(b"part of a download").await.is_err() {
                return;
            }
            if rng.chance(70) {
                w.abort().await;
            }
        }
    }

    fn check_nothing_lost(&self) {
        let twice = self.m.st.files_with_two_names();
        assert!(twice.is_empty(), "one file under two names: {twice:?}");
        let holds = |root: &str| -> BTreeSet<Vec<u8>> {
            self.m
                .st
                .tree(Path::new(root), &[])
                .into_values()
                .filter_map(|i| match i {
                    Item::File { content, .. } => Some(content),
                    _ => None,
                })
                .collect()
        };
        let synced: BTreeSet<Vec<u8>> = self
            .m
            .tree()
            .into_values()
            .filter_map(|i| match i {
                Item::File { content, .. } => Some(content),
                _ => None,
            })
            .collect();
        let trash: BTreeSet<Vec<u8>> = &holds(TRASH) | &holds("/folder/.attn/trash");
        let l = self.ledger.borrow();
        for content in &l.alive {
            let ok = synced.contains(content)
                || (l.expected.contains(content) && trash.contains(content));
            assert!(
                ok,
                "{} is lost (in the trash: {})",
                String::from_utf8_lossy(content),
                trash.contains(content)
            );
        }
    }
}

/// People edit, the peer's changes arrive, downloads stage and callers wait, all
/// at once. A write may fail or the machine may die at any point, with or without
/// losing what was not synced. Afterwards nothing anyone wrote is lost, and the
/// table matches the disk.
#[test]
fn concurrent_edits_applies_and_crashes_lose_nothing_and_the_table_matches() {
    for_each_seed("folder", 100, |seed| {
        block_on(seed, async {
            let mut rng = Rng::new(seed);
            let cfg = StorageConfig {
                reuse_inodes: rng.chance(50),
                watch_capacity: if rng.chance(20) { 2 } else { 1_024 },
                ..StorageConfig::default()
            };
            let run = Run {
                m: Machine::new(&cfg, rng.next_u64()),
                ledger: RefCell::default(),
            };
            let mut disk = run.m.st.disk();
            for _ in 0..3 {
                let folder = run.m.open_on(disk.clone()).await.unwrap();
                let faulty = rng.chance(70);
                if faulty {
                    let lose_unsynced = rng.chance(50);
                    let kind = match rng.below(4) {
                        0 => FaultKind::CrashBefore { lose_unsynced },
                        1 => FaultKind::CrashAfter { lose_unsynced },
                        2 => FaultKind::Torn { lose_unsynced },
                        _ => FaultKind::Fail,
                    };
                    let under = rng.chance(40).then(|| FOLDER.into());
                    run.m.st.arm(Fault {
                        after: rng.below(250),
                        kind,
                        under,
                    });
                }
                tokio::join!(
                    run.edits(rng.fork(), 12),
                    run.applies(&folder, rng.fork(), 14),
                    run.applies(&folder, rng.fork(), 14),
                    run.waits(&folder, rng.fork(), 6),
                    run.downloads(&folder, rng.fork(), 8),
                );
                run.m.st.disarm();
                let ended = folder.close().await;
                assert!(
                    faulty || ended.is_ok(),
                    "stopped without a fault: {ended:?}"
                );
                if run.m.st.death().is_some() {
                    disk = run.m.st.restart();
                }
            }
            let folder = run.m.open_on(disk).await.unwrap();
            folder.wait_scan_current().await.unwrap();
            assert_eq!(table(&folder).await.unwrap(), kinds(&run.m.tree()));
            folder.close().await.unwrap();
            run.check_nothing_lost();
            run.m.all_tasks_end().await;
        });
    });
}
