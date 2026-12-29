//! One folder on one machine, through [`LocalFolder`]: what it promises to the
//! rest of the engine while people edit, downloads stage and applies run.
//!
//! The simulation runs on one thread. Work that goes on after its caller is
//! dropped, and calls that overlap inside the disk, are tested on the real disk.

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::path::Path;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use attnsync_clock::{Clock, Random};
use attnsync_disk::{
    ApplyMeta, CrashPoint, Disk, FolderConfig, FolderError, FolderStatus, IgnoreList, IgnoreRule,
    LocalFolder, RESCAN_EVERY, StagedContent, SwapError, SwapHook, SwapOutcome, TrashConfig,
    Unnoticed,
};
use attnsync_kernel::{MachineTag, RelPath, conflict_copy_path};
use attnsync_sim::{
    Fault, FaultKind, Item, MemDisk, Rng, SimClock, Storage, StorageConfig, Tree, block_on,
    for_each_seed,
};
use attnsync_store::{
    AgreedBatch, AgreedRow, AgreedStamp, AgreedTermMode, EntryKind, Hash, NfcPath, Role, Store,
};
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
    random: Random,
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
            random: Rng::new(seed).into_random(),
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
        let (clock, cancel) = (self.clock.clone(), self.cancel.clone());
        let cfg = self.config(FOLDER);
        LocalFolder::open_with_hook(disk, clock, cfg, hook, &self.tracker, cancel).await
    }

    fn config(&self, root: &str) -> FolderConfig {
        FolderConfig {
            root: root.into(),
            marker: ".attn/marker".into(),
            database: "/data/folder.sqlite".into(),
            trash: TrashConfig::new(TRASH),
            rescan_every: RESCAN_EVERY,
            ignores: IgnoreList::empty(),
            machine: MachineTag::parse("mac").unwrap(),
            role: Role::Home,
            after: None,
            random: self.random.clone(),
        }
    }

    async fn open(&self) -> Folder {
        self.open_on(self.st.disk()).await.unwrap()
    }

    fn write(&self, rel: &str, content: &[u8]) {
        self.st
            .user_write(&Path::new(FOLDER).join(rel), content, false)
            .unwrap();
    }

    fn remove(&self, rel: &str) {
        self.st.user_remove(&Path::new(FOLDER).join(rel)).unwrap();
    }

    fn rename(&self, from: &str, to: &str) {
        let at = |rel| Path::new(FOLDER).join(rel);
        self.st.user_rename(&at(from), &at(to)).unwrap();
    }

    fn tree(&self) -> Tree {
        self.st.tree(Path::new(FOLDER), &[".attn"])
    }

    /// What is in `dir`, by the paths below it.
    fn under(&self, dir: &str) -> BTreeMap<String, Vec<u8>> {
        let files = self.st.tree(Path::new(dir), &[]).into_iter();
        files
            .filter_map(|(path, item)| match item {
                Item::File { content, .. } => Some((path, content)),
                _ => None,
            })
            .collect()
    }

    /// The rows of a table that no folder has open.
    async fn closed_store(&self) -> Store {
        Store::open(
            Path::new("/data/folder.sqlite"),
            self.st.disk().db_backend(),
            Role::Home,
            CancellationToken::new(),
        )
        .await
        .unwrap()
    }

    /// The table as after a first sync with a peer, ready for [`agreed`].
    async fn first_sync(&self) {
        let store = self.closed_store().await;
        let discard = AgreedTermMode::DiscardRows;
        let term = store.switch_agreed_term("t".into(), 0, discard);
        term.await.unwrap();
        store.close().await.unwrap();
    }

    async fn closed_table(&self) -> BTreeMap<String, EntryKind> {
        let store = self.closed_store().await;
        assert!(store.list_intents().await.unwrap().is_empty());
        let (_, rows) = store.snapshot().await.unwrap();
        store.close().await.unwrap();
        rows.into_iter()
            .map(|r| (r.path.as_str().to_owned(), r.kind))
            .collect()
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
                Item::Symlink(target) => EntryKind::Symlink {
                    target: target.to_str().unwrap().to_owned(),
                },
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

/// The folder opens, with one edit at some moment of the first scan. The scan may
/// have read the file already. Then its table is not called current.
#[test]
fn a_table_that_missed_an_edit_is_not_current() {
    // The first scan takes about 540 ms of simulated time.
    for edit_after_ms in (0..700).step_by(10) {
        block_on(7, async {
            let m = Machine::new(&StorageConfig::default(), 7);
            for i in 0..50 {
                m.write(&format!("{i:02}.md"), b"one");
            }
            let folder = m.open().await;
            let mut status = folder.status();
            let edited_at = Cell::new(None);
            let edit = async {
                m.sleep(Duration::from_millis(edit_after_ms)).await;
                m.write("00.md", b"two");
                edited_at.set(Some(m.clock.instant()));
                // Give the watcher time to report it.
                m.sleep(Duration::from_millis(5)).await;
                std::future::pending::<()>().await;
            };
            tokio::select! {
                () = edit => unreachable!(),
                s = status.wait_for(|s| matches!(s, FolderStatus::Running { current: true, .. })) => {
                    s.unwrap();
                }
            }
            // The watcher takes a moment to report an edit, and until then nobody knows.
            let lag = Duration::from_millis(4);
            let is_known = |at| m.clock.instant() > at + lag;
            if edited_at.get().is_none_or(is_known) {
                let on_disk = kinds(&m.tree());
                assert_eq!(
                    table(&folder).await.unwrap(),
                    on_disk,
                    "edit at {edit_after_ms} ms"
                );
            }
            folder.close().await.unwrap();
            m.all_tasks_end().await;
        });
    }
}

/// The scan of a large folder takes minutes. A change made meanwhile is news at once,
/// or the home would say for that long that everyone has it.
#[test]
fn a_table_is_not_current_once_a_file_changes_during_the_hourly_scan() {
    block_on(54, async {
        let m = Machine::new(&StorageConfig::default(), 54);
        for i in 0..100 {
            m.write(&format!("{i}.md"), b"old");
        }
        let folder = m.open().await;
        let opened = m.clock.instant();
        folder.wait_scan_current().await.unwrap();
        let hour = opened + Duration::from_secs(3_600);
        m.clock.sleep_until(hour + Duration::from_millis(10)).await;
        let (_, scans, current) = generation(&folder);
        assert!(current);
        m.write("5.md", b"edit");
        // Longer than the watcher takes.
        m.sleep(Duration::from_millis(4)).await;
        let (_, now, current) = generation(&folder);
        assert_eq!(now, scans, "the scan is over");
        assert!(!current);
        folder.close().await.unwrap();
        m.all_tasks_end().await;
    });
}

/// The scan saw the file change under it, and the watcher has not said so yet.
#[test]
fn a_table_is_not_current_while_a_file_changes_under_the_scan() {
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
                file_kind(b"old"),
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
fn staging_does_not_keep_the_table_from_being_current() {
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

/// An apply fails, and so does settling it. The table cannot be trusted then: the
/// folder stops with an error, and the next open settles the change.
#[test]
fn a_second_failure_stops_the_folder() {
    let mut stopped = 0;
    for after in 0..40 {
        block_on(43, async {
            let m = Machine::new(&StorageConfig::default(), 43);
            m.write("a.md", b"old");
            let folder = m.open().await;
            folder.wait_scan_current().await.unwrap();
            let fail = |after| {
                m.st.arm(Fault {
                    after,
                    kind: FaultKind::Fail,
                    under: Some(FOLDER.into()),
                });
            };
            fail(after);
            let old = file_kind(b"old");
            let new = bytes(b"new", &m.clock);
            let first = folder
                .apply_replace(path("a.md"), old, new, ApplyMeta::default())
                .await;
            if first.is_ok() {
                return;
            }
            fail(0);
            m.sleep(Duration::from_secs(1)).await;
            m.st.disarm();
            if matches!(&*folder.status().borrow(), FolderStatus::Stopped { .. }) {
                stopped += 1;
                assert!(folder.wait_scan_current().await.is_err());
            } else {
                folder.close().await.unwrap();
            }
            let folder = m.open().await;
            folder.wait_scan_current().await.unwrap();
            assert_eq!(table(&folder).await.unwrap(), kinds(&m.tree()));
            folder.close().await.unwrap();
            m.all_tasks_end().await;
        });
    }
    assert!(stopped > 0);
}

/// The failed apply leaves its intent. The folder ends it by itself, before
/// anything else touches the folder.
#[test]
fn a_failed_apply_is_settled_before_the_next_scan_or_apply() {
    for (after, downloaded) in (0..40).flat_map(|n| [(n, false), (n, true)]) {
        block_on(5, async {
            let m = Machine::new(&StorageConfig::default(), 5);
            m.write("a.md", b"old");
            let folder = m.open().await;
            folder.wait_scan_current().await.unwrap();
            let new = if downloaded {
                let mut w = folder.begin_stage(3).await.unwrap();
                w.write_chunk(b"new").await.unwrap();
                let staged = w.finish(hash(b"new"), false, m.clock.now()).await;
                StagedContent::StagedFile(staged.unwrap())
            } else {
                bytes(b"new", &m.clock)
            };
            m.st.arm(Fault {
                after,
                kind: FaultKind::Fail,
                under: Some(FOLDER.into()),
            });
            let first = folder
                .apply_replace(path("a.md"), file_kind(b"old"), new, ApplyMeta::default())
                .await;
            m.st.disarm();
            // Time for the folder to tidy up its stage, before anyone asks.
            m.sleep(Duration::from_millis(10)).await;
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
            let trash = [m.under(TRASH), m.under("/folder/.attn/trash")];
            let old = trash.iter().any(|t| t.values().any(|c| c == b"old"));
            assert!(old || *a == file_kind(b"old"), "after={after}: lost");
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
                    file_kind(b"old"),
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
                file_kind(b"old"),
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

/// Holds the first new file up, before it goes to its path.
#[derive(Default)]
struct HoldFirst(Hold, AtomicBool);

impl SwapHook for HoldFirst {
    fn on_point(&self, point: CrashPoint) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        Box::pin(async move {
            if point == CrashPoint::BeforeCreateRename && !self.1.swap(true, Ordering::Relaxed) {
                self.0.reached.notify_one();
                self.0.go_on.notified().await;
            }
        })
    }
}

/// New files that wait one behind the other go to their paths together. None of them passes a
/// change of another kind, and one whose caller gave up while it waited does not come.
#[test]
fn new_files_that_wait_together_keep_their_place() {
    block_on(7, async {
        let m = Machine::new(&StorageConfig::default(), 7);
        m.write("x.md", b"old");
        let hold = Arc::new(HoldFirst::default());
        let folder = m.open_with(m.st.disk(), Some(hold.clone())).await.unwrap();
        folder.wait_scan_current().await.unwrap();
        let create = |name: &str, content: &[u8]| {
            folder.apply_create(path(name), bytes(content, &m.clock), ApplyMeta::default())
        };
        let mut gave_up = Box::pin(create("gave-up.md", b"new"));
        let first = create("first.md", b"new");
        let others = async {
            hold.0.reached.notified().await;
            // Each sends its job as soon as it is polled, so they wait in this order.
            tokio::select! {
                biased;
                _ = &mut gave_up => panic!("it did not wait"),
                () = std::future::ready(()) => {}
            }
            let all = async {
                tokio::join!(
                    biased;
                    create("a.md", b"new"),
                    create("b.md", b"new"),
                    folder.apply_delete(path("x.md"), file_kind(b"old"), ApplyMeta::default()),
                    create("x.md", b"new"),
                    async {
                        drop(gave_up);
                        hold.0.go_on.notify_one();
                    },
                )
            };
            let (a, b, delete, x, ()) = all.await;
            [a, b, delete, x]
        };
        let (first, others) = tokio::join!(first, others);
        for (i, done) in std::iter::once(first).chain(others).enumerate() {
            let done = done.unwrap();
            assert!(matches!(done, SwapOutcome::Applied { .. }), "{i}: {done:?}");
        }
        let expected =
            ["a.md", "b.md", "first.md", "x.md"].map(|name| (name.into(), file_kind(b"new")));
        assert_eq!(
            table(&folder).await.unwrap(),
            BTreeMap::from(expected.clone())
        );
        assert_eq!(kinds(&m.tree()), BTreeMap::from(expected));
        folder.close().await.unwrap();
        m.all_tasks_end().await;
    });
}

/// Once the disk holds the peer's change, the table behind it is old, and nobody
/// may read from the status that the two agree.
#[test]
fn a_table_is_not_current_while_an_apply_is_ahead_of_it() {
    block_on(49, async {
        let m = Machine::new(&StorageConfig::default(), 49);
        m.write("a.md", b"old");
        let hold = Arc::new(Hold::default());
        let folder = m.open_with(m.st.disk(), Some(hold.clone())).await.unwrap();
        folder.wait_scan_current().await.unwrap();
        let apply = folder.apply_replace(
            path("a.md"),
            file_kind(b"old"),
            bytes(b"new", &m.clock),
            ApplyMeta::default(),
        );
        let look = async {
            hold.reached.notified().await;
            let (_, _, current) = generation(&folder);
            assert_eq!(kinds(&m.tree())["a.md"], file_kind(b"new"));
            assert!(
                !current,
                "the table is current, and still holds the old file"
            );
            hold.go_on.notify_one();
        };
        let (applied, ()) = tokio::join!(apply, look);
        applied.unwrap();
        folder.wait_scan_current().await.unwrap();
        assert_eq!(table(&folder).await.unwrap(), kinds(&m.tree()));
        folder.close().await.unwrap();
        m.all_tasks_end().await;
    });
}

/// A watcher can miss a change without knowing it. The hourly scan finds it, and says so, also
/// if someone waits for the folder before the audit has ended.
#[test]
fn a_change_the_watcher_never_reports_is_found_within_the_hour() {
    for someone_waits in [false, true] {
        block_on(9, async {
            let cfg = StorageConfig {
                // Its events are years away.
                watch_lag_us: 1 << 50,
                // The time below is the engine's, not the disk's.
                max_latency_us: 0,
                ..StorageConfig::default()
            };
            let m = Machine::new(&cfg, 9);
            let folder = m.open().await;
            let mut status = folder.status();
            status
                .wait_for(|s| matches!(s, FolderStatus::Running { scan_gen: 1, .. }))
                .await
                .unwrap();
            (0..150).for_each(|n| m.write(&format!("{n}.md"), b"missed"));
            // An hour, the time for late reports, and the time that the watcher gets to say
            // something.
            let end = m.clock.instant() + Duration::from_secs(3_616);
            if someone_waits {
                m.sleep(Duration::from_secs(3_602)).await;
                folder.wait_scan_current().await.unwrap();
            }
            m.clock.sleep_until(end).await;
            let found = audit_error(&folder.status().borrow()).expect("an audit error");
            assert_eq!((found.count, found.paths.len()), (150, 100));
            assert_eq!(table(&folder).await.unwrap(), kinds(&m.tree()));
            // The watcher fails, so the next hourly scan is no audit. It ends the error all
            // the same.
            m.st.refuse_watches(Some("no watches left"));
            m.st.degrade_watches("no watches left");
            m.sleep(Duration::from_secs(3_606)).await;
            let status = folder.status().borrow().clone();
            assert!(
                matches!(
                    status,
                    FolderStatus::Running {
                        unnoticed: None,
                        watch_degraded: Some(_),
                        ..
                    }
                ),
                "{status:?}"
            );
            folder.close().await.unwrap();
            m.all_tasks_end().await;
        });
    }
}

/// A test of a program with this engine in it can ask for a scan every few seconds, because
/// macOS can hold back a report for minutes.
#[test]
fn a_change_the_watcher_never_reports_is_found_at_the_interval_that_was_asked_for() {
    block_on(9, async {
        let never_reports = StorageConfig {
            watch_lag_us: 1 << 50,
            ..StorageConfig::default()
        };
        let m = Machine::new(&never_reports, 9);
        let cfg = FolderConfig {
            rescan_every: Duration::from_secs(5),
            ..m.config(FOLDER)
        };
        let (disk, clock, cancel) = (m.st.disk(), m.clock.clone(), m.cancel.clone());
        let folder = LocalFolder::open(disk, clock, cfg, &m.tracker, cancel);
        let folder = folder.await.unwrap();
        folder.wait_scan_current().await.unwrap();
        for name in ["a.md", "b.md", "c.md"] {
            m.write(name, b"nobody hears of it");
            m.sleep(Duration::from_secs(8)).await;
            assert_eq!(table(&folder).await.unwrap(), kinds(&m.tree()));
        }
        folder.close().await.unwrap();
        m.all_tasks_end().await;
    });
}

/// The audit is also what notices that the watcher has gone deaf. Then a new one takes its
/// place, so the next change does not have to wait for another hour.
#[test]
fn a_watcher_that_went_deaf_is_replaced_after_the_audit() {
    block_on(1, async {
        let m = Machine::new(&StorageConfig::default(), 1);
        let folder = m.open().await;
        folder.wait_scan_current().await.unwrap();
        m.st.deafen_watches();
        m.write("a.md", b"nobody hears of it");
        m.sleep(Duration::from_secs(3_620)).await;
        let found = audit_error(&folder.status().borrow()).map(|found| found.paths);
        assert_eq!(found, Some(vec![path("a.md")]));
        m.write("b.md", b"the new watcher hears of it");
        m.sleep(Duration::from_secs(1)).await;
        assert_eq!(table(&folder).await.unwrap(), kinds(&m.tree()));
        folder.close().await.unwrap();
        m.all_tasks_end().await;
    });
}

fn audit_error(status: &FolderStatus) -> Option<Unnoticed> {
    match status {
        FolderStatus::Running { unnoticed, .. } => unnoticed.clone(),
        FolderStatus::Stopped { .. } => panic!("the folder has stopped: {status:?}"),
    }
}

/// Something changed and no watcher reports it, in a folder that people use all the time.
/// Whatever one of them does at whatever moment around the hourly scan, and however late the
/// watcher tells of it, also when a barrier overtakes the report, the audit names that one
/// change and nothing else.
#[test]
fn an_audit_names_what_nobody_reported_whatever_people_do() {
    type Act = fn(&Machine);
    let acts: [(&str, Act); 9] = [
        ("edit", |m| m.write("d/x.md", b"an edit")),
        ("new", |m| m.write("d/new.md", b"a new one")),
        ("save by rename", |m| {
            let to = Path::new("/folder/a.md");
            m.st.user_write(to, b"another", true).unwrap();
        }),
        ("delete", |m| m.remove("a.md")),
        ("move", |m| m.rename("a.md", "d/a.md")),
        ("move a folder", |m| m.rename("d", "e")),
        ("another spelling", |m| m.rename("a.md", "A.md")),
        ("a script", |m| {
            let file = Path::new("/folder/a.md");
            m.st.user_set_mode(file, 0o755).unwrap();
        }),
        ("soon gone", |m| {
            m.write("new", b"for a moment");
            m.remove("new");
        }),
    ];
    let late = Duration::from_secs(5);
    for (watch_lag_us, overtaken) in [(2_000, false), (500_000, false), (2_000, true)] {
        for (what, act) in acts {
            for ms in (0..=300).step_by(10) {
                block_on(ms, async {
                    let cfg = StorageConfig {
                        watch_lag_us,
                        ..StorageConfig::default()
                    };
                    let m = Machine::new(&cfg, ms);
                    for path in ["a.md", "d/x.md", "quiet/plan.md"] {
                        m.write(path, b"old");
                    }
                    let hour = m.clock.instant() + Duration::from_secs(3_600);
                    let folder = m.open().await;
                    folder.wait_scan_current().await.unwrap();
                    let plan = Path::new("/folder/quiet/plan.md");
                    let unheard = |st: &Storage| st.user_write(plan, b"nobody hears", false);
                    m.st.without_a_report(unheard).unwrap();
                    m.clock.sleep_until(hour - Duration::from_secs(1_800)).await;
                    m.write("d/x.md", b"at half past");
                    let before = Duration::from_millis(200);
                    m.clock
                        .sleep_until(hour + Duration::from_millis(ms) - before)
                        .await;
                    if overtaken {
                        m.st.with_a_late_report(late, |_| act(&m));
                    } else {
                        act(&m);
                    }
                    m.sleep(Duration::from_secs(20)).await;
                    let found = audit_error(&folder.status().borrow()).map(|found| found.paths);
                    assert_eq!(
                        found.as_deref(),
                        Some(&[path("quiet/plan.md")][..]),
                        "{what}, {ms} ms after 200 ms before, late by {watch_lag_us} µs, \
                         overtaken: {overtaken}"
                    );
                    folder.close().await.unwrap();
                    m.all_tasks_end().await;
                });
            }
        }
    }
}

/// An audit gives reports time to come in. Meanwhile it holds nobody up, and the error of
/// the audit before stays. A folder can close at any time.
#[test]
fn an_audit_that_waits_for_reports_holds_nobody_up() {
    block_on(1, async {
        let m = Machine::new(&StorageConfig::default(), 1);
        for name in ["a.md", "b.md", "c.md"] {
            m.write(name, b"old");
        }
        let start = m.clock.instant();
        let folder = m.open().await;
        folder.wait_scan_current().await.unwrap();
        let unheard = |name: &str| {
            let file = Path::new("/folder").join(name);
            let save = |st: &Storage| st.user_write(&file, b"nobody hears", false);
            m.st.without_a_report(save).unwrap();
        };
        let named = || audit_error(&folder.status().borrow()).map(|found| found.paths);
        let mut before = None;
        for (hour, name) in [(1, "a.md"), (2, "b.md")] {
            unheard(name);
            let hour = start + Duration::from_secs(hour * 3_600);
            m.clock.sleep_until(hour + Duration::from_secs(5)).await;
            assert_eq!(table(&folder).await.unwrap(), kinds(&m.tree()));
            assert_eq!(named(), before, "the audit has not ended");
            let asked = m.clock.instant();
            folder.wait_scan_current().await.unwrap();
            assert!(m.clock.instant() - asked < Duration::from_secs(1));
            m.clock.sleep_until(hour + Duration::from_secs(15)).await;
            before = Some(vec![path(name)]);
            assert_eq!(named(), before);
        }
        unheard("c.md");
        let hour = start + Duration::from_secs(3 * 3_600);
        m.clock.sleep_until(hour + Duration::from_secs(5)).await;
        let asked = m.clock.instant();
        folder.close().await.unwrap();
        assert!(m.clock.instant() - asked < Duration::from_secs(1));
        m.all_tasks_end().await;
    });
}

/// The watcher loses news while an audit waits for reports, and with them the report of a
/// change that the audit has seen. Nobody can say any more what was reported, so the audit
/// names nothing, and the error of the one before ends.
#[test]
fn an_audit_ends_without_an_error_if_the_watcher_loses_news() {
    block_on(1, async {
        let cfg = StorageConfig {
            watch_capacity: 4,
            watch_lag_us: 0,
            ..StorageConfig::default()
        };
        let m = Machine::new(&cfg, 1);
        for name in ["a.md", "b.md"] {
            m.write(name, b"old");
        }
        let start = m.clock.instant();
        let folder = m.open().await;
        folder.wait_scan_current().await.unwrap();
        let save = |name: &str| {
            let file = Path::new("/folder").join(name);
            m.st.user_write(&file, b"new", false).unwrap();
        };
        m.st.without_a_report(|_| save("a.md"));
        let hour = |n: u64| start + Duration::from_secs(n * 3_600);
        m.clock.sleep_until(hour(1) + Duration::from_secs(20)).await;
        let named = || audit_error(&folder.status().borrow()).map(|found| found.paths);
        assert_eq!(named(), Some(vec![path("a.md")]));

        // The second scan sees this change, and its report is on its way.
        m.clock
            .sleep_until(hour(2) - Duration::from_millis(50))
            .await;
        m.st.with_a_late_report(Duration::from_secs(3_600), |_| save("b.md"));
        m.clock.sleep_until(hour(2) + Duration::from_secs(5)).await;
        assert_eq!(named(), Some(vec![path("a.md")]));
        (0..10).for_each(|n| save(&format!("{n}.md")));
        m.sleep(Duration::from_secs(1)).await;
        assert_eq!(named(), None);
        m.sleep(Duration::from_secs(20)).await;
        assert_eq!(named(), None);
        assert_eq!(table(&folder).await.unwrap(), kinds(&m.tree()));
        folder.close().await.unwrap();
        m.all_tasks_end().await;
    });
}

/// People write so much around the hourly scan that the watcher says it lost some of it. So
/// the engine knew that it did not know all, and that is no audit error. The last loss comes
/// before the scan, or after it.
#[test]
fn what_a_watcher_says_it_lost_is_no_audit_error() {
    for losses in [1, 100] {
        block_on(1, async {
            let cfg = StorageConfig {
                watch_capacity: 4,
                // So the scan begins when the hour is up, to the millisecond.
                max_latency_us: 0,
                ..StorageConfig::default()
            };
            let m = Machine::new(&cfg, 1);
            let hour = m.clock.instant() + Duration::from_secs(3_600);
            let folder = m.open().await;
            folder.wait_scan_current().await.unwrap();
            for ms in 0..losses {
                let at = hour + Duration::from_millis(ms) - Duration::from_millis(50);
                m.clock.sleep_until(at).await;
                (0..10).for_each(|n| m.write(&format!("{ms}-{n}"), b"new"));
            }
            // The verdict of an audit would be here by then.
            m.sleep(Duration::from_secs(20)).await;
            assert_eq!(table(&folder).await.unwrap(), kinds(&m.tree()));
            let status = folder.status().borrow().clone();
            assert!(
                matches!(
                    status,
                    FolderStatus::Running {
                        unnoticed: None,
                        ..
                    }
                ),
                "{status:?}"
            );
            folder.close().await.unwrap();
            m.all_tasks_end().await;
        });
    }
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
/// edited while the engine was not running. The edit keeps its name: the peer
/// hears that its change came too late.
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
                file_kind(b"old"),
                bytes(b"new", &m.clock),
                ApplyMeta::default(),
            )
            .await
            .unwrap();
        assert!(
            matches!(replaced, SwapOutcome::TargetChanged { .. }),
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
        let edits = [("a.md", b"edit of a"), ("b.md", b"edit of b")];
        let edits = edits.map(|(name, edit)| (name.to_owned(), file_kind(edit)));
        assert_eq!(on_disk, BTreeMap::from(edits));
        folder.wait_scan_current().await.unwrap();
        assert_eq!(table(&folder).await.unwrap(), on_disk);
        folder.close().await.unwrap();
        m.all_tasks_end().await;
    });
}

/// Does something at one point of a change.
struct At<F>(CrashPoint, F);

impl<F: Fn() + Send + Sync + 'static> SwapHook for At<F> {
    fn on_point(&self, point: CrashPoint) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        if point == self.0 {
            (self.1)();
        }
        Box::pin(async {})
    }
}

/// The table has not seen the edit, and still says what the peer expects.
#[test]
fn an_edit_that_no_scan_has_seen_keeps_its_name() {
    block_on(57, async {
        let m = Machine::new(&StorageConfig::default(), 57);
        m.write("a.md", b"old");
        m.write("b.md", b"old");
        // Long enough that the table can tell an edit by its time.
        m.sleep(Duration::from_secs(5)).await;
        let folder = m.open().await;
        folder.wait_scan_current().await.unwrap();
        m.write("a.md", b"wed");
        m.write("b.md", b"wed");
        let edited = m.tree();
        let old = || file_kind(b"old");
        let new = bytes(b"new", &m.clock);
        let meta = ApplyMeta::default;
        let refused = [
            folder.apply_replace(path("a.md"), old(), new, meta()).await,
            folder
                .apply_conflict_copy(path("b.md"), copy_name("b.md"), old(), None, meta())
                .await,
        ];
        for refused in refused {
            let refused = refused.unwrap();
            assert!(
                matches!(refused, SwapOutcome::TargetChanged { .. }),
                "{refused:?}"
            );
        }
        assert_eq!(m.tree(), edited);
        folder.close().await.unwrap();
        m.all_tasks_end().await;
    });
}

/// A person puts a file where a link has just landed, at each moment of the apply. The
/// link landed or it did not, and nothing failed.
#[test]
fn a_link_that_a_person_replaces_at_once_is_no_error() {
    for (seed, ms) in (0..4).flat_map(|seed| (0..40).map(move |ms| (seed, ms))) {
        block_on(seed, async {
            let m = Machine::new(&StorageConfig::default(), seed);
            let folder = m.open().await;
            folder.wait_scan_current().await.unwrap();
            let link = StagedContent::Symlink { target: "a".into() };
            let meta = ApplyMeta::default();
            let apply = folder.apply_create(path("link"), link, meta);
            let person = async {
                m.sleep(Duration::from_millis(ms)).await;
                if m.tree().contains_key("link") {
                    m.remove("link");
                }
                m.write("link", b"a file");
            };
            let (applied, ()) = tokio::join!(apply, person);
            assert!(applied.is_ok(), "seed {seed}, after {ms} ms: {applied:?}");
            folder.wait_scan_current().await.unwrap();
            assert_eq!(table(&folder).await.unwrap()["link"], file_kind(b"a file"));
            folder.close().await.unwrap();
            m.all_tasks_end().await;
        });
    }
}

/// A person moves the folder of an applied entry away at each moment of the apply. What the engine
/// did until then stays agreed, or a file that was deleted here would come back from the
/// peer. Nothing behind a link in the folder's place is read or changed.
#[test]
fn an_apply_is_known_even_if_its_folder_goes_at_that_moment() {
    #[derive(Clone, Copy, Debug, PartialEq)]
    enum Apply {
        Create,
        Replace,
        Delete,
        CreateDir,
    }
    #[derive(Clone, Copy, Debug)]
    enum Then {
        Nothing,
        AFile,
        ALink,
    }
    let applies = [
        Apply::Create,
        Apply::Replace,
        Apply::Delete,
        Apply::CreateDir,
    ];
    let mut landed = BTreeMap::new();
    for (apply, then) in applies
        .into_iter()
        .flat_map(|a| [Then::Nothing, Then::AFile, Then::ALink].map(|t| (a, t)))
    {
        for (seed, ms) in (0..2).flat_map(|seed| (0..60).map(move |ms| (seed, ms))) {
            let what = format!("{apply:?} then {then:?}, seed {seed}, after {ms} ms");
            let has_landed = block_on(seed, async {
                let m = Machine::new(&StorageConfig::default(), seed);
                m.first_sync().await;
                for dir in ["/elsewhere/sub", "/folder/d"] {
                    m.st.user_mkdir(Path::new(dir)).unwrap();
                }
                for file in ["/elsewhere/a.md", "/elsewhere/sub/b.md"] {
                    m.st.user_write(Path::new(file), b"private", false).unwrap();
                }
                if matches!(apply, Apply::Replace | Apply::Delete) {
                    m.write("d/a.md", b"old");
                }
                let folder = m.open().await;
                folder.wait_scan_current().await.unwrap();
                let rows = kinds(&m.tree()).into_iter().map(|(p, kind)| AgreedRow {
                    path: path(&p),
                    kind,
                });
                let batch = AgreedBatch {
                    stamp: agreed(1).agreed.unwrap(),
                    upserts: rows.collect(),
                    deletes: vec![],
                };
                folder.record_agreed_batch(batch).await.unwrap();
                let behind = m.st.tree(Path::new("/elsewhere"), &[]);

                let (a, old) = (path("d/a.md"), file_kind(b"old"));
                let new = bytes(b"new", &m.clock);
                let engine = async {
                    match apply {
                        Apply::Create => folder.apply_create(a, new, agreed(2)).await,
                        Apply::Replace => folder.apply_replace(a, old, new, agreed(2)).await,
                        Apply::Delete => folder.apply_delete(a, old, agreed(2)).await,
                        Apply::CreateDir => folder.apply_create_dir(a, agreed(2)).await,
                    }
                };
                let person = async {
                    m.sleep(Duration::from_millis(ms)).await;
                    let before = kinds(&m.tree());
                    m.rename("d", "/gone");
                    match then {
                        Then::Nothing => {}
                        Then::AFile => m.write("d", b"a file"),
                        Then::ALink => {
                            let link = Path::new("/folder/d");
                            m.st.user_symlink(Path::new("/elsewhere"), link).unwrap();
                        }
                    }
                    before.get("d/a.md").cloned()
                };
                let (applied, before) = tokio::join!(engine, person);
                folder.wait_scan_current().await.unwrap();
                assert_eq!(table(&folder).await.unwrap(), kinds(&m.tree()), "{what}");
                let (_, _, rows) = folder.snapshot().await.unwrap();
                let is_agreed = rows.into_iter().find(|r| r.path.as_str() == "d/a.md");
                assert_eq!(is_agreed.map(|r| r.kind), before, "{what}: {applied:?}");
                assert_eq!(m.st.tree(Path::new("/elsewhere"), &[]), behind, "{what}");
                for trash in [TRASH, "/folder/.attn"] {
                    let is_private = |content: &Vec<u8>| content == b"private";
                    assert!(!m.under(trash).values().any(is_private), "{what}");
                }
                folder.close().await.unwrap();
                m.all_tasks_end().await;
                before
                    != match apply {
                        Apply::Replace | Apply::Delete => Some(file_kind(b"old")),
                        Apply::Create | Apply::CreateDir => None,
                    }
            });
            landed
                .entry(format!("{apply:?} {then:?}"))
                .or_insert_with(BTreeSet::new)
                .insert(has_landed);
        }
    }
    let both = BTreeSet::from([false, true]);
    assert!(landed.values().all(|seen| *seen == both), "{landed:?}");
}

/// Whether `a.md` held the edit at every point of a change.
struct KeepsTheEdit(Storage, AtomicBool);

impl SwapHook for KeepsTheEdit {
    fn on_point(&self, _: CrashPoint) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        let tree = self.0.tree(Path::new(FOLDER), &[".attn"]);
        if kinds(&tree).get("a.md") != Some(&file_kind(b"edit")) {
            self.1.store(false, Ordering::SeqCst);
        }
        Box::pin(async {})
    }
}

/// An editor that looks for its file while a delete of an older content is refused
/// has to find it.
#[test]
fn a_refused_delete_never_takes_the_edit_away() {
    block_on(53, async {
        let m = Machine::new(&StorageConfig::default(), 53);
        m.write("a.md", b"old");
        let hook = Arc::new(KeepsTheEdit(m.st.clone(), AtomicBool::new(true)));
        let folder = m.open_with(m.st.disk(), Some(hook.clone())).await.unwrap();
        folder.wait_scan_current().await.unwrap();
        m.write("a.md", b"edit");
        let refused = folder
            .apply_delete(path("a.md"), file_kind(b"old"), ApplyMeta::default())
            .await
            .unwrap();
        assert!(
            matches!(refused, SwapOutcome::TargetChanged { .. }),
            "{refused:?}"
        );
        assert!(hook.1.load(Ordering::SeqCst), "the edit was taken away");
        assert_eq!(kinds(&m.tree())["a.md"], file_kind(b"edit"));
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
            .apply_replace(path("a.md"), old(), new(), meta())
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

/// Passes the table to `check` after every scan. Ends when the folder stops.
async fn after_every_scan(folder: &Folder, mut check: impl FnMut(&BTreeMap<String, EntryKind>)) {
    let mut status = folder.status();
    loop {
        if matches!(&*status.borrow_and_update(), FolderStatus::Stopped { .. }) {
            return;
        }
        if let Ok(rows) = table(folder).await {
            check(&rows);
        }
        if status.changed().await.is_err() {
            return;
        }
    }
}

/// The table at any moment, also between a change and the scan after it.
async fn sound_table(folder: &Folder) -> Result<BTreeMap<String, EntryKind>, FolderError> {
    let rows = table(folder).await?;
    assert_makes_sense(&rows);
    Ok(rows)
}

/// Every folder above a row is a row, and no two names differ only by case.
fn assert_makes_sense(rows: &BTreeMap<String, EntryKind>) {
    let mut folded = BTreeSet::new();
    for name in rows.keys() {
        assert!(folded.insert(name.to_lowercase()), "{name} twice: {rows:?}");
        if let Some(dir) = path(name).parent() {
            let above = rows.get(dir.as_str());
            assert_eq!(above, Some(&EntryKind::Folder), "above {name}: {rows:?}");
        }
    }
}

/// An editor takes the old file away and writes the new one a moment later, at
/// any time after an edit elsewhere has started the clock for a scan. A delete in
/// the table would reach the other machines.
#[test]
fn a_save_with_a_gap_is_never_a_delete() {
    for gap_ms in [25, 60] {
        for offset_ms in (40..=100).step_by(3) {
            block_on(16, async {
                let m = Machine::new(&StorageConfig::default(), 16);
                m.write("b.md", b"one");
                let folder = m.open().await;
                folder.wait_scan_current().await.unwrap();
                let save = async {
                    m.write("a.md", b"elsewhere");
                    m.sleep(Duration::from_millis(offset_ms)).await;
                    m.remove("b.md");
                    m.sleep(Duration::from_millis(gap_ms)).await;
                    m.write("b.md", b"two");
                    m.sleep(Duration::from_secs(1)).await;
                };
                let watched = after_every_scan(&folder, |rows| {
                    let there = rows.contains_key("b.md");
                    assert!(there, "gap {gap_ms} ms, {offset_ms} ms after the edit");
                });
                tokio::select! {
                    () = save => {}
                    () = watched => panic!("the folder stopped"),
                }
                assert_eq!(table(&folder).await.unwrap(), kinds(&m.tree()));
                folder.close().await.unwrap();
                m.all_tasks_end().await;
            });
        }
    }
}

/// A program that keeps a few files, and always replaces the oldest by a new one.
/// So every scan finds some that are new and some that are gone.
async fn keep_making_new_files(m: &Machine) {
    let mut made = 0_u64;
    loop {
        m.write(&format!("save-{made}.tmp"), b"new state");
        m.sleep(Duration::from_millis(30)).await;
        if made >= 5 {
            m.remove(&format!("save-{}.tmp", made - 5));
        }
        made += 1;
    }
}

/// `rm -rf` of the whole folder takes a while and may reach the marker last.
/// What it deletes until then must not reach the other machines, also when another
/// program made and removed files all along.
#[test]
fn deleting_the_whole_folder_deletes_no_rows() {
    for (every_us, busy) in [(200, false), (3_000, false), (20_000, false), (3_000, true)] {
        block_on(17, async {
            let m = Machine::new(&StorageConfig::default(), 17);
            let folder = m.open().await;
            let saves = async {
                if busy {
                    keep_making_new_files(&m).await;
                }
                std::future::pending::<()>().await;
            };
            let names: Vec<String> = (0..300).map(|i| format!("d{}/{i}.md", i % 7)).collect();
            let delete = async {
                m.sleep(Duration::from_secs(1)).await;
                for name in &names {
                    m.write(name, b"one");
                }
                m.sleep(Duration::from_secs(1)).await;
                folder.wait_scan_current().await.unwrap();
                let watched = after_every_scan(&folder, |now| {
                    let kept = names.iter().filter(|n| now.contains_key(*n)).count();
                    assert_eq!(kept, names.len(), "one every {every_us} us, busy: {busy}");
                });
                let delete = async {
                    for name in &names {
                        m.remove(name);
                        m.sleep(Duration::from_micros(every_us)).await;
                    }
                    m.remove(".attn/marker");
                };
                tokio::join!(delete, watched);
            };
            tokio::select! {
                () = saves => unreachable!(),
                () = delete => {}
            }
            m.all_tasks_end().await;
        });
    }
}

/// The same when the folder opens while `rm -rf` is under way, or when the hourly
/// scan of everything comes in the middle of it.
#[test]
fn a_full_scan_during_the_delete_of_the_whole_folder_deletes_no_rows() {
    for every_us in [300, 3_000] {
        for hourly in [false, true] {
            block_on(31, async {
                let m = Machine::new(&StorageConfig::default(), 31);
                let names: Vec<String> = (0..300).map(|i| format!("d{}/{i}.md", i % 7)).collect();
                for name in &names {
                    m.write(name, b"one");
                }
                // A scan reads a file again that changed just before the last one.
                m.sleep(Duration::from_secs(2)).await;
                let mut folder = m.open().await;
                let rescan_at = m.clock.instant() + Duration::from_secs(3_600);
                folder.wait_scan_current().await.unwrap();
                let delete = async |names: &[String]| {
                    for name in names {
                        m.remove(name);
                        m.sleep(Duration::from_micros(every_us)).await;
                    }
                };
                let mut rest = names.as_slice();
                if hourly {
                    let begins = rescan_at - Duration::from_millis(50);
                    m.clock.sleep_until(begins).await;
                } else {
                    folder.close().await.unwrap();
                    delete(rest.split_off(..100).unwrap()).await;
                    folder = m.open().await;
                }
                let delete = async {
                    delete(rest).await;
                    m.remove(".attn/marker");
                };
                let mut scans = 0;
                let watched = after_every_scan(&folder, |now| {
                    scans += 1;
                    let kept = names.iter().filter(|n| now.contains_key(*n)).count();
                    assert_eq!(
                        kept,
                        names.len(),
                        "one every {every_us} us, hourly: {hourly}"
                    );
                });
                tokio::join!(delete, watched);
                assert!(scans > 1, "one every {every_us} us, hourly: {hourly}");
                m.all_tasks_end().await;
            });
        }
    }
}

/// The scan at the start finds what was deleted while the engine was not running.
/// Such a delete waits like any other, and so does whoever asks for the table.
#[test]
fn a_file_deleted_while_the_engine_was_down_is_recorded() {
    for asks in [false, true] {
        block_on(32, async {
            let m = Machine::new(&StorageConfig::default(), 32);
            m.write("a.md", b"one");
            m.write("d/b.md", b"one");
            let folder = m.open().await;
            folder.wait_scan_current().await.unwrap();
            folder.close().await.unwrap();

            m.remove("a.md");
            m.remove("d/b.md");
            let folder = m.open().await;
            if asks {
                folder.wait_scan_current().await.unwrap();
            } else {
                m.sleep(Duration::from_millis(200)).await;
            }
            assert_eq!(table(&folder).await.unwrap(), kinds(&m.tree()));
            assert!(generation(&folder).2);
            folder.close().await.unwrap();
            m.all_tasks_end().await;
        });
    }
}

/// A delete is due while a new file is being saved with a gap. The new file cannot
/// put the delete off, and does not go with it.
#[test]
fn a_delete_that_is_due_takes_no_other_with_it() {
    block_on(33, async {
        let m = Machine::new(&StorageConfig::default(), 33);
        m.write("a.md", b"one");
        let folder = m.open().await;
        folder.wait_scan_current().await.unwrap();
        // Asks for a scan now, and does not wait for the deletes.
        let scan_now = async || {
            let mut status = folder.status();
            status.mark_unchanged();
            tokio::select! {
                biased;
                _ = folder.wait_scan_current() => {}
                scanned = status.wait_for(|s| {
                    matches!(s, FolderStatus::Running { current: false, .. })
                }) => drop(scanned.unwrap()),
            }
            m.sleep(Duration::from_millis(5)).await;
        };
        let person = async {
            m.remove("a.md");
            scan_now().await;
            m.sleep(Duration::from_millis(20)).await;
            m.write("new.md", b"one");
            scan_now().await;
            m.sleep(Duration::from_millis(20)).await;
            m.remove("new.md");
            scan_now().await;
            // The delete of a.md is due in the meantime.
            m.sleep(Duration::from_millis(70)).await;
            assert!(!table(&folder).await.unwrap().contains_key("a.md"));
            m.write("new.md", b"two");
            m.sleep(Duration::from_secs(1)).await;
        };
        let mut seen = false;
        let watched = after_every_scan(&folder, |rows| {
            seen |= rows.contains_key("new.md");
            assert_eq!(seen, rows.contains_key("new.md"));
        });
        tokio::select! {
            () = person => {}
            () = watched => panic!("the folder stopped"),
        }
        assert!(seen);
        assert_eq!(table(&folder).await.unwrap(), kinds(&m.tree()));
        folder.close().await.unwrap();
        m.all_tasks_end().await;
    });
}

/// `rm -rf` of the whole folder falls silent for a moment, or for as long as it
/// takes to delete a large ignored folder, and then goes on to the marker. More
/// than a few rows are gone by then, so none is deleted.
#[test]
fn a_silence_in_the_delete_of_the_whole_folder_deletes_no_rows() {
    for (before, silent_ms, after) in [
        (50, 300, 50),
        (50, 300, 5),
        (100, 15_000, 0),
        (11, 15_000, 89),
    ] {
        block_on(35, async {
            let m = Machine::new(&StorageConfig::default(), 35);
            let names: Vec<String> = (0..before + after).map(|i| format!("{i}.md")).collect();
            for name in &names {
                m.write(name, b"one");
            }
            let folder = m.open().await;
            folder.wait_scan_current().await.unwrap();
            let delete = async {
                for name in &names[..before] {
                    m.remove(name);
                }
                m.sleep(Duration::from_millis(silent_ms)).await;
                for name in &names[before..] {
                    m.remove(name);
                }
                m.sleep(Duration::from_secs(1)).await;
                m.remove(".attn/marker");
            };
            let watched = after_every_scan(&folder, |now| {
                assert_eq!(now.len(), names.len(), "{before}, {silent_ms} ms, {after}");
            });
            tokio::join!(delete, watched);
            m.all_tasks_end().await;
        });
    }
}

/// A person deletes many files and means it. That is recorded too, later than a
/// single delete, and whoever asks for the table waits for it.
#[test]
fn a_mass_delete_is_recorded_after_a_while() {
    for asks in [false, true] {
        block_on(36, async {
            let m = Machine::new(&StorageConfig::default(), 36);
            for i in 0..100 {
                m.write(&format!("d/{i}.md"), b"one");
            }
            m.write("a.md", b"one");
            let folder = m.open().await;
            folder.wait_scan_current().await.unwrap();
            for i in 0..100 {
                m.remove(&format!("d/{i}.md"));
            }
            m.sleep(Duration::from_secs(1)).await;
            assert!(!generation(&folder).2);
            if asks {
                folder.wait_scan_current().await.unwrap();
            } else {
                m.sleep(Duration::from_secs(30)).await;
            }
            assert_eq!(table(&folder).await.unwrap(), kinds(&m.tree()));
            assert!(generation(&folder).2);

            // The next one is a single delete again.
            m.remove("a.md");
            m.sleep(Duration::from_millis(300)).await;
            assert_eq!(table(&folder).await.unwrap(), kinds(&m.tree()));
            folder.close().await.unwrap();
            m.all_tasks_end().await;
        });
    }
}

/// Someone deletes what is in a folder, and before that is recorded the peer's
/// change takes the folder away or puts a file in its place. No row is ever left
/// without the folder it was in, and the others hear that it is gone.
#[test]
fn a_change_that_ends_a_folder_leaves_no_rows_below_it() {
    for replaced in [false, true] {
        block_on(37, async {
            let m = Machine::new(&StorageConfig::default(), 37);
            m.write("d/a.md", b"one");
            m.write("d/e/b.md", b"one");
            m.write("d.md", b"one");
            let folder = m.open().await;
            let before = folder.wait_scan_current().await.unwrap().counter;
            m.remove("d/a.md");
            m.remove("d/e/b.md");
            m.st.user_remove_dir(Path::new("/folder/d/e")).unwrap();
            let done = if replaced {
                m.st.user_remove_dir(Path::new("/folder/d")).unwrap();
                let new = bytes(b"a file now", &m.clock);
                folder
                    .apply_create(path("d"), new, ApplyMeta::default())
                    .await
            } else {
                folder
                    .apply_delete_dir(path("d"), ApplyMeta::default())
                    .await
            };
            let Ok(SwapOutcome::Applied { counter, .. }) = done else {
                panic!("{done:?}");
            };
            assert!(counter > before);
            assert_eq!(table(&folder).await.unwrap(), kinds(&m.tree()));
            folder.close().await.unwrap();
            m.all_tasks_end().await;
        });
    }
}

/// Someone makes a folder, and the peer's file arrives in it before a scan has
/// seen it. The file's row comes with one for each folder above it, and the others
/// hear of those.
#[test]
fn a_change_in_a_folder_no_scan_has_seen_records_the_folder_too() {
    block_on(38, async {
        let m = Machine::new(&StorageConfig::default(), 38);
        m.write("d", b"a file for now");
        let folder = m.open().await;
        let before = folder.wait_scan_current().await.unwrap().counter;
        m.remove("d");
        m.st.user_mkdir(Path::new("/folder/d/e")).unwrap();
        let done = folder
            .apply_create(
                path("d/e/a.md"),
                bytes(b"one", &m.clock),
                ApplyMeta::default(),
            )
            .await;
        let Ok(SwapOutcome::Applied { counter, .. }) = done else {
            panic!("{done:?}");
        };
        assert!(counter > before);
        assert_eq!(table(&folder).await.unwrap(), kinds(&m.tree()));
        folder.wait_scan_current().await.unwrap();
        assert_eq!(table(&folder).await.unwrap(), kinds(&m.tree()));
        folder.close().await.unwrap();
        m.all_tasks_end().await;
    });
}

/// A change that the peer and this machine agree on from then on.
fn agreed(counter: u64) -> ApplyMeta {
    ApplyMeta {
        agreed: Some(AgreedStamp {
            term: "t".into(),
            counter,
        }),
        ..ApplyMeta::default()
    }
}

/// An agreed file in a folder that is not agreed would make every later rename of
/// that folder fail. The change is refused while the disk is as it was, and the
/// folder goes on.
#[test]
fn nothing_is_agreed_in_a_folder_that_is_not() {
    block_on(50, async {
        let m = Machine::new(&StorageConfig::default(), 50);
        m.first_sync().await;
        m.write("d/old.md", b"old");
        let folder = m.open().await;
        folder.wait_scan_current().await.unwrap();
        let before = m.tree();
        let new = || bytes(b"new", &m.clock);
        let done = folder.apply_create(path("d/a.md"), new(), agreed(1)).await;
        assert!(done.is_err(), "{done:?}");
        assert_eq!(m.tree(), before);

        let batch = |paths: &[&str], deletes: &[&str]| AgreedBatch {
            stamp: agreed(2).agreed.unwrap(),
            upserts: paths
                .iter()
                .map(|p| AgreedRow {
                    path: path(p),
                    kind: kinds(&before)[*p].clone(),
                })
                .collect(),
            deletes: deletes.iter().map(|p| path(p)).collect(),
        };
        let orphan = folder.record_agreed_batch(batch(&["d/old.md"], &[])).await;
        assert!(orphan.is_err());
        let both = batch(&["d/old.md", "d"], &[]);
        folder.record_agreed_batch(both).await.unwrap();
        folder
            .apply_create(path("d/a.md"), new(), agreed(3))
            .await
            .unwrap();
        let agreed_paths = async || -> Vec<String> {
            let (_, _, agreed) = folder.snapshot().await.unwrap();
            agreed.iter().map(|r| r.path.as_str().to_owned()).collect()
        };
        assert_eq!(agreed_paths().await, ["d", "d/a.md", "d/old.md"]);

        folder
            .record_agreed_batch(batch(&[], &["d"]))
            .await
            .unwrap();
        assert!(agreed_paths().await.is_empty());

        // The folder is agreed under another spelling only.
        let row = |p: &str, kind| AgreedRow {
            path: path(p),
            kind,
        };
        let rows = |upserts| AgreedBatch {
            upserts,
            ..batch(&[], &[])
        };
        let file = || file_kind(b"old");
        let spelled = vec![row("D", EntryKind::Folder), row("D/old.md", file())];
        folder.record_agreed_batch(rows(spelled)).await.unwrap();
        let before = m.tree();
        let from = Some(path("D/old.md"));
        let renamed = folder.apply_rename_case(path("d/old.md"), path("d/Old.md"), from, agreed(4));
        assert!(renamed.await.is_err());
        assert_eq!(m.tree(), before);

        // Once the peer has a file there, nothing below it is agreed, or can be.
        let now_a_file = rows(vec![row("D", file())]);
        folder.record_agreed_batch(now_a_file).await.unwrap();
        assert_eq!(agreed_paths().await, ["D"]);
        let below = rows(vec![row("D/old.md", file())]);
        assert!(folder.record_agreed_batch(below).await.is_err());
        folder.close().await.unwrap();
        m.all_tasks_end().await;
    });
}

fn copy_name(of: &str) -> NfcPath {
    copy_name_with(of, [1, 2, 3, 4])
}

fn copy_name_with(of: &str, hash: [u8; 4]) -> NfcPath {
    let of = RelPath::parse(of).unwrap();
    let machine = MachineTag::parse("mac").unwrap();
    let name = conflict_copy_path(&of, &machine, hash, |_| false);
    path(name.as_str())
}

/// The conflict copies in the table, each with what it is a copy of.
async fn copies(folder: &Folder) -> BTreeMap<NfcPath, NfcPath> {
    let rows = folder.snapshot().await.unwrap().1;
    let copies = rows.into_iter().filter(|row| row.is_conflict);
    copies.map(|r| (r.path, r.original.unwrap())).collect()
}

/// The local version steps aside for the home's. The name is then free, nothing at
/// or below it is agreed any more, and every copy still says what it is a copy of.
#[test]
fn a_file_or_a_folder_steps_aside_as_a_conflict_copy() {
    block_on(51, async {
        let m = Machine::new(&StorageConfig::default(), 51);
        m.first_sync().await;
        let long = format!("{}.md", "n".repeat(252));
        let copy = copy_name("a.md");
        let older = copy_name_with("a.md", [7; 4]);
        let inside = copy_name("d/sub/b.md");
        m.write("a.md", b"mine");
        m.write(older.as_str(), b"older");
        m.write(&long, b"long");
        m.write("d/sub/b.md", b"below");
        m.write(inside.as_str(), b"inside");
        m.write(copy.as_str(), b"deleted just before");
        let folder = m.open().await;
        folder.wait_scan_current().await.unwrap();
        m.remove(copy.as_str());
        let rows = ["a.md", "d", "d/sub", "d/sub/b.md"].map(|p| AgreedRow {
            path: path(p),
            kind: kinds(&m.tree())[p].clone(),
        });
        let batch = AgreedBatch {
            stamp: agreed(1).agreed.unwrap(),
            upserts: rows.into(),
            deletes: vec![],
        };
        folder.record_agreed_batch(batch).await.unwrap();

        let aside = async |from: &str, to: &NfcPath, expected: EntryKind| {
            let meta = agreed(2);
            let done = folder.apply_conflict_copy(path(from), to.clone(), expected, None, meta);
            done.await.unwrap()
        };
        let moved = |done| matches!(done, SwapOutcome::Applied { .. });
        assert!(moved(aside("a.md", &copy, file_kind(b"mine")).await));
        assert!(moved(aside("d", &copy_name("d"), EntryKind::Folder).await));
        assert!(moved(
            aside(&long, &copy_name(&long), file_kind(b"long")).await
        ));
        // A copy that steps aside itself names the first file.
        let second = copy_name_with(copy.as_str(), [5; 4]);
        assert!(moved(
            aside(copy.as_str(), &second, file_kind(b"mine")).await
        ));

        let now_in = |rel: &str| rel.replacen('d', copy_name("d").as_str(), 1);
        let (below, inside) = (now_in("d/sub/b.md"), now_in(inside.as_str()));
        let expected = BTreeMap::from([
            (older.to_string(), b"older".to_vec()),
            (inside.clone(), b"inside".to_vec()),
            (second.to_string(), b"mine".to_vec()),
            (copy_name(&long).to_string(), b"long".to_vec()),
            (below.clone(), b"below".to_vec()),
        ]);
        let mut on_disk = m.under(FOLDER);
        on_disk.retain(|path, _| !path.starts_with(".attn"));
        assert_eq!(on_disk, expected);
        assert!(folder.snapshot().await.unwrap().2.is_empty());

        let originals = BTreeMap::from([
            (older, path("a.md")),
            (path(&inside), path(&below)),
            (second, path("a.md")),
            (copy_name(&long), path(&long)),
            (copy_name("d"), path("d")),
        ]);
        assert_eq!(copies(&folder).await, originals);
        // The name of a long file is cut, so only the table knows the whole of it. It
        // still does after the next scans, and after an edit of the copy.
        m.write(copy_name(&long).as_str(), b"long, edited");
        for _ in 0..2 {
            folder.wait_scan_current().await.unwrap();
            assert_eq!(table(&folder).await.unwrap(), kinds(&m.tree()));
            assert_eq!(copies(&folder).await, originals);
            m.sleep(Duration::from_secs(5)).await;
        }
        folder.close().await.unwrap();
        m.all_tasks_end().await;
    });
}

/// A crash or a power loss at any write of the move leaves all of it or none, also in
/// what is agreed. Once it is recorded, a power loss does not undo it.
#[test]
fn a_folder_steps_aside_whole_or_not_at_all() {
    let mut moved = BTreeSet::new();
    let cases = [(false, false), (true, false), (false, true)];
    let cases = cases.map(|case| (0..40).map(move |after| (after, case)));
    for (after, (lose_unsynced, is_taken)) in cases.into_iter().flatten() {
        let moves = block_on(54, async move {
            let m = Machine::new(&StorageConfig::default(), 54);
            m.first_sync().await;
            m.write("d/b.md", b"below");
            let to = copy_name("d");
            if is_taken {
                m.write(to.as_str(), b"someone's");
            }
            let folder = m.open().await;
            folder.wait_scan_current().await.unwrap();
            let rows = ["d", "d/b.md"].map(|p| AgreedRow {
                path: path(p),
                kind: kinds(&m.tree())[p].clone(),
            });
            let batch = AgreedBatch {
                stamp: agreed(1).agreed.unwrap(),
                upserts: rows.into(),
                deletes: vec![],
            };
            folder.record_agreed_batch(batch).await.unwrap();
            let kind = FaultKind::CrashAfter { lose_unsynced };
            let crash = |after| Fault {
                after,
                kind,
                under: None,
            };
            m.st.arm(crash(after));
            let to = copy_name("d");
            let done = folder.apply_conflict_copy(
                path("d"),
                to.clone(),
                EntryKind::Folder,
                None,
                agreed(2),
            );
            let _ = done.await;
            let _ = folder.close().await;

            m.st.disarm();
            let folder = m.open_on(m.st.restart()).await.unwrap();
            let is_agreed = !folder.snapshot().await.unwrap().2.is_empty();
            m.st.arm(Fault {
                after: 0,
                kind: FaultKind::CrashBefore {
                    lose_unsynced: true,
                },
                under: None,
            });
            let _ = folder
                .apply_create_dir(path("z"), ApplyMeta::default())
                .await;
            let _ = folder.close().await;
            m.st.disarm();
            let folder = m.open_on(m.st.restart()).await.unwrap();
            folder.wait_scan_current().await.unwrap();
            let on_disk = kinds(&m.tree());
            let names = [to.as_str(), "d"].map(|name| on_disk.contains_key(name));
            assert_eq!(names, [!is_agreed || is_taken, is_agreed], "after={after}");
            assert_eq!(
                m.under(FOLDER).values().filter(|b| *b == b"below").count(),
                1
            );
            assert_eq!(table(&folder).await.unwrap(), on_disk);
            folder.close().await.unwrap();
            m.all_tasks_end().await;
            !is_agreed
        });
        moved.insert(moves);
    }
    assert_eq!(moved, BTreeSet::from([false, true]));
}

/// A program makes the old name again and saves the copy too, before the table hears
/// of the move. The move still counts, or the name would stay agreed.
#[test]
fn a_move_aside_counts_whatever_people_save_after_it() {
    block_on(55, async {
        let m = Machine::new(&StorageConfig::default(), 55);
        let long = format!("{}.md", "n".repeat(252));
        let copy = copy_name(&long);
        m.first_sync().await;
        m.write(&long, b"mine");
        let (st, names) = (
            m.st.clone(),
            [(long.clone(), "new"), (copy.to_string(), "mine, saved")],
        );
        let saves = At(CrashPoint::AfterConflictCopyBeforeComplete, move || {
            for (name, content) in &names {
                let name = Path::new(FOLDER).join(name);
                st.user_write(&name, content.as_bytes(), true).unwrap();
            }
        });
        let folder = m
            .open_with(m.st.disk(), Some(Arc::new(saves)))
            .await
            .unwrap();
        folder.wait_scan_current().await.unwrap();
        let batch = AgreedBatch {
            stamp: agreed(1).agreed.unwrap(),
            upserts: vec![AgreedRow {
                path: path(&long),
                kind: file_kind(b"mine"),
            }],
            deletes: vec![],
        };
        folder.record_agreed_batch(batch).await.unwrap();
        let done = folder
            .apply_conflict_copy(
                path(&long),
                copy.clone(),
                file_kind(b"mine"),
                None,
                agreed(2),
            )
            .await
            .unwrap();
        assert!(matches!(done, SwapOutcome::Applied { .. }), "{done:?}");
        assert!(folder.snapshot().await.unwrap().2.is_empty());
        folder.wait_scan_current().await.unwrap();
        assert_eq!(copies(&folder).await, BTreeMap::from([(copy, path(&long))]));
        assert_eq!(table(&folder).await.unwrap(), kinds(&m.tree()));
        folder.close().await.unwrap();
        m.all_tasks_end().await;
    });
}

/// A peer says what its copy is a copy of, because the name can be cut. That survives
/// a crash at any write, and a copy that an edit here makes of it says the same.
#[test]
fn a_copy_that_arrives_keeps_its_original() {
    let long = format!("{}.md", "n".repeat(252));
    let copy = copy_name(&long);
    let mut arrived = BTreeSet::new();
    for (after, replaces) in (0..40).flat_map(|after| [(after, false), (after, true)]) {
        let (long, copy) = (long.clone(), copy.clone());
        arrived.insert(block_on(56, async move {
            let m = Machine::new(&StorageConfig::default(), 56);
            if replaces {
                m.write(copy.as_str(), b"old");
            }
            let (st, edited) = (m.st.clone(), Path::new(FOLDER).join(copy.as_str()));
            let edit = At(CrashPoint::BeforeSwap, move || {
                st.user_write(&edited, b"edited here", false).unwrap();
            });
            let folder = m
                .open_with(m.st.disk(), Some(Arc::new(edit)))
                .await
                .unwrap();
            folder.wait_scan_current().await.unwrap();
            m.st.arm(Fault {
                after,
                kind: FaultKind::CrashAfter {
                    lose_unsynced: false,
                },
                under: None,
            });
            let meta = ApplyMeta {
                original: Some(path(&long)),
                ..ApplyMeta::default()
            };
            let new = bytes(b"new", &m.clock);
            let done = if replaces {
                let old = file_kind(b"old");
                folder.apply_replace(copy.clone(), old, new, meta).await
            } else {
                folder.apply_create(copy.clone(), new, meta).await
            };
            let _ = folder.close().await;
            m.st.disarm();
            let folder = m.open_on(m.st.restart()).await.unwrap();
            folder.wait_scan_current().await.unwrap();
            let on_disk = kinds(&m.tree());
            let is_new = on_disk.get(copy.as_str()) == Some(&file_kind(b"new"));
            if is_new {
                let copies = copies(&folder).await;
                assert_eq!(copies[&copy], path(&long), "after={after}");
                // A crash can forget it for the edit that made way.
                if done.is_ok() {
                    assert_eq!(copies.len(), 1 + usize::from(replaces));
                    assert!(copies.values().all(|o| *o == path(&long)), "{copies:?}");
                }
            }
            folder.close().await.unwrap();
            m.all_tasks_end().await;
            (replaces, is_new)
        }));
    }
    let all = [(false, false), (false, true), (true, false), (true, true)];
    assert_eq!(arrived, BTreeSet::from(all));
}

/// What does not step aside stays as it is.
#[test]
fn nothing_steps_aside_that_changed_or_whose_new_name_is_taken() {
    block_on(52, async {
        let m = Machine::new(&StorageConfig::default(), 52);
        let copy = copy_name("a.md");
        m.write("a.md", b"edited");
        m.write("b.md", b"b");
        m.write(copy_name("b.md").as_str(), b"an older copy");
        m.write("d/c.md", b"c");
        let folder = m.open().await;
        folder.wait_scan_current().await.unwrap();
        let before = m.tree();
        let aside = async |from: &str, to: &NfcPath, expected: EntryKind| {
            let meta = ApplyMeta::default();
            let done = folder.apply_conflict_copy(path(from), to.clone(), expected, None, meta);
            done.await
        };
        let changed = SwapOutcome::TargetChanged {
            restored_as_conflict: None,
        };
        let done = aside("a.md", &copy, file_kind(b"seen")).await.unwrap();
        assert_eq!(done, changed);
        let done = aside("a.md", &copy, EntryKind::Folder).await.unwrap();
        assert_eq!(done, changed);
        let done = aside("d", &copy_name("d"), file_kind(b"c")).await.unwrap();
        assert_eq!(done, changed);
        let done = aside("gone.md", &copy_name("gone.md"), file_kind(b"x")).await;
        assert_eq!(done.unwrap(), SwapOutcome::TargetMissing);
        let done = aside("b.md", &copy_name("b.md"), file_kind(b"b")).await;
        assert_eq!(done.unwrap(), SwapOutcome::AlreadyExists);
        // No name for a copy, or one in another folder.
        for to in [path("z.md"), copy_name("d/a.md")] {
            let done = aside("a.md", &to, file_kind(b"edited")).await;
            assert!(done.is_err(), "{to}: {done:?}");
        }
        assert_eq!(m.tree(), before);
        folder.close().await.unwrap();
        m.all_tasks_end().await;
    });
}

/// The other machines may not tell `Note.md` from `note.md`, so a peer's change
/// never makes the one beside the other, also on a disk that could hold both.
#[test]
fn a_change_never_makes_two_names_that_differ_only_by_case() {
    block_on(39, async {
        let m = Machine::new(&StorageConfig::default(), 39);
        m.write("d/Note.md", b"one");
        m.write("Two.md", b"one");
        m.write("TWO.md", b"one");
        let folder = m.open().await;
        folder.wait_scan_current().await.unwrap();
        let before = m.tree();
        let meta = ApplyMeta::default;
        let new = bytes(b"two", &m.clock);
        let taken = [
            folder.apply_create(path("d/note.md"), new, meta()).await,
            folder.apply_create_dir(path("D"), meta()).await,
            folder
                .apply_rename_case(path("Two.md"), path("two.md"), None, meta())
                .await,
        ];
        let names = ["d/Note.md", "d", "TWO.md"];
        for (done, name) in taken.iter().zip(names) {
            let Ok(SwapOutcome::CaseConflict { existing }) = done else {
                panic!("{name}: {done:?}");
            };
            assert_eq!(existing, name);
        }
        assert_eq!(m.tree(), before);
        folder.close().await.unwrap();
        m.all_tasks_end().await;
    });
}

/// Someone deletes `note.md`, and before that is recorded the peer makes
/// `Note.md` and renames it to `note.md`. The folder goes on, and opens again.
#[test]
fn a_case_rename_to_a_name_just_deleted_does_not_stop_the_folder() {
    block_on(40, async {
        let m = Machine::new(&StorageConfig::default(), 40);
        m.first_sync().await;
        let folder = m.open().await;
        let old = bytes(b"one", &m.clock);
        folder
            .apply_create(path("note.md"), old, agreed(1))
            .await
            .unwrap();
        m.remove("note.md");
        let new = bytes(b"two", &m.clock);
        folder
            .apply_create(path("Note.md"), new, agreed(2))
            .await
            .unwrap();
        let done = folder
            .apply_rename_case(path("Note.md"), path("note.md"), None, agreed(3))
            .await;
        assert!(matches!(done, Ok(SwapOutcome::Applied { .. })), "{done:?}");
        assert_eq!(table(&folder).await.unwrap(), kinds(&m.tree()));
        folder.wait_scan_current().await.unwrap();
        assert_eq!(table(&folder).await.unwrap(), kinds(&m.tree()));
        folder.close().await.unwrap();
        let folder = m.open().await;
        assert_eq!(table(&folder).await.unwrap(), kinds(&m.tree()));
        folder.close().await.unwrap();
        m.all_tasks_end().await;
    });
}

/// The same with a folder that had something in it. What was below the old name
/// goes with it, and the others hear of that.
#[test]
fn a_case_rename_onto_a_folder_just_deleted_takes_its_rows_along() {
    block_on(46, async {
        let m = Machine::new(&StorageConfig::default(), 46);
        m.write("d/y.md", b"one");
        let folder = m.open().await;
        folder.wait_scan_current().await.unwrap();
        m.remove("d/y.md");
        m.st.user_remove_dir(Path::new("/folder/d")).unwrap();
        let meta = ApplyMeta::default;
        let made = folder.apply_create_dir(path("D"), meta()).await;
        let Ok(SwapOutcome::Applied { counter, .. }) = made else {
            panic!("{made:?}");
        };
        let before = counter;
        let done = folder
            .apply_rename_case(path("D"), path("d"), None, meta())
            .await;
        let Ok(SwapOutcome::Applied { counter, .. }) = done else {
            panic!("{done:?}");
        };
        assert!(counter > before);
        assert_eq!(table(&folder).await.unwrap(), kinds(&m.tree()));
        folder.close().await.unwrap();
        m.all_tasks_end().await;
    });
}

/// A person and the peer give a file the same new spelling, on a disk that finds a file
/// under both. The peer hears that the old one is gone, not that the new one is taken.
#[test]
fn a_case_rename_that_a_person_already_made_finds_the_old_name_gone() {
    block_on(49, async {
        let cfg = StorageConfig {
            case_insensitive: true,
            ..StorageConfig::default()
        };
        let m = Machine::new(&cfg, 49);
        m.write("Note.md", b"one");
        let folder = m.open().await;
        folder.wait_scan_current().await.unwrap();
        let root = Path::new(FOLDER);
        let (upper, lower) = (root.join("Note.md"), root.join("note.md"));
        m.st.user_rename(&upper, &lower).unwrap();
        let meta = ApplyMeta::default();
        let done = folder.apply_rename_case(path("Note.md"), path("note.md"), None, meta);
        assert_eq!(done.await.unwrap(), SwapOutcome::TargetMissing);
        folder.wait_scan_current().await.unwrap();
        assert_eq!(table(&folder).await.unwrap(), kinds(&m.tree()));
        folder.close().await.unwrap();
        m.all_tasks_end().await;
    });
}

/// A person changed only the case of a name, and the peer's rename changes it
/// back. Both had agreed on the file under that name, and still do.
#[test]
fn a_case_rename_back_to_the_agreed_name_keeps_the_agreement() {
    block_on(47, async {
        let m = Machine::new(&StorageConfig::default(), 47);
        m.first_sync().await;
        let folder = m.open().await;
        let new = bytes(b"one", &m.clock);
        let made = folder.apply_create(path("note.md"), new, agreed(1)).await;
        made.unwrap();
        let root = Path::new(FOLDER);
        let (lower, upper) = (root.join("note.md"), root.join("Note.md"));
        m.st.disk().rename_noreplace(&lower, &upper).await.unwrap();
        folder.wait_scan_current().await.unwrap();
        let done = folder
            .apply_rename_case(path("Note.md"), path("note.md"), None, agreed(2))
            .await;
        assert!(matches!(done, Ok(SwapOutcome::Applied { .. })), "{done:?}");
        folder.close().await.unwrap();
        m.all_tasks_end().await;

        let store = m.closed_store().await;
        let rows = store.list_agreed().await.unwrap();
        store.close().await.unwrap();
        let rows: Vec<_> = rows.iter().map(|r| (r.path.as_str(), &r.kind)).collect();
        assert_eq!(rows, [("note.md", &file_kind(b"one"))]);
    });
}

/// `Build` is ignored here, so no other machine has it, and the peer's `build`
/// takes nothing away from it.
#[test]
fn an_ignored_name_does_not_refuse_one_that_differs_only_by_case() {
    block_on(48, async {
        let m = Machine::new(&StorageConfig::default(), 48);
        m.write("Build/out.o", b"local");
        let mut cfg = m.config(FOLDER);
        cfg.ignores = IgnoreList::new(vec![IgnoreRule::new("Build", false)]);
        let (disk, clock) = (m.st.disk(), m.clock.clone());
        let folder = LocalFolder::open(disk, clock, cfg, &m.tracker, m.cancel.clone());
        let folder = folder.await.unwrap();
        let new = bytes(b"a script", &m.clock);
        let done = folder
            .apply_create(path("build"), new, ApplyMeta::default())
            .await;
        assert!(matches!(done, Ok(SwapOutcome::Applied { .. })), "{done:?}");
        folder.wait_scan_current().await.unwrap();
        let rows = table(&folder).await.unwrap();
        assert_eq!(rows.keys().collect::<Vec<_>>(), ["build"]);
        assert!(m.tree().contains_key("Build/out.o"));
        folder.close().await.unwrap();
        m.all_tasks_end().await;
    });
}

/// A rule means the same however the é in it and in a name is written. An ignored file is
/// not renamed, and no audit names it.
#[test]
fn an_ignored_name_can_be_written_in_two_ways() {
    for (rule, name) in [
        ("caf\u{e9}*", "cafe\u{301}.md"),
        ("cafe\u{301}*", "caf\u{e9}.md"),
    ] {
        block_on(1, async {
            let m = Machine::new(&StorageConfig::default(), 1);
            let mut cfg = m.config(FOLDER);
            cfg.ignores = IgnoreList::new(vec![IgnoreRule::new(rule, false)]);
            let (clock, cancel) = (m.clock.clone(), m.cancel.clone());
            let folder = LocalFolder::open(m.st.disk(), clock, cfg, &m.tracker, cancel)
                .await
                .unwrap();
            folder.wait_scan_current().await.unwrap();
            m.write(name, b"left out");
            m.sleep(Duration::from_secs(3_700)).await;
            assert_eq!(m.tree().keys().collect::<Vec<_>>(), [name]);
            assert!(table(&folder).await.unwrap().is_empty());
            let status = folder.status().borrow().clone();
            assert!(
                matches!(
                    status,
                    FolderStatus::Running {
                        unnoticed: None,
                        ..
                    }
                ),
                "{status:?}"
            );
            folder.close().await.unwrap();
            m.all_tasks_end().await;
        });
    }
}

/// The new folder gets the inode of the old one, and the watcher loses the
/// event that says so. The id still tells them apart.
#[test]
fn another_folder_with_the_same_inode_stops_the_folder() {
    block_on(41, async {
        let cfg = StorageConfig {
            reuse_inodes: true,
            watch_capacity: 2,
            ..StorageConfig::default()
        };
        let m = Machine::new(&cfg, 41);
        m.write("a.md", b"one");
        let folder = m.open().await;
        folder.wait_scan_current().await.unwrap();
        let rows = table(&folder).await.unwrap();
        let root = Path::new(FOLDER);
        let inode = async || m.st.disk().lstat(root).await.unwrap().inode;
        let before = inode().await;
        for name in ["a.md", ".attn/marker", ".attn/folder-id"] {
            m.remove(name);
        }
        for dir in [
            "/folder/.attn/stage",
            "/folder/.attn/trash",
            "/folder/.attn",
            FOLDER,
        ] {
            let _ = m.st.user_remove_dir(Path::new(dir));
        }
        m.write(".attn/marker", b"m");
        m.write("b.md", b"another folder's");
        assert_eq!(inode().await, before, "the test needs the same inode");
        let stopped = folder.wait_scan_current().await.unwrap_err();
        assert!(stopped.to_string().contains("not the folder"), "{stopped}");
        m.all_tasks_end().await;
        assert_eq!(m.closed_table().await, rows);
    });
}

/// `.attn` is deleted, the id with it. The user hears of the marker, not that this
/// is another folder, because the advice for that is to delete the table.
#[test]
fn a_folder_without_its_marker_says_so_before_it_asks_for_the_id() {
    block_on(44, async {
        let m = Machine::new(&StorageConfig::default(), 44);
        m.write("a.md", b"one");
        let folder = m.open().await;
        folder.wait_scan_current().await.unwrap();
        m.remove(".attn/folder-id");
        m.remove(".attn/marker");
        let stopped = folder.wait_scan_current().await.unwrap_err();
        assert!(stopped.to_string().contains("marker missing"), "{stopped}");
        m.all_tasks_end().await;
    });
}

/// The id cannot be read for a while. The folder goes on, and still refuses
/// another one that takes its name.
#[test]
fn an_id_that_cannot_be_read_does_not_stop_the_folder() {
    block_on(45, async {
        let m = Machine::new(&StorageConfig::default(), 45);
        m.write("a.md", b"one");
        let folder = m.open().await;
        folder.wait_scan_current().await.unwrap();
        let id = Path::new("/folder/.attn/folder-id");
        m.st.user_set_mode(id, 0o000).unwrap();
        assert!(m.st.disk().open(id).await.is_err());
        m.write("b.md", b"two");
        folder.wait_scan_current().await.unwrap();
        assert_eq!(table(&folder).await.unwrap(), kinds(&m.tree()));

        m.st.user_set_mode(id, 0o600).unwrap();
        m.remove(".attn/folder-id");
        m.write(".attn/folder-id", b"0123456789abcdef0123456789abcdef");
        m.write("c.md", b"three");
        let stopped = folder.wait_scan_current().await.unwrap_err();
        assert!(stopped.to_string().contains("not the folder"), "{stopped}");
        m.all_tasks_end().await;
    });
}

/// A change in a folder that its owner may not write in, but the group may.
#[test]
fn a_read_only_folder_keeps_the_write_bits_of_the_others() {
    block_on(42, async {
        let m = Machine::new(&StorageConfig::default(), 42);
        m.write("ro/a.md", b"one");
        let dir = Path::new("/folder/ro");
        m.st.user_set_mode(dir, 0o575).unwrap();
        let folder = m.open().await;
        let new = bytes(b"two", &m.clock);
        folder
            .apply_replace(
                path("ro/a.md"),
                file_kind(b"one"),
                new,
                ApplyMeta::default(),
            )
            .await
            .unwrap();
        assert_eq!(m.st.disk().lstat(dir).await.unwrap().mode, 0o575);
        folder.close().await.unwrap();
        m.all_tasks_end().await;
    });
}

/// One program appends to a log and another keeps making and removing files. They
/// hold up nothing that a person does to other files,
/// for the other machines or for a caller that waits.
#[test]
fn busy_programs_hold_up_nothing_else() {
    // At 2 ms no scan ever reads the log at rest, so a caller would wait for it.
    for (log_every_ms, asks) in [(2, false), (30, false), (30, true)] {
        block_on(18, async {
            let m = Machine::new(&StorageConfig::default(), 18);
            let folder = m.open().await;
            folder.wait_scan_current().await.unwrap();
            let log = async {
                let mut line = 0_u64;
                loop {
                    m.write("app.log", format!("line {line}").as_bytes());
                    m.sleep(Duration::from_millis(log_every_ms)).await;
                    line += 1;
                }
            };
            let saves = keep_making_new_files(&m);
            let shown = async |content: Option<&[u8]>| {
                if asks {
                    folder.wait_scan_current().await.unwrap();
                    let rows = table(&folder).await.unwrap();
                    assert_eq!(rows.get("a.md"), content.map(file_kind).as_ref());
                }
                let mut status = folder.status();
                while table(&folder).await.unwrap().get("a.md") != content.map(file_kind).as_ref() {
                    status.changed().await.unwrap();
                }
            };
            let person = async {
                for round in 0..20 {
                    let edit = format!("edit {round}").into_bytes();
                    for content in [Some(edit.as_slice()), None] {
                        match content {
                            Some(content) => m.write("a.md", content),
                            None => m.remove("a.md"),
                        }
                        let late = m.clock.instant() + Duration::from_secs(1);
                        tokio::select! {
                            () = shown(content) => {}
                            () = m.clock.sleep_until(late) => {
                                panic!("{content:?} not shown; log every {log_every_ms} ms, asks: {asks}")
                            }
                        }
                    }
                }
            };
            tokio::select! {
                () = log => unreachable!(),
                () = saves => unreachable!(),
                () = person => {}
            }
            folder.close().await.unwrap();
            m.all_tasks_end().await;
        });
    }
}

/// A move is a new name and a missing one. The other machines never see a moment
/// with neither. A new spelling of the same name, or a file in place of a folder,
/// changes the table at once, or it would hold what no disk can.
#[test]
fn a_move_shows_the_new_name_first_and_the_table_always_makes_sense() {
    for case_insensitive in [false, true] {
        block_on(19, async {
            let cfg = StorageConfig {
                case_insensitive,
                ..StorageConfig::default()
            };
            let m = Machine::new(&cfg, 19);
            for name in ["a.md", "Note.md", "Dir/x.md", "d/x.md", "d/e/y.md"] {
                m.write(name, b"one");
            }
            let folder = m.open().await;
            folder.wait_scan_current().await.unwrap();
            let disk = m.st.disk();
            let moved = async |from: &str, to: &str| {
                let root = Path::new(FOLDER);
                let (from, to) = (root.join(from), root.join(to));
                if case_insensitive {
                    disk.rename_case(&from, &to).await.unwrap();
                } else {
                    disk.rename_noreplace(&from, &to).await.unwrap();
                }
            };
            let person = async {
                let to = Path::new("/folder/moved.md");
                let from = Path::new("/folder/a.md");
                disk.rename_noreplace(from, to).await.unwrap();
                m.sleep(Duration::from_secs(1)).await;
                moved("Note.md", "note.md").await;
                m.sleep(Duration::from_secs(1)).await;
                moved("Dir", "dir").await;
                m.sleep(Duration::from_secs(1)).await;
                let (dir, away) = (Path::new("/folder/d"), Path::new("/away"));
                disk.rename_noreplace(dir, away).await.unwrap();
                m.write("d", b"a file now");
                m.sleep(Duration::from_secs(1)).await;
            };
            let new_name_first = Cell::new(false);
            let watched = after_every_scan(&folder, |rows| {
                assert_makes_sense(rows);
                let (old, new) = (rows.contains_key("a.md"), rows.contains_key("moved.md"));
                assert!(old || new, "{rows:?}");
                new_name_first.set(new_name_first.get() || (old && new));
            });
            tokio::select! {
                () = person => {}
                () = watched => panic!("the folder stopped"),
            }
            assert!(new_name_first.get());
            assert_eq!(table(&folder).await.unwrap(), kinds(&m.tree()));
            folder.close().await.unwrap();
            m.all_tasks_end().await;
        });
    }
}

/// `mv folder old && cp -a old folder`. The watch follows the old folder, and a
/// burst of changes may hide that the root moved. The new folder is watched all
/// the same.
#[test]
fn a_folder_that_is_replaced_by_a_copy_is_still_watched() {
    for watch_capacity in [1_024, 2] {
        for asks in [false, true] {
            block_on(20, async {
                let cfg = StorageConfig {
                    watch_capacity,
                    ..StorageConfig::default()
                };
                let m = Machine::new(&cfg, 20);
                m.write("a.md", b"one");
                let folder = m.open().await;
                folder.wait_scan_current().await.unwrap();

                for i in 0..5 {
                    m.write(&format!("{i}.md"), b"in the old folder only");
                }
                let id = m.under(FOLDER)[".attn/folder-id"].clone();
                let (root, old) = (Path::new(FOLDER), Path::new("/old"));
                m.st.disk().rename_noreplace(root, old).await.unwrap();
                m.write(".attn/marker", b"m");
                m.write(".attn/folder-id", &id);
                m.st.user_mkdir(Path::new("/folder/.attn/stage")).unwrap();
                m.write("a.md", b"one");
                if asks {
                    folder.wait_scan_current().await.unwrap();
                    assert_eq!(table(&folder).await.unwrap(), kinds(&m.tree()));
                } else {
                    m.sleep(Duration::from_secs(1)).await;
                }

                m.write("a.md", b"in the new folder");
                m.sleep(Duration::from_secs(1)).await;
                assert_eq!(table(&folder).await.unwrap(), kinds(&m.tree()));
                assert!(generation(&folder).2);
                folder.close().await.unwrap();
                m.all_tasks_end().await;
            });
        }
    }
}

/// The same with the folder above it. Nobody reports that one, so the folder finds
/// out at its next use, and from then on watches the new one.
#[test]
fn a_folder_whose_parent_is_replaced_by_a_copy_is_still_watched() {
    block_on(34, async {
        let m = Machine::new(&StorageConfig::default(), 34);
        let copy = |id: Option<&[u8]>| {
            let write = |rel: &str, content: &[u8]| {
                let path = Path::new("/p/folder").join(rel);
                m.st.user_write(&path, content, false).unwrap();
            };
            m.st.user_mkdir(Path::new("/p/folder/.attn/stage")).unwrap();
            write(".attn/marker", b"m");
            write("a.md", b"one");
            if let Some(id) = id {
                write(".attn/folder-id", id);
            }
        };
        copy(None);
        let (clock, cancel) = (m.clock.clone(), m.cancel.clone());
        let cfg = m.config("/p/folder");
        let folder = LocalFolder::open(m.st.disk(), clock, cfg, &m.tracker, cancel)
            .await
            .unwrap();
        folder.wait_scan_current().await.unwrap();

        let id = m.under("/p/folder")[".attn/folder-id"].clone();
        let (parent, old) = (Path::new("/p"), Path::new("/p.old"));
        m.st.disk().rename_noreplace(parent, old).await.unwrap();
        copy(Some(&id));
        m.sleep(Duration::from_secs(1)).await;
        table(&folder).await.unwrap();
        m.sleep(Duration::from_secs(1)).await;

        let new = Path::new("/p/folder/new.md");
        m.st.user_write(new, b"in the new folder", false).unwrap();
        m.sleep(Duration::from_secs(1)).await;
        let rows = table(&folder).await.unwrap();
        assert_eq!(rows.get("new.md"), Some(&file_kind(b"in the new folder")));
        folder.close().await.unwrap();
        m.all_tasks_end().await;
    });
}

/// `rm -rf folder` and a copy from a backup at once. The new folder has the inode
/// of the old one, and still the watch does not follow it.
#[test]
fn a_new_folder_with_the_old_inode_is_still_watched() {
    block_on(22, async {
        let cfg = StorageConfig {
            reuse_inodes: true,
            ..StorageConfig::default()
        };
        let m = Machine::new(&cfg, 22);
        let folder = m.open().await;
        folder.wait_scan_current().await.unwrap();
        let (disk, root) = (m.st.disk(), Path::new(FOLDER));
        let old = disk.lstat(root).await.unwrap().inode;
        let id = m.under(FOLDER)[".attn/folder-id"].clone();
        m.remove(".attn/marker");
        m.remove(".attn/folder-id");
        for dir in [
            "/folder/.attn/stage",
            "/folder/.attn/trash",
            "/folder/.attn",
            FOLDER,
        ] {
            let dir = Path::new(dir);
            disk.remove_empty_dir(dir).await.unwrap();
            disk.sync_dir(dir.parent().unwrap()).await.unwrap();
        }
        m.st.user_mkdir(Path::new("/folder/.attn/stage")).unwrap();
        m.write(".attn/marker", b"m");
        m.write(".attn/folder-id", &id);
        assert_eq!(disk.lstat(root).await.unwrap().inode, old);
        m.sleep(Duration::from_secs(1)).await;

        m.write("a.md", b"in the new folder");
        m.sleep(Duration::from_secs(1)).await;
        assert_eq!(table(&folder).await.unwrap(), kinds(&m.tree()));
        folder.close().await.unwrap();
        m.all_tasks_end().await;
    });
}

/// Everything in the table would look deleted, and every peer would delete it.
#[test]
fn a_table_refuses_another_folder() {
    block_on(24, async {
        let m = Machine::new(&StorageConfig::default(), 24);
        m.write("a.md", b"one");
        let folder = m.open().await;
        folder.wait_scan_current().await.unwrap();
        folder.close().await.unwrap();
        let rows = m.closed_table().await;

        let (disk, root) = (m.st.disk(), Path::new(FOLDER));
        disk.rename_noreplace(root, Path::new("/away"))
            .await
            .unwrap();
        m.write(".attn/marker", b"m");
        m.write("b.md", b"another folder");
        for id in [None, Some([b'0'; 32])] {
            if let Some(id) = id {
                m.write(".attn/folder-id", &id);
            }
            let refused = m.open_on(m.st.disk()).await.err().unwrap();
            assert!(matches!(refused, FolderError::OtherFolder(_)), "{refused}");
            assert_eq!(m.closed_table().await, rows);
        }
        // An id that cannot be read is no other folder. The error names the file.
        let id = Path::new("/folder/.attn/folder-id");
        m.st.user_remove(id).unwrap();
        m.st.user_mkdir(id).unwrap();
        let failed = m.open_on(m.st.disk()).await.err().unwrap();
        assert!(matches!(failed, FolderError::Swap(SwapError::Io(_))));
        assert!(
            failed.to_string().contains(id.to_str().unwrap()),
            "{failed}"
        );
        disk.remove_empty_dir(id).await.unwrap();

        // Back again, under any name or as a copy with its `.attn`.
        disk.swap(root, Path::new("/away")).await.unwrap();
        let folder = m.open().await;
        folder.wait_scan_current().await.unwrap();
        assert_eq!(table(&folder).await.unwrap(), rows);
        folder.close().await.unwrap();

        // The way out for whoever means it: a new table.
        disk.swap(root, Path::new("/away")).await.unwrap();
        m.st.user_remove(Path::new("/data/folder.sqlite")).unwrap();
        let folder = m.open().await;
        folder.wait_scan_current().await.unwrap();
        assert_eq!(table(&folder).await.unwrap(), kinds(&m.tree()));
        folder.close().await.unwrap();
        m.all_tasks_end().await;
    });
}

/// The folder and its table must agree on the id wherever the power fails, or the
/// folder would never open again.
#[test]
fn a_first_open_cut_by_a_power_loss_does_not_lock_the_folder_out() {
    for lose_unsynced in [true, false] {
        for after in 0.. {
            let died = block_on(30, async {
                let m = Machine::new(&StorageConfig::default(), 30);
                m.write("a.md", b"one");
                m.st.arm(Fault {
                    after,
                    kind: FaultKind::CrashBefore { lose_unsynced },
                    under: None,
                });
                if let Ok(folder) = m.open_on(m.st.disk()).await {
                    let _ = folder.wait_scan_current().await;
                    let _ = folder.close().await;
                }
                m.st.disarm();
                let died = m.st.death().is_some();
                let disk = if died { m.st.restart() } else { m.st.disk() };
                let opened = m.open_on(disk).await;
                let folder = opened.unwrap_or_else(|e| panic!("after {after}: {e}"));
                folder.wait_scan_current().await.unwrap();
                assert_eq!(table(&folder).await.unwrap(), kinds(&m.tree()));
                folder.close().await.unwrap();
                m.all_tasks_end().await;
                died
            });
            // Until every write of the first open and scan was one of them.
            if !died {
                break;
            }
        }
    }
}

/// Another folder takes the root's name at any moment, also during the hourly
/// scan, which records a delete at once.
#[test]
fn another_folder_at_the_root_stops_the_folder_and_deletes_no_rows() {
    // The hourly scan of 20 files takes about 60 ms.
    for after_ms in 0..80 {
        block_on(25, async {
            let m = Machine::new(&StorageConfig::default(), 25);
            for i in 0..20 {
                m.write(&format!("{i:02}.md"), b"one");
            }
            m.st.user_write(Path::new("/other/.attn/marker"), b"m", false)
                .unwrap();
            let opened = m.clock.instant();
            let folder = m.open().await;
            folder.wait_scan_current().await.unwrap();
            let rows = table(&folder).await.unwrap();

            let hour = opened + Duration::from_secs(3600);
            m.clock
                .sleep_until(hour + Duration::from_millis(after_ms))
                .await;
            m.st.disk()
                .swap(Path::new(FOLDER), Path::new("/other"))
                .await
                .unwrap();
            let stopped = folder.wait_scan_current().await.unwrap_err();
            assert!(
                stopped.to_string().contains("not the folder"),
                "after {after_ms} ms: {stopped}"
            );
            m.all_tasks_end().await;
            assert_eq!(m.closed_table().await, rows, "after {after_ms} ms");
        });
    }
}

/// A folder holds a name that the scan has to respell, and something else takes the
/// folder's place at each moment of that scan. The folder on this machine goes on.
#[test]
fn a_folder_that_goes_while_a_name_in_it_is_respelled_stops_nothing() {
    for (is_link, ms) in [false, true]
        .into_iter()
        .flat_map(|l| (0..60).map(move |ms| (l, ms)))
    {
        block_on(56, async {
            let m = Machine::new(&StorageConfig::default(), 56);
            m.st.user_mkdir(Path::new("/elsewhere")).unwrap();
            let folder = m.open().await;
            folder.wait_scan_current().await.unwrap();
            m.write("d/cafe\u{301}.md", b"coffee");
            let person = async {
                m.sleep(Duration::from_millis(ms)).await;
                m.rename("d", "/gone");
                if is_link {
                    let link = Path::new("/folder/d");
                    m.st.user_symlink(Path::new("/elsewhere"), link).unwrap();
                } else {
                    m.write("d", b"a file");
                }
            };
            let (during, ()) = tokio::join!(folder.wait_scan_current(), person);
            let after = folder.wait_scan_current().await;
            let what = format!("link: {is_link}, after {ms} ms: {during:?} {after:?}");
            assert!(during.is_ok() && after.is_ok(), "{what}");
            assert_eq!(table(&folder).await.unwrap(), kinds(&m.tree()));
            folder.close().await.unwrap();
            m.all_tasks_end().await;
        });
    }
}

/// `mkdir -p d/e/f` and then a file in it, at every moment of the scan that finds
/// the folders. No watcher is there in time by itself.
#[test]
fn a_file_in_a_new_folder_is_never_missed() {
    for seed in 0..4 {
        for after_us in (0..160_000).step_by(1_000) {
            block_on(seed, async {
                let m = Machine::new(&StorageConfig::default(), seed);
                let folder = m.open().await;
                folder.wait_scan_current().await.unwrap();
                m.st.user_mkdir(Path::new("/folder/d/e/f")).unwrap();
                m.sleep(Duration::from_micros(after_us)).await;
                m.write("d/e/f/a.md", b"one");
                folder.wait_scan_current().await.unwrap();
                assert_eq!(
                    table(&folder).await.unwrap(),
                    kinds(&m.tree()),
                    "seed {seed}, after {after_us} us"
                );
                // And the folder is followed from then on, also by its next name.
                m.write("d/e/f/a.md", b"two");
                folder.wait_scan_current().await.unwrap();
                assert_eq!(table(&folder).await.unwrap(), kinds(&m.tree()));
                m.st.disk()
                    .rename_noreplace(Path::new("/folder/d/e"), Path::new("/folder/g"))
                    .await
                    .unwrap();
                folder.wait_scan_current().await.unwrap();
                m.write("g/f/a.md", b"three");
                folder.wait_scan_current().await.unwrap();
                assert_eq!(table(&folder).await.unwrap(), kinds(&m.tree()));
                folder.close().await.unwrap();
                m.all_tasks_end().await;
            });
        }
    }
}

/// A connection can hold a download longer than the folder stays open. Neither
/// finishing nor giving up may touch a download of the folder's next life, also
/// after someone deleted the table.
#[test]
fn a_download_that_outlives_its_folder_touches_no_other() {
    for (finishes, new_table) in [(true, false), (false, false), (true, true), (false, true)] {
        block_on(26, async {
            let m = Machine::new(&StorageConfig::default(), 26);
            let folder = m.open().await;
            let begin = async |folder: &Folder| {
                let mut w = folder.begin_stage(6).await.unwrap();
                w.write_chunk(b"new").await.unwrap();
                w
            };
            let old = begin(&folder).await;
            let staged = begin(&folder).await;
            let staged = staged.finish(hash(b"new"), false, m.clock.now()).await;
            folder.close().await.unwrap();
            if new_table {
                for (name, _) in m.under("/data") {
                    m.st.user_remove(&Path::new("/data").join(name)).unwrap();
                }
            }

            let folder = m.open().await;
            let mut new = begin(&folder).await;
            if finishes {
                let done = old.finish(hash(b"new"), false, m.clock.now()).await;
                assert!(done.is_err(), "{done:?}");
            } else {
                old.abort().await;
            }
            let elsewhere = Machine::new(&StorageConfig::default(), 27);
            let other = elsewhere.open().await;
            let of_other = begin(&other).await;
            let of_other = of_other.finish(hash(b"new"), false, m.clock.now()).await;
            for staged in [staged.unwrap(), of_other.unwrap()] {
                let staged = StagedContent::StagedFile(staged);
                let refused = folder
                    .apply_create(path("old.md"), staged, ApplyMeta::default())
                    .await;
                assert!(
                    matches!(&refused, Err(FolderError::Swap(SwapError::InvalidArgument(why)))
                        if why.contains("was staged for another folder")),
                    "{refused:?}"
                );
            }
            other.close().await.unwrap();
            elsewhere.all_tasks_end().await;

            new.write_chunk(b"est").await.unwrap();
            let staged = new.finish(hash(b"newest"), false, m.clock.now()).await;
            let staged = StagedContent::StagedFile(staged.unwrap());
            let done = folder
                .apply_create(path("new.md"), staged, ApplyMeta::default())
                .await
                .unwrap();
            assert!(matches!(done, SwapOutcome::Applied { .. }), "{done:?}");
            folder.wait_scan_current().await.unwrap();
            assert_eq!(
                kinds(&m.tree()),
                BTreeMap::from([("new.md".into(), file_kind(b"newest"))])
            );
            folder.close().await.unwrap();
            m.all_tasks_end().await;
        });
    }
}

/// A connection that keeps dropping must not fill the disk.
#[test]
fn a_dropped_download_leaves_nothing_in_the_stage() {
    block_on(27, async {
        let m = Machine::new(&StorageConfig::default(), 27);
        let folder = m.open().await;
        folder.wait_scan_current().await.unwrap();
        for finishes in [false, true] {
            let mut w = folder.begin_stage(3).await.unwrap();
            w.write_chunk(b"new").await.unwrap();
            assert_eq!(m.under("/folder/.attn/stage").len(), 1);
            if finishes {
                drop(w.finish(hash(b"new"), false, m.clock.now()).await.unwrap());
            } else {
                drop(w);
            }
            m.sleep(Duration::from_millis(10)).await;
            assert_eq!(m.under("/folder/.attn/stage"), BTreeMap::new());
        }
        assert_eq!(m.under(TRASH), BTreeMap::new());
        folder.close().await.unwrap();
        m.all_tasks_end().await;
    });
}

/// Emptying the trash, reading a large file and scanning can take minutes. Whoever
/// closes the app does not wait for them.
#[test]
fn stopping_does_not_wait_for_long_work() {
    #[derive(Clone, Copy, Debug)]
    enum Long {
        Trash,
        Scan,
        Read,
    }
    for work in [Long::Trash, Long::Scan, Long::Read] {
        for cancels in [true, false] {
            block_on(28, async {
                let m = Machine::new(&StorageConfig::default(), 28);
                m.sleep(Duration::from_secs(60 * 24 * 3600)).await;
                let old = m.clock.now() - Duration::from_secs(50 * 24 * 3600);
                match work {
                    Long::Trash => {
                        for i in 0..1_000 {
                            let file = format!("{TRASH}/{i}");
                            m.st.user_write(Path::new(&file), b"old", false).unwrap();
                            m.st.user_set_mtime(Path::new(&file), old).unwrap();
                        }
                    }
                    Long::Scan => (0..1_000).for_each(|i| m.write(&format!("{i}"), b"one")),
                    Long::Read => {}
                }
                let folder = m.open().await;
                if let Long::Read = work {
                    folder.wait_scan_current().await.unwrap();
                    m.write("a.md", &vec![1; 200 << 17]);
                    folder.wait_scan_current().await.unwrap();
                    let meta = ApplyMeta {
                        accepted: Some(("outpost".into(), 1)),
                        ..ApplyMeta::default()
                    };
                    let rename = folder.apply_rename_case(path("a.md"), path("A.md"), None, meta);
                    tokio::select! {
                        biased;
                        done = rename => panic!("{done:?}"),
                        () = m.sleep(Duration::from_millis(30)) => {}
                    }
                } else {
                    m.sleep(Duration::from_millis(100)).await;
                }

                let asked = m.clock.instant();
                if cancels {
                    m.cancel.cancel();
                    m.all_tasks_end().await;
                } else {
                    folder.close().await.unwrap();
                }
                let took = m.clock.instant() - asked;
                assert!(
                    took < Duration::from_millis(50),
                    "{work:?}, cancels: {cancels}: {took:?}"
                );
                if let Long::Trash = work {
                    assert!(m.under(TRASH).len() > 900);
                }
                assert!(!m.tree().contains_key("A.md"));
            });
        }
    }
}

/// Stops the folder at one crash point, as the app closing would.
struct StopAt(CrashPoint, CancellationToken);

impl SwapHook for StopAt {
    fn on_point(&self, point: CrashPoint) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        if point == self.0 {
            self.1.cancel();
        }
        Box::pin(async {})
    }
}

/// What it took out of the folder is in the trash, and the table is right, before
/// the folder ends.
#[test]
fn an_apply_that_has_begun_its_change_finishes_when_stopped() {
    block_on(29, async {
        let m = Machine::new(&StorageConfig::default(), 29);
        m.write("a.md", b"old");
        let stop = StopAt(CrashPoint::AfterSwapBeforeDispose, m.cancel.clone());
        let folder = m
            .open_with(m.st.disk(), Some(Arc::new(stop)))
            .await
            .unwrap();
        folder.wait_scan_current().await.unwrap();
        let done = folder
            .apply_replace(
                path("a.md"),
                file_kind(b"old"),
                bytes(b"new", &m.clock),
                ApplyMeta::default(),
            )
            .await
            .unwrap();
        assert!(matches!(done, SwapOutcome::Applied { .. }), "{done:?}");
        m.all_tasks_end().await;
        let rows = m.closed_table().await;
        assert_eq!(rows, BTreeMap::from([("a.md".into(), file_kind(b"new"))]));
        assert_eq!(rows, kinds(&m.tree()));
        assert_eq!(m.under(TRASH)["a.md"], b"old");
    });
}

/// A delete waits a moment before it is in the table. Until then the table is not
/// current, and a caller that asks at any point of that wait gets the delete.
#[test]
fn a_wait_includes_a_delete_that_is_held_back() {
    for asked_after_ms in (0..300).step_by(10) {
        block_on(23, async {
            let m = Machine::new(&StorageConfig::default(), 23);
            m.write("a.md", b"one");
            let folder = m.open().await;
            folder.wait_scan_current().await.unwrap();
            m.remove("a.md");
            // The watcher has reported it.
            m.sleep(Duration::from_millis(5 + asked_after_ms)).await;
            let current = generation(&folder).2;
            let rows = table(&folder).await.unwrap();
            assert!(!current || rows.is_empty(), "after {asked_after_ms} ms");
            // The scan for this one comes before the delete is due.
            m.write("b.md", b"elsewhere");
            folder.wait_scan_current().await.unwrap();
            assert_eq!(
                table(&folder).await.unwrap(),
                kinds(&m.tree()),
                "after {asked_after_ms} ms"
            );
            folder.close().await.unwrap();
            m.all_tasks_end().await;
        });
    }
}

/// A delete is due, but an apply keeps the folder busy, and meanwhile the whole
/// folder starts to go away.
#[test]
fn deletes_during_an_apply_put_off_the_one_that_was_due() {
    for seed in 0..20 {
        block_on(seed, async {
            let m = Machine::new(&StorageConfig::default(), seed);
            let names: Vec<String> = (0..20).map(|i| format!("{i}.md")).collect();
            for name in &names {
                m.write(name, b"one");
            }
            m.write("replaced.md", b"old");
            let hold = Arc::new(Hold::default());
            let folder = m.open_with(m.st.disk(), Some(hold.clone())).await.unwrap();
            folder.wait_scan_current().await.unwrap();
            let gen_before = generation(&folder).1;
            m.remove(&names[0]);
            let mut status = folder.status();
            status
                .wait_for(|s| matches!(s, FolderStatus::Running { scan_gen, .. } if *scan_gen > gen_before))
                .await
                .unwrap();
            let apply = folder.apply_replace(
                path("replaced.md"),
                file_kind(b"old"),
                bytes(b"new", &m.clock),
                ApplyMeta::default(),
            );
            let person = async {
                hold.reached.notified().await;
                m.sleep(Duration::from_secs(1)).await;
                for name in &names[1..] {
                    m.remove(name);
                }
                m.sleep(Duration::from_millis(5)).await;
                hold.go_on.notify_one();
            };
            let (applied, ()) = tokio::join!(apply, person);
            applied.unwrap();
            // Before the marker goes, too soon for any of these deletes.
            m.sleep(Duration::from_millis(60)).await;
            let rows = table(&folder).await.unwrap();
            assert_eq!(rows.len(), names.len() + 1, "seed {seed}: {rows:?}");
            m.remove(".attn/marker");
            assert!(folder.wait_scan_current().await.is_err());
            m.all_tasks_end().await;
        });
    }
}

/// The system has no watch to give when the folder opens. The folder works
/// without, says so, and gets one within the hour once there is one.
#[test]
fn a_folder_opens_without_a_watch_and_gets_one_later() {
    block_on(21, async {
        let m = Machine::new(&StorageConfig::default(), 21);
        m.st.refuse_watches(Some("too many open files"));
        let folder = m.open().await;
        m.write("a.md", b"one");
        folder.wait_scan_current().await.unwrap();
        assert_eq!(table(&folder).await.unwrap(), kinds(&m.tree()));
        let degraded = |folder: &Folder| match &*folder.status().borrow() {
            FolderStatus::Running { watch_degraded, .. } => watch_degraded.clone(),
            FolderStatus::Stopped { reason } => panic!("{reason}"),
        };
        assert_eq!(degraded(&folder).as_deref(), Some("too many open files"));

        m.st.refuse_watches(None);
        m.sleep(Duration::from_secs(3_601)).await;
        assert_eq!(degraded(&folder), None);
        m.write("a.md", b"two");
        m.sleep(Duration::from_secs(1)).await;
        assert_eq!(table(&folder).await.unwrap(), kinds(&m.tree()));
        folder.close().await.unwrap();
        m.all_tasks_end().await;
    });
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
    /// Deletes of folders that began and that ended.
    folder_deletes: (u64, u64),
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

    /// `rm -rf` of one folder.
    fn delete_folder(&self, dir: &str) {
        self.ledger.borrow_mut().folder_deletes.0 += 1;
        let root = Path::new(FOLDER);
        for rel in NAMES {
            if path(rel).parent().is_none_or(|d| d.as_str() != dir) {
                continue;
            }
            let before = self.at(rel);
            if self.m.st.user_remove(&root.join(rel)).is_ok()
                && let Some(b) = before
            {
                self.ledger.borrow_mut().alive.remove(&b);
            }
        }
        // It may hold something else, or be gone.
        let _ = self.m.st.user_remove_dir(&root.join(dir));
        self.ledger.borrow_mut().folder_deletes.1 += 1;
    }

    /// A person writes, moves away or deletes files, now and then.
    async fn edits(&self, mut rng: Rng, steps: u64) {
        for _ in 0..steps {
            self.m
                .sleep(Duration::from_micros(rng.below(120_000)))
                .await;
            let rel = NAMES[rng.index(NAMES.len())];
            if let Some(dir) = path(rel).parent()
                && rng.chance(15)
            {
                self.delete_folder(dir.as_str());
                continue;
            }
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
            let new = self.content("engine");
            let new = if rng.chance(50) {
                let Ok(mut w) = folder.begin_stage(new.len() as u64).await else {
                    return;
                };
                if w.write_chunk(&new).await.is_err() {
                    continue;
                }
                match w.finish(hash(&new), false, self.m.clock.now()).await {
                    Ok(staged) => StagedContent::StagedFile(staged),
                    Err(_) => continue,
                }
            } else {
                bytes(&new, &self.m.clock)
            };
            let Ok(rows) = sound_table(folder).await else {
                return;
            };
            let meta = ApplyMeta {
                bump_counter: true,
                ..ApplyMeta::default()
            };
            let dir = path(rel).parent();
            let folder_deletes = self.ledger.borrow().folder_deletes;
            let done = match rows.get(rel) {
                _ if dir.as_ref().is_some_and(|d| rows.contains_key(d.as_str()))
                    && rng.chance(15) =>
                {
                    self.ledger.borrow_mut().folder_deletes.0 += 1;
                    let done = folder.apply_delete_dir(dir.unwrap(), meta).await;
                    self.ledger.borrow_mut().folder_deletes.1 += 1;
                    done
                }
                Some(expected @ EntryKind::File { .. }) => {
                    if rng.chance(20) {
                        // It stays in the folder, so nothing may move it to the trash.
                        let EntryKind::File { hash, .. } = expected else {
                            unreachable!()
                        };
                        let short = [hash.0[0], hash.0[1], hash.0[2], hash.0[3]];
                        let copy = copy_name_with(rel, short);
                        let aside = folder.apply_conflict_copy(
                            path(rel),
                            copy,
                            expected.clone(),
                            None,
                            meta,
                        );
                        if matches!(aside.await, Err(FolderError::Stopped(_))) {
                            return;
                        }
                        continue;
                    }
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
                            .apply_replace(path(rel), expected.clone(), new, meta)
                            .await
                    }
                }
                _ => match dir {
                    Some(dir) if !rows.contains_key(dir.as_str()) => {
                        folder.apply_create_dir(dir, meta).await
                    }
                    _ => folder.apply_create(path(rel), new, meta).await,
                },
            };
            match done {
                Err(FolderError::Stopped(_)) => return,
                // A person who removes a file while the apply looks at it is an
                // outcome, not an error. If the whole folder goes, it may be an
                // error, and the peer asks again.
                Err(FolderError::Swap(SwapError::Io(e))) => {
                    assert!(
                        e.kind() != std::io::ErrorKind::NotFound
                            || self.ledger.borrow().folder_deletes != folder_deletes,
                        "{rel}: {e}"
                    );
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
            let (_, ended) = self.ledger.borrow().folder_deletes;
            if folder.wait_scan_current().await.is_err() {
                return;
            }
            let Ok(rows) = sound_table(folder).await else {
                return;
            };
            if self.m.st.death().is_some() {
                // The scan read a disk that was gone. No caller hears from it.
                return;
            }
            let after = kinds(&self.m.tree());
            // A folder that is there again looks as if it had been there all along.
            let folders_stood = self.ledger.borrow().folder_deletes.0 == ended;
            for (p, kind) in &before {
                if after.get(p) == Some(kind) && (folders_stood || *kind != EntryKind::Folder) {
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
            assert_eq!(sound_table(&folder).await.unwrap(), kinds(&run.m.tree()));
            folder.close().await.unwrap();
            run.check_nothing_lost();
            run.m.all_tasks_end().await;
        });
    });
}

/// A person deletes a file while a peer gives its folder a new spelling. Another peer
/// still knows the old one, and wants to delete the file too.
#[test]
fn a_file_deleted_from_a_folder_that_is_respelled_leaves_the_table() {
    block_on(62, async {
        let m = Machine::new(&StorageConfig::default(), 62);
        m.write("d/a", b"x");
        m.write("d/b", b"y");
        let folder = m.open().await;
        folder.wait_scan_current().await.unwrap();
        m.st.user_remove(Path::new("/folder/d/a")).unwrap();
        let meta = ApplyMeta::default();
        let respelled = folder.apply_rename_case(path("d"), path("D"), None, meta);
        assert!(matches!(respelled.await, Ok(SwapOutcome::Applied { .. })));
        // The scan after it misses the file, and waits before it says so.
        m.sleep(Duration::from_millis(110)).await;
        let file = EntryKind::File {
            hash: hash(b"x"),
            exec: false,
        };
        let refused = folder.apply_delete(path("d/a"), file, ApplyMeta::default());
        assert!(matches!(refused.await, Ok(SwapOutcome::TargetMissing)));
        folder.wait_scan_current().await.unwrap();
        assert_eq!(table(&folder).await.unwrap(), kinds(&m.tree()));
        folder.close().await.unwrap();
        m.all_tasks_end().await;
    });
}

/// A folder is gone, and its rows still wait. Meanwhile a person makes a file whose
/// name differs by case only, and a peer wants to delete what was in the folder.
#[test]
fn a_file_with_the_name_of_a_folder_just_moved_ends_the_folder() {
    block_on(61, async {
        let m = Machine::new(&StorageConfig::default(), 61);
        // So many that their deletes wait for longer.
        for i in 0..12 {
            m.write(&format!("D/e/{i}"), b"x");
        }
        let folder = m.open().await;
        folder.wait_scan_current().await.unwrap();
        m.st.user_rename(Path::new("/folder/D"), Path::new("/folder/b"))
            .unwrap();
        m.sleep(Duration::from_secs(3)).await;
        m.write("d", b"new");
        let file = EntryKind::File {
            hash: hash(b"x"),
            exec: false,
        };
        let outcome = folder.apply_delete(path("D/e/3"), file, ApplyMeta::default());
        assert!(matches!(outcome.await, Ok(SwapOutcome::TargetMissing)));
        folder.wait_scan_current().await.unwrap();
        assert_eq!(table(&folder).await.unwrap(), kinds(&m.tree()));
        folder.close().await.unwrap();
        m.all_tasks_end().await;
    });
}

/// Waits for a current table without asking for it, as asking changes what is read.
async fn is_current(folder: &Folder) {
    let mut status = folder.status();
    for wanted in [false, true] {
        let is_so = |s: &FolderStatus| matches!(s, FolderStatus::Running { current, .. } if *current == wanted);
        status.wait_for(is_so).await.unwrap();
    }
}

/// The longest time without a current table in `during`.
async fn longest_not_current(m: &Machine, folder: &Folder, during: Duration) -> Duration {
    let mut status = folder.status();
    let ends = m.clock.instant() + during;
    let (mut longest, mut since) = (Duration::ZERO, None);
    loop {
        let is_current = matches!(
            &*status.borrow_and_update(),
            FolderStatus::Running { current: true, .. }
        );
        let now = m.clock.instant();
        let began = *since.get_or_insert(now);
        longest = longest.max(now - began);
        if is_current {
            since = None;
        }
        tokio::select! {
            changed = status.changed() => changed.unwrap(),
            () = m.clock.sleep_until(ends) => return longest.max(since.map_or(Duration::ZERO, |at| ends - at)),
        }
    }
}

/// A large file that a program writes to all day, as a log is. It keeps the folder from being
/// current, and so the home from moving, for a minute at most. After that the table has a
/// version of it again and again.
#[test]
fn a_large_file_that_never_rests_holds_the_folder_up_only_once() {
    // A read of the file fits between two writes, as on a real disk. Any latency is rounded up
    // to 1 ms for each of its 136 pieces.
    let cfg = StorageConfig {
        max_latency_us: 0,
        ..StorageConfig::default()
    };
    for every_ms in [200, 1_500] {
        block_on(60, async {
            let m = Machine::new(&cfg, 60);
            let folder = m.open().await;
            folder.wait_scan_current().await.unwrap();
            let write = async {
                let mut byte = 0_u8;
                loop {
                    byte = byte.wrapping_add(1);
                    m.write("log", &vec![byte; 17 << 20]);
                    m.sleep(Duration::from_millis(every_ms)).await;
                }
            };
            let look = async {
                m.sleep(Duration::from_secs(62)).await;
                let first = table(&folder).await.unwrap()["log"].clone();
                let longest = longest_not_current(&m, &folder, Duration::from_secs(60)).await;
                assert!(
                    longest < Duration::from_millis(500),
                    "a write every {every_ms} ms: not current for {longest:?}"
                );
                assert_ne!(table(&folder).await.unwrap()["log"], first);
            };
            tokio::select! {
                () = write => {}
                () = look => {}
            }
            folder.close().await.unwrap();
            m.all_tasks_end().await;
        });
    }
}

/// Whoever waits for a large file has it read at once. Once nobody waits any more, the folder
/// again reads it only when it rests.
#[test]
fn a_dropped_wait_does_not_keep_a_large_file_read() {
    block_on(64, async {
        let m = Machine::new(&StorageConfig::default(), 64);
        let folder = m.open().await;
        folder.wait_scan_current().await.unwrap();
        // It is written faster than it can be read here, so no wait ends.
        let write = async {
            for i in 0..250 {
                m.write("large", &vec![i; 17 << 20]);
                m.sleep(Duration::from_millis(10)).await;
            }
        };
        let give_up = async {
            m.sleep(Duration::from_millis(500)).await;
            assert!(m.st.bytes_read() < 1 << 20);
            tokio::select! {
                _ = folder.wait_scan_current() => panic!("the file rests"),
                () = m.sleep(Duration::from_millis(500)) => {}
            }
            // What it reads now, it still reads to the end.
            m.sleep(Duration::from_millis(500)).await;
            let read = m.st.bytes_read();
            assert!(read > 17 << 20);
            m.sleep(Duration::from_secs(1)).await;
            assert!(m.st.bytes_read() - read < 1 << 20);
        };
        tokio::join!(write, give_up);
        folder.close().await.unwrap();
        m.all_tasks_end().await;
    });
}

/// The clock was wrong when the file was written, and somebody has put it right.
#[test]
fn a_large_file_from_the_future_is_in_the_table_after_a_minute() {
    block_on(61, async {
        let m = Machine::new(&StorageConfig::default(), 61);
        let folder = m.open().await;
        folder.wait_scan_current().await.unwrap();
        let asked = m.clock.instant();
        m.write("a", &vec![1; 17 << 20]);
        m.clock.jump(-3_600_000);
        is_current(&folder).await;
        let took = m.clock.instant() - asked;
        assert!(took < Duration::from_secs(62), "{took:?}");
        assert_eq!(table(&folder).await.unwrap(), kinds(&m.tree()));
        folder.close().await.unwrap();
        m.all_tasks_end().await;
    });
}

/// Nobody is writing to a large file that is moved. If its old name were gone before the new
/// one is there, the other machines would delete it, and then have to be sent it again. A
/// camera or another machine may have given it a time in the future.
#[test]
fn a_large_file_that_is_moved_is_never_gone() {
    for from_the_future in [false, true] {
        block_on(62, async {
            let m = Machine::new(&StorageConfig::default(), 62);
            m.write("a", &vec![1; 17 << 20]);
            if from_the_future {
                let time = m.clock.now() + Duration::from_secs(3_600);
                m.st.user_set_mtime(&Path::new(FOLDER).join("a"), time)
                    .unwrap();
            }
            let folder = m.open().await;
            m.sleep(Duration::from_secs(5)).await;
            m.rename("a", "b");
            let mut status = folder.status();
            loop {
                status.changed().await.unwrap();
                let rows = table(&folder).await.unwrap();
                assert!(
                    rows.contains_key("a") || rows.contains_key("b"),
                    "from the future: {from_the_future}"
                );
                if rows == kinds(&m.tree()) {
                    break;
                }
            }
            folder.close().await.unwrap();
            m.all_tasks_end().await;
        });
    }
}

/// A write that leaves the size as it was, by a program that then sets the old time again.
#[test]
fn a_write_that_shows_only_in_the_ctime_is_found() {
    for (size, asks) in [
        (100, true),
        (100, false),
        (17 << 20, true),
        (17 << 20, false),
    ] {
        for after_ms in [0, 50, 150, 500, 1_100, 3_000] {
            block_on(63, async {
                let m = Machine::new(&StorageConfig::default(), 63);
                let folder = m.open().await;
                folder.wait_scan_current().await.unwrap();
                m.write("a", &vec![1; size]);
                let time = m.clock.now();
                m.sleep(Duration::from_millis(after_ms)).await;
                m.write("a", &vec![2; size]);
                let at = Path::new(FOLDER).join("a");
                m.st.user_set_mtime(&at, time).unwrap();
                if asks {
                    folder.wait_scan_current().await.unwrap();
                } else {
                    is_current(&folder).await;
                }
                assert_eq!(
                    table(&folder).await.unwrap(),
                    kinds(&m.tree()),
                    "{size} bytes, {after_ms} ms after the write before it, asks: {asks}"
                );
                folder.close().await.unwrap();
                m.all_tasks_end().await;
            });
        }
    }
}
