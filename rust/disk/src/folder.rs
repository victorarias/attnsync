//! One synced folder on this machine.
//!
//! A single task owns the table, the watcher and every change to the folder.
//! Callers hand it jobs and it runs them one at a time, or together if they are
//! leaf writes of the same kind (creates, replaces or deletes), so a scan and an
//! apply never overlap, and a caller that gives up does not leave a disk change
//! running beside the next one. Only staging runs outside the task.
//!
//! The task scans when the watcher reports a change, after every apply, and
//! once an hour. It hears of a change also while it does something else
//! ([`Ear`]). It announces every scan. A file that never rests holds back only
//! the claim that the table is up to date ([`FolderStatus::Running::current`]).
//!
//! A row whose entry is gone is the one thing a scan does not record at once
//! ([`Missing`]): the entry may be about to come back, and a delete reaches
//! every other machine.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::convert::Infallible;
use std::fmt;
use std::future::Future;
use std::io;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, SystemTime};

use parking_lot::Mutex;

use attnsync_clock::{Clock, Instant, Random};
use attnsync_kernel::MachineTag;
use attnsync_store::{
    AcceptedOp, AgreedBatch, AgreedRow, AgreedStamp, AgreedTermMode, EntryKind, FolderMeta, Frozen,
    NfcPath, NotedOffer, PathRow, Role, Store, StoreError, catch_in, panic_message,
};
use tokio::sync::{Notify, mpsc, oneshot, watch};
use tokio::task::JoinHandle;
use tokio_util::sync::{CancellationToken, DropGuard};
use tokio_util::task::TaskTracker;

use crate::scan::{is_in_scope, scope_key};
use crate::{
    ApplyMeta, Disk, DiskFile, FileType, FollowDir, FsBehavior, IgnoreList, NameError, NewFile,
    RACY_WINDOW, ScanError, ScanOptions, ScanReport, StageAllocator, StageWriter, StagedContent,
    SwapContext, SwapError, SwapHook, SwapOutcome, TrashConfig, Watch, WatchEvent, WriteItem,
    apply_conflict_copy, apply_create, apply_create_dir, apply_delete, apply_delete_dir,
    apply_rename_case, apply_replace, apply_writes, check_folder_health, fallback_trash_dir,
    prune_folder_trash, recover_intents, scan_full, scan_scoped, settle_pending,
};

/// How often the whole folder is scanned without being told of a change. It
/// finds what a watcher missed (design v6, kept from the Go engine).
pub const RESCAN_EVERY: Duration = Duration::from_secs(3600);

/// How long changes gather before a scan looks at them, and how long a row's
/// entry must be gone before the table says so ([`Missing`]). An editor that
/// moves the old file away and writes the new one leaves the name free in
/// between: 0.9 ms (p50), 3.2 ms (p99) and 70 ms at most in 2,000 saves with an
/// fsync on btrfs under load 30. The price is that others hear of a save 100 ms
/// later, and of a delete 200 ms later.
const WATCH_DELAY: Duration = Duration::from_millis(100);

/// Once more rows than this have gone missing, the deletes wait for
/// [`MASS_DELETE_DELAY`]. This is a judgment, not a measurement. It is about how
/// many false deletes one silence at the start of an `rm -rf` of the whole folder
/// can cost, against how many files a person deletes at once and expects to see
/// gone elsewhere.
const FEW_DELETES: usize = 10;

/// Many rows gone may be the start of an `rm -rf` of the whole folder. This
/// outlasts every silence in it, until the marker goes too and the folder stops.
/// The longest is in ignored folders, which nobody watches: the Notebook has
/// 11,294 files in them. To delete those took 9.2 s at most in 20 runs on btrfs
/// at load 34, and 12.5 s at load 64. An ignored folder that takes longer than
/// this, before the marker's turn comes, still costs the rows that are gone.
///
/// The price is that others hear of a mass delete, and of the old names of a
/// large folder that moved, that much later. Until then the table is not current,
/// and [`LocalFolder::wait_scan_current`] waits.
const MASS_DELETE_DELAY: Duration = Duration::from_secs(20);

/// How long the scans of what changed wait for the end of the writes to a large file, see
/// [`Writing`]. A judgment, not a measurement: a file of 1 GiB that was copied here took
/// 2.6 s, so most copies end long before, and it is the longest that a program that never
/// stops writing keeps the folder from being current. After it, such a file is read after
/// each write, as a small one is.
const MAX_WAIT: Duration = Duration::from_secs(60);

/// How many leaf writes of the same kind (creates, replaces, or deletes) go to their paths
/// together. A save of a person or a home freeze waits until they are through, and none of
/// them has its row recorded before that.
///
/// So this also says how many files a crash can leave without their updated row:
/// - **New files and edits (replaces):** if a person edits or chmods a file in place before
///   the next start, recovery knows it by its inode number and treats the change as an edit on
///   top of what arrived. If they save over it by rename, delete it, or move it before the next
///   start, recovery says that it never came: a save by rename can become a conflict copy, and
///   what was deleted or moved comes back at its old path (a moved copy stays at its new path).
/// - **Deletes:** if a person saves a new file at a deleted path before the next start and the
///   old file is still in stage, recovery trashes the old file and finishes the delete so the
///   next scan picks up the new file cleanly; if the old file was already trashed, recovery
///   clears the intent (`TargetChanged`) and keeps the new file, which re-offers to the home.
///
/// Nothing of a person's is lost in any case. The simulation excuses that for `NOTED` (200 ms,
/// `handling.rs`), so a green run is no proof that it does not happen.
///
/// Receipt (2026-12-28, btrfs, a first copy of 46,000 small files, beside another program that
/// syncs all the time): 99 of 100 batches took 44 ms at most, and a save was at the other
/// machine after 1.7 s at most. With 32 it waited as long, for 5% less CPU. The longest batch
/// took 190 to 1,300 ms in nearly every run, whatever the size, when the disk did not answer.
/// With one file at a time it was 430 and 690 ms.
/// Receipt (2026-12-30, btrfs, 300 replaces in 25 folders and 2,000 deletes in 200 folders,
/// alone and beside a 1 MiB fsync writer): B=16 sits at the knee (23 to 35 ms median batch,
/// 26 to 88 ms p99; replaces 2.27/6.13 s -> 0.42/0.46 s, deletes 8.31/13.97 s -> 1.89/4.57 s);
/// B=32 saves 0.12 syncs/file while doubling median wait to 27 to 52 ms (p99 up to 781 ms).
const MAX_TOGETHER: usize = 16;

/// Accepted changes remembered for each outpost, so that one whose answer got
/// lost can ask again. It bounds how many changes an outpost may have sent
/// without an answer: the home must not have forgotten any of them. Each is one
/// row.
pub const ACCEPTED_KEEP_LAST: usize = 64;

/// What the watcher holds of the changes that were made before somebody asked.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Heard {
    All,
    /// It does not even hear of a file that the engine makes.
    Nothing,
    Maybe,
}

/// Tripwire for [`Watch::barrier`], whose own docs hold the measurement:
/// 60 ms was the slowest of 30 on btrfs.
const BARRIER_DEADLINE: Duration = Duration::from_secs(5);

/// How long after an audit a report can still come in before what it found is an error. The
/// system shows a change a moment before it reports it, and a program can be paused between
/// the two. So the barrier can overtake the report of a file that is being written. The
/// longest that this took was 109 ms, with 48 threads on 4 cores, btrfs, Linux 7.3, 9,600
/// writes. An error that comes once an hour can wait much longer than that.
const LATE_REPORTS: Duration = Duration::from_secs(10);

/// In `.attn`: which folder this is, wherever it is moved or copied to.
const ID_FILE: &str = "folder-id";

#[derive(Clone, Debug)]
pub struct FolderConfig {
    pub root: PathBuf,
    /// Relative to `root`. Without it the folder does not open, and stops.
    pub marker: PathBuf,
    /// The folder's table, outside `root`. Its directory must exist.
    pub database: PathBuf,
    pub trash: TrashConfig,
    /// [`RESCAN_EVERY`], but in tests. If the next scan begins before [`LATE_REPORTS`] is over,
    /// nobody hears what the watcher missed.
    pub rescan_every: Duration,
    pub ignores: IgnoreList,
    pub machine: MachineTag,
    /// The role of this machine. The folder does not open with the table of another role.
    pub role: Role,
    /// At a home: the term of the engine before this one, see [`Store::begin_term`].
    pub after: Option<String>,
    pub random: Random,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FolderStatus {
    Running {
        /// The table's counter after the last scan.
        counter: u64,
        /// The counter after the last scan that found something else than the table said: a
        /// person changed it. What the engine writes moves `counter` only, because it puts
        /// that into the table itself.
        changed_at: u64,
        /// Rises with every scan.
        scan_gen: u64,
        /// Nothing is known to have changed since that scan, and no delete waits
        /// to be recorded.
        current: bool,
        name_errors: Vec<NameError>,
        unreadable_paths: Vec<NfcPath>,
        /// Files that the table has no row for, because they changed while they were read.
        /// The next scan reads them again.
        without_row: Vec<NfcPath>,
        /// The watcher may miss changes. The hourly scan still finds them.
        watch_degraded: Option<String>,
        /// Why the last clean-up of the trash failed.
        trash_error: Option<String>,
        /// What the last hourly scan found and the watcher had not reported.
        unnoticed: Option<Unnoticed>,
    },
    /// The table is closed. Opening the folder again recovers it.
    Stopped { reason: String },
}

/// Entries that were not what the table said, although it was said to be up to date. The
/// scan that finds them puts them into the table like any other change: a person may have
/// made them, and the watcher lost the news. One that the watcher reports within
/// [`LATE_REPORTS`] is not among them, also when it reports another change of that entry.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Unnoticed {
    pub found_at: SystemTime,
    pub count: usize,
    /// The first [`NAMED`] of them.
    pub paths: Vec<NfcPath>,
}

/// A person starts with the first few. A watcher that hears nothing can miss every file.
const NAMED: usize = 100;

#[derive(Debug)]
pub enum FolderError {
    Swap(SwapError),
    OtherFolder(OtherFolder),
    /// The table is the one of a machine with this role. Nothing has been touched.
    OtherRole(Role),
    /// The folder stopped, now or before the call.
    Stopped(String),
    /// Its task panicked, and this is what the panic said.
    Panicked(String),
}

impl fmt::Display for FolderError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            FolderError::Swap(e) => write!(f, "{e}"),
            FolderError::OtherFolder(e) => write!(f, "{e}"),
            FolderError::OtherRole(role) => write!(f, "the folder's table is the one of {role}"),
            FolderError::Stopped(reason) => write!(f, "the folder stopped: {reason}"),
            FolderError::Panicked(why) => write!(f, "the folder stopped: it panicked: {why}"),
        }
    }
}

impl std::error::Error for FolderError {}

impl<E: Into<SwapError>> From<E> for FolderError {
    fn from(e: E) -> Self {
        FolderError::Swap(e.into())
    }
}

/// The folder at the root is not the one in the table: another one was put
/// there, or its `.attn` is gone. To the table, everything in it would look
/// deleted.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OtherFolder {
    pub root: PathBuf,
}

impl fmt::Display for OtherFolder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{} is not the folder that its table describes: .attn/{ID_FILE} is missing or \
             names another one. Put the folder back, or delete the table: the files are then \
             compared by content, and none is lost",
            self.root.display()
        )
    }
}

/// The table after a scan: every change made before the call that returned it is
/// in there.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ScanCurrent {
    pub counter: u64,
    pub scan_gen: u64,
}

/// Where the folder keeps things, fixed while it is open.
struct Place {
    root: PathBuf,
    marker_abs: PathBuf,
    stage_dir: PathBuf,
    trash: TrashConfig,
    rescan_every: Duration,
    fs_behavior: FsBehavior,
    ignores: IgnoreList,
    machine: MachineTag,
    /// What [`ID_FILE`] and the table hold.
    id: String,
    stage_alloc: StageAllocator,
    hook: Option<Arc<dyn SwapHook>>,
    /// Ends the task, once an apply that has begun its change is through.
    stop: CancellationToken,
}

impl Place {
    fn swap_context(&self) -> SwapContext<'_> {
        SwapContext {
            root: &self.root,
            stage_dir: &self.stage_dir,
            marker_abs: &self.marker_abs,
            trash_dir: &self.trash.dir,
            fs_behavior: self.fs_behavior,
            ignores: &self.ignores,
            machine: &self.machine,
            stage_alloc: &self.stage_alloc,
            accepted_keep_last: ACCEPTED_KEEP_LAST,
            hook: self.hook.as_deref(),
            cancel: &self.stop,
        }
    }

    /// Adds what a change of `abs` can mean for the table.
    fn note(&self, abs: &Path, changed: &mut Changed) {
        let rel = match abs.strip_prefix(&self.root) {
            // Every scan checks the marker first.
            Ok(rel) if abs != self.marker_abs => rel,
            _ => {
                changed.all = true;
                return;
            }
        };
        // A name the table cannot hold is reported by its folder.
        match rel
            .ancestors()
            .find_map(|p| NfcPath::normalize(p.to_str()?).ok())
        {
            Some(path)
                if self
                    .ignores
                    .is_ignored_path(path.as_str(), self.fs_behavior) => {}
            Some(path) => drop(changed.paths.insert(path)),
            None => changed.all = true,
        }
    }
}

type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;
type Call<D, C> = Box<dyn for<'a> FnOnce(&'a mut Actor<D, C>) -> BoxFuture<'a, Step> + Send>;
type Reply<T = SwapOutcome> = oneshot::Sender<Result<T, SwapError>>;

enum Job<D: Disk, C: Clock> {
    /// Leaf writes of the same kind waiting one behind the other go together.
    Write(Box<(WriteItem, Reply)>),
    Call(Call<D, C>),
}

/// What a turn of the task means for the folder: it goes on, or stops.
type Step = Result<(), Stop>;

enum Stop {
    /// Someone asked for it.
    Asked,
    Failed(String),
}

impl<E: Into<SwapError>> From<E> for Stop {
    fn from(e: E) -> Self {
        match e.into() {
            SwapError::Store(StoreError::Cancelled) => Stop::Asked,
            e => Stop::Failed(e.to_string()),
        }
    }
}

impl From<OtherFolder> for Stop {
    fn from(e: OtherFolder) -> Self {
        Stop::Failed(e.to_string())
    }
}

/// Awaits `work` and, when asked to stop, ends its use of the table. An apply is
/// never awaited in here, so it can finish what it began.
async fn stoppable<T>(
    stop: &CancellationToken,
    table: &CancellationToken,
    work: impl Future<Output = T>,
) -> T {
    tokio::pin!(work);
    tokio::select! {
        done = &mut work => return done,
        () = stop.cancelled() => table.cancel(),
    }
    work.await
}

pub struct LocalFolder<D: Disk, C: Clock> {
    disk: D,
    clock: C,
    place: Arc<Place>,
    jobs: mpsc::Sender<Job<D, C>>,
    status: watch::Receiver<FolderStatus>,
    panicked: Arc<OnceLock<String>>,
    task: JoinHandle<Step>,
    stop: DropGuard,
}

impl<D: Disk, C: Clock> LocalFolder<D, C> {
    /// Recovers the folder and starts its task. The task starts the watcher and
    /// scans the whole folder before it takes the first job.
    ///
    /// The task ends when `cancel` is cancelled or the folder is dropped.
    /// Everything it holds is free once `tracker` is empty.
    pub async fn open(
        disk: D,
        clock: C,
        cfg: FolderConfig,
        tracker: &TaskTracker,
        cancel: CancellationToken,
    ) -> Result<Self, FolderError> {
        Self::open_with_hook(disk, clock, cfg, None, tracker, cancel).await
    }

    /// [`Self::open`] with a hook at every [`crate::CrashPoint`], for the
    /// tests that race or kill the engine on a real disk.
    pub async fn open_with_hook(
        disk: D,
        clock: C,
        cfg: FolderConfig,
        hook: Option<Arc<dyn SwapHook>>,
        tracker: &TaskTracker,
        cancel: CancellationToken,
    ) -> Result<Self, FolderError> {
        let root = disk.resolve_root(&cfg.root).await?;
        let marker_abs = root.join(&cfg.marker);
        check_folder_health(&disk, &root, &marker_abs).await?;

        let trash = TrashConfig {
            dir: trash_dir(&disk, &cfg.trash.dir).await,
            ..cfg.trash
        };
        let attn = root.join(".attn");
        if trash.dir.starts_with(&root) && !trash.dir.starts_with(&attn) {
            return Err(StoreError::InvalidArgument(format!(
                "the trash {} is inside the folder and would sync",
                trash.dir.display()
            ))
            .into());
        }

        let stop = cancel.child_token();
        let table_stop = CancellationToken::new();
        let database = resolve_file(&disk, &cfg.database).await?;
        let store = Store::open_tracked(
            &database,
            disk.db_backend(),
            cfg.role,
            table_stop.clone(),
            tracker,
        );
        let store = stoppable(&stop, &table_stop, store).await?;
        let ready = async {
            let role = store.meta().await?.role;
            // A home that has frozen is an outpost of the next one.
            let fits = role == cfg.role || (role == Role::Frozen && cfg.role == Role::Outpost);
            if !fits {
                return Err(FolderError::OtherRole(role));
            }
            let id = folder_id(&disk, &root, &store, &cfg.random).await?;

            let stage_dir = attn.join("stage");
            // Nobody else reads what is in progress, or what came from a folder
            // that they could not read.
            make_private_dir(&disk, &stage_dir).await?;
            make_private_dir(&disk, &fallback_trash_dir(&root)).await?;
            // The stage holds the only copy of what a swap took out, so its own
            // name must survive a power loss.
            disk.sync_dir(&attn).await?;
            disk.sync_dir(&root).await?;
            store.set_folder_id(&id).await?;

            let place = Place {
                fs_behavior: disk.fs_behavior(&attn).await?,
                root,
                marker_abs,
                stage_dir,
                trash,
                rescan_every: cfg.rescan_every,
                ignores: cfg.ignores,
                machine: cfg.machine,
                id,
                stage_alloc: StageAllocator::new(cfg.random.next()),
                hook,
                stop: stop.clone(),
            };
            if role == Role::Home {
                // The term before ends where the table stands now. What recovery and the
                // scan add is news of this opening: if the table is from a backup, others
                // may have agreed on something else at the same counter.
                let term = format!("{:032x}", cfg.random.next());
                store.begin_term(term, cfg.after).await?;
            }
            recover_intents(&disk, &clock, &store, &place.swap_context()).await?;
            Ok((Arc::new(place), store.meta().await?.counter))
        };
        let (place, counter) = match stoppable(&stop, &table_stop, ready).await {
            Ok(ready) => ready,
            Err(e) => {
                // So that whoever opens the folder again finds the table free.
                let _ = store.close().await;
                return Err(e);
            }
        };

        let (status_tx, status) = watch::channel(FolderStatus::Running {
            counter,
            changed_at: counter,
            scan_gen: 0,
            current: false,
            name_errors: Vec::new(),
            unreadable_paths: Vec::new(),
            without_row: Vec::new(),
            watch_degraded: None,
            trash_error: None,
            unnoticed: None,
        });
        // More callers than this wait until their job has a place, and then for its answer.
        let (jobs, jobs_rx) = mpsc::channel(MAX_TOGETHER);
        let now = clock.instant();
        let ear = Ear {
            place: place.clone(),
            watch: watch::Sender::new(Err("not started".into())),
            status: status_tx.clone(),
            news: Mutex::default(),
            arrived: Notify::new(),
        };
        let actor = Actor {
            disk: disk.clone(),
            clock: clock.clone(),
            store,
            table_stop,
            ear: Arc::new(ear),
            root: None,
            watched_root: None,
            place: place.clone(),
            status: status_tx,
            changed: Changed::default(),
            missing: Missing::default(),
            writing: Writing::default(),
            scan_at: None,
            rescan_at: now,
            audit: None,
            unsettled: false,
            waiting: Vec::new(),
        };
        let panicked = Arc::new(OnceLock::new());
        let (panics, told) = (panicked.clone(), actor.status.clone());
        let task = tracker.spawn(async move {
            let done = catch_in(actor.run(jobs_rx)).await;
            done.unwrap_or_else(|panic| {
                let why = panic_message(&*panic).to_owned();
                // Before the last sender of the status goes: whoever sees that asks why.
                let _ = panics.set(why.clone());
                drop(told);
                Err(Stop::Failed(format!("it panicked: {why}")))
            })
        });
        Ok(Self {
            disk,
            clock,
            place,
            jobs,
            status,
            panicked,
            task,
            stop: stop.drop_guard(),
        })
    }

    pub fn status(&self) -> watch::Receiver<FolderStatus> {
        self.status.clone()
    }

    /// What the panic said that ended the folder's task. Then `status` has no sender any more.
    pub fn panicked(&self) -> Option<&str> {
        self.panicked.get().map(String::as_str)
    }

    pub fn fs_behavior(&self) -> FsBehavior {
        self.place.fs_behavior
    }

    /// The folder's root, with symlinks resolved.
    pub fn root(&self) -> &Path {
        &self.place.root
    }

    /// Starts a file in the stage. It does not wait for the task, so downloads
    /// run beside scans and applies.
    pub async fn begin_stage(&self, expected_size: u64) -> Result<StageWriter<D>, FolderError> {
        Ok(StageWriter::begin(
            self.disk.clone(),
            self.place.stage_dir.clone(),
            &self.place.stage_alloc,
            expected_size,
        )
        .await?)
    }

    /// Waits until the table holds every change made before this call, deletes
    /// included. Later changes do not keep it waiting. A file that changes every
    /// time it is read does.
    ///
    /// Three kinds of change it cannot know of, because the system does not report
    /// them: a write through an open `mmap`, for each other hard link of a file a
    /// write through this one, and on macOS a write to a file until the program
    /// closes it. The next scan of that name finds them, at the latest the hourly
    /// one, which then says that "in sync" was not true ([`Unnoticed`]).
    pub async fn wait_scan_current(&self) -> Result<ScanCurrent, FolderError> {
        self.wait_scan(None).await
    }

    /// The same for what is at `path` and below it. No other file keeps it waiting.
    pub async fn wait_scan_of(&self, path: NfcPath) -> Result<ScanCurrent, FolderError> {
        self.wait_scan(Some(path)).await
    }

    async fn wait_scan(&self, path: Option<NfcPath>) -> Result<ScanCurrent, FolderError> {
        let (tx, rx) = oneshot::channel();
        let call: Call<D, C> = Box::new(move |a| Box::pin(a.wait_current(path, tx)));
        self.send(Job::Call(call)).await?;
        match rx.await {
            Ok(now_current) => Ok(now_current),
            Err(_) => Err(self.stopped().await),
        }
    }

    /// The table: its meta, its rows and the agreed rows, from one read.
    pub async fn snapshot(
        &self,
    ) -> Result<(FolderMeta, Vec<PathRow>, Vec<AgreedRow>), FolderError> {
        self.with_store(|s| Box::pin(s.full_snapshot())).await
    }

    /// The same, and when the read began. Before that, it can wait for a scan.
    pub async fn timed_snapshot(
        &self,
    ) -> Result<(Instant, FolderMeta, Vec<PathRow>, Vec<AgreedRow>), FolderError> {
        let clock = self.clock.clone();
        self.with_store(move |s| {
            Box::pin(async move {
                let began = clock.instant();
                let (meta, rows, agreed) = s.full_snapshot().await?;
                Ok((began, meta, rows, agreed))
            })
        })
        .await
    }

    pub async fn apply_replace(
        &self,
        path: NfcPath,
        expected: EntryKind,
        content: StagedContent,
        meta: ApplyMeta,
    ) -> Result<SwapOutcome, FolderError> {
        if expected != EntryKind::Folder && !matches!(content, StagedContent::Folder) {
            let (tx, rx) = oneshot::channel();
            let item = WriteItem::Replace {
                path,
                expected,
                content,
                meta,
            };
            self.send(Job::Write(Box::new((item, tx)))).await?;
            return self.answer(rx).await;
        }
        self.apply([path.clone()], move |a, ctx| {
            Box::pin(async move {
                apply_replace(
                    &a.disk, &a.clock, &a.store, &ctx, path, expected, content, meta,
                )
                .await
            })
        })
        .await
    }

    pub async fn apply_create(
        &self,
        path: NfcPath,
        content: StagedContent,
        meta: ApplyMeta,
    ) -> Result<SwapOutcome, FolderError> {
        let (tx, rx) = oneshot::channel();
        let file = NewFile {
            path,
            content,
            meta,
        };
        self.send(Job::Write(Box::new((WriteItem::Create(file), tx))))
            .await?;
        self.answer(rx).await
    }

    pub async fn apply_create_dir(
        &self,
        path: NfcPath,
        meta: ApplyMeta,
    ) -> Result<SwapOutcome, FolderError> {
        self.apply([path.clone()], move |a, ctx| {
            Box::pin(async move {
                apply_create_dir(&a.disk, &a.clock, &a.store, &ctx, path, meta).await
            })
        })
        .await
    }

    pub async fn apply_delete(
        &self,
        path: NfcPath,
        expected: EntryKind,
        meta: ApplyMeta,
    ) -> Result<SwapOutcome, FolderError> {
        if expected != EntryKind::Folder {
            let (tx, rx) = oneshot::channel();
            let item = WriteItem::Delete {
                path,
                expected,
                meta,
            };
            self.send(Job::Write(Box::new((item, tx)))).await?;
            return self.answer(rx).await;
        }
        self.apply([path.clone()], move |a, ctx| {
            Box::pin(async move {
                apply_delete(&a.disk, &a.clock, &a.store, &ctx, path, expected, meta).await
            })
        })
        .await
    }

    pub async fn apply_delete_dir(
        &self,
        path: NfcPath,
        meta: ApplyMeta,
    ) -> Result<SwapOutcome, FolderError> {
        self.apply([path.clone()], move |a, ctx| {
            Box::pin(async move {
                apply_delete_dir(&a.disk, &a.clock, &a.store, &ctx, path, meta).await
            })
        })
        .await
    }

    pub async fn apply_rename_case(
        &self,
        from: NfcPath,
        to: NfcPath,
        agreed_from: Option<NfcPath>,
        meta: ApplyMeta,
    ) -> Result<SwapOutcome, FolderError> {
        self.apply([to.clone()], move |a, ctx| {
            Box::pin(async move {
                apply_rename_case(
                    &a.disk,
                    &a.clock,
                    &a.store,
                    &ctx,
                    from,
                    to,
                    agreed_from,
                    meta,
                )
                .await
            })
        })
        .await
    }

    /// Moves what is at `from` aside, and puts `instead` there. The two are one job, so
    /// no caller that goes away leaves the name empty.
    pub async fn apply_conflict_copy(
        &self,
        from: NfcPath,
        to: NfcPath,
        expected: EntryKind,
        instead: Option<StagedContent>,
        meta: ApplyMeta,
    ) -> Result<SwapOutcome, FolderError> {
        self.apply([from.clone(), to.clone()], move |a, ctx| {
            Box::pin(async move {
                let (disk, clock, store) = (&a.disk, &a.clock, &a.store);
                let (name, how) = (from.clone(), meta.clone());
                let moved =
                    apply_conflict_copy(disk, clock, store, &ctx, from, to, expected, how).await?;
                match instead {
                    Some(new) if matches!(moved, SwapOutcome::Applied { .. }) => match new {
                        StagedContent::Folder => {
                            apply_create_dir(disk, clock, store, &ctx, name, meta).await
                        }
                        new => apply_create(disk, clock, store, &ctx, name, new, meta).await,
                    },
                    _ => Ok(moved),
                }
            })
        })
        .await
    }

    pub async fn switch_agreed_term(
        &self,
        new_term: String,
        initial_counter: u64,
        mode: AgreedTermMode,
    ) -> Result<FolderMeta, FolderError> {
        self.with_store(move |s| Box::pin(s.switch_agreed_term(new_term, initial_counter, mode)))
            .await
    }

    /// See [`Store::begin_agreed`].
    pub async fn begin_agreed(
        &self,
        term: String,
        rows: Vec<AgreedRow>,
    ) -> Result<(), FolderError> {
        self.with_store(move |s| Box::pin(s.begin_agreed(term, rows)))
            .await
    }

    pub async fn record_agreed_batch(&self, batch: AgreedBatch) -> Result<(), FolderError> {
        self.with_store(move |s| Box::pin(s.record_agreed_batch(batch)))
            .await
    }

    pub async fn note_offers(&self, offers: Vec<NotedOffer>) -> Result<(), FolderError> {
        self.with_store(move |s| Box::pin(s.note_offers(offers)))
            .await
    }

    pub async fn list_offers(&self) -> Result<Vec<NotedOffer>, FolderError> {
        self.with_store(|s| Box::pin(s.list_offers())).await
    }

    pub async fn settle_offers(
        &self,
        accepted: Vec<u64>,
        refused: Vec<u64>,
        stamp: AgreedStamp,
    ) -> Result<(), FolderError> {
        self.with_store(move |s| Box::pin(s.settle_offers(accepted, refused, stamp)))
            .await
    }

    pub async fn list_accepted(
        &self,
        outpost: String,
        op_ids: Vec<u64>,
    ) -> Result<Vec<AcceptedOp>, FolderError> {
        self.with_store(move |s| Box::pin(async move { s.list_accepted(&outpost, &op_ids).await }))
            .await
    }

    pub async fn list_conflicts(&self) -> Result<Vec<(NfcPath, Option<NfcPath>)>, FolderError> {
        self.with_store(|s| Box::pin(s.list_conflicts())).await
    }

    pub async fn trusts(&self, term: String, counter: u64) -> Result<bool, FolderError> {
        self.with_store(move |s| Box::pin(async move { s.trusts(&term, counter).await }))
            .await
    }

    /// Stops the task and closes the table, so the folder can open again at
    /// once. A scan ends where it is. An apply that has begun its change
    /// finishes it.
    pub async fn close(self) -> Result<(), FolderError> {
        drop(self.stop);
        match self.task.await {
            Ok(Ok(()) | Err(Stop::Asked)) => Ok(()),
            Ok(Err(Stop::Failed(reason))) => Err(FolderError::Stopped(reason)),
            Err(e) => Err(FolderError::Stopped(e.to_string())),
        }
    }

    /// `paths` are those that `op` may change.
    async fn apply<F, const N: usize>(
        &self,
        paths: [NfcPath; N],
        op: F,
    ) -> Result<SwapOutcome, FolderError>
    where
        F: for<'a> FnOnce(
                &'a Actor<D, C>,
                SwapContext<'a>,
            ) -> BoxFuture<'a, Result<SwapOutcome, SwapError>>
            + Send
            + 'static,
    {
        self.ask(move |a, tx| {
            Box::pin(async move {
                a.ready().await?;
                let place = a.place.clone();
                // Before the change: from then on the table is behind the disk, and
                // nobody may take it for current.
                for path in paths {
                    a.mark(path);
                }
                let done = op(a, place.swap_context()).await;
                a.unsettled = done.is_err();
                a.answer(tx, done)
            })
        })
        .await
    }

    /// Runs `call` in its turn, if somebody still waits for the answer then. Whoever gave up
    /// may want something else by now.
    async fn ask<T, F>(&self, call: F) -> Result<T, FolderError>
    where
        T: Send + 'static,
        F: for<'a> FnOnce(&'a mut Actor<D, C>, Reply<T>) -> BoxFuture<'a, Step> + Send + 'static,
    {
        let (tx, rx) = oneshot::channel();
        let call: Call<D, C> = Box::new(move |a| {
            if tx.is_closed() {
                return Box::pin(std::future::ready(Ok(())));
            }
            call(a, tx)
        });
        self.send(Job::Call(call)).await?;
        self.answer(rx).await
    }

    async fn answer<T>(
        &self,
        reply: oneshot::Receiver<Result<T, SwapError>>,
    ) -> Result<T, FolderError> {
        match reply.await {
            Ok(done) => Ok(done?),
            Err(_) => Err(self.stopped().await),
        }
    }

    /// Ends the home's role, if the table is still at the counter `at`, and with it the
    /// folder's task. `agreed` is what this home and the next one both have then. None if the
    /// table has changed since. After an error the role may have ended or not: the table says.
    pub async fn freeze(
        &self,
        at: u64,
        agreed: Vec<AgreedRow>,
        proof: Vec<u8>,
    ) -> Result<Option<Frozen>, FolderError> {
        self.ask(move |a, tx| {
            Box::pin(async move {
                a.ready().await?;
                let done = a.store.freeze(at, agreed, proof).await;
                let done = done.map_err(SwapError::Store);
                let has_ended = matches!(done, Ok(Some(_)));
                a.answer(tx, done)?;
                if has_ended {
                    return Err(Stop::Failed("the home moves to another machine".into()));
                }
                Ok(())
            })
        })
        .await
    }

    async fn with_store<T, F>(&self, call: F) -> Result<T, FolderError>
    where
        T: Send + 'static,
        F: for<'a> FnOnce(&'a Store) -> BoxFuture<'a, Result<T, StoreError>> + Send + 'static,
    {
        self.ask(move |a, tx| {
            Box::pin(async move {
                a.ready().await?;
                let done = call(&a.store).await.map_err(SwapError::Store);
                a.answer(tx, done)
            })
        })
        .await
    }

    async fn send(&self, job: Job<D, C>) -> Result<(), FolderError> {
        match self.jobs.send(job).await {
            Ok(()) => Ok(()),
            Err(_) => Err(self.stopped().await),
        }
    }

    /// The task dropped a call. It says why once the table is closed.
    async fn stopped(&self) -> FolderError {
        let mut status = self.status.clone();
        let stopped = status
            .wait_for(|s| matches!(s, FolderStatus::Stopped { .. }))
            .await;
        match (stopped.as_deref(), self.panicked()) {
            (Ok(FolderStatus::Stopped { reason }), _) => FolderError::Stopped(reason.clone()),
            (_, Some(why)) => FolderError::Panicked(why.into()),
            _ => FolderError::Stopped("its task ended without a reason".into()),
        }
    }
}

/// Which folder this is, by its [`ID_FILE`]. A new table takes the id that is
/// there, or gives the folder one. A table with an id refuses every other folder.
async fn folder_id<D: Disk>(
    disk: &D,
    root: &Path,
    store: &Store,
    random: &Random,
) -> Result<String, FolderError> {
    let known = store.folder_id().await?;
    let found = read_folder_id(disk, root).await?;
    match (known, found) {
        (known, Some(found)) if known.as_ref().is_none_or(|known| *known == found) => Ok(found),
        (Some(_), _) => Err(FolderError::OtherFolder(OtherFolder {
            root: root.to_path_buf(),
        })),
        (None, _) => {
            let id = format!("{:032x}", random.next());
            write_folder_id(disk, root, &id).await?;
            Ok(id)
        }
    }
}

/// None if there is no id, or something that never was one.
async fn read_folder_id<D: Disk>(disk: &D, root: &Path) -> io::Result<Option<String>> {
    let abs = root.join(".attn").join(ID_FILE);
    let read = async {
        // One byte more than an id, to see that there is no more.
        disk.open(&abs).await?.read_at(0, 33).await
    };
    let id = match read.await {
        Ok(bytes) => String::from_utf8(bytes).ok(),
        Err(e)
            if matches!(
                e.kind(),
                io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
            ) =>
        {
            None
        }
        Err(e) => return Err(io::Error::new(e.kind(), format!("{}: {e}", abs.display()))),
    };
    Ok(id.filter(|id| id.len() == 32 && id.bytes().all(|b| b.is_ascii_hexdigit())))
}

/// Its content is durable before its name is, so it is never seen half written.
async fn write_folder_id<D: Disk>(disk: &D, root: &Path, id: &str) -> io::Result<()> {
    let attn = root.join(".attn");
    make_dir_if_missing(disk, &attn).await?;
    let (new, abs) = (attn.join("folder-id.new"), attn.join(ID_FILE));
    for old in [&new, &abs] {
        match disk.remove_file(old).await {
            Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e),
            _ => {}
        }
    }
    let mut file = disk.create_new(&new).await?;
    file.write_at(0, id.as_bytes()).await?;
    file.sync().await?;
    disk.rename_noreplace(&new, &abs).await
}

async fn make_dir_if_missing<D: Disk>(disk: &D, dir: &Path) -> io::Result<()> {
    match disk.make_dir(dir).await {
        Err(e) if e.kind() != io::ErrorKind::AlreadyExists => Err(e),
        _ => Ok(()),
    }
}

/// A folder that only its owner can look into, whatever it was before.
async fn make_private_dir<D: Disk>(disk: &D, dir: &Path) -> io::Result<()> {
    make_dir_if_missing(disk, dir).await?;
    let found = disk.lstat(dir).await?;
    if found.file_type == FileType::Dir && found.mode != 0o700 {
        disk.set_mode(dir, 0o700).await?;
    }
    Ok(())
}

/// The trash with symlinks resolved, created if its parent exists. One that
/// cannot be used stays as given: entries then go to the folder's own trash.
async fn trash_dir<D: Disk>(disk: &D, dir: &Path) -> PathBuf {
    let _ = disk.make_dir(dir).await;
    let Ok(dir) = disk.resolve_root(dir).await else {
        return dir.to_path_buf();
    };
    // Only its owner may change it, and only its owner's entries can go there.
    let _ = make_private_dir(disk, &dir).await;
    dir
}

/// The table of a folder that nobody has open, for a change of its role. Whoever opens it
/// closes it. None if there is none: to make one is for [`LocalFolder::open`], which knows
/// whose it will be.
pub async fn open_table<D: Disk>(
    disk: &D,
    database: &Path,
    tracker: &TaskTracker,
    cancel: CancellationToken,
) -> Result<Option<Store>, FolderError> {
    let database = match resolve_file(disk, database).await {
        Err(SwapError::Io(e)) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        found => found?,
    };
    match disk.lstat(&database).await {
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        found => found?,
    };
    // Only a new table would get this role.
    let role = Role::Outpost;
    let store = Store::open_tracked(&database, disk.db_backend(), role, cancel, tracker);
    Ok(Some(store.await?))
}

async fn resolve_file<D: Disk>(disk: &D, file: &Path) -> Result<PathBuf, SwapError> {
    match (file.parent(), file.file_name()) {
        (Some(dir), Some(name)) => Ok(disk.resolve_root(dir).await?.join(name)),
        _ => Err(SwapError::InvalidArgument(format!(
            "not a file path: {}",
            file.display()
        ))),
    }
}

/// What may differ from the table.
#[derive(Clone, Default)]
struct Changed {
    all: bool,
    paths: BTreeSet<NfcPath>,
}

impl Changed {
    fn is_empty(&self) -> bool {
        !self.all && self.paths.is_empty()
    }

    fn reach(&self) -> Reach {
        Reach {
            all: self.all,
            keys: self.paths.iter().map(|p| scope_key(p.as_str())).collect(),
        }
    }
}

/// Everything a scan of some [`Changed`] looks at.
struct Reach {
    all: bool,
    keys: BTreeSet<String>,
}

impl Reach {
    fn covers(&self, path: &str) -> bool {
        self.all || is_in_scope(&self.keys, path)
    }
}

/// Rows whose entry is gone. The entry of one may be back in a moment, because an
/// editor is saving it. Those of many may be the start of the whole folder going
/// away, and the marker with it, which is no delete at all. So a row is deleted
/// once its entry has been gone for [`WATCH_DELAY`], and only while no other entry
/// goes missing. If many are gone, it is [`MASS_DELETE_DELAY`].
///
/// Each row can put the deletes off once, and one that is new since they began to
/// wait cannot. Otherwise a program that keeps making and removing files would put
/// them off for ever.
#[derive(Default)]
struct Missing {
    /// Since when each row's entry has been gone.
    since: BTreeMap<NfcPath, Instant>,
    /// Rows that do not put the deletes off, or not again.
    counted: BTreeSet<NfcPath>,
    /// When a row last put them off.
    last: Option<Instant>,
    /// How many did, since the last deletes or since nothing was missing.
    count: usize,
}

impl Missing {
    /// Takes in what a scan saw.
    fn note(&mut self, scanned: &Reach, report: &ScanReport, now: Instant) {
        let still: BTreeSet<&NfcPath> = report.missing.iter().collect();
        self.since
            .retain(|path, _| still.contains(path) || !scanned.covers(path.as_str()));
        if self.since.is_empty() {
            self.counted.clear();
            self.count = 0;
        } else {
            self.counted.extend(report.added.iter().cloned());
        }
        for path in still {
            if self.since.contains_key(path) {
                continue;
            }
            self.since.insert(path.clone(), now);
            if self.counted.insert(path.clone()) {
                self.last = Some(now);
                self.count += 1;
            }
        }
    }

    fn delay(&self) -> Duration {
        if self.count > FEW_DELETES {
            MASS_DELETE_DELAY
        } else {
            WATCH_DELAY
        }
    }

    /// When the next deletes are due.
    fn due_at(&self) -> Option<Instant> {
        let first = self.since.values().min()?;
        Some(self.last.map_or(*first, |last| last.max(*first)) + self.delay())
    }

    /// The rows to delete now.
    fn due(&mut self, now: Instant) -> BTreeSet<NfcPath> {
        if self.due_at().is_none_or(|at| at > now) {
            return BTreeSet::new();
        }
        let delay = self.delay();
        // Nothing puts these off any more. What goes missing next counts again.
        self.counted = self.since.keys().cloned().collect();
        self.count = 0;
        self.since
            .iter()
            .filter(|(_, since)| **since + delay <= now)
            .map(|(path, _)| path.clone())
            .collect()
    }
}

/// Large files that somebody is writing to, and since when. No scan of what changed reads
/// one before nobody has written to it for [`RACY_WINDOW`]. The table is not current
/// until then, but all else in it goes on.
///
/// The wait ends as soon as somebody waits for the file ([`Waiter`]), and after
/// [`MAX_WAIT`]. It begins anew only after as long without a write:
/// otherwise a log that is written every other second would keep the table from being
/// current for half of the time, and the folder's home from moving.
///
/// What a person can see of it on the other machines: a file that is renamed less than 1 s
/// after its last write is gone there for about 1 s longer before it comes under the new
/// name. If somebody there changes the same file during the wait, that makes a conflict copy.
/// And a log is up to a minute old there at first. During the wait those machines say that they
/// are in sync, as they have all that this one could tell them of. This one says that it is not
/// current.
#[derive(Default)]
struct Writing(BTreeMap<NfcPath, WrittenTo>);

struct WrittenTo {
    first: Instant,
    last: Instant,
}

impl Writing {
    /// Takes in what a scan saw.
    fn note(&mut self, being_written: &[NfcPath], now: Instant) {
        for path in being_written {
            let new = WrittenTo {
                first: now,
                last: now,
            };
            self.0.entry(path.clone()).or_insert(new).last = now;
        }
    }

    /// The files to read although somebody is writing to them. A new wait begins for one that
    /// has rested for long.
    fn waited_enough(&mut self, now: Instant) -> BTreeSet<NfcPath> {
        self.0.retain(|_, file| file.last + MAX_WAIT > now);
        let files = self.0.iter();
        let long = files.filter(|(_, file)| file.first + MAX_WAIT <= now);
        long.map(|(path, _)| path.clone()).collect()
    }
}

/// A caller of [`LocalFolder::wait_scan_current`].
struct Waiter {
    /// All it asks about, or everything.
    about: Option<NfcPath>,
    /// What a scan must still look at before the answer.
    needs: Changed,
    reply: oneshot::Sender<ScanCurrent>,
}

impl Waiter {
    /// Takes in a scan that could not finish with the paths in `left`.
    fn note(&mut self, scanned: &Reach, left: &[&NfcPath]) {
        let asked = self.needs.reach();
        self.needs.all &= !scanned.all;
        self.needs.paths.retain(|p| !scanned.covers(p.as_str()));
        let left = left.iter().filter(|p| asked.covers(p.as_str()));
        self.needs.paths.extend(left.map(|p| (*p).clone()));
        self.leave_out_others();
    }

    fn leave_out_others(&mut self) {
        let Some(about) = &self.about else { return };
        let is_in = |scope: &NfcPath, path: &NfcPath| {
            is_in_scope(&BTreeSet::from([scope_key(scope.as_str())]), path.as_str())
        };
        let paths = &mut self.needs.paths;
        paths.retain(|path| is_in(path, about) || is_in(about, path));
    }
}

/// What the watcher reported and the task has not taken in.
#[derive(Default)]
struct News {
    changed: Changed,
    root_moved: bool,
    overflow: bool,
    failed: Option<io::Error>,
}

/// Listens to the watcher beside the task's work. A scan or an apply can take
/// minutes, and a change made meanwhile must end the claim that the table is up to
/// date at once.
struct Ear<W> {
    place: Arc<Place>,
    /// Or why there is none.
    watch: watch::Sender<Result<Arc<W>, String>>,
    status: watch::Sender<FolderStatus>,
    news: Mutex<News>,
    arrived: Notify,
}

impl<W: Watch> Ear<W> {
    fn watch(&self) -> Result<Arc<W>, String> {
        self.watch.borrow().clone()
    }

    async fn listen(&self) -> Infallible {
        let mut watches = self.watch.subscribe();
        loop {
            let watch = watches.borrow_and_update().clone();
            let events = async move {
                if let Ok(watch) = watch {
                    while self.hear(watch.next().await) {}
                }
                std::future::pending().await
            };
            tokio::select! {
                never = events => return never,
                // The sender is in `self`.
                _ = watches.changed() => {}
            }
        }
    }

    /// Returns whether more can come.
    fn hear(&self, event: io::Result<WatchEvent>) -> bool {
        let mut news = self.news.lock();
        match event {
            Ok(WatchEvent::Overflow) => news.overflow = true,
            Ok(WatchEvent::Changed(paths)) => {
                for abs in &paths {
                    news.root_moved |= *abs == self.place.root;
                    self.place.note(abs, &mut news.changed);
                }
                // Staging under `.attn` wakes the watcher too.
                if news.changed.is_empty() && !news.overflow {
                    return true;
                }
            }
            Err(e) => news.failed = Some(e),
        }
        let more = news.failed.is_none();
        drop(news);
        not_current(&self.status);
        self.arrived.notify_one();
        more
    }
}

async fn next_job<D: Disk, C: Clock>(
    held: &mut Option<Job<D, C>>,
    jobs: &mut mpsc::Receiver<Job<D, C>>,
) -> Option<Job<D, C>> {
    match held.take() {
        Some(job) => Some(job),
        None => jobs.recv().await,
    }
}

fn not_current(status: &watch::Sender<FolderStatus>) {
    status.send_if_modified(|status| match status {
        FolderStatus::Running { current, .. } => std::mem::replace(current, false),
        FolderStatus::Stopped { .. } => false,
    });
}

struct Actor<D: Disk, C: Clock> {
    disk: D,
    clock: C,
    store: Store,
    /// Ends every use of the table.
    table_stop: CancellationToken,
    ear: Arc<Ear<D::Watch>>,
    /// The device and inode of the root when its id was last read. None if they
    /// say nothing: a new folder can get the inode of one that was deleted.
    root: Option<(u64, u64)>,
    /// The root when the watch began. A watch follows that folder, also when
    /// another one takes its name.
    watched_root: Option<(u64, u64)>,
    place: Arc<Place>,
    status: watch::Sender<FolderStatus>,
    changed: Changed,
    missing: Missing,
    writing: Writing,
    /// When to scan what changed.
    scan_at: Option<Instant>,
    /// When to scan everything.
    rescan_at: Instant,
    /// An audit under way.
    audit: Option<Audit>,
    /// An apply failed and may have left its intent.
    unsettled: bool,
    waiting: Vec<Waiter>,
}

/// What an hourly scan found and the watcher has not reported. It is an error if that is
/// still so when the audit ends.
struct Audit {
    found_at: SystemTime,
    ends_at: Instant,
    suspects: Vec<NfcPath>,
}

impl<D: Disk, C: Clock> Actor<D, C> {
    async fn run(self, jobs: mpsc::Receiver<Job<D, C>>) -> Step {
        let ear = self.ear.clone();
        tokio::select! {
            // It is always up to date before the work goes on.
            biased;
            never = ear.listen() => match never {},
            ended = self.work(jobs) => ended,
        }
    }

    async fn work(mut self, mut jobs: mpsc::Receiver<Job<D, C>>) -> Step {
        let place = self.place.clone();
        let mut ended = self.scan().await;
        // A scan says nothing if another folder has taken the root's name under it. A job may
        // not take the table that nobody has compared with the disk for what is there.
        while ended.is_ok() && !place.stop.is_cancelled() && !self.has_scanned() {
            ended = self.scan().await;
        }
        // The job behind the last new files.
        let mut held = None;
        while ended.is_ok() && !place.stop.is_cancelled() {
            let audit_ends = self.audit.as_ref().map(|audit| audit.ends_at);
            let wake = [self.scan_at, self.missing.due_at(), audit_ends]
                .into_iter()
                .flatten()
                .fold(self.rescan_at, Instant::min);
            // Not biased: a stream of jobs must not keep scans from running.
            ended = tokio::select! {
                () = place.stop.cancelled() => break,
                job = next_job(&mut held, &mut jobs) => match job {
                    Some(Job::Call(call)) => call(&mut self).await,
                    Some(Job::Write(first)) => {
                        let kind = first.0.kind();
                        let mut batch = vec![*first];
                        while batch.len() < MAX_TOGETHER
                            && let Ok(job) = jobs.try_recv()
                        {
                            match job {
                                Job::Write(item) if item.0.kind() == kind => batch.push(*item),
                                other => {
                                    held = Some(other);
                                    break;
                                }
                            }
                        }
                        self.write(batch).await
                    }
                    None => break,
                },
                () = self.ear.arrived.notified() => self.take_news(),
                () = self.clock.sleep_until(wake) => self.scan().await,
                abs = place.stage_alloc.next_unused() => {
                    // Opening the folder takes what stays.
                    let _ = self.disk.remove_file(&abs).await;
                    Ok(())
                }
            };
        }
        // The table closes before anyone hears of the stop, so whoever opens the
        // folder again finds it free.
        let closed = self.store.close().await.map_err(Stop::from);
        if let Ok(()) | Err(Stop::Asked) = ended {
            ended = closed;
        }
        self.status.send_replace(FolderStatus::Stopped {
            reason: match &ended {
                Ok(()) | Err(Stop::Asked) => "closed".into(),
                Err(Stop::Failed(reason)) => reason.clone(),
            },
        });
        ended
    }

    /// Applies a group of leaf writes of the same kind.
    async fn write(&mut self, items: Vec<(WriteItem, Reply)>) -> Step {
        let mut waiting = items;
        while !waiting.is_empty() {
            if self.place.stop.is_cancelled() {
                return Err(Stop::Asked);
            }
            self.ready().await?;
            // The others have no caller any more, who may want something else by now.
            let wanted = waiting.into_iter().filter(|(_, reply)| !reply.is_closed());
            let (mut items, mut replies): (VecDeque<_>, VecDeque<_>) = wanted.unzip();
            // Before the change, as in [`LocalFolder::apply`].
            for item in &items {
                self.mark(item.path().clone());
            }
            let place = self.place.clone();
            let (disk, clock, store) = (&self.disk, &self.clock, &self.store);
            let done = apply_writes(disk, clock, store, &place.swap_context(), &mut items).await;
            self.unsettled = done.iter().any(Result::is_err);
            let answers: Vec<Step> = (replies.drain(..done.len()).zip(done))
                .map(|(reply, done)| self.answer(reply, done))
                .collect();
            answers.into_iter().collect::<Step>()?;
            waiting = items.into_iter().zip(replies).collect();
        }
        Ok(())
    }

    fn has_scanned(&self) -> bool {
        !matches!(
            &*self.status.borrow(),
            FolderStatus::Running { scan_gen: 0, .. }
        )
    }

    /// Answers a call, and stops the folder if its error says that the folder
    /// or the table cannot be used.
    fn answer<T>(
        &self,
        reply: oneshot::Sender<Result<T, SwapError>>,
        done: Result<T, SwapError>,
    ) -> Step {
        let stop = match &done {
            Err(SwapError::Store(StoreError::Cancelled)) => Err(Stop::Asked),
            Err(
                e @ (SwapError::FolderMissing(_)
                | SwapError::MarkerMissing(_)
                | SwapError::SwapUnsupported),
            ) => Err(Stop::Failed(e.to_string())),
            Err(SwapError::Store(e)) if !matches!(e, StoreError::InvalidArgument(_)) => {
                Err(Stop::Failed(e.to_string()))
            }
            _ => Ok(()),
        };
        // A caller that gave up does not need its answer.
        let _ = reply.send(done);
        stop
    }

    /// Runs before every scan, apply and use of the table. Refuses a folder that
    /// is not the table's. The id says so, because a new folder can get the inode
    /// of the one before it. Then ends what a failed apply left. A second failure
    /// in a row stops the folder.
    async fn ready(&mut self) -> Step {
        // Whoever uses a missing root says so.
        if let Ok(root) = self.disk.lstat(&self.place.root).await {
            let root = Some((root.device, root.inode));
            match read_folder_id(&self.disk, &self.place.root).await {
                Ok(id) if id.as_ref() == Some(&self.place.id) => {}
                Ok(_) => {
                    // Without its marker, the folder is gone or on its way. That
                    // is what the user has to hear.
                    let place = &self.place;
                    check_folder_health(&self.disk, &place.root, &place.marker_abs).await?;
                    return Err(Stop::from(OtherFolder {
                        root: self.place.root.clone(),
                    }));
                }
                // A file that cannot be read just now does not make it another
                // folder. The next use of the table tries again.
                Err(_) if self.root == root => {}
                Err(e) => return Err(e.into()),
            }
            if self.root != root {
                self.root = root;
                // The watch may follow the folder that was here before. A full
                // scan gets a new one.
                self.mark_all();
            }
        }
        if self.unsettled {
            let ctx = self.place.swap_context();
            settle_pending(&self.disk, &self.clock, &self.store, &ctx).await?;
            self.unsettled = false;
        }
        Ok(())
    }

    /// Scans what changed, or everything when the hour is up. Then records the
    /// deletes that are due: no scan deletes a row whose entry it misses for the
    /// first time, also not the first scan. `rm -rf` may be under way.
    async fn scan(&mut self) -> Step {
        // Missing entries that the watcher already knows of can put them off.
        self.drain().await?;
        self.ready().await?;
        let ends_at = self.audit.as_ref().map(|audit| audit.ends_at);
        if ends_at.is_some_and(|at| at <= self.clock.instant()) {
            // Every report of what the audit found has come in by now, if the watcher
            // reports it at all.
            self.hear_all().await?;
            self.end_audit();
        }
        self.scan_at = None;
        let now = self.clock.instant();
        let mut is_audit = false;
        if now >= self.rescan_at {
            self.rescan_at = now + self.place.rescan_every;
            self.prune_trash().await;
            // Otherwise the watcher is new, or has said that it may have lost something.
            is_audit = !self.changed.all && self.root.is_some() && self.degraded().is_none();
            if is_audit {
                self.audit = Some(Audit {
                    found_at: self.clock.now(),
                    ends_at: now + LATE_REPORTS,
                    suspects: Vec::new(),
                });
            } else {
                self.audit = None;
                self.set_unnoticed(None);
            }
            self.changed.all = true;
            if self.degraded().is_some() {
                self.watched_root = None;
            }
        }
        if !self.changed.is_empty() {
            let scanned = std::mem::take(&mut self.changed);
            if scanned.all {
                self.watch_root().await;
            }
            self.look(scanned, &BTreeSet::new(), is_audit).await?;
        }
        let due = self.missing.due(self.clock.instant());
        if !due.is_empty() {
            let gone = Changed {
                all: false,
                paths: due.clone(),
            };
            self.look(gone, &due, false).await?;
        }
        Ok(())
    }

    /// What nobody has reported by now is an error.
    fn end_audit(&mut self) {
        let Some(audit) = self.audit.take() else {
            return;
        };
        let mut paths = audit.suspects;
        let count = paths.len();
        paths.truncate(NAMED);
        self.set_unnoticed((count > 0).then_some(Unnoticed {
            found_at: audit.found_at,
            count,
            paths,
        }));
    }

    fn set_unnoticed(&self, found: Option<Unnoticed>) {
        self.status.send_if_modified(|status| match status {
            FolderStatus::Running { unnoticed, .. } if *unnoticed != found => {
                *unnoticed = found;
                true
            }
            _ => false,
        });
    }

    /// One scan, and what it means for everyone who follows the folder.
    async fn look(
        &mut self,
        scanned: Changed,
        deletes: &BTreeSet<NfcPath>,
        is_audit: bool,
    ) -> Step {
        let paths: Vec<NfcPath> = scanned.paths.iter().cloned().collect();
        let waited_enough = self.writing.waited_enough(self.clock.instant());
        // Nobody waits any more for the answer to a call that was dropped.
        self.waiting.retain(|w| !w.reply.is_closed());
        let waited_for = self.waiting.iter().flat_map(|w| &w.needs.paths);
        let read_now: BTreeSet<String> = (waited_enough.iter().chain(waited_for))
            .map(|path| scope_key(path.as_str()))
            .collect();
        let watch = self.ear.watch();
        let opts = ScanOptions {
            root: &self.place.root,
            marker_abs: &self.place.marker_abs,
            fs_behavior: self.place.fs_behavior,
            ignores: &self.place.ignores,
            deletes,
            root_id: self.root,
            follow: watch.as_deref().ok().map(|w| w as &dyn FollowDir),
            cancel: &self.place.stop,
        };
        let report = async {
            if scanned.all {
                scan_full(&self.disk, &self.clock, &self.store, &opts).await
            } else {
                let (disk, clock, store) = (&self.disk, &self.clock, &self.store);
                scan_scoped(disk, clock, store, &opts, &paths, &read_now).await
            }
        };
        let report = match stoppable(&self.place.stop, &self.table_stop, report).await {
            Err(ScanError::RootReplaced(_)) => {
                // The next scan finds out which folder it is.
                self.mark_all();
                return Ok(());
            }
            report => report?,
        };

        if is_audit {
            let suspects = self.unreported(&scanned.paths, &report);
            let ends_at = self.clock.instant() + LATE_REPORTS;
            if let Some(audit) = &mut self.audit {
                audit.suspects = suspects;
                audit.ends_at = ends_at;
            }
        }
        self.drain().await?;
        let now = self.clock.instant();
        self.writing.note(&report.being_written, now);
        for path in &report.unstable_paths {
            let rests_first =
                report.being_written.contains(path) && !is_in_scope(&read_now, path.as_str());
            // If somebody writes to it again, the watcher says so before that.
            let delay = if rests_first {
                RACY_WINDOW
            } else {
                WATCH_DELAY
            };
            self.changed.paths.insert(path.clone());
            self.changes_wait(delay);
        }
        let scanned = scanned.reach();
        self.missing.note(&scanned, &report, now);
        self.announce(&scanned, report);
        Ok(())
    }

    /// The entries that a full scan found changed, but for those that the watcher had
    /// reported before it (`told`).
    fn unreported(&self, told: &BTreeSet<NfcPath>, report: &ScanReport) -> Vec<NfcPath> {
        let mut told = told.clone();
        told.extend(self.missing.since.keys().cloned());
        if let FolderStatus::Running {
            unreadable_paths, ..
        } = &*self.status.borrow()
        {
            // The folder has an error for each of them since it was reported.
            told.extend(unreadable_paths.iter().cloned());
        }
        let told = Changed {
            all: false,
            paths: told,
        };
        let told = told.reach();
        let found = report.changed.iter().chain(&report.missing);
        found
            .filter(|p| !told.covers(p.as_str()))
            .cloned()
            .collect()
    }

    fn announce(&mut self, scanned: &Reach, report: ScanReport) {
        let left: Vec<&NfcPath> = report
            .unstable_paths
            .iter()
            .chain(&report.missing)
            .collect();
        for waiter in &mut self.waiting {
            waiter.note(scanned, &left);
        }

        let up_to_date = self.changed.is_empty() && self.missing.since.is_empty();
        let degraded = self.degraded();
        let mut now_current = None;
        self.status.send_modify(|status| {
            let FolderStatus::Running {
                counter,
                changed_at,
                scan_gen,
                current,
                name_errors,
                unreadable_paths,
                without_row,
                watch_degraded,
                trash_error: _,
                unnoticed: _,
            } = status
            else {
                return;
            };
            *counter = report.counter;
            if report.has_content_changes {
                *changed_at = report.counter;
            }
            *scan_gen += 1;
            *current = up_to_date;
            name_errors.retain(|e| !scanned.covers(&e.path));
            name_errors.extend(report.name_errors);
            unreadable_paths.retain(|p| !scanned.covers(p.as_str()));
            unreadable_paths.extend(report.unreadable_paths);
            without_row.retain(|p| !scanned.covers(p.as_str()));
            without_row.extend(report.without_row);
            *watch_degraded = degraded;
            now_current = Some(ScanCurrent {
                counter: *counter,
                scan_gen: *scan_gen,
            });
        });
        if let Some(now_current) = now_current {
            let ready = self.waiting.extract_if(.., |w| w.needs.is_empty());
            for waiter in ready {
                let _ = waiter.reply.send(now_current);
            }
        }
    }

    async fn prune_trash(&self) {
        let trash = &self.place.trash;
        let now = self.clock.now();
        let pruned = prune_folder_trash(
            &self.disk,
            &trash.dir,
            &self.place.root,
            now,
            trash.max_age,
            &self.place.stop,
        )
        .await;
        self.status.send_modify(|status| {
            if let FolderStatus::Running { trash_error, .. } = status {
                *trash_error = pruned.err().map(|e| e.to_string());
            }
        });
    }

    /// Starts a watch, unless one already follows the folder that has the root's
    /// name. Only before a full scan, which finds what no watch reported.
    async fn watch_root(&mut self) {
        if self.root.is_some() && self.root == self.watched_root {
            return;
        }
        // The old one goes first, because both count against the system's limit.
        let set = |watch| self.ear.watch.send_modify(|now| *now = watch);
        set(Err("stopped".into()));
        // The ear lets go of it now.
        tokio::task::yield_now().await;
        let watch = self.disk.watch(&self.place.root).await;
        set(watch.map(Arc::new).map_err(|e| e.to_string()));
        self.watched_root = self.root;
    }

    fn degraded(&self) -> Option<String> {
        match self.ear.watch() {
            Ok(watch) => watch.degraded(),
            Err(reason) => Some(reason),
        }
    }

    async fn wait_current(
        &mut self,
        about: Option<NfcPath>,
        reply: oneshot::Sender<ScanCurrent>,
    ) -> Step {
        self.hear_all().await?;
        let mut needs = self.changed.clone();
        needs.paths.extend(self.missing.since.keys().cloned());
        let mut waiter = Waiter {
            about,
            needs,
            reply,
        };
        waiter.leave_out_others();
        if waiter.needs.is_empty()
            && let FolderStatus::Running {
                counter, scan_gen, ..
            } = &*self.status.borrow()
        {
            let _ = waiter.reply.send(ScanCurrent {
                counter: *counter,
                scan_gen: *scan_gen,
            });
            return Ok(());
        }
        self.waiting.push(waiter);
        // Someone is waiting, so changes gather no longer.
        self.scan_at = Some(self.clock.instant());
        Ok(())
    }

    /// Takes in every change that was made before. If the watcher cannot say that it has
    /// reported them all, the next scan looks at everything.
    async fn hear_all(&mut self) -> Step {
        let deadline = self.clock.instant() + BARRIER_DEADLINE;
        let heard = match self.ear.watch() {
            Err(_) => Heard::Maybe,
            Ok(watch) => tokio::select! {
                done = watch.barrier() => done.map_or(Heard::Maybe, |()| Heard::All),
                () = self.clock.sleep_until(deadline) => Heard::Nothing,
                () = self.place.stop.cancelled() => Heard::Maybe,
            },
        };
        self.drain().await?;
        if heard == Heard::Nothing {
            // It no longer hears of `.attn`, so maybe of nothing. That is what an audit is
            // for, so one that is under way ends with what it has.
            self.watched_root = None;
            self.end_audit();
        }
        if heard != Heard::All {
            self.mark_all();
        }
        Ok(())
    }

    /// Takes in what the watcher already holds.
    async fn drain(&mut self) -> Step {
        loop {
            self.take_news()?;
            if !self.ear.watch().is_ok_and(|watch| watch.pending()) {
                return Ok(());
            }
            // The ear hears it now.
            tokio::task::yield_now().await;
        }
    }

    fn take_news(&mut self) -> Step {
        let news = std::mem::take(&mut *self.ear.news.lock());
        if let Some(e) = news.failed {
            return Err(e.into());
        }
        if news.root_moved {
            // It was moved or deleted.
            self.root = None;
            self.watched_root = None;
        }
        if news.overflow && self.degraded().is_none() {
            // It may have lost that a folder moved, and would later stop
            // following the folder under its new name.
            self.watched_root = None;
        }
        if news.overflow || news.changed.all {
            self.mark_all();
        }
        if let Some(audit) = &mut self.audit {
            let told = news.changed.reach();
            audit.suspects.retain(|p| !told.covers(p.as_str()));
        }
        for path in news.changed.paths {
            self.mark(path);
        }
        Ok(())
    }

    fn mark(&mut self, path: NfcPath) {
        self.changed.paths.insert(path);
        self.changes_wait(WATCH_DELAY);
    }

    fn mark_all(&mut self) {
        self.changed.all = true;
        self.changes_wait(WATCH_DELAY);
        // Nobody can say any more what was reported.
        if self.audit.take().is_some() {
            self.set_unnoticed(None);
        }
    }

    /// The delay counts from the first change, so a stream of them cannot hold
    /// the scan off.
    fn changes_wait(&mut self, delay: Duration) {
        let at = self.clock.instant() + delay;
        self.scan_at = Some(self.scan_at.map_or(at, |first| first.min(at)));
        not_current(&self.status);
    }
}
