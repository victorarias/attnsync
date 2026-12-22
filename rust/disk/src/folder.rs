//! One synced folder on this machine.
//!
//! A single task owns the table, the watcher and every change to the folder.
//! Callers hand it jobs and it runs them one at a time, so a scan and an apply
//! never overlap, and a caller that gives up does not leave a disk change
//! running beside the next one. Only staging runs outside the task.
//!
//! The task scans when the watcher reports a change, after every apply, and
//! once an hour. It announces a counter only when nothing has changed since
//! the scan began ([`FolderStatus::Running::current`]).

use std::collections::BTreeSet;
use std::fmt;
use std::future::Future;
use std::io;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use attnsync_clock::{Clock, Instant};
use attnsync_kernel::{MachineTag, fold_key};
use attnsync_store::{
    AcceptedOp, AgreedBatch, AgreedRow, AgreedTermMode, EntryKind, FolderMeta, FollowsUpdate,
    NfcPath, PathRow, Role, Store, StoreError,
};
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

use crate::{
    ApplyMeta, Disk, FsBehavior, IgnoreList, NameError, ScanOptions, ScanReport, StageAllocator,
    StageWriter, StagedContent, SwapContext, SwapError, SwapHook, SwapOutcome, TrashConfig, Watch,
    WatchEvent, apply_create, apply_create_dir, apply_delete, apply_delete_dir, apply_rename_case,
    apply_replace, check_folder_health, prune_folder_trash, recover_intents, scan_full,
    scan_scoped, settle_pending,
};

/// How often the whole folder is scanned without being told of a change. It
/// finds what a watcher missed (design v6, kept from the Go engine).
const RESCAN_INTERVAL: Duration = Duration::from_secs(3600);

/// How long changes gather before a scan looks at them, so that no scan sees
/// half a save. An editor that moves the old file away and writes the new one
/// leaves the name free in between, and a scan there would announce a delete.
/// That took 0.9 ms (p50), 3.2 ms (p99) and 70 ms at most in 2,000 saves with an
/// fsync on btrfs under load 30. The price is that a save shows 100 ms later:
/// 150 to 230 ms after it, instead of 40 to 120. [`LocalFolder::wait_scan_current`]
/// does not wait for it.
const WATCH_DELAY: Duration = Duration::from_millis(100);

/// Accepted changes remembered for each outpost, so that one whose answer got
/// lost can ask again. It bounds how many changes an outpost may have sent
/// without an answer: the home must not have forgotten any of them. Each is one
/// row.
pub const ACCEPTED_KEEP_LAST: usize = 64;

/// Tripwire for [`Watch::barrier`], whose own docs hold the measurement:
/// 60 ms was the slowest of 30 on btrfs.
const BARRIER_DEADLINE: Duration = Duration::from_secs(5);

#[derive(Clone, Debug)]
pub struct FolderConfig {
    pub root: PathBuf,
    /// Relative to `root`. Without it the folder does not open, and stops.
    pub marker: PathBuf,
    /// The folder's table, outside `root`. Its directory must exist.
    pub database: PathBuf,
    pub trash: TrashConfig,
    pub ignores: IgnoreList,
    pub machine: MachineTag,
    /// The role of a new table. An existing one keeps its own.
    pub initial_role: Role,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FolderStatus {
    Running {
        /// The table's counter at the last announcement.
        counter: u64,
        /// Rises with every announcement.
        scan_gen: u64,
        /// Nothing is known to have changed since that announcement.
        current: bool,
        name_errors: Vec<NameError>,
        unreadable_paths: Vec<NfcPath>,
        /// The watcher may miss changes. The hourly scan still finds them.
        watch_degraded: Option<String>,
        /// Why the last clean-up of the trash failed.
        trash_error: Option<String>,
    },
    /// The table is closed. Opening the folder again recovers it.
    Stopped { reason: String },
}

#[derive(Debug)]
pub enum FolderError {
    Swap(SwapError),
    /// The folder stopped, now or before the call.
    Stopped(String),
}

impl fmt::Display for FolderError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            FolderError::Swap(e) => write!(f, "{e}"),
            FolderError::Stopped(reason) => write!(f, "the folder stopped: {reason}"),
        }
    }
}

impl std::error::Error for FolderError {}

impl<E: Into<SwapError>> From<E> for FolderError {
    fn from(e: E) -> Self {
        FolderError::Swap(e.into())
    }
}

/// The table at an announcement: every change made before the call that
/// returned it is in there.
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
    fs_behavior: FsBehavior,
    ignores: IgnoreList,
    machine: MachineTag,
    stage_alloc: StageAllocator,
    hook: Option<Arc<dyn SwapHook>>,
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
        }
    }
}

type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;
type Job<D, C> = Box<dyn for<'a> FnOnce(&'a mut Actor<D, C>) -> BoxFuture<'a, Step> + Send>;

/// What a turn of the task means for the folder: it goes on, or stops for this
/// reason.
type Step = Result<(), Stop>;

struct Stop(String);

impl<E: Into<SwapError>> From<E> for Stop {
    fn from(e: E) -> Self {
        Stop(e.into().to_string())
    }
}

pub struct LocalFolder<D: Disk, C: Clock> {
    disk: D,
    place: Arc<Place>,
    jobs: mpsc::Sender<Job<D, C>>,
    status: watch::Receiver<FolderStatus>,
    task: JoinHandle<Step>,
}

impl<D: Disk, C: Clock> LocalFolder<D, C> {
    /// Recovers the folder, starts its watcher and its task. The task scans the
    /// whole folder before it takes the first job.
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

        let attn = root.join(".attn");
        let stage_dir = attn.join("stage");
        for dir in [&attn, &stage_dir] {
            match disk.make_dir(dir).await {
                Err(e) if e.kind() != io::ErrorKind::AlreadyExists => return Err(e.into()),
                _ => {}
            }
        }
        // Nobody else reads what is in progress. The files in it already have the
        // permissions they get in the folder.
        if disk.lstat(&stage_dir).await?.mode != 0o700 {
            disk.set_mode(&stage_dir, 0o700).await?;
        }
        // The stage holds the only copy of what a swap took out, so its own
        // name must survive a power loss.
        disk.sync_dir(&attn).await?;
        disk.sync_dir(&root).await?;

        let trash = TrashConfig {
            dir: trash_dir(&disk, &cfg.trash.dir).await,
            ..cfg.trash
        };
        if trash.dir.starts_with(&root) && !trash.dir.starts_with(&attn) {
            return Err(StoreError::InvalidArgument(format!(
                "the trash {} is inside the folder and would sync",
                trash.dir.display()
            ))
            .into());
        }

        let place = Arc::new(Place {
            fs_behavior: disk.fs_behavior(&attn).await?,
            root,
            marker_abs,
            stage_dir,
            trash,
            ignores: cfg.ignores,
            machine: cfg.machine,
            stage_alloc: StageAllocator::new(),
            hook,
        });
        let store = Store::open(
            &resolve_file(&disk, &cfg.database).await?,
            disk.db_backend(),
            cfg.initial_role,
            cancel.clone(),
        )
        .await?;
        recover_intents(&disk, &clock, &store, &place.swap_context()).await?;
        let watcher = disk.watch(&place.root).await?;

        let (status_tx, status) = watch::channel(FolderStatus::Running {
            counter: store.meta().await?.counter,
            scan_gen: 0,
            current: false,
            name_errors: Vec::new(),
            unreadable_paths: Vec::new(),
            watch_degraded: None,
            trash_error: None,
        });
        // Every caller waits for its own answer, so a queue would only hide how
        // many are waiting.
        let (jobs, jobs_rx) = mpsc::channel(1);
        let now = clock.instant();
        let actor = Actor {
            disk: disk.clone(),
            clock,
            store,
            watcher,
            place: place.clone(),
            cancel,
            status: status_tx,
            changed: Changed::default(),
            scan_at: None,
            rescan_at: now,
            unsettled: false,
            waiting: Vec::new(),
        };
        let task = tracker.spawn(actor.run(jobs_rx));
        Ok(Self {
            disk,
            place,
            jobs,
            status,
            task,
        })
    }

    pub fn status(&self) -> watch::Receiver<FolderStatus> {
        self.status.clone()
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

    /// Waits until the table holds every change made before this call. A file
    /// that never stops changing keeps it waiting.
    pub async fn wait_scan_current(&self) -> Result<ScanCurrent, FolderError> {
        let (tx, rx) = oneshot::channel();
        self.send(Box::new(move |a| Box::pin(a.wait_current(tx))))
            .await?;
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

    pub async fn apply_replace(
        &self,
        path: NfcPath,
        expected: Option<EntryKind>,
        content: StagedContent,
        meta: ApplyMeta,
    ) -> Result<SwapOutcome, FolderError> {
        self.apply(path.clone(), move |a, ctx| {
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
        self.apply(path.clone(), move |a, ctx| {
            Box::pin(async move {
                apply_create(&a.disk, &a.clock, &a.store, &ctx, path, content, meta).await
            })
        })
        .await
    }

    pub async fn apply_create_dir(
        &self,
        path: NfcPath,
        meta: ApplyMeta,
    ) -> Result<SwapOutcome, FolderError> {
        self.apply(path.clone(), move |a, ctx| {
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
        self.apply(path.clone(), move |a, ctx| {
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
        self.apply(path.clone(), move |a, ctx| {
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
        self.apply(to.clone(), move |a, ctx| {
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

    pub async fn switch_agreed_term(
        &self,
        new_term: String,
        initial_counter: u64,
        mode: AgreedTermMode,
    ) -> Result<FolderMeta, FolderError> {
        self.with_store(move |s| Box::pin(s.switch_agreed_term(new_term, initial_counter, mode)))
            .await
    }

    pub async fn record_agreed_batch(&self, batch: AgreedBatch) -> Result<(), FolderError> {
        self.with_store(move |s| Box::pin(s.record_agreed_batch(batch)))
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

    pub async fn transition_meta(
        &self,
        new_role: Role,
        new_term: String,
        follows: FollowsUpdate,
        freeze_agreed: bool,
    ) -> Result<FolderMeta, FolderError> {
        self.with_store(move |s| {
            Box::pin(s.transition_meta(new_role, new_term, follows, freeze_agreed))
        })
        .await
    }

    /// Stops the task and closes the table, so the folder can open again at
    /// once.
    pub async fn close(self) -> Result<(), FolderError> {
        drop(self.jobs);
        match self.task.await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(Stop(reason))) => Err(FolderError::Stopped(reason)),
            Err(e) => Err(FolderError::Stopped(e.to_string())),
        }
    }

    async fn apply<F>(&self, path: NfcPath, op: F) -> Result<SwapOutcome, FolderError>
    where
        F: for<'a> FnOnce(
                &'a Actor<D, C>,
                SwapContext<'a>,
            ) -> BoxFuture<'a, Result<SwapOutcome, SwapError>>
            + Send
            + 'static,
    {
        let (tx, rx) = oneshot::channel();
        self.send(Box::new(move |a| {
            Box::pin(async move {
                a.settle().await?;
                let place = a.place.clone();
                let done = op(a, place.swap_context()).await;
                a.unsettled = done.is_err();
                a.mark(path);
                a.answer(tx, done)
            })
        }))
        .await?;
        match rx.await {
            Ok(done) => Ok(done?),
            Err(_) => Err(self.stopped().await),
        }
    }

    async fn with_store<T, F>(&self, call: F) -> Result<T, FolderError>
    where
        T: Send + 'static,
        F: for<'a> FnOnce(&'a Store) -> BoxFuture<'a, Result<T, StoreError>> + Send + 'static,
    {
        let (tx, rx) = oneshot::channel();
        self.send(Box::new(move |a| {
            Box::pin(async move {
                a.settle().await?;
                let done = call(&a.store).await.map_err(SwapError::Store);
                a.answer(tx, done)
            })
        }))
        .await?;
        match rx.await {
            Ok(done) => Ok(done?),
            Err(_) => Err(self.stopped().await),
        }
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
        FolderError::Stopped(match stopped.as_deref() {
            Ok(FolderStatus::Stopped { reason }) => reason.clone(),
            _ => "its task ended without a reason".into(),
        })
    }
}

/// The trash with symlinks resolved, created if its parent exists. One that
/// cannot be used stays as given: entries then go to the folder's own trash.
async fn trash_dir<D: Disk>(disk: &D, dir: &Path) -> PathBuf {
    let _ = disk.make_dir(dir).await;
    disk.resolve_root(dir)
        .await
        .unwrap_or_else(|_| dir.to_path_buf())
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
#[derive(Default)]
struct Changed {
    all: bool,
    paths: BTreeSet<NfcPath>,
}

impl Changed {
    fn is_empty(&self) -> bool {
        !self.all && self.paths.is_empty()
    }
}

struct Actor<D: Disk, C: Clock> {
    disk: D,
    clock: C,
    store: Store,
    watcher: D::Watch,
    place: Arc<Place>,
    cancel: CancellationToken,
    status: watch::Sender<FolderStatus>,
    changed: Changed,
    /// When to scan what changed.
    scan_at: Option<Instant>,
    /// When to scan everything.
    rescan_at: Instant,
    /// An apply failed and may have left its intent.
    unsettled: bool,
    waiting: Vec<oneshot::Sender<ScanCurrent>>,
}

impl<D: Disk, C: Clock> Actor<D, C> {
    async fn run(mut self, mut jobs: mpsc::Receiver<Job<D, C>>) -> Step {
        let mut ended = self.scan().await;
        while ended.is_ok() && !self.cancel.is_cancelled() {
            let wake = self
                .scan_at
                .map_or(self.rescan_at, |at| at.min(self.rescan_at));
            // Not biased: a stream of jobs must not keep scans from running.
            ended = tokio::select! {
                () = self.cancel.cancelled() => break,
                job = jobs.recv() => match job {
                    Some(job) => job(&mut self).await,
                    None => break,
                },
                event = self.watcher.next() => event.map(|e| self.note(e)).map_err(Stop::from),
                () = self.clock.sleep_until(wake) => self.scan().await,
            };
        }
        if self.cancel.is_cancelled() {
            // What was running ended because of it. Opening recovers the rest.
            ended = Ok(());
        }
        // The table closes before anyone hears of the stop, so whoever opens the
        // folder again finds it free.
        let closed = self.store.close().await.map_err(Stop::from);
        let ended = ended.and(closed);
        self.status.send_replace(FolderStatus::Stopped {
            reason: match &ended {
                Ok(()) => "closed".into(),
                Err(Stop(reason)) => reason.clone(),
            },
        });
        ended
    }

    /// Answers a call, and stops the folder if its error says that the folder
    /// or the table cannot be used.
    fn answer<T>(
        &self,
        reply: oneshot::Sender<Result<T, SwapError>>,
        done: Result<T, SwapError>,
    ) -> Step {
        let stop = match &done {
            Err(
                e @ (SwapError::FolderMissing(_)
                | SwapError::MarkerMissing(_)
                | SwapError::SwapUnsupported),
            ) => Err(Stop(e.to_string())),
            Err(SwapError::Store(e)) if !matches!(e, StoreError::InvalidArgument(_)) => {
                Err(Stop(e.to_string()))
            }
            _ => Ok(()),
        };
        // A caller that gave up does not need its answer.
        let _ = reply.send(done);
        stop
    }

    /// Ends what a failed apply left. Runs before every scan, apply and use of
    /// the table. A second failure in a row stops the folder.
    async fn settle(&mut self) -> Step {
        if self.unsettled {
            let ctx = self.place.swap_context();
            settle_pending(&self.disk, &self.clock, &self.store, &ctx).await?;
            self.unsettled = false;
        }
        Ok(())
    }

    /// Scans what changed, or everything when the hour is up.
    async fn scan(&mut self) -> Step {
        let now = self.clock.instant();
        self.scan_at = None;
        self.settle().await?;
        let mut trash_error = None;
        if now >= self.rescan_at {
            self.rescan_at = now + RESCAN_INTERVAL;
            self.changed.all = true;
            let trash = &self.place.trash;
            trash_error = Some(
                prune_folder_trash(
                    &self.disk,
                    &trash.dir,
                    &self.place.root,
                    self.clock.now(),
                    trash.max_age,
                )
                .await
                .err()
                .map(|e| e.to_string()),
            );
        }

        let scanned = std::mem::take(&mut self.changed);
        let opts = ScanOptions {
            root: &self.place.root,
            marker_abs: &self.place.marker_abs,
            fs_behavior: self.place.fs_behavior,
            ignores: &self.place.ignores,
            cancel: &self.cancel,
        };
        let report = if scanned.all {
            scan_full(&self.disk, &self.clock, &self.store, &opts).await?
        } else {
            let paths: Vec<NfcPath> = scanned.paths.iter().cloned().collect();
            scan_scoped(&self.disk, &self.clock, &self.store, &opts, &paths).await?
        };

        self.drain().await?;
        for path in &report.unstable_paths {
            self.mark(path.clone());
        }
        self.announce(&scanned, report, trash_error);
        Ok(())
    }

    /// Records what the scan found. The counter and the generation move only if
    /// nothing changed since the scan began.
    fn announce(
        &mut self,
        scanned: &Changed,
        report: ScanReport,
        new_trash_error: Option<Option<String>>,
    ) {
        let settled = self.changed.is_empty();
        let degraded = self.watcher.degraded();
        let mut announced = None;
        self.status.send_modify(|status| {
            let FolderStatus::Running {
                counter,
                scan_gen,
                current,
                name_errors,
                unreadable_paths,
                watch_degraded,
                trash_error,
            } = status
            else {
                return;
            };
            name_errors.retain(|e| !covers(scanned, &e.path));
            name_errors.extend(report.name_errors);
            unreadable_paths.retain(|p| !covers(scanned, p.as_str()));
            unreadable_paths.extend(report.unreadable_paths);
            *watch_degraded = degraded;
            if let Some(e) = new_trash_error {
                *trash_error = e;
            }
            if settled {
                *counter = report.counter;
                *scan_gen += 1;
                *current = true;
                announced = Some(ScanCurrent {
                    counter: *counter,
                    scan_gen: *scan_gen,
                });
            }
        });
        if let Some(now_current) = announced {
            for waiter in self.waiting.drain(..) {
                let _ = waiter.send(now_current);
            }
        }
    }

    async fn wait_current(&mut self, reply: oneshot::Sender<ScanCurrent>) -> Step {
        let deadline = self.clock.instant() + BARRIER_DEADLINE;
        let flushed = tokio::select! {
            done = self.watcher.barrier() => done.is_ok(),
            () = self.clock.sleep_until(deadline) => false,
            () = self.cancel.cancelled() => return Ok(()),
        };
        self.drain().await?;
        if !flushed {
            self.note(WatchEvent::Overflow);
        }
        if let FolderStatus::Running {
            counter,
            scan_gen,
            current: true,
            ..
        } = &*self.status.borrow()
        {
            let _ = reply.send(ScanCurrent {
                counter: *counter,
                scan_gen: *scan_gen,
            });
            return Ok(());
        }
        self.waiting.push(reply);
        // Someone is waiting, so changes gather no longer.
        self.scan_at = Some(self.clock.instant());
        Ok(())
    }

    /// Takes in what the watcher already holds. `pending` alone cannot say
    /// whether the folder changed: staging under `.attn` wakes the watcher too.
    async fn drain(&mut self) -> Step {
        while self.watcher.pending() {
            let event = self.watcher.next().await?;
            self.note(event);
        }
        Ok(())
    }

    fn note(&mut self, event: WatchEvent) {
        let paths = match event {
            WatchEvent::Overflow => return self.mark_all(),
            WatchEvent::Changed(paths) => paths,
        };
        for abs in paths {
            if abs == self.place.marker_abs {
                // Every scan checks it first.
                self.mark_all();
                continue;
            }
            let Ok(rel) = abs.strip_prefix(&self.place.root) else {
                self.mark_all();
                continue;
            };
            // A name the table cannot hold is reported by its folder.
            match rel
                .ancestors()
                .find_map(|p| NfcPath::normalize(p.to_str()?).ok())
            {
                Some(path)
                    if self
                        .place
                        .ignores
                        .is_ignored_path(path.as_str(), self.place.fs_behavior) => {}
                Some(path) => self.mark(path),
                None => self.mark_all(),
            }
        }
    }

    fn mark(&mut self, path: NfcPath) {
        self.changed.paths.insert(path);
        self.changes_wait();
    }

    fn mark_all(&mut self) {
        self.changed.all = true;
        self.changes_wait();
    }

    /// The delay counts from the first change, so a stream of them cannot hold
    /// the scan off.
    fn changes_wait(&mut self) {
        if self.scan_at.is_none() {
            self.scan_at = Some(self.clock.instant() + WATCH_DELAY);
        }
        self.status.send_if_modified(|status| match status {
            FolderStatus::Running { current, .. } => std::mem::replace(current, false),
            FolderStatus::Stopped { .. } => false,
        });
    }
}

/// Whether a scan of `scanned` looked at `path`. A scan also looks at names
/// that differ from the scanned one only by case or form.
fn covers(scanned: &Changed, path: &str) -> bool {
    let path = fold_key(path);
    scanned.all
        || scanned.paths.iter().any(|scope| {
            path.strip_prefix(&fold_key(scope.as_str()))
                .is_some_and(|rest| rest.is_empty() || rest.starts_with('/'))
        })
}
