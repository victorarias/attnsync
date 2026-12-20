// Conversion of lib/model/folder.go.

use std::collections::HashSet;
use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, OnceLock, Weak};
use std::time::{Duration, Instant};

use go::chan::{Receiver, Sender};
use go::context::{CancelFunc, Context};
use go::errors::{self, Error};
use go::slog::Logger;
use go::sync::Done;
use go::time::Timer;
use parking_lot::Mutex;
use protocol::{FileInfo, FlagLocal, ShortID};
use semaphore::Semaphore;
use versioner::Versioner;

use crate::{FileError, FileInfoBatch, ModelImpl, StateTracker};

pub(crate) const KQUEUE_ITEM_COUNT_THRESHOLD: i64 = 10000;

/// Go's `folder`, the part every folder type shares. Each folder type holds
/// an `Arc<Folder>` (Go embeds `*folder`) and the folder reaches back to
/// its type's pull through `puller` (see NOTES.md).
pub(crate) struct Folder {
    pub(crate) me: Weak<Folder>,
    /// Embedded `stateTracker`.
    pub(crate) state_tracker: StateTracker,
    /// Embedded `config.FolderConfiguration`.
    pub(crate) folder_configuration: config::FolderConfiguration,
    /// Embedded `*stats.FolderStatisticsReference`.
    pub(crate) folder_statistics_reference: Arc<stats::FolderStatisticsReference>,

    pub(crate) io_limiter: Arc<Semaphore>,

    /// Go's `localFlags protocol.FlagLocal`; atomic because the receive-only
    /// folder types set it after construction (see NOTES.md).
    pub(crate) local_flags: AtomicU32,

    pub(crate) model: Weak<ModelImpl>,
    pub(crate) short_id: ShortID,
    pub(crate) db: Arc<dyn db::DB>,
    pub(crate) ignores: Arc<ignore::Matcher>,
    pub(crate) mtimefs: Arc<dyn fs::Filesystem>,
    pub(crate) mod_time_window: Duration,
    /// used externally, accessible regardless of serve
    pub(crate) done: Done,
    pub(crate) sl: Logger,

    pub(crate) scan_interval: Duration,
    pub(crate) scan_timer: Timer,
    pub(crate) scan_delay: (Sender<Duration>, Receiver<Duration>),
    pub(crate) initial_scan_finished: Done,
    pub(crate) full_scan_complete: AtomicBool,
    pub(crate) scan_scheduled: (Sender<()>, Receiver<()>),
    pub(crate) version_cleanup_interval: Duration,
    pub(crate) version_cleanup_timer: Timer,

    pub(crate) pull_scheduled: (Sender<()>, Receiver<()>),
    /// Only the serve loop touches it; a mutex because methods take `&self`.
    pub(crate) pull_pause: Mutex<Duration>,
    pub(crate) pull_fail_timer: Timer,

    pub(crate) errors_mut: Mutex<FolderErrors>,

    pub(crate) do_in_sync_chan: (Sender<SyncRequest>, Receiver<SyncRequest>),

    pub(crate) forced_rescan_requested: (Sender<()>, Receiver<()>),
    pub(crate) forced_rescan_paths_mut: Mutex<HashSet<String>>,

    pub(crate) restart_watch_chan: (Sender<()>, Receiver<()>),
    pub(crate) watch_mut: Mutex<FolderWatch>,

    /// Go's `puller puller`, set once by the folder type's constructor.
    pub(crate) puller: OnceLock<Weak<dyn Puller>>,
    pub(crate) versioner: Option<Arc<dyn Versioner>>,

    /// Only monitorWatch touches it.
    pub(crate) warned_kqueue: AtomicBool,
}

/// The fields of `folder` that Go guards with `errorsMut`.
#[derive(Default)]
pub(crate) struct FolderErrors {
    pub(crate) scan_errors: Vec<FileError>,
    pub(crate) pull_errors: Vec<FileError>,
    /// Go's `sendReceiveFolder.tempPullErrors` (pull errors that might be
    /// just transient), which Go also guards with `errorsMut`; only the
    /// send-receive folder types use it.
    pub(crate) temp_pull_errors: std::collections::HashMap<String, String>,
}

/// The fields of `folder` that Go guards with `watchMut`. `watch_chan`
/// is `None` for Go's nil channel before the first watch starts.
pub(crate) struct FolderWatch {
    pub(crate) watch_cancel: Option<CancelFunc>,
    pub(crate) watch_chan: Option<(Sender<Vec<String>>, Receiver<Vec<String>>)>,
    pub(crate) watch_err: Option<Error>,
}

pub(crate) struct SyncRequest {
    pub(crate) fn_: Box<dyn FnOnce(&Context) -> Result<(), Error> + Send>,
    pub(crate) err: Sender<Result<(), Error>>,
}

pub(crate) trait Puller: Send + Sync {
    /// true when successful and should not be retried
    fn pull(&self, ctx: &Context) -> (bool, Option<Error>);
}

/// Go's `newFolder`. The folder types adjust the configuration before
/// calling it (Go adjusts the embedded copy afterwards) and set `puller`.
pub(crate) fn new_folder(
    model: &ModelImpl,
    ignores: Arc<ignore::Matcher>,
    cfg: config::FolderConfiguration,
    ev_logger: Arc<dyn events::Logger>,
    io_limiter: Arc<Semaphore>,
    ver: Option<Arc<dyn Versioner>>,
) -> Arc<Folder> {
    let kv: Arc<dyn db::KV> = model.sdb.clone();
    let f = Arc::new_cyclic(|me| Folder {
        me: me.clone(),
        state_tracker: crate::new_state_tracker(&cfg.id, ev_logger, Some(&model.sl)),
        folder_statistics_reference: Arc::new(stats::new_folder_statistics_reference(
            db::new_typed(kv, &format!("folderstats/{}", cfg.id)),
        )),
        io_limiter,

        local_flags: AtomicU32::new(0),

        model: model.me.clone(),
        short_id: model.short_id,
        db: model.sdb.clone(),
        ignores,
        mtimefs: cfg.filesystem(&[fs::new_mtime_option(
            Arc::new(MtimeDatabase(model.sdb.clone())),
            &cfg.id,
            &[],
        )]),
        mod_time_window: cfg.mod_time_window(),
        done: Done::new(),
        sl: slogutil::logger(Some(&model.sl)).with(&[cfg.log_attr()]),

        scan_interval: Duration::from_secs(cfg.rescan_interval_s.max(0) as u64),
        scan_timer: Timer::new(Duration::ZERO), // The first scan should be done immediately.
        scan_delay: go::chan::bounded(0),
        initial_scan_finished: Done::new(),
        full_scan_complete: AtomicBool::new(false),
        scan_scheduled: go::chan::bounded(1),
        version_cleanup_interval: Duration::from_secs(
            cfg.versioning.cleanup_interval_s.max(0) as u64
        ),
        version_cleanup_timer: Timer::new(Duration::from_secs(
            cfg.versioning.cleanup_interval_s.max(0) as u64,
        )),

        // This needs to be 1-buffered so that we queue a pull if we're busy when it comes.
        pull_scheduled: go::chan::bounded(1),
        pull_pause: Mutex::new(Duration::ZERO),
        pull_fail_timer: Timer::new(Duration::ZERO),

        errors_mut: Mutex::new(FolderErrors::default()),

        do_in_sync_chan: go::chan::bounded(0),

        forced_rescan_requested: go::chan::bounded(1),
        forced_rescan_paths_mut: Mutex::new(HashSet::new()),

        restart_watch_chan: go::chan::bounded(1),
        watch_mut: Mutex::new(FolderWatch {
            watch_cancel: None,
            watch_chan: None,
            watch_err: None,
        }),

        puller: OnceLock::new(),
        versioner: ver,

        warned_kqueue: AtomicBool::new(false),

        folder_configuration: cfg,
    });
    *f.pull_pause.lock() = f.pull_base_pause();
    let _ = f.pull_fail_timer.c().recv();

    f
}

impl Folder {
    /// The strong handle to this folder (Go's `f`), for goroutines and closures.
    pub(crate) fn me(&self) -> Arc<Folder> {
        self.me.upgrade().expect("folder used after drop")
    }

    /// Go's `f.model`: the model outlives its folders.
    pub(crate) fn model(&self) -> Arc<ModelImpl> {
        self.model
            .upgrade()
            .expect("folder used after its model was dropped")
    }

    /// Go's `f.folderID` (promoted from stateTracker).
    pub(crate) fn folder_id(&self) -> &str {
        &self.state_tracker.folder_id
    }

    pub(crate) fn local_flags(&self) -> FlagLocal {
        FlagLocal(self.local_flags.load(Ordering::Relaxed))
    }

    pub(crate) fn set_local_flags(&self, flags: FlagLocal) {
        self.local_flags.store(flags.0, Ordering::Relaxed);
    }

    /// Go's `Serve`.
    pub(crate) fn serve(&self, ctx: &Context) -> Result<(), Error> {
        self.model().folders_running.fetch_add(1, Ordering::SeqCst);
        go::defer!(if let Some(m) = self.model.upgrade() {
            m.folders_running.fetch_add(-1, Ordering::SeqCst);
        });

        self.sl.debug_context(ctx, "Folder starting", &[]);
        go::defer!(self.sl.debug_context(ctx, "Folder exiting", &[]));

        self.set_state(crate::FOLDER_STARTING);

        go::defer!({
            self.scan_timer.stop();
            self.version_cleanup_timer.stop();
            self.set_state(crate::FOLDER_IDLE);
        });

        if let Err(err) = self.reconcile_block_index(ctx) {
            self.set_error(ctx, Some(err.clone()));
            return Err(err); // will get restarted by suture
        }

        if self.folder_configuration.fs_watcher_enabled && self.get_health_error().is_ok() {
            self.start_watch(ctx);
        }

        // If we're configured to not do version cleanup, or we don't have a
        // versioner, cancel and drain that timer now.
        if (self.version_cleanup_interval.is_zero() || self.versioner.is_none())
            && !self.version_cleanup_timer.stop()
        {
            let _ = self.version_cleanup_timer.c().recv();
        }

        let mut initial_completed = Some(self.initial_scan_finished.chan().clone());
        let pull_timer = Timer::new(Duration::ZERO);
        pull_timer.stop();

        self.set_state(crate::FOLDER_IDLE);

        let never_done = go::chan::never();
        let never_watch = go::chan::never();
        loop {
            let err: Option<Error>;

            let watch_chan = self
                .watch_mut
                .lock()
                .watch_chan
                .as_ref()
                .map(|(_, r)| r.clone());

            go::chan::select! {
                recv(ctx.done()) -> _ => {
                    self.done.close();
                    return Ok(());
                }

                recv(self.pull_scheduled.1) -> _ => {
                    if self.folder_configuration.puller_delay_s > 0.0 {
                        // Wait for incoming updates to settle before doing the
                        // actual pull.
                        //
                        // Only set the state to SyncWaiting if we are Idle (and
                        // not, e.g., errored) and have reason to believe there is
                        // something to sync, to avoid unnecessary flashing in the
                        // GUI.
                        let (cur, _, _) = self.get_state();
                        if cur == crate::FOLDER_IDLE
                            && let Ok(need_count) =
                                self.db.count_need(self.folder_id(), protocol::LOCAL_DEVICE_ID)
                            && need_count.total_items() > 0
                        {
                            self.set_state(crate::FOLDER_SYNC_WAITING);
                        }
                        pull_timer.reset(Duration::from_secs_f64(
                            self.folder_configuration.puller_delay_s,
                        ));
                        continue;
                    }
                    err = self.pull(ctx).1;
                }

                recv(pull_timer.c()) -> _ => {
                    err = self.pull(ctx).1;
                }

                recv(self.pull_fail_timer.c()) -> _ => {
                    let (success, e) = self.pull(ctx);
                    let mut pull_pause = self.pull_pause.lock();
                    if (e.is_some() || !success) && *pull_pause < 60 * self.pull_base_pause() {
                        // Back off from retrying to pull
                        *pull_pause *= 2;
                    }
                    err = e;
                }

                recv(initial_completed.as_ref().unwrap_or(&never_done)) -> _ => {
                    // Initial scan has completed, we should do a pull
                    initial_completed = None; // never hit this case again
                    err = self.pull(ctx).1;
                }

                recv(self.forced_rescan_requested.1) -> _ => {
                    err = self.handle_forced_rescans(ctx).err();
                }

                recv(self.scan_timer.c()) -> _ => {
                    self.sl.debug_context(ctx, "Scanning due to timer", &[]);
                    err = self.scan_timer_fired(ctx).err();
                }

                recv(self.do_in_sync_chan.1) -> req => {
                    let req = req.expect("the folder holds the doInSync sender");
                    self.sl.debug_context(ctx, "Running something due to request", &[]);
                    let res = (req.fn_)(ctx);
                    err = res.clone().err();
                    let _ = req.err.send(res);
                }

                recv(self.scan_delay.1) -> next => {
                    let next = next.expect("the folder holds the scanDelay sender");
                    self.sl.debug_context(ctx, "Delaying scan", &[]);
                    self.scan_timer.reset(next);
                    continue;
                }

                recv(self.scan_scheduled.1) -> _ => {
                    self.sl.debug_context(ctx, "Scan was scheduled", &[]);
                    self.scan_timer.reset(Duration::ZERO);
                    continue;
                }

                recv(watch_chan.as_ref().unwrap_or(&never_watch)) -> fs_events => {
                    let fs_events = fs_events.expect("the folder holds the watch sender");
                    self.sl.debug_context(ctx, "Scan due to watcher", &[]);
                    err = self.scan_subdirs(ctx, fs_events).err();
                }

                recv(self.restart_watch_chan.1) -> _ => {
                    self.sl.debug_context(ctx, "Restart watcher", &[]);
                    err = self.restart_watch(ctx).err();
                }

                recv(self.version_cleanup_timer.c()) -> _ => {
                    let (_, _, health_err) = self.get_state();
                    if health_err.is_some() {
                        continue;
                    }
                    self.sl.debug_context(ctx, "Doing version cleanup", &[]);
                    self.version_cleanup_timer_fired(ctx);
                    err = None;
                }
            }

            if let Some(e) = &err
                && svcutil::is_fatal(e)
            {
                return Err(e.clone());
            }

            // Set the state to FolderError when err is non-nil, otherwise reset
            // it back to FolderIdle.
            self.set_error(ctx, err);
        }
    }

    pub(crate) fn reconcile_block_index(&self, ctx: &Context) -> Result<(), Error> {
        if !self.folder_configuration.block_indexing {
            self.sl
                .debug_context(ctx, "Dropping block index (block indexing disabled)", &[]);
            return self.db.drop_block_index(self.folder_id());
        }
        self.sl
            .debug_context(ctx, "Populating block index if empty", &[]);
        self.db.populate_block_index(self.folder_id())
    }

    pub(crate) fn bring_to_front(&self, _file: &str) {}

    pub(crate) fn r#override(&self) {}

    pub(crate) fn revert(&self) {}

    pub(crate) fn delay_scan(&self, next: Duration) {
        go::chan::select! {
            send(self.scan_delay.0, next) -> _ => {},
            recv(self.done.chan()) -> _ => {},
        }
    }

    pub(crate) fn schedule_scan(&self) {
        // 1-buffered chan
        let _ = self.scan_scheduled.0.try_send(());
    }

    pub(crate) fn ignores_updated(&self) {
        if self.folder_configuration.fs_watcher_enabled {
            self.schedule_watch_restart();
        }
    }

    pub(crate) fn schedule_pull(&self) {
        // We might be busy doing a pull and thus not reading from this
        // channel. The channel is 1-buffered, so one notification will be
        // queued to ensure we recheck after the pull, but beyond that we must
        // make sure to not block index receiving.
        let _ = self.pull_scheduled.0.try_send(());
    }

    pub(crate) fn jobs(&self, _page: i64, _perpage: i64) -> (Vec<String>, Vec<String>, i64) {
        (Vec::new(), Vec::new(), 0)
    }

    pub(crate) fn scan(&self, subdirs: &[String]) -> Result<(), Error> {
        self.initial_scan_finished.wait();
        let f = self.me();
        let subdirs = subdirs.to_vec();
        self.do_in_sync(Box::new(move |ctx: &Context| f.scan_subdirs(ctx, subdirs)))
    }

    /// doInSync allows to run functions synchronously in folder.serve from exported,
    /// asynchronously called methods, e.g. Override.
    pub(crate) fn do_in_sync(
        &self,
        fn_: Box<dyn FnOnce(&Context) -> Result<(), Error> + Send>,
    ) -> Result<(), Error> {
        let (err_tx, err_rx) = go::chan::bounded(1);
        let req = SyncRequest { fn_, err: err_tx };

        go::chan::select! {
            send(self.do_in_sync_chan.0, req) -> _ => {
                err_rx.recv().unwrap_or_else(|_| Err(go::context::CANCELED.clone()))
            }
            recv(self.done.chan()) -> _ => Err(go::context::CANCELED.clone()),
        }
    }

    pub(crate) fn reschedule(&self) {
        if self.scan_interval.is_zero() {
            return;
        }
        // Sleep a random time between 3/4 and 5/4 of the configured interval.
        let scan_interval_nanos = self.scan_interval.as_nanos() as i64;
        let sleep_nanos =
            (scan_interval_nanos * 3 + rand::READER.int63n(2 * scan_interval_nanos)) / 4;
        let interval = Duration::from_nanos(sleep_nanos as u64);
        self.sl
            .debug("Next rescan scheduled", &[go::attr!("interval", interval)]);
        self.scan_timer.reset(interval);
    }

    pub(crate) fn get_health_error(&self) -> Result<(), Error> {
        // Check for folder errors, with the most serious and specific first and
        // generic ones like out of space on the home disk later.
        self.folder_configuration.check_path()
    }

    pub(crate) fn pull(&self, ctx: &Context) -> (bool, Option<Error>) {
        self.pull_fail_timer.stop();
        go::chan::select! {
            recv(self.pull_fail_timer.c()) -> _ => {},
            default => {},
        }

        if !self.initial_scan_finished.is_closed() {
            // Once the initial scan finished, a pull will be scheduled
            return (true, None);
        }

        // Go's deferred reset of the pause runs after the body below.
        let (success, err) = (|| -> (bool, Option<Error>) {
            // Abort early (before acquiring a limiter token) if there's a folder
            // error. This must happen before the "nothing to do" check below so
            // that up-to-date folders are also periodically health-checked.
            if let Err(err) = self.get_health_error() {
                self.sl.debug_context(
                    ctx,
                    "Skipping pull due to folder error",
                    &[slogutil::error(&err)],
                );
                return (false, Some(err));
            }

            // If there is nothing to do, don't even enter sync-waiting state.
            let need_count = match self
                .db
                .count_need(self.folder_id(), protocol::LOCAL_DEVICE_ID)
            {
                Ok(c) => c,
                Err(err) => return (false, Some(err)),
            };
            if need_count.total_items() == 0 {
                // Clears pull failures on items that were needed before, but aren't anymore.
                self.errors_mut.lock().pull_errors = Vec::new();
                return (true, None);
            }

            // Send only folder doesn't do any io, it only checks for out-of-sync
            // items that differ in metadata and updates those.
            let mut _give = None;
            if self.folder_configuration.r#type != config::FOLDER_TYPE_SEND_ONLY {
                self.set_state(crate::FOLDER_SYNC_WAITING);

                if let Err(err) = self.io_limiter.take_with_context(ctx, 1) {
                    return (true, Some(err));
                }
                _give = Some(go::macros::DeferGuard::new(|| self.io_limiter.give(1)));
            }

            let start_time = Instant::now();

            // Check if the ignore patterns changed.
            let old_hash = self.ignores.hash();
            go::defer!(if self.ignores.hash() != old_hash {
                self.ignores_updated();
            });
            if let Err(err) = self.get_health_error() {
                self.sl.debug_context(
                    ctx,
                    "Skipping pull due to folder error",
                    &[slogutil::error(&err)],
                );
                return (false, Some(err));
            }
            self.set_error(ctx, None);

            let puller = self
                .puller
                .get()
                .and_then(|p| p.upgrade())
                .expect("folder has a puller");
            let (success, err) = puller.pull(ctx);

            if success && err.is_none() {
                return (true, None);
            }

            // Pulling failed, try again later.
            let delay = *self.pull_pause.lock() + start_time.elapsed();
            self.sl.info_context(
                ctx,
                "Folder failed to sync, will be retried",
                &[go::attr!("wait", stringutil::nice_duration_string(delay))],
            );
            self.pull_fail_timer.reset(delay);

            (false, err)
        })();

        if success {
            // We're good, reset the pause interval.
            *self.pull_pause.lock() = self.pull_base_pause();
        }
        (success, err)
    }

    pub(crate) fn scan_subdirs(
        &self,
        ctx: &Context,
        mut sub_dirs: Vec<String>,
    ) -> Result<(), Error> {
        self.sl.debug_context(ctx, "Scanning", &[]);

        let old_hash = self.ignores.hash();

        self.get_health_error()?;
        self.set_error(ctx, None);

        // Check on the way out if the ignore patterns changed as part of scanning
        // this folder. If they did we should schedule a pull of the folder so that
        // we request things we might have suddenly become unignored and so on.
        go::defer!(if self.ignores.hash() != old_hash {
            self.sl.debug_context(
                ctx,
                "Ignore patterns change detected while scanning; triggering puller",
                &[],
            );
            self.ignores_updated();
            self.schedule_pull();
        });

        self.set_state(crate::FOLDER_SCAN_WAITING);

        self.io_limiter.take_with_context(ctx, 1)?;
        go::defer!(self.io_limiter.give(1));

        for i in 0..sub_dirs.len() {
            let sub = osutil::native_filename(&sub_dirs[i]);

            if sub.is_empty() {
                // A blank subdirs means to scan the entire folder. We can trim
                // the subDirs list and go on our way.
                sub_dirs = Vec::new();
                break;
            }

            sub_dirs[i] = sub;
        }

        // Clean the list of subitems to ensure that we start at a known
        // directory, and don't scan subdirectories of things we've already
        // scanned.
        sub_dirs = unify_subs(sub_dirs, &|file: &str| {
            matches!(
                self.db
                    .get_device_file(self.folder_id(), protocol::LOCAL_DEVICE_ID, file),
                Ok(Some(_))
            )
        });

        let full_scan = sub_dirs.is_empty();
        self.set_state(crate::FOLDER_SCANNING);
        self.clear_scan_errors(&sub_dirs);

        let mut batch = self.new_scan_batch();

        // Schedule a pull after scanning, but only if we actually detected any
        // changes.
        let changes = std::cell::Cell::new(0i64);
        go::defer!({
            self.sl.debug_context(
                ctx,
                "Finished scanning",
                &[go::attr!("changes", changes.get())],
            );
            if changes.get() > 0 {
                self.schedule_pull();
            }
        });

        let (changes_here, err) = self.scan_subdirs_changed_and_new(ctx, &sub_dirs, &mut batch);
        changes.set(changes.get() + changes_here);
        if let Some(err) = err {
            return Err(err);
        }

        batch.flush()?;

        if sub_dirs.is_empty() {
            // If we have no specific subdirectories to traverse, set it to one
            // empty prefix so we traverse the entire folder contents once.
            sub_dirs = vec![String::new()];
        }

        // Do a scan of the database for each prefix, to check for deleted and
        // ignored files.

        let (changes_here, err) = self.scan_subdirs_deleted_and_ignored(ctx, &sub_dirs, &mut batch);
        changes.set(changes.get() + changes_here);
        if let Some(err) = err {
            return Err(err);
        }

        batch.flush()?;

        let _ = self.folder_statistics_reference.scan_completed();
        if full_scan {
            self.full_scan_complete.store(true, Ordering::SeqCst);
        }
        Ok(())
    }

    pub(crate) fn new_scan_batch(&self) -> ScanBatch {
        let skip_in_find_rename = Arc::new(Mutex::new(HashSet::new()));
        let f = self.me();
        let skip = skip_in_find_rename.clone();
        let update_batch = crate::new_file_info_batch(Some(Box::new(move |fs: &[FileInfo]| {
            if let Err(err) = f.get_health_error() {
                f.sl.debug(
                    "Stopping scan due to folder error",
                    &[slogutil::error(&err)],
                );
                return Err(err);
            }
            let _ = f.update_locals_from_scanning(fs);
            skip.lock().clear();
            Ok(())
        })));
        ScanBatch {
            f: self.me(),
            update_batch,
            to_remove: Vec::with_capacity(MAX_TO_REMOVE),
            skip_in_find_rename,
        }
    }

    pub(crate) fn scan_subdirs_changed_and_new(
        &self,
        ctx: &Context,
        sub_dirs: &[String],
        batch: &mut ScanBatch,
    ) -> (i64, Option<Error>) {
        let mut changes = 0;

        // If we return early e.g. due to a folder health error, the scan needs
        // to be cancelled.
        let (scan_ctx, scan_cancel) = go::context::with_cancel(ctx);
        go::defer!(scan_cancel.cancel());

        let cfg = &self.folder_configuration;
        let model = self.model();
        let scan_config = scanner::Config {
            logger: Some(self.sl.clone()),
            folder: cfg.id.clone(),
            subs: sub_dirs.to_vec(),
            matcher: Some(self.ignores.clone()),
            temp_lifetime: Duration::from_secs(
                (model.cfg.options().keep_temporaries_h.max(0) as u64) * 3600,
            ),
            current_filer: Some(Arc::new(CFiler {
                db: self.db.clone(),
                folder: self.folder_id().to_string(),
            })),
            filesystem: Some(self.mtimefs.clone()),
            ignore_perms: cfg.ignore_perms,
            auto_normalize: cfg.auto_normalize,
            hashers: model.num_hashers(&cfg.id),
            short_id: self.short_id,
            progress_tick_interval_s: cfg.scan_progress_interval_s,
            local_flags: self.local_flags(),
            mod_time_window: self.mod_time_window,
            event_logger: Some(self.state_tracker.ev_logger.clone()),
            scan_ownership: cfg.send_ownership || cfg.sync_ownership,
            scan_xattrs: cfg.send_xattrs || cfg.sync_xattrs,
            xattr_filter: Some(Arc::new(cfg.xattr_filter.clone())),
        };
        drop(model);
        let fchan = if cfg.r#type == config::FOLDER_TYPE_RECEIVE_ENCRYPTED {
            scanner::walk_without_hashing(&scan_ctx, scan_config)
        } else {
            scanner::walk(&scan_ctx, scan_config)
        };

        for res in fchan.iter() {
            if let Some(err) = &res.err {
                self.new_scan_error(&res.path, err);
                continue;
            }

            if let Err(err) = batch.flush_if_full() {
                // Prevent a race between the scan aborting due to context
                // cancellation and releasing the snapshot in defer here.
                scan_cancel.cancel();
                for _ in fchan.iter() {}
                return (changes, Some(err));
            }

            match batch.update(res.file.clone()) {
                Err(err) => return (0, Some(err)),
                Ok(true) => changes += 1,
                Ok(false) => {}
            }

            if cfg.r#type == config::FOLDER_TYPE_RECEIVE_ONLY
                || cfg.r#type == config::FOLDER_TYPE_RECEIVE_ENCRYPTED
            {
            } else {
                // Rename detection is comparatively expensive, so only attempt
                // it for files that appeared as new on disk during this scan. A
                // rename that overwrites an existing file (the destination path
                // already had an entry, so it scans as an update rather than a
                // new file) is not optimised as a rename.
                if res.file.new
                    && res.file.size > 0
                    && let Some(nf) = self.find_rename(ctx, &res.file, batch)
                {
                    match batch.update(nf) {
                        Err(err) => return (0, Some(err)),
                        Ok(true) => changes += 1,
                        Ok(false) => {}
                    }
                }
            }
        }

        (changes, None)
    }

    pub(crate) fn scan_subdirs_deleted_and_ignored(
        &self,
        ctx: &Context,
        sub_dirs: &[String],
        batch: &mut ScanBatch,
    ) -> (i64, Option<Error>) {
        let mut to_ignore: Vec<FileInfo> = Vec::new();
        let mut ignored_parent = String::new();
        let mut changes = 0;

        // Go's labelled loop: how an item ends the iteration.
        enum Flow {
            BreakOuter,
            Return(i64, Option<Error>),
        }

        'outer: for sub in sub_dirs {
            let mut flow: Option<Flow> = None;
            let (seq, err_fn) = self.db.all_local_files_with_prefix(
                self.folder_id(),
                protocol::LOCAL_DEVICE_ID,
                sub,
            );
            itererr::zip(seq, err_fn)(&mut |item: Result<FileInfo, Error>| {
                let r: Option<Flow> = 'item: {
                    let mut fi = match item {
                        Err(err) => break 'item Some(Flow::Return(changes, Some(err))),
                        Ok(fi) => fi,
                    };

                    if ctx.err().is_some() {
                        break 'item Some(Flow::BreakOuter);
                    }

                    if let Err(err) = batch.flush_if_full() {
                        break 'item Some(Flow::Return(0, Some(err)));
                    }

                    if !ignored_parent.is_empty() && !fs::is_parent(&fi.name, &ignored_parent) {
                        for file in &to_ignore {
                            self.sl.debug_context(
                                ctx,
                                "Marking file as ignored",
                                &[slogutil::file_path(&file.name)],
                            );
                            let mut nf = file.clone();
                            nf.set_ignored();
                            match batch.update(nf) {
                                Err(err) => break 'item Some(Flow::Return(0, Some(err))),
                                Ok(true) => changes += 1,
                                Ok(false) => {}
                            }
                            if let Err(err) = batch.flush_if_full() {
                                break 'item Some(Flow::Return(0, Some(err)));
                            }
                        }
                        to_ignore.clear();
                        ignored_parent = String::new();
                    }

                    let ignored = self.ignores.match_(&fi.name).is_ignored();
                    if fi.is_ignored() && ignored {
                        break 'item None;
                    } else if !fi.is_ignored() && ignored {
                        // File was not ignored at last pass but has been ignored.
                        if fi.is_directory() {
                            // Delay ignoring as a child might be unignored.
                            if ignored_parent.is_empty() {
                                // If the parent wasn't ignored already, set
                                // this path as the "highest" ignored parent
                                ignored_parent = fi.name.clone();
                            }
                            to_ignore.push(fi);
                            break 'item None;
                        }

                        self.sl.debug_context(
                            ctx,
                            "Marking file as ignored",
                            &[slogutil::file_path(&fi.name)],
                        );
                        let mut nf = fi;
                        nf.set_ignored();
                        match batch.update(nf) {
                            Err(err) => break 'item Some(Flow::Return(0, Some(err))),
                            Ok(true) => changes += 1,
                            Ok(false) => {}
                        }
                    } else if (fi.is_ignored() && !ignored)
                        // Successfully scanned items are already un-ignored during
                        // the scan, so check whether it is deleted (Go's fallthrough).
                        || (!fi.is_ignored() && !fi.is_deleted() && !fi.is_unsupported())
                    {
                        // The file is not ignored, deleted or unsupported. Lets check if
                        // it's still here. Simply stat:ing it won't do as there are
                        // tons of corner cases (e.g. parent dir->symlink, missing
                        // permissions)
                        if !osutil::is_deleted(&*self.mtimefs, &fi.name) {
                            if !ignored_parent.is_empty() {
                                // Don't ignore parents of this not ignored item
                                to_ignore.clear();
                                ignored_parent = String::new();
                            }
                            match self.reconcile_receive_only_to_global(&fi, batch) {
                                Err(err) => break 'item Some(Flow::Return(0, Some(err))),
                                Ok(true) => changes += 1,
                                Ok(false) => {}
                            }
                            break 'item None;
                        }
                        let mut nf = fi.clone();
                        nf.set_deleted(self.short_id);
                        nf.local_flags = self.local_flags();
                        if fi.should_conflict() {
                            // We do not want to override the global version with
                            // the deleted file. Setting to an empty version makes
                            // sure the file gets in sync on the following pull.
                            nf.version = protocol::Vector::default();
                        }
                        self.sl.debug_context(
                            ctx,
                            "Marking file as deleted",
                            &[slogutil::file_path(&nf.name)],
                        );
                        match batch.update(nf) {
                            Err(err) => break 'item Some(Flow::Return(0, Some(err))),
                            Ok(true) => changes += 1,
                            Ok(false) => {}
                        }
                    } else if fi.is_deleted() && fi.is_receive_only_changed() {
                        let t = self.folder_configuration.r#type;
                        if t == config::FOLDER_TYPE_RECEIVE_ONLY
                            || t == config::FOLDER_TYPE_RECEIVE_ENCRYPTED
                        {
                            match self.db.get_global_file(self.folder_id(), &fi.name) {
                                Err(err) => break 'item Some(Flow::Return(0, Some(err))),
                                Ok(None) => {}
                                Ok(Some(gf)) if gf.is_receive_only_changed() => {
                                    self.sl.debug_context(
                                        ctx,
                                        "Removing deleted receive-only item that is globally receive-only from db",
                                        &[slogutil::file_path(&fi.name)],
                                    );
                                    batch.remove(&fi.name);
                                    changes += 1;
                                }
                                Ok(Some(gf)) if gf.is_deleted() => {
                                    // Our item is deleted and the global item is deleted too. We just
                                    // pretend it is a normal deleted file (nobody cares about that).
                                    self.sl.debug_context(
                                        ctx,
                                        "Marking globally deleted item as not locally changed",
                                        &[slogutil::file_path(&fi.name)],
                                    );
                                    fi.local_flags &= !protocol::FLAG_LOCAL_RECEIVE_ONLY;
                                    match batch.update(fi) {
                                        Err(err) => {
                                            break 'item Some(Flow::Return(0, Some(err)));
                                        }
                                        Ok(true) => changes += 1,
                                        Ok(false) => {}
                                    }
                                }
                                Ok(Some(_)) => {}
                            }
                        } else {
                            // No need to bump the version for a file that was and is
                            // deleted and just the folder type/local flags changed.
                            fi.local_flags &= !protocol::FLAG_LOCAL_RECEIVE_ONLY;
                            self.sl.debug_context(
                                ctx,
                                "Removing receive-only flag on deleted item",
                                &[slogutil::file_path(&fi.name)],
                            );
                            match batch.update(fi) {
                                Err(err) => break 'item Some(Flow::Return(0, Some(err))),
                                Ok(true) => changes += 1,
                                Ok(false) => {}
                            }
                        }
                    }
                    None
                };
                match r {
                    None => true,
                    Some(fl) => {
                        flow = Some(fl);
                        false
                    }
                }
            });
            match flow {
                Some(Flow::BreakOuter) => break 'outer,
                Some(Flow::Return(n, err)) => return (n, err),
                None => {}
            }

            if let Some(err) = ctx.err() {
                return (changes, Some(err));
            }

            if !to_ignore.is_empty() {
                for file in &to_ignore {
                    self.sl.debug_context(
                        ctx,
                        "Marking file as ignored",
                        &[slogutil::file_path(&file.name)],
                    );
                    let mut nf = file.clone();
                    nf.set_ignored();
                    match batch.update(nf) {
                        Err(err) => return (0, Some(err)),
                        Ok(true) => changes += 1,
                        Ok(false) => {}
                    }
                    if let Err(err) = batch.flush_if_full() {
                        return (0, Some(err));
                    }
                }
                to_ignore.clear();
            }
        }

        (changes, None)
    }

    pub(crate) fn reconcile_receive_only_to_global(
        &self,
        fi: &FileInfo,
        batch: &mut ScanBatch,
    ) -> Result<bool, Error> {
        let cfg = &self.folder_configuration;
        if cfg.r#type != config::FOLDER_TYPE_RECEIVE_ONLY
            && cfg.r#type != config::FOLDER_TYPE_RECEIVE_ENCRYPTED
        {
            return Ok(false);
        }
        if !fi.is_receive_only_changed() {
            return Ok(false);
        }
        let gf = match self.db.get_global_file(self.folder_id(), &fi.name)? {
            // No global to adopt, or the global item is our own receive-only
            // change (nothing to reconcile against).
            None => return Ok(false),
            Some(gf) if gf.is_receive_only_changed() => return Ok(false),
            Some(gf) => gf,
        };
        if !gf.is_equivalent_optional(
            fi,
            protocol::FileInfoComparison {
                mod_time_window: self.mod_time_window,
                ignore_perms: cfg.ignore_perms,
                ignore_blocks: true,
                ignore_flags: protocol::FLAG_LOCAL_RECEIVE_ONLY,
                ignore_ownership: !cfg.sync_ownership && !cfg.send_ownership,
                ignore_xattrs: !cfg.sync_xattrs && !cfg.send_xattrs,
            },
        ) {
            return Ok(false);
        }
        self.sl.debug(
            "Merging identical locally changed item with global",
            &[slogutil::file_path(&fi.name)],
        );
        batch.update(gf)
    }

    pub(crate) fn find_rename(
        &self,
        ctx: &Context,
        file: &FileInfo,
        batch: &mut ScanBatch,
    ) -> Option<FileInfo> {
        if file.blocks.is_empty() || file.size == 0 {
            return None;
        }

        let mut found: Option<FileInfo> = None;

        let (seq, err_fn) = self
            .db
            .all_local_files_with_blocks_hash(self.folder_id(), &file.blocks_hash);
        itererr::zip(seq, err_fn)(&mut |item: Result<db::FileMetadata, Error>| {
            let fi = match item {
                Err(_) => {
                    found = None;
                    return false;
                }
                Ok(fi) => fi,
            };

            if ctx.err().is_some() {
                return false;
            }

            if fi.name == file.name {
                return true;
            }

            if batch.should_skip_in_find_renames(&fi.name) {
                return true;
            }

            if fi.should_conflict() {
                return true;
            }

            if self.ignores.match_(&fi.name).is_ignored() {
                return true;
            }

            // Only check the size.
            // No point checking block equality, as that uses BlocksHash comparison if that is set (which it will be).
            // No point checking BlocksHash comparison as WithBlocksHash already does that.
            if file.size != fi.size {
                return true;
            }

            if !osutil::is_deleted(&*self.mtimefs, &fi.name) {
                batch.mark_skip_in_find_rename(&fi.name);
                return true;
            }

            let mut nf =
                match self
                    .db
                    .get_device_file(self.folder_id(), protocol::LOCAL_DEVICE_ID, &fi.name)
                {
                    Ok(Some(nf)) if nf.sequence == fi.sequence => nf,
                    _ => return true,
                };
            nf.set_deleted(self.short_id);
            nf.local_flags = self.local_flags();
            found = Some(nf);
            batch.mark_skip_in_find_rename(&fi.name);
            false
        });

        found
    }

    pub(crate) fn scan_timer_fired(&self, ctx: &Context) -> Result<(), Error> {
        let err = self.scan_subdirs(ctx, Vec::new());

        if !self.initial_scan_finished.is_closed() {
            match &err {
                Ok(()) => self.sl.info_context(ctx, "Completed initial scan", &[]),
                Err(e) if errors::is(e, &go::context::CANCELED) => {
                    // Suppressed: context was canceled (e.g. by user)
                }
                Err(e) => {
                    self.sl
                        .error_context(ctx, "Failed initial scan", &[slogutil::error(e)]);
                }
            }
            self.initial_scan_finished.close();
        }

        self.reschedule();

        err
    }

    pub(crate) fn version_cleanup_timer_fired(&self, ctx: &Context) {
        self.set_state(crate::FOLDER_CLEAN_WAITING);

        if self.io_limiter.take_with_context(ctx, 1).is_err() {
            return;
        }
        go::defer!(self.io_limiter.give(1));

        self.set_state(crate::FOLDER_CLEANING);

        let versioner = self
            .versioner
            .as_ref()
            .expect("version cleanup runs only with a versioner");
        if let Err(err) = versioner.clean(ctx) {
            self.sl
                .warn_context(ctx, "Failed to clean versions", &[slogutil::error(&err)]);
        }

        self.version_cleanup_timer
            .reset(self.version_cleanup_interval);
    }

    pub(crate) fn watch_error(&self) -> Option<Error> {
        self.watch_mut.lock().watch_err.clone()
    }

    /// stopWatch immediately aborts watching and may be called asynchronously
    pub(crate) fn stop_watch(&self) {
        if let Some(cancel) = &self.watch_mut.lock().watch_cancel {
            cancel.cancel();
        }
        self.set_watch_error(None, Duration::ZERO);
    }

    /// scheduleWatchRestart makes sure watching is restarted from the main for loop
    /// in a folder's Serve and thus may be called asynchronously (e.g. when ignores change).
    pub(crate) fn schedule_watch_restart(&self) {
        // We might be busy doing a pull and thus not reading from this
        // channel. The channel is 1-buffered, so one notification will be
        // queued to ensure we recheck after the pull.
        let _ = self.restart_watch_chan.0.try_send(());
    }

    /// restartWatch should only ever be called synchronously. If you want to use
    /// this asynchronously, you should probably use scheduleWatchRestart instead.
    pub(crate) fn restart_watch(&self, ctx: &Context) -> Result<(), Error> {
        self.stop_watch();
        self.start_watch(ctx);
        self.scan_subdirs(ctx, Vec::new())
    }

    /// startWatch should only ever be called synchronously. If you want to use
    /// this asynchronously, you should probably use scheduleWatchRestart instead.
    pub(crate) fn start_watch(&self, ctx: &Context) {
        let (watch_ctx, cancel) = go::context::with_cancel(ctx);
        {
            let mut w = self.watch_mut.lock();
            w.watch_chan = Some(go::chan::bounded(0));
            w.watch_cancel = Some(cancel);
        }
        let f = self.me();
        std::thread::Builder::new()
            .name(format!("folder.monitorWatch {}", self.folder_id()))
            .spawn(move || f.monitor_watch(&watch_ctx))
            .expect("spawning folder.monitorWatch");
    }

    /// monitorWatch starts the filesystem watching and retries every minute on failure.
    /// It should not be used except in startWatch.
    pub(crate) fn monitor_watch(&self, ctx: &Context) {
        let fail_timer = Timer::new(Duration::ZERO);
        let (mut aggr_ctx, mut aggr_cancel) = go::context::with_cancel(ctx);
        let mut err_chan: Option<Receiver<Error>> = None;
        let mut warned_outside = false;
        let mut last_watch = Instant::now();
        let mut pause = Duration::from_secs(60);
        // Subscribe to folder summaries only on kqueue systems, to warn about potential high resource usage
        let mut summary_sub: Option<Arc<dyn events::Subscription>> = None;
        let mut summary_chan: Option<Receiver<events::Event>> = None;
        if fs::WATCH_KQUEUE && !self.warned_kqueue.load(Ordering::Relaxed) {
            match self
                .state_tracker
                .ev_logger
                .subscribe_context(ctx, events::FOLDER_SUMMARY)
            {
                Err(_) => {
                    aggr_cancel.cancel();
                    fail_timer.stop();
                    return;
                }
                Ok(sub) => {
                    summary_chan = Some(sub.c().clone());
                    summary_sub = Some(sub);
                }
            }
        }
        let never_err = go::chan::never();
        let never_ev = go::chan::never();
        loop {
            go::chan::select! {
                recv(fail_timer.c()) -> _ => {
                    let res = self.mtimefs.watch(
                        ".",
                        self.ignores.clone(),
                        ctx,
                        self.folder_configuration.ignore_perms,
                    );
                    // Only a scan that starts after this attempt finds the changes
                    // made while no watch was running: before the first watch, during
                    // a restart, and while failed watches retry (once per minute
                    // initially, increased to max one hour).
                    self.schedule_scan();
                    self.set_watch_error(res.as_ref().err().cloned(), pause);
                    let (event_chan, errs) = match res {
                        Err(_) => {
                            fail_timer.reset(pause);
                            if pause < Duration::from_secs(60 * 60) {
                                pause *= 2;
                            }
                            continue;
                        }
                        Ok(chans) => chans,
                    };
                    err_chan = Some(errs);
                    last_watch = Instant::now();
                    let out = self
                        .watch_mut
                        .lock()
                        .watch_chan
                        .as_ref()
                        .map(|(s, _)| s.clone())
                        .expect("startWatch made the watch channel");
                    watchaggregator::aggregate(
                        &aggr_ctx,
                        event_chan,
                        out,
                        self.folder_configuration.clone(),
                        self.model().cfg.clone(),
                        self.state_tracker.ev_logger.clone(),
                    );
                    self.sl.debug_context(ctx, "Started filesystem watcher", &[]);
                }
                recv(err_chan.as_ref().unwrap_or(&never_err)) -> res => {
                    let err = match res {
                        Ok(err) => err,
                        Err(_) => {
                            // The watch ended because ctx is done (Go's
                            // channel stays open and never delivers).
                            err_chan = None;
                            continue;
                        }
                    };
                    let next;
                    let dur = last_watch.elapsed();
                    if dur > pause {
                        pause = Duration::from_secs(60);
                        next = Duration::ZERO;
                    } else {
                        next = pause - dur;
                        if pause < Duration::from_secs(60 * 60) {
                            pause *= 2;
                        }
                    }
                    fail_timer.reset(next);
                    self.set_watch_error(Some(err.clone()), next);
                    // This error was previously a panic and should never occur, so generate
                    // a warning, but don't do it repetitively.
                    if errors::as_ref::<fs::WatchEventOutsideRootError>(&err).is_some() {
                        if !warned_outside {
                            slogutil::logger(Some(&self.sl)).warn_context(ctx, &err.error(), &[]);
                            warned_outside = true;
                        }
                        self.state_tracker.ev_logger.log(
                            events::FAILURE,
                            events::data(
                                "watching for changes encountered an event outside of the filesystem root"
                                    .to_string(),
                            ),
                        );
                    }
                    aggr_cancel.cancel();
                    err_chan = None;
                    (aggr_ctx, aggr_cancel) = go::context::with_cancel(ctx);
                }
                recv(summary_chan.as_ref().unwrap_or(&never_ev)) -> ev => {
                    let Ok(ev) = ev else {
                        summary_chan = None;
                        continue;
                    };
                    match ev.data_as::<crate::FolderSummaryEventData>() {
                        None => {
                            self.state_tracker.ev_logger.log(
                                events::FAILURE,
                                events::data(
                                    "Unexpected type of folder-summary event in folder.monitorWatch"
                                        .to_string(),
                                ),
                            );
                        }
                        Some(data) => {
                            if data.folder == self.folder_id()
                                && data.summary.as_ref().is_some_and(|s| {
                                    s.local_total_items - s.local_deleted
                                        > KQUEUE_ITEM_COUNT_THRESHOLD
                                })
                            {
                                self.warned_kqueue.store(true, Ordering::Relaxed);
                                if let Some(sub) = summary_sub.take() {
                                    sub.unsubscribe();
                                }
                                summary_chan = None;
                                slogutil::logger(Some(&self.sl)).warn_context(
                                    ctx,
                                    "Filesystem watching (kqueue) is enabled with a lot of files/directories, which requires a lot of resources and might slow down your system significantly",
                                    &[self.folder_configuration.log_attr()],
                                );
                            }
                        }
                    }
                }
                recv(ctx.done()) -> _ => {
                    aggr_cancel.cancel(); // for good measure and keeping the linters happy
                    // Go's deferred cleanup.
                    aggr_cancel.cancel();
                    if summary_chan.is_some()
                        && let Some(sub) = &summary_sub
                    {
                        sub.unsubscribe();
                    }
                    return;
                }
            }
        }
    }

    /// setWatchError sets the current error state of the watch and should be called
    /// regardless of whether err is nil or not.
    pub(crate) fn set_watch_error(&self, err: Option<Error>, next_try_in: Duration) {
        let prev_err = {
            let mut w = self.watch_mut.lock();
            std::mem::replace(&mut w.watch_err, err.clone())
        };
        if err != prev_err {
            let mut data = serde_json::Map::new();
            data.insert("folder".into(), self.folder_configuration.id.clone().into());
            if let Some(prev) = &prev_err {
                data.insert("from".into(), prev.error().into());
            }
            if let Some(e) = &err {
                data.insert("to".into(), e.error().into());
            }
            self.state_tracker.ev_logger.log(
                events::FOLDER_WATCH_STATE_CHANGED,
                events::data(serde_json::Value::Object(data)),
            );
        }
        let Some(e) = &err else {
            return;
        };
        let attrs = [
            go::attr!("wait", go::time::format_duration(next_try_in)),
            slogutil::error(e),
        ];
        if prev_err != err {
            self.sl.warn("Failed to start filesystem watcher", &attrs);
        } else {
            self.sl.debug("Failed to start filesystem watcher", &attrs);
        }
    }

    /// setError sets the folder state to FolderError with the specified error or
    /// to FolderIdle if the error is nil
    pub(crate) fn set_error(&self, ctx: &Context, err: Option<Error>) {
        if ctx.err().is_some() {
            return;
        }

        let (state, _, old_err) = self.get_state();
        match (&err, &old_err) {
            (Some(e), Some(o)) if o.error() == e.error() => {
                // The error is the same as the old error, no change is required
                return;
            }
            (None, None) if state == crate::FOLDER_IDLE => {
                // No error before or now, and we are already Idle
                return;
            }
            _ => {}
        }

        if let Some(e) = &err {
            match &old_err {
                None => self
                    .sl
                    .warn_context(ctx, "Error on folder", &[slogutil::error(e)]),
                Some(o) => self.sl.info_context(
                    ctx,
                    "Folder error changed",
                    &[slogutil::error(e), go::attr!("previously", o)],
                ),
            }
        } else if old_err.is_some() {
            self.sl.info_context(ctx, "Folder error cleared", &[]);
            self.schedule_pull();
        }

        if self.folder_configuration.fs_watcher_enabled {
            if err.is_some() {
                self.stop_watch();
            } else if old_err.is_some() {
                self.schedule_watch_restart();
            }
        }

        self.state_tracker.set_error(err);
    }

    pub(crate) fn pull_base_pause(&self) -> Duration {
        if self.folder_configuration.puller_pause_s == 0 {
            return crate::DEFAULT_PULLER_PAUSE;
        }
        Duration::from_secs(self.folder_configuration.puller_pause_s as u64)
    }

    pub(crate) fn new_scan_error(&self, path: &str, err: &Error) {
        let mut errs = self.errors_mut.lock();
        self.sl.warn(
            "Failed to scan",
            &[slogutil::file_path(path), slogutil::error(err.clone())],
        );
        errs.scan_errors.push(FileError {
            err: err.to_string(),
            path: path.to_string(),
        });
    }

    pub(crate) fn clear_scan_errors(&self, sub_dirs: &[String]) {
        let mut errs = self.errors_mut.lock();
        if sub_dirs.is_empty() {
            errs.scan_errors = Vec::new();
            return;
        }
        errs.scan_errors.retain(|fe| {
            !sub_dirs
                .iter()
                .any(|sub| fe.path == *sub || fs::is_parent(&fe.path, sub))
        });
    }

    pub(crate) fn errors(&self) -> Vec<FileError> {
        let errs = self.errors_mut.lock();
        let mut errors: Vec<FileError> = errs
            .scan_errors
            .iter()
            .chain(errs.pull_errors.iter())
            .cloned()
            .collect();
        errors.sort_by(|a, b| a.path.cmp(&b.path));
        errors
    }

    /// ScheduleForceRescan marks the file such that it gets rehashed on next scan, and schedules a scan.
    pub(crate) fn schedule_force_rescan(&self, path: &str) {
        self.forced_rescan_paths_mut.lock().insert(path.to_string());
        let _ = self.forced_rescan_requested.0.try_send(());
    }

    pub(crate) fn update_locals_from_scanning(&self, fs: &[FileInfo]) -> Result<(), Error> {
        self.update_locals(fs)?;
        self.emit_disk_change_events(fs, events::LOCAL_CHANGE_DETECTED);
        Ok(())
    }

    pub(crate) fn update_locals_from_pulling(&self, fs: &[FileInfo]) -> Result<(), Error> {
        self.update_locals(fs)?;
        self.emit_disk_change_events(fs, events::REMOTE_CHANGE_DETECTED);
        Ok(())
    }

    pub(crate) fn update_locals(&self, fs: &[FileInfo]) -> Result<(), Error> {
        let mut opts: Vec<db::UpdateOption> = Vec::new();
        if !self.folder_configuration.block_indexing {
            opts.push(db::with_skip_block_index());
        }
        self.db
            .update(self.folder_id(), protocol::LOCAL_DEVICE_ID, fs, &opts)?;

        let mut filenames = Vec::with_capacity(fs.len());
        {
            let mut forced = self.forced_rescan_paths_mut.lock();
            for file in fs {
                filenames.push(file.name.clone());
                // No need to rescan a file that was changed since anyway.
                forced.remove(&file.name);
            }
        }

        let seq = self
            .db
            .get_device_sequence(self.folder_id(), protocol::LOCAL_DEVICE_ID)?;
        self.state_tracker.ev_logger.log(
            events::LOCAL_INDEX_UPDATED,
            events::data(serde_json::json!({
                "folder": self.folder_configuration.id,
                "items": fs.len(),
                "filenames": filenames,
                "sequence": seq,
                "version": seq, // legacy for sequence
            })),
        );
        Ok(())
    }

    pub(crate) fn emit_disk_change_events(
        &self,
        fs: &[FileInfo],
        type_of_event: events::EventType,
    ) {
        for file in fs {
            if file.is_invalid() {
                continue;
            }

            let mut obj_type = "file";
            let mut action = "modified";

            if file.is_deleted() {
                action = "deleted";
            }

            if file.is_symlink() {
                obj_type = "symlink";
            } else if file.is_directory() {
                obj_type = "dir";
            }

            // Two different events can be fired here based on what EventType is passed into function
            let cfg = &self.folder_configuration;
            let data: std::collections::HashMap<String, String> = [
                ("folder", cfg.id.clone()),
                ("folderID", cfg.id.clone()), // incorrect, deprecated, kept for historical compliance
                ("label", cfg.label.clone()),
                ("action", action.to_string()),
                ("type", obj_type.to_string()),
                ("path", go::filepath::from_slash(&file.name).to_string()),
                ("modifiedBy", file.modified_by.to_string()),
            ]
            .into_iter()
            .map(|(k, v)| (k.to_string(), v))
            .collect();
            self.state_tracker
                .ev_logger
                .log(type_of_event, events::data(data));
        }
    }

    pub(crate) fn handle_forced_rescans(&self, ctx: &Context) -> Result<(), Error> {
        let paths: Vec<String> = {
            let mut forced = self.forced_rescan_paths_mut.lock();
            std::mem::take(&mut *forced).into_iter().collect()
        };
        if paths.is_empty() {
            return Ok(());
        }

        let db = self.db.clone();
        let folder = self.folder_id().to_string();
        let mut batch = crate::new_file_info_batch(Some(Box::new(move |fs: &[FileInfo]| {
            db.update(&folder, protocol::LOCAL_DEVICE_ID, fs, &[])
        })));

        for path in &paths {
            batch.flush_if_full()?;

            let Some(mut fi) =
                self.db
                    .get_device_file(self.folder_id(), protocol::LOCAL_DEVICE_ID, path)?
            else {
                continue;
            };
            fi.set_must_rescan();
            batch.append(fi);
        }

        batch.flush()?;

        self.scan_subdirs(ctx, paths)
    }

    pub(crate) fn scan_complete(&self) -> bool {
        self.full_scan_complete.load(Ordering::SeqCst)
    }
}

impl fmt::Display for Folder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}/{}@{:p}",
            self.folder_configuration.r#type,
            self.folder_id(),
            self
        )
    }
}

pub(crate) const MAX_TO_REMOVE: usize = 1000;

pub(crate) struct ScanBatch {
    pub(crate) f: Arc<Folder>,
    pub(crate) update_batch: FileInfoBatch,
    pub(crate) to_remove: Vec<String>,
    /// Shared with `update_batch`'s flush function, which clears it (Go's
    /// closure reaches it through the batch pointer).
    pub(crate) skip_in_find_rename: Arc<Mutex<HashSet<String>>>,
}

impl ScanBatch {
    pub(crate) fn remove(&mut self, item: &str) {
        self.to_remove.push(item.to_string());
    }

    pub(crate) fn flush_to_remove(&mut self) -> Result<(), Error> {
        if !self.to_remove.is_empty() {
            self.f.db.drop_files_named(
                self.f.folder_id(),
                protocol::LOCAL_DEVICE_ID,
                &self.to_remove,
            )?;
            self.to_remove.clear();
        }
        Ok(())
    }

    pub(crate) fn flush(&mut self) -> Result<(), Error> {
        self.flush_to_remove()?;
        self.update_batch.flush()
    }

    pub(crate) fn flush_if_full(&mut self) -> Result<(), Error> {
        if self.to_remove.len() >= MAX_TO_REMOVE {
            self.flush_to_remove()?;
        }
        self.update_batch.flush_if_full()
    }

    pub(crate) fn mark_skip_in_find_rename(&mut self, name: &str) {
        self.skip_in_find_rename.lock().insert(name.to_string());
    }

    pub(crate) fn should_skip_in_find_renames(&self, name: &str) -> bool {
        self.skip_in_find_rename.lock().contains(name)
    }

    /// Update adds the fileinfo to the batch for updating, and does a few checks.
    /// It returns false if the checks result in the file not going to be updated or removed.
    pub(crate) fn update(&mut self, fi: FileInfo) -> Result<bool, Error> {
        // Check for a "virtual" parent directory of encrypted files. We don't track
        // it, but check if anything still exists within and delete it otherwise.
        let t = self.f.folder_configuration.r#type;
        if t == config::FOLDER_TYPE_RECEIVE_ENCRYPTED
            && fi.is_directory()
            && protocol::is_encrypted_parent(&fs::path_components(&fi.name))
        {
            if let Ok(names) = self.f.mtimefs.dir_names(&fi.name)
                && names.is_empty()
            {
                let _ = self.f.mtimefs.remove(&fi.name);
            }
            return Ok(false);
        }
        // A deleted receive-only item whose global item is our own receive-only
        // change need not be tracked at all.
        if fi.is_deleted()
            && (t == config::FOLDER_TYPE_RECEIVE_ONLY || t == config::FOLDER_TYPE_RECEIVE_ENCRYPTED)
        {
            match self.f.db.get_global_file(self.f.folder_id(), &fi.name) {
                Err(err) => return Err(err),
                Ok(Some(gf)) if gf.is_receive_only_changed() => {
                    self.remove(&fi.name);
                    self.f.sl.debug(
                        "Deleting deleted receive-only local-changed file",
                        &[slogutil::file_path(&fi.name)],
                    );
                    return Ok(true);
                }
                Ok(_) => {}
            }
        }
        self.update_batch.append(fi);
        Ok(true)
    }
}

/// unifySubs takes a list of files or directories and trims them down to
/// themselves or the closest parent that exists() returns true for, while
/// removing duplicates and subdirectories. That is, if we have foo/ in the
/// list, we don't also need foo/bar/ because that's already covered.
pub(crate) fn unify_subs(dirs: Vec<String>, exists: &dyn Fn(&str) -> bool) -> Vec<String> {
    let mut dirs = dirs;
    if dirs.is_empty() {
        return Vec::new();
    }
    dirs.sort();
    if dirs[0].is_empty() || dirs[0] == "." || dirs[0] == fs::PATH_SEPARATOR.to_string() {
        return Vec::new();
    }
    let mut prev = "./".to_string(); // Anything that can't be parent of a clean path
    let mut i = 0;
    while i < dirs.len() {
        let mut dir = match fs::canonicalize(&dirs[i]) {
            Ok(dir) => dir,
            Err(err) => {
                slogutil::logger(None).debug(
                    "Skipping directory for scan",
                    &[go::attr!("dir", &dirs[i]), slogutil::error(&err)],
                );
                dirs.remove(i);
                continue;
            }
        };
        if dir == prev || fs::is_parent(&dir, &prev) {
            dirs.remove(i);
            continue;
        }
        let mut parent = go::filepath::dir(&dir);
        while parent != "." && parent != fs::PATH_SEPARATOR.to_string() && !exists(&parent) {
            dir = parent;
            parent = go::filepath::dir(&dir);
        }
        dirs[i] = dir.clone();
        prev = dir;
        i += 1;
    }
    dirs
}

/// Go's `cFiler`: the scanner's view of the folder's current files.
pub(crate) struct CFiler {
    pub(crate) db: Arc<dyn db::DB>,
    pub(crate) folder: String,
}

impl scanner::CurrentFiler for CFiler {
    /// Implements scanner.CurrentFiler
    fn current_file(&self, file: &str) -> Option<FileInfo> {
        match self
            .db
            .get_device_file(&self.folder, protocol::LOCAL_DEVICE_ID, file)
        {
            Ok(Some(fi)) => Some(fi),
            _ => None,
        }
    }
}

/// Helpers the folder types share with Go's promoted methods of the
/// embedded `stateTracker` and `*stats.FolderStatisticsReference`.
impl Folder {
    pub(crate) fn set_state(&self, new_state: crate::FolderState) {
        self.state_tracker.set_state(new_state)
    }

    pub(crate) fn get_state(&self) -> (crate::FolderState, go::time::Time, Option<Error>) {
        self.state_tracker.get_state()
    }

    pub(crate) fn get_statistics(&self) -> Result<stats::FolderStatistics, Error> {
        self.folder_statistics_reference.get_statistics()
    }
}

/// Go passes `f.db` (a `db.DB`) to `fs.NewMtimeOption`, which takes an
/// `fs.Database`; Go's interfaces are structural, Rust's are nominal, so
/// this adapter forwards db::DB's MtimeFS methods.
pub(crate) struct MtimeDatabase(pub(crate) Arc<dyn db::DB>);

impl fs::Database for MtimeDatabase {
    fn get_mtime(&self, folder: &str, name: &str) -> (go::time::Time, go::time::Time) {
        self.0.get_mtime(folder, name)
    }

    fn put_mtime(
        &self,
        folder: &str,
        name: &str,
        ondisk: go::time::Time,
        virtual_: go::time::Time,
    ) -> Result<(), Error> {
        self.0.put_mtime(folder, name, ondisk, virtual_)
    }

    fn delete_mtime(&self, folder: &str, name: &str) -> Result<(), Error> {
        self.0.delete_mtime(folder, name)
    }
}
