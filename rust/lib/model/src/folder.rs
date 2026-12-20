// Conversion of lib/model/folder.go.

use std::collections::HashSet;
use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, OnceLock, Weak};
use std::time::Duration;

use go::chan::{Receiver, Sender};
use go::context::{CancelFunc, Context};
use go::errors::Error;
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
    let _ = (model, ignores, cfg, ev_logger, io_limiter, ver);
    todo!("folder.go:newFolder")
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
        let _ = ctx;
        todo!("folder.go:folder.Serve")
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
        let _ = subdirs;
        todo!("folder.go:folder.Scan")
    }

    /// doInSync allows to run functions synchronously in folder.serve from exported,
    /// asynchronously called methods, e.g. Override.
    pub(crate) fn do_in_sync(
        &self,
        fn_: Box<dyn FnOnce(&Context) -> Result<(), Error> + Send>,
    ) -> Result<(), Error> {
        let _ = fn_;
        todo!("folder.go:folder.doInSync")
    }

    pub(crate) fn reschedule(&self) {
        todo!("folder.go:folder.Reschedule")
    }

    pub(crate) fn get_health_error(&self) -> Result<(), Error> {
        // Check for folder errors, with the most serious and specific first and
        // generic ones like out of space on the home disk later.
        self.folder_configuration.check_path()
    }

    pub(crate) fn pull(&self, ctx: &Context) -> (bool, Option<Error>) {
        let _ = ctx;
        todo!("folder.go:folder.pull")
    }

    pub(crate) fn scan_subdirs(&self, ctx: &Context, sub_dirs: Vec<String>) -> Result<(), Error> {
        let _ = (ctx, sub_dirs);
        todo!("folder.go:folder.scanSubdirs")
    }

    pub(crate) fn new_scan_batch(&self) -> ScanBatch {
        todo!("folder.go:folder.newScanBatch")
    }

    pub(crate) fn scan_subdirs_changed_and_new(
        &self,
        ctx: &Context,
        sub_dirs: &[String],
        batch: &mut ScanBatch,
    ) -> (i64, Option<Error>) {
        let _ = (ctx, sub_dirs, batch);
        todo!("folder.go:folder.scanSubdirsChangedAndNew")
    }

    pub(crate) fn scan_subdirs_deleted_and_ignored(
        &self,
        ctx: &Context,
        sub_dirs: &[String],
        batch: &mut ScanBatch,
    ) -> (i64, Option<Error>) {
        let _ = (ctx, sub_dirs, batch);
        todo!("folder.go:folder.scanSubdirsDeletedAndIgnored")
    }

    pub(crate) fn reconcile_receive_only_to_global(
        &self,
        fi: &FileInfo,
        batch: &mut ScanBatch,
    ) -> Result<bool, Error> {
        let _ = (fi, batch);
        todo!("folder.go:folder.reconcileReceiveOnlyToGlobal")
    }

    pub(crate) fn find_rename(
        &self,
        ctx: &Context,
        file: &FileInfo,
        batch: &mut ScanBatch,
    ) -> Option<FileInfo> {
        let _ = (ctx, file, batch);
        todo!("folder.go:folder.findRename")
    }

    pub(crate) fn scan_timer_fired(&self, ctx: &Context) -> Result<(), Error> {
        let _ = ctx;
        todo!("folder.go:folder.scanTimerFired")
    }

    pub(crate) fn version_cleanup_timer_fired(&self, ctx: &Context) {
        let _ = ctx;
        todo!("folder.go:folder.versionCleanupTimerFired")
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
        let _ = ctx;
        todo!("folder.go:folder.startWatch")
    }

    /// monitorWatch starts the filesystem watching and retries every minute on failure.
    /// It should not be used except in startWatch.
    pub(crate) fn monitor_watch(&self, ctx: &Context) {
        let _ = ctx;
        todo!("folder.go:folder.monitorWatch")
    }

    /// setWatchError sets the current error state of the watch and should be called
    /// regardless of whether err is nil or not.
    pub(crate) fn set_watch_error(&self, err: Option<Error>, next_try_in: Duration) {
        let _ = (err, next_try_in);
        todo!("folder.go:folder.setWatchError")
    }

    /// setError sets the folder state to FolderError with the specified error or
    /// to FolderIdle if the error is nil
    pub(crate) fn set_error(&self, ctx: &Context, err: Option<Error>) {
        let _ = (ctx, err);
        todo!("folder.go:folder.setError")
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
        let _ = sub_dirs;
        todo!("folder.go:folder.clearScanErrors")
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
        let _ = fs;
        todo!("folder.go:folder.updateLocals")
    }

    pub(crate) fn emit_disk_change_events(
        &self,
        fs: &[FileInfo],
        type_of_event: events::EventType,
    ) {
        let _ = (fs, type_of_event);
        todo!("folder.go:folder.emitDiskChangeEvents")
    }

    pub(crate) fn handle_forced_rescans(&self, ctx: &Context) -> Result<(), Error> {
        let _ = ctx;
        todo!("folder.go:folder.handleForcedRescans")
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
        let _ = fi;
        todo!("folder.go:scanBatch.Update")
    }
}

/// unifySubs takes a list of files or directories and trims them down to
/// themselves or the closest parent that exists() returns true for, while
/// removing duplicates and subdirectories. That is, if we have foo/ in the
/// list, we don't also need foo/bar/ because that's already covered.
pub(crate) fn unify_subs(dirs: Vec<String>, exists: &dyn Fn(&str) -> bool) -> Vec<String> {
    let _ = (dirs, exists);
    todo!("folder.go:unifySubs")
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
