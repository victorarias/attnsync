// Conversion of lib/model/folder_sendrecv.go.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, LazyLock, Weak};
use std::time::Duration;

use go::chan::{Receiver, Sender};
use go::context::Context;
use go::errorf;
use go::errors::{self, Error};
use go::slog::Value;
use go::sync::WaitGroup;
use parking_lot::Mutex;
use protocol::{BlockInfo, FileInfo, FileInfoComparison};
use semaphore::Semaphore;
use sha2::Digest;
use slogutil::file_path;
use versioner::Versioner;

use crate::{
    BlockPullReorderer, DeviceActivity, Folder, JobQueue, Model, ModelImpl, Puller, Service,
    SharedPullerState, new_block_pull_reorderer, new_device_activity, new_file_info_batch,
    new_folder, new_job_queue, new_shared_puller_state, write_encryption_trailer,
};

pub(crate) static BLOCK_STATS: LazyLock<Mutex<HashMap<String, i64>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

/// A pullBlockState is passed to the puller routine for each block that needs
/// to be fetched.
#[derive(Clone)]
pub(crate) struct PullBlockState {
    /// Embedded `*sharedPullerState`.
    pub(crate) shared_puller_state: Arc<SharedPullerState>,

    pub(crate) block: BlockInfo,
}

/// A copyBlocksState is passed to copy routine if the file has blocks to be
/// copied.
#[derive(Clone)]
pub(crate) struct CopyBlocksState {
    /// Embedded `*sharedPullerState`.
    pub(crate) shared_puller_state: Arc<SharedPullerState>,

    pub(crate) blocks: Vec<BlockInfo>,
    pub(crate) have: i64,
}

/// Which filemode bits to preserve
pub(crate) const RETAIN_BITS: fs::FileMode =
    fs::FileMode(fs::MODE_SETGID.0 | fs::MODE_SETUID.0 | fs::MODE_STICKY.0);

pub(crate) static ACTIVITY: LazyLock<DeviceActivity> = LazyLock::new(new_device_activity);
pub(crate) static ERR_NO_DEVICE: LazyLock<Error> = LazyLock::new(|| {
    errors::new(
        "peers who had this file went away, or the file has changed while syncing. will retry later",
    )
});
pub(crate) const ERR_DIR_PREFIX: &str = "directory has been deleted on a remote device but ";
pub(crate) static ERR_DIR_HAS_TO_BE_SCANNED: LazyLock<Error> = LazyLock::new(|| {
    errors::new(format!(
        "{}contains changed files, scheduling scan",
        ERR_DIR_PREFIX
    ))
});
pub(crate) static ERR_DIR_HAS_IGNORED: LazyLock<Error> = LazyLock::new(|| {
    errors::new(format!(
        "{}contains ignored files (see ignore documentation for (?d) prefix)",
        ERR_DIR_PREFIX
    ))
});
pub(crate) static ERR_DIR_NOT_EMPTY: LazyLock<Error> = LazyLock::new(|| {
    errors::new(format!(
        "{}is not empty; the contents are probably ignored on that remote device, but not locally",
        ERR_DIR_PREFIX
    ))
});
pub(crate) static ERR_NOT_AVAILABLE: LazyLock<Error> =
    LazyLock::new(|| errors::new("no connected device has the required version of this file"));
pub(crate) static ERR_MODIFIED: LazyLock<Error> =
    LazyLock::new(|| errors::new("file modified but not rescanned; will try again later"));
pub(crate) static ERR_UNEXPECTED_DIR_ON_FILE_DEL: LazyLock<Error> =
    LazyLock::new(|| errors::new("encountered directory when trying to remove file/symlink"));
pub(crate) static ERR_INCOMPATIBLE_SYMLINK: LazyLock<Error> = LazyLock::new(|| {
    errors::new("incompatible symlink entry; rescan with newer Syncthing on source")
});
pub(crate) const CONTEXT_REMOVING_OLD_ITEM: &str = "removing item to be replaced";

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub(crate) struct DbUpdateType(pub(crate) i64);

impl fmt::Display for DbUpdateType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match *self {
            DB_UPDATE_HANDLE_DIR => "dbUpdateHandleDir",
            DB_UPDATE_DELETE_DIR => "dbUpdateDeleteDir",
            DB_UPDATE_HANDLE_FILE => "dbUpdateHandleFile",
            DB_UPDATE_DELETE_FILE => "dbUpdateDeleteFile",
            DB_UPDATE_SHORTCUT_FILE => "dbUpdateShortcutFile",
            DB_UPDATE_HANDLE_SYMLINK => "dbUpdateHandleSymlink",
            DB_UPDATE_INVALIDATE => "dbUpdateHandleInvalidate",
            _ => panic!("unknown dbUpdateType {}", self.0),
        })
    }
}

pub(crate) const DB_UPDATE_HANDLE_DIR: DbUpdateType = DbUpdateType(0);
pub(crate) const DB_UPDATE_DELETE_DIR: DbUpdateType = DbUpdateType(1);
pub(crate) const DB_UPDATE_HANDLE_FILE: DbUpdateType = DbUpdateType(2);
pub(crate) const DB_UPDATE_DELETE_FILE: DbUpdateType = DbUpdateType(3);
pub(crate) const DB_UPDATE_SHORTCUT_FILE: DbUpdateType = DbUpdateType(4);
pub(crate) const DB_UPDATE_HANDLE_SYMLINK: DbUpdateType = DbUpdateType(5);
pub(crate) const DB_UPDATE_INVALIDATE: DbUpdateType = DbUpdateType(6);

pub(crate) const DEFAULT_COPIERS: i64 = 2;
pub(crate) const DEFAULT_PULLER_PAUSE: Duration = Duration::from_secs(60);
pub(crate) const DEFAULT_PULLER_PENDING_KIB: i64 = 2 * protocol::MAX_BLOCK_SIZE / 1024;

pub(crate) const MAX_PULLER_ITERATIONS: i64 = 3;

#[derive(Clone, Debug)]
pub(crate) struct DbUpdateJob {
    pub(crate) file: FileInfo,
    pub(crate) job_type: DbUpdateType,
}

pub(crate) struct SendReceiveFolder {
    pub(crate) me: Weak<SendReceiveFolder>,
    /// Embedded `*folder`.
    pub(crate) folder: Arc<Folder>,

    pub(crate) queue: JobQueue,
    pub(crate) block_pull_reorderer: Box<dyn BlockPullReorderer>,
    pub(crate) write_limiter: Arc<Semaphore>,
    // tempPullErrors lives in folder.errors_mut (Go guards it with errorsMut).
}

/// Go's `newSendReceiveFolder`; the receive-only and receive-encrypted
/// types use [new_send_receive_folder_concrete] for the `*sendReceiveFolder`.
pub(crate) fn new_send_receive_folder(
    model: &ModelImpl,
    ignores: Arc<ignore::Matcher>,
    cfg: config::FolderConfiguration,
    ver: Option<Arc<dyn Versioner>>,
    ev_logger: Arc<dyn events::Logger>,
    io_limiter: Arc<Semaphore>,
) -> Arc<dyn Service> {
    new_send_receive_folder_concrete(model, ignores, cfg, ver, ev_logger, io_limiter)
}

/// The body of Go's `newSendReceiveFolder`, returning the concrete type
/// (Go's `.(*sendReceiveFolder)` assertion at its callers).
pub(crate) fn new_send_receive_folder_concrete(
    model: &ModelImpl,
    ignores: Arc<ignore::Matcher>,
    cfg: config::FolderConfiguration,
    ver: Option<Arc<dyn Versioner>>,
    ev_logger: Arc<dyn events::Logger>,
    io_limiter: Arc<Semaphore>,
) -> Arc<SendReceiveFolder> {
    let block_pull_reorderer =
        new_block_pull_reorderer(cfg.block_pull_order, model.id, &cfg.device_ids());
    let write_limiter = semaphore::new(cfg.max_concurrent_writes);

    // Go adjusts the embedded configuration after newFolder; here the
    // adjustments go into the configuration newFolder receives (NOTES.md).
    let mut cfg = cfg;
    if cfg.copiers == 0 {
        // "Copiers" is effectively the concurrency level for a number of
        // different processes in the folder runner, not only the specific
        // copy step. TODO: Rename this config option at some point.
        cfg.copiers = DEFAULT_COPIERS;
    }
    // Cap the copiers at 2*NumCPU, so that we have a known upper bound.
    let num_cpu = std::thread::available_parallelism().map_or(1, |n| n.get()) as i64;
    cfg.copiers = cfg.copiers.min(2 * num_cpu);

    // If the configured max amount of pending data is zero, we use the
    // default. If it's configured to something non-zero but less than the
    // protocol block size we adjust it upwards accordingly.
    if cfg.puller_max_pending_kib == 0 {
        cfg.puller_max_pending_kib = DEFAULT_PULLER_PENDING_KIB;
    }
    let block_size_kib = protocol::MAX_BLOCK_SIZE / 1024;
    if cfg.puller_max_pending_kib < block_size_kib {
        cfg.puller_max_pending_kib = block_size_kib;
    }

    let folder = new_folder(model, ignores, cfg, ev_logger, io_limiter, ver);
    Arc::new_cyclic(|me: &Weak<SendReceiveFolder>| {
        let puller: Weak<dyn Puller> = me.clone();
        if folder.puller.set(puller).is_err() {
            panic!("bug: folder puller set twice");
        }
        SendReceiveFolder {
            me: me.clone(),
            folder,
            queue: new_job_queue(),
            block_pull_reorderer,
            write_limiter,
        }
    })
}

impl SendReceiveFolder {
    pub(crate) fn me(&self) -> Arc<SendReceiveFolder> {
        self.me.upgrade().expect("folder used after drop")
    }

    /// pullerIteration runs a single puller iteration for the given folder and
    /// returns the number items that should have been synced (even those that
    /// might have failed). One puller iteration handles all files currently
    /// flagged as needed in the folder.
    pub(crate) fn puller_iteration(
        &self,
        ctx: &Context,
        scan_chan: &Sender<String>,
    ) -> (i64, Option<Error>) {
        let f = &self.folder;
        let cfg = &f.folder_configuration;

        f.errors_mut.lock().temp_pull_errors = HashMap::new();

        let copiers = cfg.copiers as usize;
        let (pull_chan, pull_rx) = go::chan::bounded::<PullBlockState>(copiers);
        let (copy_chan, copy_rx) = go::chan::bounded::<CopyBlocksState>(copiers);
        let (finisher_chan, finisher_rx) = go::chan::bounded::<Arc<SharedPullerState>>(copiers);
        let (db_update_chan, db_update_rx) = go::chan::bounded::<DbUpdateJob>(copiers);

        let pull_wg = WaitGroup::new();
        let copy_wg = WaitGroup::new();
        let done_wg = WaitGroup::new();
        let update_wg = WaitGroup::new();

        f.sl.debug_context(
            ctx,
            "Starting puller iteration",
            &[
                go::attr!("copiers", cfg.copiers),
                go::attr!("pullerPendingKiB", cfg.puller_max_pending_kib),
            ],
        );

        let changed = Arc::new(AtomicI64::new(0)); // only read after updateWg closes
        {
            let me = self.me();
            let changed = changed.clone();
            update_wg.go("dbUpdaterRoutine", move || {
                // dbUpdaterRoutine finishes when dbUpdateChan is closed
                changed.store(me.db_updater_routine(db_update_rx), Ordering::SeqCst);
            });
        }

        for _ in 0..copiers {
            let me = self.me();
            let ctx = ctx.clone();
            let (copy_rx, pull_chan, finisher_chan) =
                (copy_rx.clone(), pull_chan.clone(), finisher_chan.clone());
            copy_wg.go("copierRoutine", move || {
                // copierRoutine finishes when copyChan is closed
                me.copier_routine(&ctx, copy_rx, pull_chan, finisher_chan);
            });
        }
        drop(copy_rx);

        {
            let me = self.me();
            let ctx = ctx.clone();
            let finisher_chan = finisher_chan.clone();
            pull_wg.go("pullerRoutine", move || {
                // pullerRoutine finishes when pullChan is closed
                me.puller_routine(&ctx, pull_rx, finisher_chan);
            });
        }

        // finisherRoutine finishes when finisherChan is closed
        for _ in 0..copiers {
            let me = self.me();
            let ctx = ctx.clone();
            let (finisher_rx, db_update_chan, scan_chan) = (
                finisher_rx.clone(),
                db_update_chan.clone(),
                scan_chan.clone(),
            );
            done_wg.go("finisherRoutine", move || {
                me.finisher_routine(&ctx, finisher_rx, db_update_chan, scan_chan);
            });
        }
        drop(finisher_rx);

        let (file_deletions, dir_deletions, err) =
            self.process_needed(ctx, &db_update_chan, &copy_chan, scan_chan);

        // Signal copy and puller routines that we are done with the in data for
        // this iteration. Wait for them to finish.
        drop(copy_chan);
        copy_wg.wait();
        drop(pull_chan);
        pull_wg.wait();

        // Signal the finisher chan that there will be no more input and wait
        // for it to finish.
        drop(finisher_chan);
        done_wg.wait();

        if err.is_none() {
            self.process_deletions(
                ctx,
                file_deletions,
                dir_deletions,
                &db_update_chan,
                scan_chan,
            );
        }

        // Wait for db updates and scan scheduling to complete
        drop(db_update_chan);
        update_wg.wait();

        self.queue.reset();

        (changed.load(Ordering::SeqCst), err)
    }

    pub(crate) fn process_needed(
        &self,
        ctx: &Context,
        db_update_chan: &Sender<DbUpdateJob>,
        copy_chan: &Sender<CopyBlocksState>,
        scan_chan: &Sender<String>,
    ) -> (HashMap<String, FileInfo>, Vec<FileInfo>, Option<Error>) {
        let f = &self.folder;
        let cfg = &f.folder_configuration;
        let model = f.model();

        let mut dir_deletions: Vec<FileInfo> = Vec::new();
        let mut file_deletions: HashMap<String, FileInfo> = HashMap::new();
        // Keyed by the hex of the blocks hash (Go: string(BlocksHash)).
        let mut buckets: HashMap<String, Vec<FileInfo>> = HashMap::new();

        // Iterate the list of items that we need and sort them into piles.
        // Regular files to pull goes into the file queue, everything else
        // (directories, symlinks and deletes) goes into the "process directly"
        // pile.
        let mut iter_err: Option<Error> = None;
        let (it, err_fn) = model.sdb.all_needed_global_files(
            f.folder_id(),
            protocol::LOCAL_DEVICE_ID,
            cfg.order,
            0,
            0,
        );
        itererr::zip(it, err_fn)(&mut |res| {
            let mut file = match res {
                Ok(file) => file,
                Err(err) => {
                    iter_err = Some(err);
                    return false;
                }
            };
            if ctx.err().is_some() {
                return false; // break loop
            }

            if cfg.ignore_delete && file.is_deleted() {
                f.sl.debug_context(
                    ctx,
                    "Ignoring file deletion per config",
                    &[file_path(file.file_name())],
                );
                return true;
            }

            if f.ignores.match_(&file.name).is_ignored() {
                file.set_ignored();
                f.sl.debug_context(ctx, "Handling ignored file", &[file.log_attr()]);
                let _ = db_update_chan.send(DbUpdateJob {
                    file,
                    job_type: DB_UPDATE_INVALIDATE,
                });
            } else if build::IS_WINDOWS && fs::windows_invalid_filename(&file.name).is_err() {
                if file.is_deleted() {
                    // Just pretend we deleted it, no reason to create an error
                    // about a deleted file that we can't have anyway.
                    // Reason we need it in the first place is, that it was
                    // ignored at some point.
                    let _ = db_update_chan.send(DbUpdateJob {
                        file,
                        job_type: DB_UPDATE_DELETE_FILE,
                    });
                } else {
                    // We can't pull an invalid file. Grab the error again since
                    // we couldn't assign it directly in the case clause.
                    let err =
                        fs::windows_invalid_filename(&file.name).expect_err("checked just above");
                    self.new_pull_error(&file.name, &err);
                }
            } else if file.is_deleted() {
                if file.is_directory() {
                    // Perform directory deletions at the end, as we may have
                    // files to delete inside them before we get to that point.
                    dir_deletions.push(file);
                } else if file.is_symlink() {
                    self.delete_file(file, db_update_chan, scan_chan);
                } else {
                    let df = match model.sdb.get_device_file(
                        f.folder_id(),
                        protocol::LOCAL_DEVICE_ID,
                        &file.name,
                    ) {
                        Ok(df) => df,
                        Err(err) => {
                            iter_err = Some(err);
                            return false;
                        }
                    };
                    // Local file can be already deleted, but with a lower version
                    // number, hence the deletion coming in again as part of
                    // WithNeed, furthermore, the file can simply be of the wrong
                    // type if we haven't yet managed to pull it.
                    match df {
                        Some(df)
                            if !df.is_deleted()
                                && !df.is_symlink()
                                && !df.is_directory()
                                && !df.is_invalid() =>
                        {
                            file_deletions.insert(file.name.clone(), file);
                            // Put files into buckets per first hash
                            let key = hex(&df.blocks_hash);
                            buckets.entry(key).or_default().push(df);
                        }
                        df => self.delete_file_with_current(file, df, db_update_chan, scan_chan),
                    }
                }
            } else if file.r#type == protocol::FILE_INFO_TYPE_FILE {
                let cur_file = match model.sdb.get_device_file(
                    f.folder_id(),
                    protocol::LOCAL_DEVICE_ID,
                    &file.name,
                ) {
                    Ok(cur_file) => cur_file,
                    Err(err) => {
                        iter_err = Some(err);
                        return false;
                    }
                };
                if let Some(cur_file) = &cur_file
                    && cur_file.r#type == file.r#type
                    && file.blocks_equal(cur_file)
                {
                    // We are supposed to copy the entire file, and then fetch nothing. We
                    // are only updating metadata, so we don't actually *need* to make the
                    // copy.
                    self.shortcut_file(file, db_update_chan);
                } else {
                    // Queue files for processing after directories and symlinks.
                    self.queue.push(&file.name, file.size, file.mod_time());
                }
            } else if (build::IS_WINDOWS || build::IS_ANDROID) && file.is_symlink() {
                if let Err(err) = self.handle_symlink_check_existing(&file, scan_chan) {
                    let err = errorf!(err; "handling unsupported symlink: {}", err);
                    self.new_pull_error(&file.name, &err);
                    return true;
                }
                file.set_unsupported();
                f.sl.debug_context(
                    ctx,
                    "Invalidating unsupported symlink",
                    &[file_path(&file.name)],
                );
                let _ = db_update_chan.send(DbUpdateJob {
                    file,
                    job_type: DB_UPDATE_INVALIDATE,
                });
            } else if file.is_directory() && !file.is_symlink() {
                f.sl.debug_context(ctx, "Handling directory", &[file_path(&file.name)]);
                if self.check_parent(&file.name, scan_chan) {
                    self.handle_dir(file, db_update_chan, scan_chan);
                }
            } else if file.is_symlink() {
                f.sl.debug_context(ctx, "Handling symlink", &[file_path(&file.name)]);
                if self.check_parent(&file.name, scan_chan) {
                    self.handle_symlink(file, db_update_chan, scan_chan);
                }
            } else {
                panic!("unhandleable item type, can't happen");
            }
            true
        });
        if let Some(err) = iter_err {
            return (HashMap::new(), Vec::new(), Some(err));
        }

        if let Some(err) = ctx.err() {
            return (HashMap::new(), Vec::new(), Some(err));
        }

        // Process the file queue.

        'next_file: loop {
            if let Some(err) = ctx.err() {
                return (file_deletions, dir_deletions, Some(err));
            }

            let Some(file_name) = self.queue.pop() else {
                break;
            };

            let fi = match model.sdb.get_global_file(f.folder_id(), &file_name) {
                Err(err) => return (HashMap::new(), Vec::new(), Some(err)),
                Ok(None) => {
                    // File is no longer in the index. Mark it as done and drop it.
                    self.queue.done(&file_name);
                    continue;
                }
                Ok(Some(fi)) => fi,
            };

            if fi.is_deleted() || fi.is_invalid() || fi.r#type != protocol::FILE_INFO_TYPE_FILE {
                // The item has changed type or status in the index while we
                // were processing directories above.
                self.queue.done(&file_name);
                continue;
            }

            if !self.check_parent(&fi.name, scan_chan) {
                self.queue.done(&file_name);
                continue;
            }

            // Check our list of files to be removed for a match, in which case
            // we can just do a rename instead.
            let key = hex(&fi.blocks_hash);
            while let Some(candidate) = pop_candidate(&mut buckets, &key) {
                // candidate is our current state of the file, where as the
                // desired state with the delete bit set is in the deletion
                // map.
                let candidate_name = candidate.name.clone();
                let desired = file_deletions
                    .get(&candidate_name)
                    .cloned()
                    .unwrap_or_default();
                if let Err(err) =
                    self.rename_file(candidate, desired, fi.clone(), db_update_chan, scan_chan)
                {
                    f.sl.debug_context(
                        ctx,
                        "Rename shortcut failed",
                        &[file_path(&fi.name), slogutil::error(&err)],
                    );
                    // Failed to rename, try next one.
                    continue;
                }

                // Remove the pending deletion (as we performed it by renaming)
                file_deletions.remove(&candidate_name);

                self.queue.done(&file_name);
                continue 'next_file;
            }

            // Verify there is some availability for the file before we start
            // processing it
            let devices = model.file_availability(cfg, &fi);
            if devices.is_empty() {
                self.new_pull_error(&file_name, &ERR_NOT_AVAILABLE);
                self.queue.done(&file_name);
                continue;
            }

            // Verify we have space to handle the file before we start
            // creating temp files etc.
            if let Err(err) = cfg.check_available_space(fi.size as u64) {
                self.new_pull_error(&file_name, &err);
                self.queue.done(&file_name);
                continue;
            }

            if let Err(err) = self.handle_file(ctx, fi, copy_chan) {
                self.new_pull_error(&file_name, &err);
            }
        }

        (file_deletions, dir_deletions, None)
    }

    pub(crate) fn process_deletions(
        &self,
        ctx: &Context,
        file_deletions: HashMap<String, FileInfo>,
        dir_deletions: Vec<FileInfo>,
        db_update_chan: &Sender<DbUpdateJob>,
        scan_chan: &Sender<String>,
    ) {
        for (_, file) in file_deletions {
            if ctx.err().is_some() {
                return;
            }

            self.delete_file(file, db_update_chan, scan_chan);
        }

        // Process in reverse order to delete depth first
        for dir in dir_deletions.into_iter().rev() {
            if ctx.err().is_some() {
                return;
            }

            self.folder
                .sl
                .debug_context(ctx, "Deleting directory", &[file_path(&dir.name)]);
            self.delete_dir(dir, db_update_chan, scan_chan);
        }
    }

    /// handleDir creates or updates the given directory
    pub(crate) fn handle_dir(
        &self,
        mut file: FileInfo,
        db_update_chan: &Sender<DbUpdateJob>,
        scan_chan: &Sender<String>,
    ) {
        let f = &self.folder;
        let cfg = &f.folder_configuration;
        let model = f.model();

        // Used in the deferred block below, updated by the function body. Take
        // care not declare another err.
        let mut err: Option<Error> = None;

        self.log_item_started(&file.name, "dir", "update");

        (|| {
            let mut mode = fs::FileMode(file.permissions & 0o777);
            if cfg.ignore_perms || file.no_permissions {
                mode = fs::FileMode(0o777);
            }

            f.sl.debug(
                "Need dir",
                &[
                    go::attr!("file", Value::any(file.clone())),
                    go::attr!("cur", self.expensive_current_file(&file.name)),
                ],
            );
            let info = match f.mtimefs.lstat(&file.name) {
                Ok(info) => Some(info),
                Err(lerr) => {
                    err = Some(lerr);
                    None
                }
            };
            let mut create = false;
            if let Some(info) = info.as_ref().filter(|info| !info.is_dir()) {
                // There is already something under that name, we need to handle that.
                // Unless it already is a directory, as we only track permissions,
                // that don't result in a conflict.

                // Check that it is what we have in the database.
                let cur_file = match model.sdb.get_device_file(
                    f.folder_id(),
                    protocol::LOCAL_DEVICE_ID,
                    &file.name,
                ) {
                    Ok(cur_file) => cur_file,
                    Err(err) => {
                        let err = errorf!(err; "handling dir: {}", err);
                        self.new_pull_error(&file.name, &err);
                        return;
                    }
                };
                if let Err(err) = self.scan_if_item_changed(
                    &file.name,
                    &**info,
                    cur_file.as_ref(),
                    false,
                    scan_chan,
                ) {
                    let err = errorf!(err; "handling dir: {}", err);
                    self.new_pull_error(&file.name, &err);
                    return;
                }
                let cur_file = cur_file.unwrap_or_default();

                // Remove it to replace with the dir.
                let res = if !cur_file.is_symlink() && file.in_conflict_with(&cur_file) {
                    // The new file has been changed in conflict with the existing one. We
                    // should file it away as a conflict instead of just removing or
                    // archiving.
                    // Symlinks aren't checked for conflicts.

                    let modified_by = file.modified_by.to_string();
                    self.in_writable_dir(
                        &mut |name| self.move_for_conflict(name, &modified_by, scan_chan),
                        &cur_file.name,
                    )
                } else {
                    self.delete_item_on_disk(&cur_file, scan_chan)
                };
                if let Err(err) = res {
                    self.new_pull_error(&file.name, &err);
                    return;
                }
                create = true; // fallthrough
            } else if let Some(lerr) = &err {
                if fs::is_not_exist(lerr) {
                    // The directory doesn't exist, so we create it with the right
                    // mode bits from the start.
                    create = true;
                } else {
                    // Weird error when stat()'ing the dir. Probably won't work to do
                    // anything else with it if we can't even stat() it.
                    let lerr = errorf!(lerr; "checking file to be replaced: {}", lerr);
                    self.new_pull_error(&file.name, &lerr);
                    return;
                }
            }
            if create {
                // We declare a function that acts on only the path name, so
                // we can pass it to InWritableDir. We use a regular Mkdir and
                // not MkdirAll because the parent should already exist.
                let name = file.name.clone();
                let mut mkdir = |path: &str| -> Result<(), Error> {
                    let res = f.mtimefs.mkdir(path, mode);
                    err = res.clone().err();
                    res?;

                    // Set the platform data (ownership, xattrs, etc).
                    self.set_platform_data(&mut file, path)?;

                    if cfg.ignore_perms || file.no_permissions {
                        return Ok(());
                    }

                    // Stat the directory so we can check its permissions.
                    let info = f.mtimefs.lstat(path)?;

                    // Mask for the bits we want to preserve and add them in to the
                    // directories permissions.
                    f.mtimefs.chmod(path, mode | (info.mode() & RETAIN_BITS))
                };

                err = self.in_writable_dir(&mut mkdir, &name).err();
                match &err {
                    None => {
                        let _ = db_update_chan.send(DbUpdateJob {
                            file: file.clone(),
                            job_type: DB_UPDATE_HANDLE_DIR,
                        });
                    }
                    Some(cerr) => {
                        let cerr = errorf!(cerr; "creating directory: {}", cerr);
                        self.new_pull_error(&file.name, &cerr);
                    }
                }
                return;
            }
            let info = info.expect("lstat succeeded on an existing directory");

            // The directory already exists, so we just correct the metadata. (We
            // don't handle modification times on directories, because that sucks...)
            // It's OK to change mode bits on stuff within non-writable directories.
            if !cfg.ignore_perms && !file.no_permissions {
                if let Err(err) = f
                    .mtimefs
                    .chmod(&file.name, mode | (info.mode() & RETAIN_BITS))
                {
                    let err = errorf!(err; "handling dir (setting permissions): {}", err);
                    self.new_pull_error(&file.name, &err);
                    return;
                }
                let name = file.name.clone();
                if let Err(err) = self.set_platform_data(&mut file, &name) {
                    let err = errorf!(err; "handling dir (setting metadata): {}", err);
                    self.new_pull_error(&file.name, &err);
                    return;
                }
            }
            let _ = db_update_chan.send(DbUpdateJob {
                file: file.clone(),
                job_type: DB_UPDATE_HANDLE_DIR,
            });
        })();

        // Go's deferred function.
        slogutil::logger(Some(&f.sl)).info(
            "Created or updated directory",
            &[cfg.log_attr(), file.log_attr()],
        );
        self.log_item_finished(&file.name, err.as_ref(), "dir", "update");
    }

    /// checkParent verifies that the thing we are handling lives inside a directory,
    /// and not a symlink or regular file. It also resurrects missing parent dirs.
    pub(crate) fn check_parent(&self, file: &str, scan_chan: &Sender<String>) -> bool {
        let f = &self.folder;
        let parent = go::filepath::dir(file);

        if let Err(err) = osutil::traverses_symlink(&*f.mtimefs, &parent) {
            let err = errorf!(err; "checking parent dirs: {}", err);
            self.new_pull_error(file, &err);
            return false;
        }

        // issues #114 and #4475: This works around a race condition
        // between two devices, when one device removes a directory and the
        // other creates a file in it. However that happens, we end up with
        // a directory for "foo" with the delete bit, but a file "foo/bar"
        // that we want to sync. We never create the directory, and hence
        // fail to create the file and end up looping forever on it. This
        // breaks that by creating the directory and scheduling a scan,
        // where it will be found and the delete bit on it removed. The
        // user can then clean up as they like...
        // This can also occur if an entire tree structure was deleted, but only
        // a leave has been scanned.
        //
        // And if this is an encrypted folder:
        // Encrypted files have made-up filenames with two synthetic parent
        // directories which don't have any meaning. Create those if necessary.
        match f.mtimefs.lstat(&parent) {
            Err(err) if fs::is_not_exist(&err) => {}
            _ => {
                f.sl.debug("Parent directory exists", &[file_path(file)]);
                return true;
            }
        }
        f.sl.debug("Creating parent directory", &[file_path(file)]);
        if let Err(err) = f.mtimefs.mkdir_all(&parent, fs::MODE_PERM) {
            let err = errorf!(err; "creating parent dir: {}", err);
            self.new_pull_error(file, &err);
            return false;
        }
        if f.folder_configuration.r#type != config::FOLDER_TYPE_RECEIVE_ENCRYPTED {
            let _ = scan_chan.send(parent);
        }
        true
    }

    /// handleSymlink creates or updates the given symlink
    pub(crate) fn handle_symlink(
        &self,
        mut file: FileInfo,
        db_update_chan: &Sender<DbUpdateJob>,
        scan_chan: &Sender<String>,
    ) {
        let f = &self.folder;
        let cfg = &f.folder_configuration;

        // Used in the deferred block below, updated by the function body. Take
        // care not declare another err.
        let mut err: Option<Error> = None;

        self.log_item_started(&file.name, "symlink", "update");

        (|| {
            f.sl.debug(
                "Need symlink",
                &[
                    file_path(&file.name),
                    go::attr!("cur", self.expensive_current_file(&file.name)),
                ],
            );

            if file.symlink_target.is_empty() {
                // Index entry from a Syncthing predating the support for including
                // the link target in the index entry. We log this as an error.
                self.new_pull_error(&file.name, &ERR_INCOMPATIBLE_SYMLINK);
                return;
            }

            err = self.handle_symlink_check_existing(&file, scan_chan).err();
            if let Some(cerr) = &err {
                let cerr = errorf!(cerr; "handling symlink: {}", cerr);
                self.new_pull_error(&file.name, &cerr);
                return;
            }

            // We declare a function that acts on only the path name, so
            // we can pass it to InWritableDir.
            let name = file.name.clone();
            let target = String::from_utf8_lossy(&file.symlink_target).into_owned();
            let mut create_link = |path: &str| -> Result<(), Error> {
                f.mtimefs.create_symlink(&target, path)?;
                self.set_platform_data(&mut file, path)
            };

            err = self.in_writable_dir(&mut create_link, &name).err();
            match &err {
                None => {
                    let _ = db_update_chan.send(DbUpdateJob {
                        file: file.clone(),
                        job_type: DB_UPDATE_HANDLE_SYMLINK,
                    });
                }
                Some(cerr) => {
                    let cerr = errorf!(cerr; "symlink create: {}", cerr);
                    self.new_pull_error(&file.name, &cerr);
                }
            }
        })();

        // Go's deferred function.
        match &err {
            Some(err) => slogutil::logger(Some(&f.sl)).warn(
                "Failed to handle symlink",
                &[cfg.log_attr(), file.log_attr(), slogutil::error(err)],
            ),
            None => slogutil::logger(Some(&f.sl)).info(
                "Created or updated symlink",
                &[cfg.log_attr(), file.log_attr()],
            ),
        }
        self.log_item_finished(&file.name, err.as_ref(), "symlink", "update");
    }

    pub(crate) fn handle_symlink_check_existing(
        &self,
        file: &FileInfo,
        scan_chan: &Sender<String>,
    ) -> Result<(), Error> {
        let f = &self.folder;
        // If there is already something under that name, we need to handle that.
        let info = match f.mtimefs.lstat(&file.name) {
            Ok(info) => info,
            Err(err) => {
                if fs::is_not_exist(&err) {
                    return Ok(());
                }
                return Err(err);
            }
        };
        // Check that it is what we have in the database.
        let cur_file =
            f.model()
                .sdb
                .get_device_file(f.folder_id(), protocol::LOCAL_DEVICE_ID, &file.name)?;
        self.scan_if_item_changed(&file.name, &*info, cur_file.as_ref(), false, scan_chan)?;
        let cur_file = cur_file.unwrap_or_default();
        // Remove it to replace with the symlink. This also handles the
        // "change symlink type" path.
        if !cur_file.is_directory() && !cur_file.is_symlink() && file.in_conflict_with(&cur_file) {
            // The new file has been changed in conflict with the existing one. We
            // should file it away as a conflict instead of just removing or
            // archiving.
            // Directories and symlinks aren't checked for conflicts.

            let modified_by = file.modified_by.to_string();
            self.in_writable_dir(
                &mut |name| self.move_for_conflict(name, &modified_by, scan_chan),
                &cur_file.name,
            )
        } else {
            self.delete_item_on_disk(&cur_file, scan_chan)
        }
    }

    /// deleteDir attempts to remove a directory that was deleted on a remote
    pub(crate) fn delete_dir(
        &self,
        file: FileInfo,
        db_update_chan: &Sender<DbUpdateJob>,
        scan_chan: &Sender<String>,
    ) {
        let f = &self.folder;
        let cfg = &f.folder_configuration;

        // Used in the deferred block below, updated by the function body. Take
        // care not declare another err.
        let mut err: Option<Error> = None;

        self.log_item_started(&file.name, "dir", "delete");

        (|| {
            let cur = match f.model().sdb.get_device_file(
                f.folder_id(),
                protocol::LOCAL_DEVICE_ID,
                &file.name,
            ) {
                Ok(cur) => cur,
                Err(cerr) => {
                    err = Some(cerr);
                    return;
                }
            };

            if let Err(cerr) = self.check_to_be_deleted(&file, cur.as_ref(), scan_chan) {
                err = Some(cerr.clone());
                if fs::is_not_exist(&cerr) || fs::is_err_case_conflict(&cerr) {
                    err = None;
                    let _ = db_update_chan.send(DbUpdateJob {
                        file: file.clone(),
                        job_type: DB_UPDATE_DELETE_DIR,
                    });
                }
                return;
            }

            if let Err(cerr) = self.delete_dir_on_disk(&file.name, scan_chan) {
                err = Some(cerr);
                return;
            }

            let _ = db_update_chan.send(DbUpdateJob {
                file: file.clone(),
                job_type: DB_UPDATE_DELETE_DIR,
            });
        })();

        // Go's deferred function.
        match &err {
            Some(derr) => {
                let perr = errorf!(derr; "delete dir: {}", derr);
                self.new_pull_error(&file.name, &perr);
                slogutil::logger(Some(&f.sl)).info(
                    "Failed to delete directory",
                    &[cfg.log_attr(), file.log_attr(), slogutil::error(derr)],
                );
            }
            None => slogutil::logger(Some(&f.sl))
                .info("Deleted directory", &[cfg.log_attr(), file.log_attr()]),
        }
        self.log_item_finished(&file.name, err.as_ref(), "dir", "delete");
    }

    /// deleteFile attempts to delete the given file
    pub(crate) fn delete_file(
        &self,
        file: FileInfo,
        db_update_chan: &Sender<DbUpdateJob>,
        scan_chan: &Sender<String>,
    ) {
        let cur = match self.folder.model().sdb.get_device_file(
            self.folder.folder_id(),
            protocol::LOCAL_DEVICE_ID,
            &file.name,
        ) {
            Ok(cur) => cur,
            Err(err) => {
                let err = go::errorf!(err; "delete file: {}", err);
                self.new_pull_error(&file.name, &err);
                return;
            }
        };
        self.delete_file_with_current(file, cur, db_update_chan, scan_chan);
    }

    /// Go's `deleteFileWithCurrent(file, cur, hasCur, …)`.
    pub(crate) fn delete_file_with_current(
        &self,
        file: FileInfo,
        cur: Option<FileInfo>,
        db_update_chan: &Sender<DbUpdateJob>,
        scan_chan: &Sender<String>,
    ) {
        let f = &self.folder;
        let cfg = &f.folder_configuration;

        // Used in the deferred block below, updated by the function body. Take
        // care not declare another err.
        let mut err: Option<Error> = None;

        f.sl.debug("Deleting file or symlink", &[file_path(&file.name)]);

        self.log_item_started(&file.name, "file", "delete");

        (|| {
            if let Err(cerr) = self.check_to_be_deleted(&file, cur.as_ref(), scan_chan) {
                err = Some(cerr.clone());
                if fs::is_not_exist(&cerr) || fs::is_err_case_conflict(&cerr) {
                    err = None;
                    let _ = db_update_chan.send(DbUpdateJob {
                        file: file.clone(),
                        job_type: DB_UPDATE_DELETE_FILE,
                    });
                }
                return;
            }
            // Go's zero FileInfo when there is no current file.
            let cur = cur.clone().unwrap_or_default();

            // We are asked to delete a file, but what we have on disk and in db
            // is a directory. Something is wrong here, should probably not happen.
            if cur.is_directory() {
                err = Some(ERR_UNEXPECTED_DIR_ON_FILE_DEL.clone());
                return;
            }

            err = if file.in_conflict_with(&cur) && !cur.is_symlink() {
                // If the delete constitutes winning a conflict, we move the file to
                // a conflict copy instead of doing the delete
                let modified_by = file.modified_by.to_string();
                self.in_writable_dir(
                    &mut |name| self.move_for_conflict(name, &modified_by, scan_chan),
                    &cur.name,
                )
                .err()
            } else if let Some(versioner) = &f.versioner
                && !cur.is_symlink()
            {
                // If we have a versioner, use that to move the file away
                self.in_writable_dir(&mut |name| versioner.archive(name), &file.name)
                    .err()
            } else {
                // Delete the file
                self.in_writable_dir(&mut |name| f.mtimefs.remove(name), &file.name)
                    .err()
            };

            if err.as_ref().is_none_or(fs::is_not_exist) {
                // It was removed or it doesn't exist to start with
                let _ = db_update_chan.send(DbUpdateJob {
                    file: file.clone(),
                    job_type: DB_UPDATE_DELETE_FILE,
                });
                return;
            }

            if let Err(serr) = f.mtimefs.lstat(&file.name)
                && !fs::is_permission(&serr)
            {
                // We get an error just looking at the file, and it's not a permission
                // problem. Lets assume the error is in fact some variant of "file
                // does not exist" (possibly expressed as some parent being a file and
                // not a directory etc) and that the delete is handled.
                err = None;
                let _ = db_update_chan.send(DbUpdateJob {
                    file: file.clone(),
                    job_type: DB_UPDATE_DELETE_FILE,
                });
            }

            slogutil::logger(Some(&f.sl)).info("Deleted file", &[cfg.log_attr(), file.log_attr()]);
        })();

        // Go's deferred function.
        let kind = if file.is_symlink() { "symlink" } else { "file" };
        match &err {
            Some(derr) => {
                let perr = errorf!(derr; "delete file: {}", derr);
                self.new_pull_error(&file.name, &perr);
                slogutil::logger(Some(&f.sl)).info(
                    &format!("Failed to delete {kind}"),
                    &[cfg.log_attr(), file.log_attr(), slogutil::error(derr)],
                );
            }
            None => slogutil::logger(Some(&f.sl)).info(
                &format!("Deleted {kind}"),
                &[cfg.log_attr(), file.log_attr()],
            ),
        }
        self.log_item_finished(&file.name, err.as_ref(), "file", "delete");
    }

    /// renameFile attempts to rename an existing file to a destination
    /// and set the right attributes on it.
    pub(crate) fn rename_file(
        &self,
        cur: FileInfo,
        source: FileInfo,
        target: FileInfo,
        db_update_chan: &Sender<DbUpdateJob>,
        scan_chan: &Sender<String>,
    ) -> Result<(), Error> {
        let f = &self.folder;
        let cfg = &f.folder_configuration;

        self.log_item_started(&source.name, "file", "delete");
        self.log_item_started(&target.name, "file", "update");

        // Every return of the body carries Go's err, which the deferred
        // function reads.
        let res = (|| -> Result<(), Error> {
            f.sl.debug(
                "Taking rename shortcut",
                &[
                    go::attr!("from", &source.name),
                    go::attr!("to", &target.name),
                ],
            );

            // Check that source is compatible with what we have in the DB
            self.check_to_be_deleted(&source, Some(&cur), scan_chan)?;
            // Check that the target corresponds to what we have in the DB
            let cur_target = f.model().sdb.get_device_file(
                f.folder_id(),
                protocol::LOCAL_DEVICE_ID,
                &target.name,
            )?;
            let mut err: Option<Error> = None;
            match f.mtimefs.lstat(&target.name) {
                Err(serr) => {
                    let not_exist =
                        if let Some(case_err) = errors::as_ref::<fs::CaseConflictError>(&serr) {
                            if case_err.real != source.name {
                                err = Some(serr.clone());
                                false
                            } else {
                                true // This is a case only rename
                            }
                        } else if fs::is_not_exist(&serr) {
                            true
                        } else {
                            // We can't check whether the file changed as compared to the db,
                            // do not delete.
                            err = Some(serr.clone());
                            false
                        };
                    if not_exist
                        && let Some(cur_target) = &cur_target
                        && !cur_target.is_deleted()
                    {
                        let _ = scan_chan.send(target.name.clone());
                        err = Some(ERR_MODIFIED.clone());
                    }
                }
                Ok(_) if cur_target.is_none() => {
                    // Target appeared from nowhere
                    let _ = scan_chan.send(target.name.clone());
                    err = Some(ERR_MODIFIED.clone());
                }
                Ok(stat) => {
                    match scanner::create_file_info(
                        &*stat,
                        &target.name,
                        &*f.mtimefs,
                        cfg.sync_ownership,
                        cfg.sync_xattrs,
                        Some(&cfg.xattr_filter),
                    ) {
                        Ok(fi) => {
                            let cur_target = cur_target.as_ref().expect("checked above");
                            if !fi.is_equivalent_optional(
                                cur_target,
                                FileInfoComparison {
                                    mod_time_window: f.mod_time_window,
                                    ignore_perms: cfg.ignore_perms,
                                    ignore_blocks: true,
                                    ignore_flags: protocol::LOCAL_ALL_FLAGS,
                                    ignore_ownership: !cfg.sync_ownership,
                                    ignore_xattrs: !cfg.sync_xattrs,
                                },
                            ) {
                                // Target changed
                                let _ = scan_chan.send(target.name.clone());
                                err = Some(ERR_MODIFIED.clone());
                            }
                        }
                        Err(cerr) => err = Some(cerr),
                    }
                }
            }
            if let Some(err) = err {
                return Err(err);
            }

            let temp_name = fs::temp_name(&target.name);

            if let Some(versioner) = &f.versioner {
                cfg.check_available_space(source.size as u64)?;
                osutil::copy(
                    cfg.copy_range_method.to_fs(),
                    &*f.mtimefs,
                    &*f.mtimefs,
                    &source.name,
                    &temp_name,
                )?;
                self.in_writable_dir(&mut |name| versioner.archive(name), &source.name)?;
            } else {
                osutil::rename_or_copy(
                    cfg.copy_range_method.to_fs(),
                    &*f.mtimefs,
                    &*f.mtimefs,
                    &source.name,
                    &temp_name,
                )?;
            }

            {
                let mut block_stats = BLOCK_STATS.lock();
                let min_blocks_per_block = target.block_size() / protocol::MIN_BLOCK_SIZE;
                let n = target.blocks.len() as i64 * min_blocks_per_block;
                *block_stats.entry("total".to_string()).or_insert(0) += n;
                *block_stats.entry("renamed".to_string()).or_insert(0) += n;
            }

            // The file was renamed, so we have handled both the necessary delete
            // of the source and the creation of the target temp file. Fix-up the metadata,
            // update the local index of the target file and rename from temp to real name.

            // Go passes hasCurFile=true with a zero curTarget when there was none.
            self.perform_finish(
                target.clone(),
                Some(cur_target.unwrap_or_default()),
                &temp_name,
                db_update_chan,
                scan_chan,
            )?;

            let _ = db_update_chan.send(DbUpdateJob {
                file: source.clone(),
                job_type: DB_UPDATE_DELETE_FILE,
            });

            Ok(())
        })();

        // Go's deferred function.
        let err = res.as_ref().err();
        match err {
            Some(err) => slogutil::logger(Some(&f.sl)).info(
                "Failed to rename file",
                &[
                    cfg.log_attr(),
                    target.log_attr(),
                    go::attr!("from", &source.name),
                    slogutil::error(err),
                ],
            ),
            None => slogutil::logger(Some(&f.sl)).info(
                "Renamed file",
                &[
                    cfg.log_attr(),
                    target.log_attr(),
                    go::attr!("from", &source.name),
                ],
            ),
        }
        self.log_item_finished(&source.name, err, "file", "delete");
        self.log_item_finished(&target.name, err, "file", "update");

        res
    }

    /// handleFile queues the copies and pulls as necessary for a single new or
    /// changed file.
    pub(crate) fn handle_file(
        &self,
        ctx: &Context,
        mut file: FileInfo,
        copy_chan: &Sender<CopyBlocksState>,
    ) -> Result<(), Error> {
        let f = &self.folder;
        let cfg = &f.folder_configuration;

        let cur_file =
            f.model()
                .sdb
                .get_device_file(f.folder_id(), protocol::LOCAL_DEVICE_ID, &file.name)?;
        let has_cur_file = cur_file.is_some();
        let cur_file = cur_file.unwrap_or_default();

        let (have, _) = block_diff(&cur_file.blocks, &file.blocks);

        let temp_name = fs::temp_name(&file.name);

        populate_offsets(&mut file.blocks);

        let mut blocks = file.blocks.clone();
        let mut reused: Vec<i64> = Vec::with_capacity(file.blocks.len());

        if cfg.r#type != config::FOLDER_TYPE_RECEIVE_ENCRYPTED {
            (blocks, reused) = self.reuse_blocks(ctx, blocks, reused, &file, &temp_name);
        }

        // The sharedpullerstate will know which flags to use when opening the
        // temp file depending if we are reusing any blocks or not.
        if reused.is_empty() {
            // Otherwise, discard the file ourselves in order for the
            // sharedpuller not to panic when it fails to exclusively create a
            // file which already exists
            let _ = self.in_writable_dir(&mut |name| f.mtimefs.remove(name), &temp_name);
        }

        // Reorder blocks
        blocks = self.block_pull_reorderer.reorder(blocks);

        self.log_item_started(&file.name, "file", "update");

        let name = file.name.clone();
        let reused_len = reused.len();
        let ignore_perms = cfg.ignore_perms || file.no_permissions;
        let s = new_shared_puller_state(
            file,
            f.mtimefs.clone(),
            f.folder_id(),
            &temp_name,
            &blocks,
            reused,
            ignore_perms,
            has_cur_file,
            cur_file,
            !cfg.disable_sparse_files,
            !cfg.disable_fsync,
            Some(&f.sl),
        );

        f.sl.debug_context(
            ctx,
            "Handling file",
            &[
                file_path(&name),
                go::attr!("blocksToCopy", blocks.len() as i64),
                go::attr!("reused", reused_len as i64),
            ],
        );

        let cs = CopyBlocksState {
            shared_puller_state: s,
            blocks,
            have: have.len() as i64,
        };

        let _ = copy_chan.send(cs);
        Ok(())
    }

    pub(crate) fn reuse_blocks(
        &self,
        ctx: &Context,
        mut blocks: Vec<BlockInfo>,
        mut reused: Vec<i64>,
        file: &FileInfo,
        temp_name: &str,
    ) -> (Vec<BlockInfo>, Vec<i64>) {
        let f = &self.folder;
        // Check for an old temporary file which might have some blocks we could
        // reuse.
        let mut res = scanner::hash_file(ctx, &*f.mtimefs, temp_name, file.block_size(), None);
        let case_real = match &res {
            Err(err) => errors::as_ref::<fs::CaseConflictError>(err).map(|e| e.real.clone()),
            Ok(_) => None,
        };
        if let Some(real) = case_real
            && f.mtimefs.rename(&real, temp_name).is_ok()
        {
            res = scanner::hash_file(ctx, &*f.mtimefs, temp_name, file.block_size(), None);
        }
        let Ok(temp_blocks) = res else {
            return (blocks, reused);
        };

        // Check for any reusable blocks in the temp file
        let (temp_copy_blocks, _) = block_diff(&temp_blocks, &file.blocks);

        // block.String() returns a string unique to the block
        let existing_blocks: HashSet<String> =
            temp_copy_blocks.iter().map(|b| b.to_string()).collect();

        // Since the blocks are already there, we don't need to get them.
        blocks.clear();
        for (i, block) in file.blocks.iter().enumerate() {
            if !existing_blocks.contains(&block.to_string()) {
                blocks.push(block.clone());
            } else {
                reused.push(i as i64);
            }
        }

        (blocks, reused)
    }

    /// shortcutFile sets file metadata, when that's the only thing that has
    /// changed.
    pub(crate) fn shortcut_file(&self, mut file: FileInfo, db_update_chan: &Sender<DbUpdateJob>) {
        let f = &self.folder;
        let cfg = &f.folder_configuration;

        f.sl.debug("Taking metadata shortcut", &[file_path(&file.name)]);

        self.log_item_started(&file.name, "file", "metadata");

        let mut err: Option<Error> = None;
        (|| {
            self.queue.done(&file.name);

            if !cfg.ignore_perms && !file.no_permissions {
                err = f
                    .mtimefs
                    .chmod(&file.name, fs::FileMode(file.permissions & 0o777))
                    .err();
                if let Some(cerr) = &err {
                    let cerr = errorf!(cerr; "shortcut file (setting permissions): {}", cerr);
                    self.new_pull_error(&file.name, &cerr);
                    return;
                }
            }

            let name = file.name.clone();
            if let Err(err) = self.set_platform_data(&mut file, &name) {
                let err = errorf!(err; "shortcut file (setting metadata): {}", err);
                self.new_pull_error(&file.name, &err);
                return;
            }

            // Still need to re-write the trailer with the new encrypted fileinfo.
            if cfg.r#type == config::FOLDER_TYPE_RECEIVE_ENCRYPTED {
                err = crate::in_writable_dir(
                    &mut |path| {
                        let fd =
                            f.mtimefs
                                .open_file(path, fs::OPT_READ_WRITE, fs::FileMode(0o666))?;
                        go::defer!(let _ = fd.close());
                        let trailer_size =
                            write_encryption_trailer(&file, &|p, off| fd.write_at(p, off))?;
                        file.encryption_trailer_size = trailer_size;
                        file.size += trailer_size;
                        fd.truncate(file.size)
                    },
                    &f.mtimefs,
                    &name,
                    true,
                )
                .err();
                if let Some(cerr) = &err {
                    let cerr = errorf!(cerr; "writing encrypted file trailer: {}", cerr);
                    self.new_pull_error(&file.name, &cerr);
                    return;
                }
            }

            let _ = f
                .mtimefs
                .chtimes(&file.name, file.mod_time(), file.mod_time()); // never fails

            let _ = db_update_chan.send(DbUpdateJob {
                file: file.clone(),
                job_type: DB_UPDATE_SHORTCUT_FILE,
            });
        })();

        // Go's deferred function.
        match &err {
            Some(err) => slogutil::logger(Some(&f.sl)).info(
                "Failed to update file metadata",
                &[cfg.log_attr(), file.log_attr(), slogutil::error(err)],
            ),
            None => slogutil::logger(Some(&f.sl))
                .info("Updated file metadata", &[cfg.log_attr(), file.log_attr()]),
        }
        self.log_item_finished(&file.name, err.as_ref(), "file", "metadata");
    }

    /// copierRoutine reads copierStates until the in channel closes and performs
    /// the relevant copies when possible, or passes it to the puller routine.
    pub(crate) fn copier_routine(
        &self,
        ctx: &Context,
        in_: Receiver<CopyBlocksState>,
        pull_chan: Sender<PullBlockState>,
        out: Sender<Arc<SharedPullerState>>,
    ) {
        let f = &self.folder;
        let cfg = &f.folder_configuration;
        let model = f.model();

        let mut other_folder_filesystems: HashMap<String, Arc<dyn fs::Filesystem>> = HashMap::new();
        for (folder, fcfg) in model.cfg.folders() {
            if folder == cfg.id || !fcfg.block_indexing {
                continue;
            }
            other_folder_filesystems.insert(folder, fcfg.filesystem(&[]));
        }

        for state in in_.iter() {
            let sps = &state.shared_puller_state;
            if cfg.r#type != config::FOLDER_TYPE_RECEIVE_ENCRYPTED {
                model.progress_emitter.register(sps);
            }

            f.set_state(crate::FOLDER_SYNCING); // Does nothing if already FolderSyncing

            for block in &state.blocks {
                if let Some(err) = ctx.err() {
                    sps.fail(Some(errorf!(err; "folder stopped: {}", err)));
                    break;
                }

                if block.size == 0 {
                    // Copying zero bytes is a no-op.
                    sps.copy_done(block);
                    continue;
                }

                if !cfg.disable_sparse_files && sps.reused == 0 && block.is_empty() {
                    // The block is a block of all zeroes, and we are not reusing
                    // a temp file, so there is no need to do anything with it.
                    // If we were reusing a temp file and had this block to copy,
                    // it would be because the block in the temp file was *not* a
                    // block of all zeroes, so then we should not skip it.

                    // Pretend we copied it.
                    sps.skipped_sparse_block();
                    sps.copy_done(block);
                    continue;
                }

                if self.copy_block(ctx, block, &state, &other_folder_filesystems) {
                    sps.copy_done(block);
                    continue;
                }

                if sps.failed().is_some() {
                    break;
                }

                sps.pull_started();
                let ps = PullBlockState {
                    shared_puller_state: sps.clone(),
                    block: block.clone(),
                };
                let _ = pull_chan.send(ps);
            }
            // If there are no blocks to pull/copy, we still need the temporary file in place.
            if state.blocks.is_empty()
                && let Err(err) = sps.temp_file()
            {
                sps.fail(Some(err));
            }

            let _ = out.send(sps.clone());
        }
    }

    /// Returns true when the block was successfully copied.
    pub(crate) fn copy_block(
        &self,
        ctx: &Context,
        block: &BlockInfo,
        state: &CopyBlocksState,
        other_folder_filesystems: &HashMap<String, Arc<dyn fs::Filesystem>>,
    ) -> bool {
        let f = &self.folder;
        let cfg = &f.folder_configuration;
        let sps = &state.shared_puller_state;

        let mut buf = protocol::BUFFER_POOL.get(block.size as usize);

        let copied = (|| {
            // Check for the block in the current version of the file
            if let Some(&idx) = sps.cur_file_blocks.get(&block.hash) {
                if self.copy_block_from_file(
                    ctx,
                    &sps.cur_file.name,
                    sps.cur_file.blocks[idx as usize].offset,
                    state,
                    &f.mtimefs,
                    block,
                    &mut buf,
                ) {
                    sps.copied_from_origin();
                    return true;
                }
                if sps.failed().is_some() {
                    return false;
                }
            }

            if cfg.block_indexing {
                // Hope that it's usually in the same folder, so start with that
                // one. Also possibly more efficient copy (same filesystem).
                if self.copy_block_from_folder(ctx, &cfg.id, block, state, &f.mtimefs, &mut buf) {
                    return true;
                }
                if sps.failed().is_some() {
                    return false;
                }
            }

            for (folder_id, ffs) in other_folder_filesystems {
                if self.copy_block_from_folder(ctx, folder_id, block, state, ffs, &mut buf) {
                    return true;
                }
                if sps.failed().is_some() {
                    return false;
                }
            }

            false
        })();

        protocol::BUFFER_POOL.put(buf);
        copied
    }

    /// Returns true when the block was successfully copied.
    pub(crate) fn copy_block_from_folder(
        &self,
        ctx: &Context,
        folder_id: &str,
        block: &BlockInfo,
        state: &CopyBlocksState,
        ffs: &Arc<dyn fs::Filesystem>,
        buf: &mut [u8],
    ) -> bool {
        let f = &self.folder;
        let sps = &state.shared_puller_state;
        let model = f.model();
        let (it, err_fn) = model.sdb.all_local_blocks_with_hash(folder_id, &block.hash);
        let candidates = match itererr::collect(it, err_fn) {
            Ok(candidates) => candidates,
            Err(err) => {
                // We just ignore this and continue pulling instead (though there's
                // a good chance that will fail too, if the DB is unhealthy).
                f.sl.debug_context(
                    ctx,
                    "Failed to get block information from database",
                    &[
                        go::attr!("blockHash", hex(&block.hash)),
                        file_path(&sps.mut_.read().file.name),
                        slogutil::error(&err),
                    ],
                );
                return false;
            }
        };

        for e in candidates {
            if !self.copy_block_from_file(ctx, &e.file_name, e.offset, state, ffs, block, buf) {
                if sps.failed().is_some() {
                    return false;
                }
                continue;
            }

            if e.file_name == sps.mut_.read().file.name {
                sps.copied_from_origin();
            }
            return true;
        }

        false
    }

    /// Returns true when the block was successfully copied.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn copy_block_from_file(
        &self,
        ctx: &Context,
        src_name: &str,
        src_offset: i64,
        state: &CopyBlocksState,
        ffs: &Arc<dyn fs::Filesystem>,
        block: &BlockInfo,
        buf: &mut [u8],
    ) -> bool {
        let f = &self.folder;
        let cfg = &f.folder_configuration;
        let sps = &state.shared_puller_state;

        let fd = match ffs.open(src_name) {
            Ok(fd) => fd,
            Err(err) => {
                f.sl.debug_context(
                    ctx,
                    "Failed to open source file for block copy",
                    &[
                        file_path(src_name),
                        go::attr!("blockHash", hex(&block.hash)),
                        slogutil::error(&err),
                    ],
                );
                return false;
            }
        };
        go::defer!(let _ = fd.close());

        if let Err(err) = fd.read_at(buf, src_offset) {
            f.sl.debug_context(
                ctx,
                "Failed to read block from file",
                &[
                    file_path(src_name),
                    go::attr!("blockHash", hex(&block.hash)),
                    slogutil::error(&err),
                ],
            );
            return false;
        }

        // Hash is not SHA256 as it's an encrypted hash token. In that
        // case we can't verify the block integrity so we'll take it on
        // trust. (The other side can and will verify.)
        if cfg.r#type != config::FOLDER_TYPE_RECEIVE_ENCRYPTED
            && let Err(err) = self.verify_buffer(buf, block)
        {
            f.sl.debug_context(
                ctx,
                "Failed to verify block buffer",
                &[slogutil::error(&err)],
            );
            return false;
        }

        let Ok(dst_fd) = sps.temp_file() else {
            // State is already marked as failed when an error is returned here.
            return false;
        };

        let res = if cfg.copy_range_method != config::COPY_RANGE_METHOD_STANDARD {
            self.with_limiter(ctx, &mut || {
                let dst = dst_fd.fd.write();
                fs::copy_range(
                    cfg.copy_range_method.to_fs(),
                    &*fd,
                    &**dst,
                    src_offset,
                    block.offset,
                    block.size,
                )
            })
        } else {
            self.limited_write_at(ctx, &|p, off| dst_fd.write_at(p, off), buf, block.offset)
        };
        if let Err(err) = res {
            sps.fail(Some(errorf!(err; "dst write: {}", err)));
            return false;
        }
        true
    }

    pub(crate) fn verify_buffer(&self, buf: &[u8], block: &BlockInfo) -> Result<(), Error> {
        if buf.len() as i64 != block.size {
            return Err(errors::new(format!(
                "length mismatch {} != {}",
                buf.len(),
                block.size
            )));
        }

        let hash = sha2::Sha256::digest(buf);
        if hash.as_slice() != block.hash.as_slice() {
            return Err(errors::new(format!(
                "hash mismatch {} != {}",
                hex(hash.as_slice()),
                hex(&block.hash)
            )));
        }

        Ok(())
    }

    pub(crate) fn puller_routine(
        &self,
        ctx: &Context,
        in_: Receiver<PullBlockState>,
        out: Sender<Arc<SharedPullerState>>,
    ) {
        let f = &self.folder;
        let request_limiter = semaphore::new(f.folder_configuration.puller_max_pending_kib * 1024);
        let wg = WaitGroup::new();

        for state in in_.iter() {
            if state.shared_puller_state.failed().is_some() {
                let _ = out.send(state.shared_puller_state.clone());
                continue;
            }

            f.set_state(crate::FOLDER_SYNCING); // Does nothing if already FolderSyncing

            // The requestLimiter limits how many pending block requests we have
            // ongoing at any given time, based on the size of the blocks
            // themselves.

            let bytes = state.block.size;

            if bytes == 0 {
                // Pulling zero bytes is a no-op.
                state.shared_puller_state.pull_done(&state.block);
                let _ = out.send(state.shared_puller_state.clone());
                continue;
            }

            if let Err(err) = request_limiter.take_with_context(ctx, bytes) {
                state.shared_puller_state.fail(Some(err));
                let _ = out.send(state.shared_puller_state.clone());
                continue;
            }

            let me = self.me();
            let ctx = ctx.clone();
            let out = out.clone();
            let request_limiter = request_limiter.clone();
            wg.go("pullBlock", move || {
                go::defer!(request_limiter.give(bytes));
                me.pull_block(&ctx, state, &out);
            });
        }
        wg.wait();
    }

    pub(crate) fn pull_block(
        &self,
        ctx: &Context,
        state: PullBlockState,
        out: &Sender<Arc<SharedPullerState>>,
    ) {
        let f = &self.folder;
        let cfg = &f.folder_configuration;
        let sps = &state.shared_puller_state;

        // Get an fd to the temporary file. Technically we don't need it until
        // after fetching the block, but if we run into an error here there is
        // no point in issuing the request to the network.
        let Ok(fd) = sps.temp_file() else {
            let _ = out.send(sps.clone());
            return;
        };

        if state.block.is_empty() {
            // There is no need to request a block of all zeroes. Pretend we
            // requested it and handled it correctly.
            let mut err: Option<Error> = None;
            if sps.reused != 0 || cfg.disable_sparse_files {
                // We are reusing a file (contents apparently weren't all-zeroes
                // previously), or sparse files are disabled, so we need to
                // actually write the block.
                let zeroes = vec![0u8; state.block.size as usize];
                err = self
                    .limited_write_at(
                        ctx,
                        &|p, off| fd.write_at(p, off),
                        &zeroes,
                        state.block.offset,
                    )
                    .err();
            }
            match err {
                Some(err) => sps.fail(Some(errorf!(err; "save: {}", err))),
                None => sps.pull_done(&state.block),
            }
            let _ = out.send(sps.clone());
            return;
        }

        let model = f.model();
        let mut last_error: Option<Error> = None;
        let (file_name, block_size, mut candidates) = {
            let st = sps.mut_.read();
            (
                st.file.name.clone(),
                st.file.block_size(),
                model.block_availability(cfg, &st.file, &state.block),
            )
        };
        loop {
            if let Some(err) = ctx.err() {
                sps.fail(Some(errorf!(err; "folder stopped: {}", err)));
                break;
            }

            // Select the least busy device to pull the block from. If we found no
            // feasible device at all, fail the block (and in the long run, the
            // file).
            let found = ACTIVITY.least_busy(&candidates);
            if found == -1 {
                match &last_error {
                    Some(err) => sps.fail(Some(errorf!(err; "pull: {}", err))),
                    None => sps.fail(Some(errorf!(&*ERR_NO_DEVICE; "pull: {}", *ERR_NO_DEVICE))),
                }
                break;
            }

            let selected = candidates.swap_remove(found as usize);

            // Fetch the block, while marking the selected device as in use so that
            // leastBusy can select another device when someone else asks.
            ACTIVITY.using(&selected);
            let block_no = state.block.offset / block_size;
            let res = model.request_global(
                ctx,
                selected.id,
                f.folder_id(),
                &file_name,
                block_no,
                state.block.offset,
                state.block.size,
                &state.block.hash,
                selected.from_temporary,
            );
            ACTIVITY.done(&selected);
            let buf = match res {
                Ok(buf) => {
                    last_error = None;
                    buf
                }
                Err(err) => {
                    f.sl.debug_context(
                        ctx,
                        "Block request returned error",
                        &[
                            file_path(&file_name),
                            go::attr!("offset", state.block.offset),
                            go::attr!("size", state.block.size),
                            go::attr!("device", selected.id.short().to_string()),
                            slogutil::error(&err),
                        ],
                    );
                    last_error = Some(err);
                    continue;
                }
            };

            // Verify that the received block matches the desired hash, if not
            // try pulling it from another device. For receive-encrypted
            // folders, the hash is not SHA256 as it's an encrypted hash token.
            // In that case we can't verify the block integrity so we'll take it
            // on trust. (The other side can and will verify.)
            if cfg.r#type != config::FOLDER_TYPE_RECEIVE_ENCRYPTED {
                last_error = self.verify_buffer(&buf, &state.block).err();
            }
            if last_error.is_some() {
                f.sl.debug_context(
                    ctx,
                    "Block hash mismatch",
                    &[
                        file_path(&file_name),
                        go::attr!("offset", state.block.offset),
                        go::attr!("size", state.block.size),
                    ],
                );
                continue;
            }

            // Save the block data we got from the cluster
            match self.limited_write_at(
                ctx,
                &|p, off| fd.write_at(p, off),
                &buf,
                state.block.offset,
            ) {
                Err(err) => sps.fail(Some(errorf!(err; "save: {}", err))),
                Ok(()) => sps.pull_done(&state.block),
            }
            break;
        }
        let _ = out.send(sps.clone());
    }

    /// Go's `performFinish(file, curFile, hasCurFile, …)`.
    pub(crate) fn perform_finish(
        &self,
        mut file: FileInfo,
        cur_file: Option<FileInfo>,
        temp_name: &str,
        db_update_chan: &Sender<DbUpdateJob>,
        scan_chan: &Sender<String>,
    ) -> Result<(), Error> {
        let f = &self.folder;
        let cfg = &f.folder_configuration;

        // Set the correct permission bits on the new file
        if !cfg.ignore_perms
            && !file.no_permissions
            && let Err(err) = f
                .mtimefs
                .chmod(temp_name, fs::FileMode(file.permissions & 0o777))
        {
            return Err(errorf!(err; "setting permissions: {}", err));
        }

        // Set file xattrs and ownership.
        if let Err(err) = self.set_platform_data(&mut file, temp_name) {
            return Err(errorf!(err; "setting metadata: {}", err));
        }

        match f.mtimefs.lstat(&file.name) {
            Ok(stat) => {
                // There is an old file or directory already in place. We need to
                // handle that.

                if let Err(err) = self.scan_if_item_changed(
                    &file.name,
                    &*stat,
                    cur_file.as_ref(),
                    false,
                    scan_chan,
                ) {
                    return Err(errorf!(err; "checking existing file: {}", err));
                }
                let cur_file = cur_file.unwrap_or_default();

                let res = if !cur_file.is_directory()
                    && !cur_file.is_symlink()
                    && file.in_conflict_with(&cur_file)
                {
                    // The new file has been changed in conflict with the existing one. We
                    // should file it away as a conflict instead of just removing or
                    // archiving.
                    // Directories and symlinks aren't checked for conflicts.

                    let modified_by = file.modified_by.to_string();
                    self.in_writable_dir(
                        &mut |name| self.move_for_conflict(name, &modified_by, scan_chan),
                        &cur_file.name,
                    )
                } else {
                    self.delete_item_on_disk(&cur_file, scan_chan)
                };
                if let Err(err) = res {
                    return Err(errorf!(err; "moving for conflict: {}", err));
                }
            }
            Err(err) if !fs::is_not_exist(&err) => {
                return Err(errorf!(err; "checking existing file: {}", err));
            }
            Err(_) => {}
        }

        // Replace the original content with the new one. If it didn't work,
        // leave the temp file in place for reuse.
        if let Err(err) = osutil::rename_or_copy(
            cfg.copy_range_method.to_fs(),
            &*f.mtimefs,
            &*f.mtimefs,
            temp_name,
            &file.name,
        ) {
            return Err(errorf!(err; "replacing file: {}", err));
        }

        // Set the correct timestamp on the new file
        let _ = f
            .mtimefs
            .chtimes(&file.name, file.mod_time(), file.mod_time()); // never fails

        // Record the updated file in the index
        let _ = db_update_chan.send(DbUpdateJob {
            file,
            job_type: DB_UPDATE_HANDLE_FILE,
        });
        Ok(())
    }

    pub(crate) fn finisher_routine(
        &self,
        ctx: &Context,
        in_: Receiver<Arc<SharedPullerState>>,
        db_update_chan: Sender<DbUpdateJob>,
        scan_chan: Sender<String>,
    ) {
        let f = &self.folder;
        let cfg = &f.folder_configuration;
        let model = f.model();

        for state in in_.iter() {
            let (closed, mut err) = state.final_close();
            if !closed {
                continue;
            }
            // finalClose is done with the file (finalizeEncrypted may have
            // grown it), so it is read once here.
            let file = state.mut_.read().file.clone();

            f.sl.debug_context(ctx, "Closing temp file", &[file_path(&file.name)]);

            self.queue.done(&file.name);

            if err.is_none() {
                let cur_file = if state.has_cur_file {
                    Some(state.cur_file.clone())
                } else {
                    None
                };
                err = self
                    .perform_finish(
                        file.clone(),
                        cur_file,
                        &state.temp_name,
                        &db_update_chan,
                        &scan_chan,
                    )
                    .err();
            }

            match &err {
                Some(ferr) => {
                    let ferr = errorf!(ferr; "finishing: {}", ferr);
                    self.new_pull_error(&file.name, &ferr);
                }
                None => {
                    let (copy_total, pull_total, copy_origin) = {
                        let st = state.mut_.read();
                        (st.copy_total, st.pull_total, st.copy_origin)
                    };
                    slogutil::logger(Some(&f.sl)).info_context(
                        ctx,
                        "Synced file",
                        &[
                            cfg.log_attr(),
                            file.log_attr(),
                            go::slog::group(
                                "blocks",
                                vec![
                                    go::attr!("local", state.reused + copy_total),
                                    go::attr!("download", pull_total),
                                ],
                            ),
                        ],
                    );

                    let min_blocks_per_block = file.block_size() / protocol::MIN_BLOCK_SIZE;
                    let mut block_stats = BLOCK_STATS.lock();
                    let mut add = |key: &str, n: i64| {
                        *block_stats.entry(key.to_string()).or_insert(0) += n;
                    };
                    add(
                        "total",
                        (state.reused + copy_total + pull_total) * min_blocks_per_block,
                    );
                    add("reused", state.reused * min_blocks_per_block);
                    add("pulled", pull_total * min_blocks_per_block);
                    // copyOriginShifted is counted towards copyOrigin due to progress bar reasons
                    // for reporting reasons we want to separate these.
                    add("copyOrigin", copy_origin * min_blocks_per_block);
                    add(
                        "copyElsewhere",
                        (copy_total - copy_origin) * min_blocks_per_block,
                    );
                }
            }

            if cfg.r#type != config::FOLDER_TYPE_RECEIVE_ENCRYPTED {
                model.progress_emitter.deregister(&state);
            }

            self.log_item_finished(&file.name, err.as_ref(), "file", "update");
        }
    }

    /// dbUpdaterRoutine aggregates db updates and commits them in batches no
    /// larger than 1000 items, and no more delayed than 2 seconds.
    pub(crate) fn db_updater_routine(&self, db_update_chan: Receiver<DbUpdateJob>) -> i64 {
        const MAX_BATCH_TIME: Duration = Duration::from_secs(2);

        let mut changed: i64 = 0;
        // Go's changedDirs, found and lastFile, shared with the flush function.
        let shared = Arc::new(Mutex::new(DbUpdaterState::default()));
        let tick = go::chan::tick(MAX_BATCH_TIME);
        let me = self.me();
        let flush_shared = shared.clone();
        let mut batch = new_file_info_batch(Some(Box::new(move |files: &[FileInfo]| {
            let mut s = flush_shared.lock();
            if !me.folder.folder_configuration.disable_fsync {
                me.fsync_dirs(&s.changed_dirs);
            }
            s.changed_dirs.clear();

            // All updates to file/folder objects that originated remotely
            // (across the network) use this call to updateLocals
            let _ = me.folder.update_locals_from_pulling(files);

            if s.found {
                let _ = me
                    .folder
                    .folder_statistics_reference
                    .received_file(&s.last_file.name, s.last_file.is_deleted());
                s.found = false;
            }

            Ok(())
        })));

        'outer: loop {
            go::chan::select! {
                recv(db_update_chan) -> job => {
                    let Ok(mut job) = job else {
                        break 'outer;
                    };

                    {
                        let mut s = shared.lock();
                        match job.job_type {
                            DB_UPDATE_HANDLE_FILE | DB_UPDATE_SHORTCUT_FILE => {
                                s.changed_dirs.insert(go::filepath::dir(&job.file.name));
                            }
                            DB_UPDATE_HANDLE_DIR => {
                                s.changed_dirs.insert(job.file.name.clone());
                            }
                            // fsyncing symlinks is only supported by MacOS
                            // and invalidated files are db only changes -> no sync
                            _ => {}
                        }

                        // For some reason we seem to care about file deletions and
                        // content modification, but not about metadata and dirs/symlinks.
                        if !job.file.is_invalid()
                            && job.job_type.0 & (DB_UPDATE_HANDLE_FILE.0 | DB_UPDATE_DELETE_FILE.0) != 0
                        {
                            s.found = true;
                            s.last_file = job.file.clone();
                        }
                    }

                    job.file.sequence = 0;

                    batch.append(job.file);
                    let _ = batch.flush_if_full();
                    changed += 1;
                }
                recv(tick) -> _ => {
                    let _ = batch.flush();
                }
            }
        }

        let _ = batch.flush();
        changed
    }

    pub(crate) fn fsync_dirs(&self, changed_dirs: &HashSet<String>) {
        let f = &self.folder;
        let wg = WaitGroup::new();
        let (sem, sem_rx) = go::chan::bounded::<()>(f.folder_configuration.copiers as usize);
        for dir in changed_dirs {
            let _ = sem.send(());
            let mtimefs = f.mtimefs.clone();
            let sl = f.sl.clone();
            let sem_rx = sem_rx.clone();
            let dir = dir.clone();
            wg.go("fsyncDirs", move || {
                go::defer!(let _ = sem_rx.recv());
                let fd = match mtimefs.open(&dir) {
                    Ok(fd) => fd,
                    Err(err) => {
                        sl.debug("Fsync failed", &[file_path(&dir), slogutil::error(&err)]);
                        return;
                    }
                };
                if let Err(err) = fd.sync() {
                    sl.debug("Fsync failed", &[file_path(&dir), slogutil::error(&err)]);
                }
                let _ = fd.close();
            });
        }
        wg.wait();
    }

    /// pullScannerRoutine aggregates paths to be scanned after pulling. The scan is
    /// scheduled once when scanChan is closed (scanning can not happen during pulling).
    pub(crate) fn pull_scanner_routine(&self, ctx: &Context, scan_chan: Receiver<String>) {
        let f = &self.folder;
        let mut to_be_scanned: HashSet<String> = HashSet::new();

        for path in scan_chan.iter() {
            to_be_scanned.insert(path);
        }

        if !to_be_scanned.is_empty() {
            let mut scan_list = Vec::with_capacity(to_be_scanned.len());
            for path in to_be_scanned {
                slogutil::logger(Some(&f.sl)).debug_context(
                    ctx,
                    "Scheduling scan after pulling",
                    &[file_path(&path)],
                );
                scan_list.push(path);
            }
            let _ = f.scan(&scan_list);
        }
    }

    /// Moves the given filename to the front of the job queue
    pub(crate) fn move_for_conflict(
        &self,
        name: &str,
        last_mod_by: &str,
        scan_chan: &Sender<String>,
    ) -> Result<(), Error> {
        let f = &self.folder;
        let cfg = &f.folder_configuration;

        if is_conflict(name) {
            f.sl.info(
                "Conflict on existing conflict copy; not copying again",
                &[file_path(name)],
            );
            if let Err(err) = f.mtimefs.remove(name)
                && !fs::is_not_exist(&err)
            {
                return Err(errorf!(err; "{}: {}", CONTEXT_REMOVING_OLD_ITEM, err));
            }
            return Ok(());
        }

        if cfg.max_conflicts == 0 {
            if let Err(err) = f.mtimefs.remove(name)
                && !fs::is_not_exist(&err)
            {
                return Err(errorf!(err; "{}: {}", CONTEXT_REMOVING_OLD_ITEM, err));
            }
            return Ok(());
        }

        let new_name = conflict_name(name, last_mod_by);
        let mut err = f.mtimefs.rename(name, &new_name).err();
        if err.as_ref().is_some_and(fs::is_not_exist) {
            // We were supposed to move a file away but it does not exist. Either
            // the user has already moved it away, or the conflict was between a
            // remote modification and a local delete. In either way it does not
            // matter, go ahead as if the move succeeded.
            err = None;
        }
        if cfg.max_conflicts > -1 {
            let mut matches = existing_conflicts(name, &f.mtimefs);
            if matches.len() as i64 > cfg.max_conflicts {
                matches.sort_by(|a, b| b.cmp(a));
                for m in &matches[cfg.max_conflicts as usize..] {
                    if let Err(gerr) = f.mtimefs.remove(m) {
                        f.sl.debug(
                            "Failed to remove extra conflict copy",
                            &[slogutil::error(&gerr)],
                        );
                    }
                }
            }
        }
        match err {
            None => {
                let _ = scan_chan.send(new_name);
                Ok(())
            }
            Some(err) => Err(err),
        }
    }

    pub(crate) fn new_pull_error(&self, path: &str, err: &Error) {
        if errors::is(err, &go::context::CANCELED)
            || errors::is(err, &go::context::DEADLINE_EXCEEDED)
        {
            // Error because the folder stopped - no point logging/tracking
            return;
        }

        let f = &self.folder;
        let mut errs = f.errors_mut.lock();

        // We might get more than one error report for a file (i.e. error on
        // Write() followed by Close()); we keep the first error as that is
        // probably closer to the root cause.
        if errs.temp_pull_errors.contains_key(path) {
            return;
        }

        // Establish context to differentiate from errors while scanning.
        // Use "syncing" as opposed to "pulling" as the latter might be used
        // for errors occurring specifically in the puller routine.
        let err_str = format!("syncing: {}", err);
        errs.temp_pull_errors.insert(path.to_string(), err_str);

        f.sl.debug("New pull error", &[file_path(path), slogutil::error(err)]);
    }

    /// deleteItemOnDisk deletes the file represented by old that is about to be replaced by new.
    pub(crate) fn delete_item_on_disk(
        &self,
        item: &FileInfo,
        scan_chan: &Sender<String>,
    ) -> Result<(), Error> {
        let f = &self.folder;
        let res = (|| {
            if item.is_directory() {
                // Directories aren't archived and need special treatment due
                // to potential children.
                return self.delete_dir_on_disk(&item.name, scan_chan);
            }
            if !item.is_symlink()
                && let Some(versioner) = &f.versioner
            {
                // If we should use versioning, let the versioner archive the
                // file before we replace it. Archiving a non-existent file is not
                // an error.
                // Symlinks aren't archived.

                return self.in_writable_dir(&mut |name| versioner.archive(name), &item.name);
            }

            self.in_writable_dir(&mut |name| f.mtimefs.remove(name), &item.name)
        })();
        res.map_err(|err| errorf!(err; "{}: {}", CONTEXT_REMOVING_OLD_ITEM, err))
    }

    /// deleteDirOnDisk attempts to delete a directory. It checks for files/dirs inside
    /// the directory and removes them if possible or returns an error if it fails
    pub(crate) fn delete_dir_on_disk(
        &self,
        dir: &str,
        scan_chan: &Sender<String>,
    ) -> Result<(), Error> {
        let f = &self.folder;
        osutil::traverses_symlink(&*f.mtimefs, &go::filepath::dir(dir))?;

        self.delete_dir_on_disk_handle_children(dir, scan_chan)?;

        let err = match self.in_writable_dir(&mut |name| f.mtimefs.remove(name), dir) {
            // It was removed or it doesn't exist to start with
            Ok(()) => return Ok(()),
            Err(err) if fs::is_not_exist(&err) => return Ok(()),
            Err(err) => err,
        };
        if let Err(serr) = f.mtimefs.lstat(dir)
            && !fs::is_permission(&serr)
        {
            // We get an error just looking at the directory, and it's not a
            // permission problem. Lets assume the error is in fact some variant
            // of "file does not exist" (possibly expressed as some parent being a
            // file and not a directory etc) and that the delete is handled.
            return Ok(());
        }

        Err(err)
    }

    pub(crate) fn delete_dir_on_disk_handle_children(
        &self,
        dir: &str,
        scan_chan: &Sender<String>,
    ) -> Result<(), Error> {
        let f = &self.folder;
        let cfg = &f.folder_configuration;
        let model = f.model();

        let mut dirs_to_delete: Vec<String> = Vec::new();
        let mut has_ignored = false;
        let mut has_known = false;
        let mut has_to_be_scanned = false;
        let mut has_receive_only_changed = false;
        let mut del_err: Option<Error> = None;
        f.mtimefs.walk(dir, &mut |path, info, err| {
            if path == dir {
                return Ok(());
            }
            if let Some(err) = err {
                return Err(err);
            }
            let info = info.expect("walk passes the file info when there is no error");
            let m = f.ignores.match_(path);
            if m.is_deletable() || fs::is_temporary(path) {
                if m.is_deletable() && info.is_dir() {
                    dirs_to_delete.push(path.to_string());
                    return Ok(());
                }
                if let Err(err) = f.mtimefs.remove(path)
                    && del_err.is_none()
                {
                    del_err = Some(err);
                }
                return Ok(());
            } else if m.is_ignored() {
                has_ignored = true;
                return Ok(());
            }
            let cf = model
                .sdb
                .get_device_file(f.folder_id(), protocol::LOCAL_DEVICE_ID, path)?;
            let cf = match cf {
                Some(cf) if !cf.is_deleted() => cf,
                _ => {
                    // Something appeared in the dir that we either are not
                    // aware of at all or that we think should be deleted
                    // -> schedule scan.
                    let _ = scan_chan.send(path.to_string());
                    has_to_be_scanned = true;
                    return Ok(());
                }
            };
            if cfg.r#type == config::FOLDER_TYPE_RECEIVE_ONLY && cf.is_receive_only_changed() {
                has_receive_only_changed = true;
                return Ok(());
            }
            let disk_file = match scanner::create_file_info(
                &*info,
                path,
                &*f.mtimefs,
                cfg.sync_ownership,
                cfg.sync_xattrs,
                Some(&cfg.xattr_filter),
            ) {
                Ok(disk_file) => disk_file,
                Err(_) => {
                    // Lets just assume the file has changed.
                    let _ = scan_chan.send(path.to_string());
                    has_to_be_scanned = true;
                    return Ok(());
                }
            };
            if !cf.is_equivalent_optional(
                &disk_file,
                FileInfoComparison {
                    mod_time_window: f.mod_time_window,
                    ignore_perms: cfg.ignore_perms,
                    ignore_blocks: true,
                    ignore_flags: protocol::LOCAL_ALL_FLAGS,
                    ignore_ownership: !cfg.sync_ownership,
                    ignore_xattrs: !cfg.sync_xattrs,
                },
            ) {
                // File on disk changed compared to what we have in db
                // -> schedule scan.
                let _ = scan_chan.send(path.to_string());
                has_to_be_scanned = true;
                return Ok(());
            }
            // Dir contains file that is valid according to db and
            // not ignored -> something weird is going on
            has_known = true;
            Ok(())
        })?;

        for d in dirs_to_delete.iter().rev() {
            if let Err(err) = f.mtimefs.remove(d)
                && del_err.is_none()
            {
                del_err = Some(err);
            }
        }

        // "Error precedence":
        // Something changed on disk, check that and maybe all else gets resolved
        if has_to_be_scanned {
            return Err(ERR_DIR_HAS_TO_BE_SCANNED.clone());
        }
        // Ignored files will never be touched, i.e. this will keep failing until
        // user acts.
        if has_ignored {
            return Err(ERR_DIR_HAS_IGNORED.clone());
        }
        if has_receive_only_changed {
            // Pretend we deleted the directory. It will be resurrected as a
            // receive-only changed item on scan.
            let _ = scan_chan.send(dir.to_string());
            return Ok(());
        }
        if has_known {
            return Err(ERR_DIR_NOT_EMPTY.clone());
        }
        // All good, except maybe failing to remove a (?d) ignored item
        match del_err {
            Some(err) => Err(err),
            None => Ok(()),
        }
    }

    /// scanIfItemChanged schedules the given file for scanning and returns errModified
    /// if it differs from the information in the database. Returns nil if the file has
    /// not changed. Go's `(item, hasItem)` is `item`.
    pub(crate) fn scan_if_item_changed(
        &self,
        name: &str,
        stat: &dyn fs::FileInfo,
        item: Option<&FileInfo>,
        from_delete: bool,
        scan_chan: &Sender<String>,
    ) -> Result<(), Error> {
        let f = &self.folder;
        let cfg = &f.folder_configuration;
        let res = (|| {
            let Some(item) = item.filter(|item| !item.deleted) else {
                // The item appeared from nowhere
                return Err(ERR_MODIFIED.clone());
            };

            // Check that the item on disk is what we expect it to be according
            // to the database. If there's a mismatch here, there might be local
            // changes that we don't know about yet and we should scan before
            // touching the item.
            let stat_item = scanner::create_file_info(
                stat,
                &item.name,
                &*f.mtimefs,
                cfg.sync_ownership,
                cfg.sync_xattrs,
                Some(&cfg.xattr_filter),
            )
            .map_err(|err| errorf!(err; "comparing item on disk to db: {}", err))?;
            if !stat_item.is_equivalent_optional(
                item,
                FileInfoComparison {
                    mod_time_window: f.mod_time_window,
                    ignore_perms: cfg.ignore_perms,
                    ignore_blocks: true,
                    ignore_flags: protocol::LOCAL_ALL_FLAGS,
                    ignore_ownership: from_delete || !cfg.sync_ownership,
                    ignore_xattrs: from_delete || !cfg.sync_xattrs,
                },
            ) {
                return Err(ERR_MODIFIED.clone());
            }

            Ok(())
        })();

        // Go's deferred function.
        if let Err(err) = &res
            && errors::is(err, &ERR_MODIFIED)
        {
            let _ = scan_chan.send(name.to_string());
        }
        res
    }

    /// checkToBeDeleted makes sure the file on disk is compatible with what there is
    /// in the DB before the caller proceeds with actually deleting it.
    /// I.e. non-nil error status means "Do not delete!" or "is already deleted".
    pub(crate) fn check_to_be_deleted(
        &self,
        file: &FileInfo,
        cur: Option<&FileInfo>,
        scan_chan: &Sender<String>,
    ) -> Result<(), Error> {
        let f = &self.folder;
        if osutil::traverses_symlink(&*f.mtimefs, &go::filepath::dir(&file.name)).is_err() {
            f.sl.debug(
                "Not deleting item behind symlink on disk, but updating database",
                &[file_path(&file.name)],
            );
            return Err(errors::ERR_NOT_EXIST.clone());
        }

        let stat = match f.mtimefs.lstat(&file.name) {
            Ok(stat) => stat,
            Err(err) => {
                let deleted = fs::is_not_exist(&err) || fs::is_err_case_conflict(&err);
                if !deleted {
                    return Err(err);
                }
                if let Some(cur) = cur
                    && !cur.deleted
                    && !cur.is_unsupported()
                {
                    let _ = scan_chan.send(file.name.clone());
                    return Err(ERR_MODIFIED.clone());
                }
                f.sl.debug(
                    "Not deleting item we don't have, but updating database",
                    &[file_path(&file.name)],
                );
                return Err(err);
            }
        };

        self.scan_if_item_changed(&file.name, &*stat, cur, true, scan_chan)
    }

    /// setPlatformData makes sure that the file has the correct platform data
    /// (ownership, xattrs) on disk.
    pub(crate) fn set_platform_data(&self, file: &mut FileInfo, name: &str) -> Result<(), Error> {
        let f = &self.folder;
        let cfg = &f.folder_configuration;
        if cfg.sync_xattrs {
            // Set extended attributes.
            match f
                .mtimefs
                .set_xattr(name, file.platform.xattrs(), &cfg.xattr_filter)
            {
                Err(err) if errors::is(&err, &fs::ERR_XATTRS_NOT_SUPPORTED) => {
                    f.sl.debug(
                        "Cannot set xattrs (not supported)",
                        &[file_path(&file.name), slogutil::error(&err)],
                    );
                }
                Err(err) => return Err(err),
                Ok(()) => {}
            }
        }

        if cfg.sync_ownership {
            // Set ownership based on file metadata.
            self.sync_ownership(file, name)?;
        } else if cfg.copy_ownership_from_parent {
            // Copy the parent owner and group.
            self.copy_ownership_from_parent(name)?;
        }

        Ok(())
    }

    pub(crate) fn copy_ownership_from_parent(&self, path: &str) -> Result<(), Error> {
        if build::IS_WINDOWS {
            // Can't do anything.
            return Ok(());
        }

        let f = &self.folder;
        let info = f
            .mtimefs
            .lstat(&go::filepath::dir(path))
            .map_err(|err| errorf!(err; "copy owner from parent: {}", err))?;
        f.mtimefs
            .lchown(path, &info.owner().to_string(), &info.group().to_string())
            .map_err(|err| errorf!(err; "copy owner from parent: {}", err))
    }

    pub(crate) fn in_writable_dir(
        &self,
        fn_: &mut dyn FnMut(&str) -> Result<(), Error>,
        path: &str,
    ) -> Result<(), Error> {
        crate::in_writable_dir(
            fn_,
            &self.folder.mtimefs,
            path,
            self.folder.folder_configuration.ignore_perms,
        )
    }

    /// Go's `limitedWriteAt(ctx, fd io.WriterAt, …)`: `fd` is the
    /// writer's `WriteAt`.
    pub(crate) fn limited_write_at(
        &self,
        ctx: &Context,
        fd: &dyn Fn(&[u8], i64) -> Result<usize, Error>,
        data: &[u8],
        offset: i64,
    ) -> Result<(), Error> {
        self.with_limiter(ctx, &mut || fd(data, offset).map(|_| ()))
    }

    pub(crate) fn with_limiter(
        &self,
        ctx: &Context,
        fn_: &mut dyn FnMut() -> Result<(), Error>,
    ) -> Result<(), Error> {
        self.write_limiter.take_with_context(ctx, 1)?;
        let res = fn_();
        self.write_limiter.give(1);
        res
    }

    /// Go's inline ItemStarted event: a `map[string]string`.
    fn log_item_started(&self, item: &str, kind: &str, action: &str) {
        self.folder.state_tracker.ev_logger.log(
            events::ITEM_STARTED,
            events::data(HashMap::from([
                ("folder".to_string(), self.folder.folder_id().to_string()),
                ("item".to_string(), item.to_string()),
                ("type".to_string(), kind.to_string()),
                ("action".to_string(), action.to_string()),
            ])),
        );
    }

    /// Go's inline ItemFinished event: a `map[string]any`.
    fn log_item_finished(&self, item: &str, err: Option<&Error>, kind: &str, action: &str) {
        self.folder.state_tracker.ev_logger.log(
            events::ITEM_FINISHED,
            events::data(serde_json::json!({
                "folder": self.folder.folder_id(),
                "item": item,
                "error": events::error(err),
                "type": kind,
                "action": action,
            })),
        );
    }

    /// Go's `slogutil.Expensive(func() any { curFile, _, _ := GetDeviceFile(…); return curFile })`.
    fn expensive_current_file(&self, name: &str) -> Value {
        let sdb = self.folder.model().sdb.clone();
        let folder_id = self.folder.folder_id().to_string();
        let name = name.to_string();
        Value::log_valuer(slogutil::expensive(move || {
            let cur_file = sdb
                .get_device_file(&folder_id, protocol::LOCAL_DEVICE_ID, &name)
                .ok()
                .flatten()
                .unwrap_or_default();
            Value::any(cur_file)
        }))
    }
}

/// Go's dbUpdaterRoutine locals `changedDirs`, `found` and `lastFile`,
/// which its batch flush function shares.
#[derive(Default)]
struct DbUpdaterState {
    changed_dirs: HashSet<String>,
    found: bool,
    last_file: FileInfo,
}

impl Puller for SendReceiveFolder {
    /// pull returns true if it manages to get all needed items from peers, i.e. get
    /// the device in sync with the global state.
    fn pull(&self, ctx: &Context) -> (bool, Option<Error>) {
        let f = &self.folder;
        f.sl.debug_context(ctx, "Pulling", &[]);

        let (scan_chan, scan_rx) = go::chan::bounded::<String>(0);
        {
            let me = self.me();
            let ctx = ctx.clone();
            std::thread::Builder::new()
                .name("pullScannerRoutine".to_string())
                .spawn(move || me.pull_scanner_routine(&ctx, scan_rx))
                .expect("spawning a thread");
        }
        // Go's deferred close(scanChan) is dropping scan_chan when pull returns.

        let mut changed = 0;

        f.errors_mut.lock().pull_errors = Vec::new();

        for tries in 0..MAX_PULLER_ITERATIONS {
            if let Some(err) = ctx.err() {
                return (false, Some(err));
            }

            // Needs to be set on every loop, as the puller might have set
            // it to FolderSyncing during the last iteration.
            f.set_state(crate::FOLDER_SYNC_PREPARING);

            let err;
            (changed, err) = self.puller_iteration(ctx, &scan_chan);
            if let Some(err) = err {
                return (false, Some(err));
            }

            f.sl.debug_context(
                ctx,
                "Pull iteration completed",
                &[go::attr!("changed", changed), go::attr!("try", tries + 1)],
            );

            if changed == 0 {
                // No files were changed by the puller, so we are in sync, or we
                // are unable to make further progress for the moment.
                break;
            }
        }

        let pull_err_num;
        {
            let mut errs = f.errors_mut.lock();
            pull_err_num = errs.temp_pull_errors.len();
            if pull_err_num > 0 {
                let temp_pull_errors = std::mem::take(&mut errs.temp_pull_errors);
                errs.pull_errors = Vec::with_capacity(temp_pull_errors.len());
                for (path, err) in temp_pull_errors {
                    f.sl.warn_context(
                        ctx,
                        "Failed to sync",
                        &[file_path(&path), go::attr!("error", &err)],
                    );
                    errs.pull_errors.push(FileError { err, path });
                }
            }
        }

        if pull_err_num > 0 {
            f.state_tracker.ev_logger.log(
                events::FOLDER_ERRORS,
                events::data(serde_json::json!({
                    "folder": f.folder_id(),
                    "errors": f.errors(),
                })),
            );
        }

        // We're done if we didn't change anything and didn't fail to change
        // anything
        (changed == 0 && pull_err_num == 0, None)
    }
}

impl Service for SendReceiveFolder {
    fn folder(&self) -> &Folder {
        &self.folder
    }

    /// Moves the given filename to the front of the job queue
    fn bring_to_front(&self, filename: &str) {
        self.queue.bring_to_front(filename);
    }

    fn jobs(&self, page: i64, perpage: i64) -> (Vec<String>, Vec<String>, i64) {
        self.queue.jobs(page, perpage)
    }
}

impl suture::Service for SendReceiveFolder {
    fn serve(&self, ctx: Context) -> Result<(), Error> {
        self.folder.serve(&ctx)
    }

    fn name(&self) -> String {
        self.folder.to_string()
    }
}

impl crate::DeleteQueueHandler for SendReceiveFolder {
    fn delete_item_on_disk(
        &self,
        item: &FileInfo,
        scan_chan: &Sender<String>,
    ) -> Result<(), Error> {
        SendReceiveFolder::delete_item_on_disk(self, item, scan_chan)
    }

    fn delete_dir_on_disk(&self, dir: &str, scan_chan: &Sender<String>) -> Result<(), Error> {
        SendReceiveFolder::delete_dir_on_disk(self, dir, scan_chan)
    }
}

pub(crate) fn pop_candidate(
    buckets: &mut HashMap<String, Vec<FileInfo>>,
    key: &str,
) -> Option<FileInfo> {
    let cands = buckets.get_mut(key)?;
    if cands.is_empty() {
        return None;
    }
    Some(cands.remove(0))
}

/// blockDiff returns lists of common and missing (to transform src into tgt)
/// blocks. Both block lists must have been created with the same block size.
pub(crate) fn block_diff(src: &[BlockInfo], tgt: &[BlockInfo]) -> (Vec<BlockInfo>, Vec<BlockInfo>) {
    if tgt.is_empty() {
        return (Vec::new(), Vec::new());
    }

    if src.is_empty() {
        // Copy the entire file
        return (Vec::new(), tgt.to_vec());
    }

    let mut have = Vec::with_capacity(src.len());
    let mut need = Vec::with_capacity(tgt.len());

    for i in 0..tgt.len() {
        if i >= src.len() {
            need.extend_from_slice(&tgt[i..]);
            return (have, need);
        }
        if tgt[i].hash != src[i].hash {
            // Copy differing block
            need.push(tgt[i].clone());
        } else {
            have.push(tgt[i].clone());
        }
    }

    (have, need)
}

/// populateOffsets sets the Offset field on each block
pub(crate) fn populate_offsets(blocks: &mut [BlockInfo]) {
    let mut offset: i64 = 0;
    for b in blocks.iter_mut() {
        b.offset = offset;
        offset += b.size;
    }
}

/// A []FileError is sent as part of an event and will be JSON serialized.
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct FileError {
    #[serde(rename = "path")]
    pub path: String,
    #[serde(rename = "error")]
    pub err: String,
}

pub(crate) fn conflict_name(name: &str, last_mod_by: &str) -> String {
    let ext = go::filepath::ext(name);
    format!(
        "{}{}{}{}",
        &name[..name.len() - ext.len()],
        go::time::now().format(".sync-conflict-20060102-150405-"),
        last_mod_by,
        ext
    )
}

pub(crate) fn is_conflict(name: &str) -> bool {
    go::filepath::base(name).contains(".sync-conflict-")
}

pub(crate) fn existing_conflicts(name: &str, fs: &Arc<dyn fs::Filesystem>) -> Vec<String> {
    let ext = go::filepath::ext(name);
    match fs.glob(&format!(
        "{}.sync-conflict-????????-??????*{}",
        &name[..name.len() - ext.len()],
        ext
    )) {
        Ok(matches) => matches,
        Err(err) => {
            slogutil::logger(None).debug("Globbing for conflicts failed", &[slogutil::error(err)]);
            Vec::new()
        }
    }
}

/// Go's `%x` of a byte slice.
fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{:02x}", x)).collect()
}
