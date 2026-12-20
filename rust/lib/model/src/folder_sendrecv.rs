// Conversion of lib/model/folder_sendrecv.go.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::sync::{Arc, LazyLock, Weak};
use std::time::Duration;

use go::chan::{Receiver, Sender};
use go::context::Context;
use go::errors::{self, Error};
use parking_lot::Mutex;
use protocol::{BlockInfo, FileInfo};
use semaphore::Semaphore;
use sha2::Digest;
use versioner::Versioner;

use crate::{
    BlockPullReorderer, DeviceActivity, Folder, JobQueue, ModelImpl, Puller, Service,
    SharedPullerState, new_device_activity,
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
    let _ = (model, ignores, cfg, ver, ev_logger, io_limiter);
    todo!("folder_sendrecv.go:newSendReceiveFolder")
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
        let _ = (ctx, scan_chan);
        todo!("folder_sendrecv.go:sendReceiveFolder.pullerIteration")
    }

    pub(crate) fn process_needed(
        &self,
        ctx: &Context,
        db_update_chan: &Sender<DbUpdateJob>,
        copy_chan: &Sender<CopyBlocksState>,
        scan_chan: &Sender<String>,
    ) -> (HashMap<String, FileInfo>, Vec<FileInfo>, Option<Error>) {
        let _ = (ctx, db_update_chan, copy_chan, scan_chan);
        todo!("folder_sendrecv.go:sendReceiveFolder.processNeeded")
    }

    pub(crate) fn process_deletions(
        &self,
        ctx: &Context,
        file_deletions: HashMap<String, FileInfo>,
        dir_deletions: Vec<FileInfo>,
        db_update_chan: &Sender<DbUpdateJob>,
        scan_chan: &Sender<String>,
    ) {
        let _ = (
            ctx,
            file_deletions,
            dir_deletions,
            db_update_chan,
            scan_chan,
        );
        todo!("folder_sendrecv.go:sendReceiveFolder.processDeletions")
    }

    /// handleDir creates or updates the given directory
    pub(crate) fn handle_dir(
        &self,
        file: FileInfo,
        db_update_chan: &Sender<DbUpdateJob>,
        scan_chan: &Sender<String>,
    ) {
        let _ = (file, db_update_chan, scan_chan);
        todo!("folder_sendrecv.go:sendReceiveFolder.handleDir")
    }

    /// checkParent verifies that the thing we are handling lives inside a directory,
    /// and not a symlink or regular file. It also resurrects missing parent dirs.
    pub(crate) fn check_parent(&self, file: &str, scan_chan: &Sender<String>) -> bool {
        let _ = (file, scan_chan);
        todo!("folder_sendrecv.go:sendReceiveFolder.checkParent")
    }

    /// handleSymlink creates or updates the given symlink
    pub(crate) fn handle_symlink(
        &self,
        file: FileInfo,
        db_update_chan: &Sender<DbUpdateJob>,
        scan_chan: &Sender<String>,
    ) {
        let _ = (file, db_update_chan, scan_chan);
        todo!("folder_sendrecv.go:sendReceiveFolder.handleSymlink")
    }

    pub(crate) fn handle_symlink_check_existing(
        &self,
        file: &FileInfo,
        scan_chan: &Sender<String>,
    ) -> Result<(), Error> {
        let _ = (file, scan_chan);
        todo!("folder_sendrecv.go:sendReceiveFolder.handleSymlinkCheckExisting")
    }

    /// deleteDir attempts to remove a directory that was deleted on a remote
    pub(crate) fn delete_dir(
        &self,
        file: FileInfo,
        db_update_chan: &Sender<DbUpdateJob>,
        scan_chan: &Sender<String>,
    ) {
        let _ = (file, db_update_chan, scan_chan);
        todo!("folder_sendrecv.go:sendReceiveFolder.deleteDir")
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
        let _ = (file, cur, db_update_chan, scan_chan);
        todo!("folder_sendrecv.go:sendReceiveFolder.deleteFileWithCurrent")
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
        let _ = (cur, source, target, db_update_chan, scan_chan);
        todo!("folder_sendrecv.go:sendReceiveFolder.renameFile")
    }

    /// handleFile queues the copies and pulls as necessary for a single new or
    /// changed file.
    pub(crate) fn handle_file(
        &self,
        ctx: &Context,
        file: FileInfo,
        copy_chan: &Sender<CopyBlocksState>,
    ) -> Result<(), Error> {
        let _ = (ctx, file, copy_chan);
        todo!("folder_sendrecv.go:sendReceiveFolder.handleFile")
    }

    pub(crate) fn reuse_blocks(
        &self,
        ctx: &Context,
        blocks: Vec<BlockInfo>,
        reused: Vec<i64>,
        file: &FileInfo,
        temp_name: &str,
    ) -> (Vec<BlockInfo>, Vec<i64>) {
        let _ = (ctx, blocks, reused, file, temp_name);
        todo!("folder_sendrecv.go:sendReceiveFolder.reuseBlocks")
    }

    /// shortcutFile sets file metadata, when that's the only thing that has
    /// changed.
    pub(crate) fn shortcut_file(&self, file: FileInfo, db_update_chan: &Sender<DbUpdateJob>) {
        let _ = (file, db_update_chan);
        todo!("folder_sendrecv.go:sendReceiveFolder.shortcutFile")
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
        let _ = (ctx, in_, pull_chan, out);
        todo!("folder_sendrecv.go:sendReceiveFolder.copierRoutine")
    }

    /// Returns true when the block was successfully copied.
    pub(crate) fn copy_block(
        &self,
        ctx: &Context,
        block: &BlockInfo,
        state: &CopyBlocksState,
        other_folder_filesystems: &HashMap<String, Arc<dyn fs::Filesystem>>,
    ) -> bool {
        let _ = (ctx, block, state, other_folder_filesystems);
        todo!("folder_sendrecv.go:sendReceiveFolder.copyBlock")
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
        let _ = (ctx, folder_id, block, state, ffs, buf);
        todo!("folder_sendrecv.go:sendReceiveFolder.copyBlockFromFolder")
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
        let _ = (ctx, src_name, src_offset, state, ffs, block, buf);
        todo!("folder_sendrecv.go:sendReceiveFolder.copyBlockFromFile")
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
        let _ = (ctx, in_, out);
        todo!("folder_sendrecv.go:sendReceiveFolder.pullerRoutine")
    }

    pub(crate) fn pull_block(
        &self,
        ctx: &Context,
        state: PullBlockState,
        out: &Sender<Arc<SharedPullerState>>,
    ) {
        let _ = (ctx, state, out);
        todo!("folder_sendrecv.go:sendReceiveFolder.pullBlock")
    }

    /// Go's `performFinish(file, curFile, hasCurFile, …)`.
    pub(crate) fn perform_finish(
        &self,
        file: FileInfo,
        cur_file: Option<FileInfo>,
        temp_name: &str,
        db_update_chan: &Sender<DbUpdateJob>,
        scan_chan: &Sender<String>,
    ) -> Result<(), Error> {
        let _ = (file, cur_file, temp_name, db_update_chan, scan_chan);
        todo!("folder_sendrecv.go:sendReceiveFolder.performFinish")
    }

    pub(crate) fn finisher_routine(
        &self,
        ctx: &Context,
        in_: Receiver<Arc<SharedPullerState>>,
        db_update_chan: Sender<DbUpdateJob>,
        scan_chan: Sender<String>,
    ) {
        let _ = (ctx, in_, db_update_chan, scan_chan);
        todo!("folder_sendrecv.go:sendReceiveFolder.finisherRoutine")
    }

    /// dbUpdaterRoutine aggregates db updates and commits them in batches no
    /// larger than 1000 items, and no more delayed than 2 seconds.
    pub(crate) fn db_updater_routine(&self, db_update_chan: Receiver<DbUpdateJob>) -> i64 {
        let _ = db_update_chan;
        todo!("folder_sendrecv.go:sendReceiveFolder.dbUpdaterRoutine")
    }

    pub(crate) fn fsync_dirs(&self, changed_dirs: &HashSet<String>) {
        let _ = changed_dirs;
        todo!("folder_sendrecv.go:sendReceiveFolder.fsyncDirs")
    }

    /// pullScannerRoutine aggregates paths to be scanned after pulling. The scan is
    /// scheduled once when scanChan is closed (scanning can not happen during pulling).
    pub(crate) fn pull_scanner_routine(&self, ctx: &Context, scan_chan: Receiver<String>) {
        let _ = (ctx, scan_chan);
        todo!("folder_sendrecv.go:sendReceiveFolder.pullScannerRoutine")
    }

    /// Moves the given filename to the front of the job queue
    pub(crate) fn move_for_conflict(
        &self,
        name: &str,
        last_mod_by: &str,
        scan_chan: &Sender<String>,
    ) -> Result<(), Error> {
        let _ = (name, last_mod_by, scan_chan);
        todo!("folder_sendrecv.go:sendReceiveFolder.moveForConflict")
    }

    pub(crate) fn new_pull_error(&self, path: &str, err: &Error) {
        let _ = (path, err);
        todo!("folder_sendrecv.go:sendReceiveFolder.newPullError")
    }

    /// deleteItemOnDisk deletes the file represented by old that is about to be replaced by new.
    pub(crate) fn delete_item_on_disk(
        &self,
        item: &FileInfo,
        scan_chan: &Sender<String>,
    ) -> Result<(), Error> {
        let _ = (item, scan_chan);
        todo!("folder_sendrecv.go:sendReceiveFolder.deleteItemOnDisk")
    }

    /// deleteDirOnDisk attempts to delete a directory. It checks for files/dirs inside
    /// the directory and removes them if possible or returns an error if it fails
    pub(crate) fn delete_dir_on_disk(
        &self,
        dir: &str,
        scan_chan: &Sender<String>,
    ) -> Result<(), Error> {
        let _ = (dir, scan_chan);
        todo!("folder_sendrecv.go:sendReceiveFolder.deleteDirOnDisk")
    }

    pub(crate) fn delete_dir_on_disk_handle_children(
        &self,
        dir: &str,
        scan_chan: &Sender<String>,
    ) -> Result<(), Error> {
        let _ = (dir, scan_chan);
        todo!("folder_sendrecv.go:sendReceiveFolder.deleteDirOnDiskHandleChildren")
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
        let _ = (name, stat, item, from_delete, scan_chan);
        todo!("folder_sendrecv.go:sendReceiveFolder.scanIfItemChanged")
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
        let _ = (file, cur, scan_chan);
        todo!("folder_sendrecv.go:sendReceiveFolder.checkToBeDeleted")
    }

    /// setPlatformData makes sure that the file has the correct platform data
    /// (ownership, xattrs) on disk.
    pub(crate) fn set_platform_data(&self, file: &mut FileInfo, name: &str) -> Result<(), Error> {
        let _ = (file, name);
        todo!("folder_sendrecv.go:sendReceiveFolder.setPlatformData")
    }

    pub(crate) fn copy_ownership_from_parent(&self, path: &str) -> Result<(), Error> {
        let _ = path;
        todo!("folder_sendrecv.go:sendReceiveFolder.copyOwnershipFromParent")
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
}

impl Puller for SendReceiveFolder {
    /// pull returns true if it manages to get all needed items from peers, i.e. get
    /// the device in sync with the global state.
    fn pull(&self, ctx: &Context) -> (bool, Option<Error>) {
        let _ = ctx;
        todo!("folder_sendrecv.go:sendReceiveFolder.pull")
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
    let _ = (src, tgt);
    todo!("folder_sendrecv.go:blockDiff")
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
