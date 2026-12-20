// Conversion of lib/model/indexhandler.go.

use std::collections::HashMap;
use std::fmt;
use std::sync::atomic::AtomicI64;
use std::sync::{Arc, Weak};

use go::context::Context;
use go::errors::Error;
use go::slog::Logger;
use parking_lot::{Condvar, Mutex};
use protocol::{Connection, FileInfo};

use crate::{
    ClusterConfigDeviceInfo, DeviceDownloadState, ERR_FOLDER_MISSING, RemoteFolderState, Service,
    ServiceMap,
};

pub(crate) struct IndexHandler {
    pub(crate) me: Weak<IndexHandler>,
    pub(crate) sl: Logger,
    pub(crate) conn: Arc<dyn Connection>,
    pub(crate) downloads: Arc<DeviceDownloadState>,
    pub(crate) folder: String,
    pub(crate) folder_is_receive_encrypted: bool,
    pub(crate) ev_logger: Arc<dyn events::Logger>,

    // We track the latest / highest sequence number in two ways for two
    // different reasons. Initially they are the same -- the highest seen
    // sequence number reported by the other side (or zero).
    //
    // One is the highest number we've seen when iterating the database,
    // which we track for database iteration purposes. When we loop, we
    // start looking at that number plus one in the next loop. Our index
    // numbering may have holes which this will skip over.
    //
    // The other is the highest sequence we previously sent to the other
    // side, used by them for correctness checks. This one must not skip
    // holes. That is, if we iterate and find a hole, this is not
    // incremented because nothing was sent to the other side.
    /// the highest sequence number we've seen in our FileInfos
    pub(crate) local_prev_sequence: AtomicI64,
    /// the highest sequence number we've sent to the peer
    pub(crate) sent_prev_sequence: AtomicI64,

    /// Go's `cond *sync.Cond`: `cond_mut` is `cond.L` with the fields it guards.
    pub(crate) cond: Condvar,
    pub(crate) cond_mut: Mutex<IndexHandlerCondState>,
    pub(crate) sdb: Arc<dyn db::DB>,

    /// The peer's ClusterConfig entry this handler started from.
    pub(crate) start_info: Arc<ClusterConfigDeviceInfo>,
}

/// The fields of `indexHandler` that Go guards with `cond.L`.
pub(crate) struct IndexHandlerCondState {
    pub(crate) paused: bool,
    pub(crate) runner: Option<Arc<dyn Service>>,
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn new_index_handler(
    conn: Arc<dyn Connection>,
    downloads: Arc<DeviceDownloadState>,
    folder: &config::FolderConfiguration,
    sdb: Arc<dyn db::DB>,
    runner: Option<Arc<dyn Service>>,
    start_info: Arc<ClusterConfigDeviceInfo>,
    ev_logger: Arc<dyn events::Logger>,
    loggers: Option<&Logger>,
) -> Result<Arc<IndexHandler>, Error> {
    let _ = (
        conn, downloads, folder, sdb, runner, start_info, ev_logger, loggers,
    );
    todo!("indexhandler.go:newIndexHandler")
}

impl IndexHandler {
    /// waitWhilePaused waits for the handler to resume.
    pub(crate) fn wait_while_paused(&self, ctx: &Context) -> Result<(), Error> {
        let _ = ctx;
        todo!("indexhandler.go:indexHandler.waitWhilePaused")
    }

    pub(crate) fn resume(&self, runner: Arc<dyn Service>) {
        let mut st = self.cond_mut.lock();
        st.paused = false;
        st.runner = Some(runner);
        self.cond.notify_all();
    }

    pub(crate) fn pause(&self) {
        let mut st = self.cond_mut.lock();
        if st.paused {
            self.ev_logger.log(
                events::FAILURE,
                events::data("index handler got paused while already paused"),
            );
        }
        st.paused = true;
        st.runner = None;
        self.cond.notify_all();
    }

    /// sendIndexBatch sends at least one index update message (also when there
    /// are no updated files) and further messages until the database contains
    /// no more updated files.
    pub(crate) fn send_index_batch(&self, ctx: &Context) -> Result<(), Error> {
        let _ = ctx;
        todo!("indexhandler.go:indexHandler.sendIndexBatch")
    }

    pub(crate) fn receive(
        &self,
        fs: Vec<FileInfo>,
        update: bool,
        op: &str,
        prev_sequence: i64,
        last_sequence: i64,
    ) -> Result<(), Error> {
        let _ = (fs, update, op, prev_sequence, last_sequence);
        todo!("indexhandler.go:indexHandler.receive")
    }

    /// logSequenceAnomaly reports a sequence anomaly as a Failure event.
    pub(crate) fn log_sequence_anomaly(&self, msg: &str, extra: &HashMap<String, String>) {
        let _ = (msg, extra);
        todo!("indexhandler.go:indexHandler.logSequenceAnomaly")
    }
}

impl suture::Service for IndexHandler {
    /// Serve will run until the context is cancelled or an error occurs.
    fn serve(&self, ctx: Context) -> Result<(), Error> {
        let _ = ctx;
        todo!("indexhandler.go:indexHandler.Serve")
    }

    fn name(&self) -> String {
        self.to_string()
    }
}

pub(crate) fn prepare_file_info_for_index(mut f: FileInfo) -> FileInfo {
    // If the file is marked LocalReceive (i.e., changed locally on a
    // receive only folder) we do not want it to ever become the
    // globally best version, invalid or not.
    if f.is_receive_only_changed() {
        f.version = protocol::Vector::default();
    }
    // The trailer with the encrypted fileinfo is device local, announce the size without it to remotes.
    f.size -= f.encryption_trailer_size;
    f
}

impl fmt::Display for IndexHandler {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "indexHandler@{:p} for {} to {} at {}",
            self,
            self.folder,
            self.conn.device_id().short(),
            self.conn.string()
        )
    }
}

pub(crate) struct IndexHandlerRegistry {
    pub(crate) sl: Logger,
    pub(crate) ev_logger: Arc<dyn events::Logger>,
    pub(crate) conn: Arc<dyn Connection>,
    pub(crate) sdb: Arc<dyn db::DB>,
    pub(crate) downloads: Arc<DeviceDownloadState>,
    /// Internally synchronized; Go guards it with `mut` too (see NOTES.md).
    pub(crate) index_handlers: Arc<ServiceMap<String, Arc<IndexHandler>>>,
    pub(crate) mut_: Mutex<IndexHandlerRegistryState>,
}

/// The fields of `indexHandlerRegistry` that Go guards with `mut`.
#[derive(Default)]
pub(crate) struct IndexHandlerRegistryState {
    pub(crate) start_infos: HashMap<String, Arc<ClusterConfigDeviceInfo>>,
    pub(crate) folder_states: HashMap<String, IndexHandlerFolderState>,
}

pub(crate) struct IndexHandlerFolderState {
    pub(crate) cfg: config::FolderConfiguration,
    pub(crate) runner: Arc<dyn Service>,
}

pub(crate) fn new_index_handler_registry(
    conn: Arc<dyn Connection>,
    sdb: Arc<dyn db::DB>,
    downloads: Arc<DeviceDownloadState>,
    ev_logger: Arc<dyn events::Logger>,
    loggers: Option<&Logger>,
) -> Arc<IndexHandlerRegistry> {
    let _ = (conn, sdb, downloads, ev_logger, loggers);
    todo!("indexhandler.go:newIndexHandlerRegistry")
}

impl fmt::Display for IndexHandlerRegistry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "indexHandlerRegistry/{}", self.conn.device_id().short())
    }
}

impl suture::Service for IndexHandlerRegistry {
    fn serve(&self, ctx: Context) -> Result<(), Error> {
        // Running the index handler registry means running the individual index
        // handler children.
        suture::Service::serve(&*self.index_handlers, ctx)
    }

    fn name(&self) -> String {
        self.to_string()
    }
}

impl IndexHandlerRegistry {
    pub(crate) fn start_locked(
        &self,
        st: &mut IndexHandlerRegistryState,
        folder: &config::FolderConfiguration,
        runner: Arc<dyn Service>,
        start_info: Arc<ClusterConfigDeviceInfo>,
    ) -> Result<(), Error> {
        let _ = (st, folder, runner, start_info);
        todo!("indexhandler.go:indexHandlerRegistry.startLocked")
    }

    /// AddIndexInfo starts an index handler for given folder, unless it is paused.
    /// If it is paused, the given startInfo is stored to start the sender once the
    /// folder is resumed.
    /// If an index handler is already running, it will be stopped first.
    pub(crate) fn add_index_info(&self, folder: &str, start_info: Arc<ClusterConfigDeviceInfo>) {
        let _ = (folder, start_info);
        todo!("indexhandler.go:indexHandlerRegistry.AddIndexInfo")
    }

    /// Remove stops a running index handler or removes one pending to be started.
    /// It is a noop if the folder isn't known.
    pub(crate) fn remove(&self, folder: &str) {
        let _ = folder;
        todo!("indexhandler.go:indexHandlerRegistry.Remove")
    }

    /// FolderRemoved stops a running index handler, keeping its start info so it
    /// can be restarted if the folder comes back.
    pub(crate) fn folder_removed(&self, folder: &str) {
        let _ = folder;
        todo!("indexhandler.go:indexHandlerRegistry.FolderRemoved")
    }

    /// RemoveAllExcept stops all running index handlers and removes those pending to be started,
    /// except mentioned ones.
    /// It is a noop if the folder isn't known.
    pub(crate) fn remove_all_except(&self, except: &HashMap<String, RemoteFolderState>) {
        let _ = except;
        todo!("indexhandler.go:indexHandlerRegistry.RemoveAllExcept")
    }

    /// RegisterFolderState must be called whenever something about the folder
    /// changes. The exception being if the folder is removed entirely, then call
    /// Remove. The id and cfg arguments are carried over to the folder state.
    pub(crate) fn register_folder_state(
        &self,
        folder: &config::FolderConfiguration,
        runner: Option<Arc<dyn Service>>,
    ) {
        let _ = (folder, runner);
        todo!("indexhandler.go:indexHandlerRegistry.RegisterFolderState")
    }

    /// folderPausedLocked stops a running index handler.
    /// It is a noop if the folder isn't known or has not been started yet.
    pub(crate) fn folder_paused_locked(&self, st: &mut IndexHandlerRegistryState, folder: &str) {
        let _ = (st, folder);
        todo!("indexhandler.go:indexHandlerRegistry.folderPausedLocked")
    }

    /// folderRunningLocked resumes an already running index handler or starts it, if it
    /// was added while paused.
    /// It is a noop if the folder isn't known.
    pub(crate) fn folder_running_locked(
        &self,
        st: &mut IndexHandlerRegistryState,
        folder: &config::FolderConfiguration,
        runner: Arc<dyn Service>,
    ) {
        let _ = (st, folder, runner);
        todo!("indexhandler.go:indexHandlerRegistry.folderRunningLocked")
    }

    pub(crate) fn receive_index(
        &self,
        folder: &str,
        fs: Vec<FileInfo>,
        update: bool,
        op: &str,
        prev_sequence: i64,
        last_sequence: i64,
    ) -> Result<(), Error> {
        let _st = self.mut_.lock();
        let Some(is) = self.index_handlers.get(&folder.to_string()) else {
            slogutil::logger(Some(&self.sl)).warn(
                "Unexpected operation on nonexistent or paused folder",
                &[go::attr!("op", op), go::attr!("folder", folder)],
            );
            return Err(
                go::errorf!(ERR_FOLDER_MISSING.clone(); "{}: {}", folder, *ERR_FOLDER_MISSING),
            );
        };
        is.receive(fs, update, op, prev_sequence, last_sequence)
    }
}

/// makeForgetUpdate takes an index update and constructs a download progress update
/// causing to forget any progress for files which we've just been sent.
pub(crate) fn make_forget_update(files: &[FileInfo]) -> Vec<protocol::FileDownloadProgressUpdate> {
    let _ = files;
    todo!("indexhandler.go:makeForgetUpdate")
}
