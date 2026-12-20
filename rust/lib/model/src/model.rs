// Conversion of lib/model/model.go.

use std::any::Any;
use std::collections::HashMap;
use std::convert::Infallible;
use std::fmt;
use std::sync::atomic::AtomicI32;
use std::sync::{Arc, LazyLock, Weak};
use std::time::Duration;

use go::chan::{Receiver, Sender};
use go::context::Context;
use go::errors::{self, Error};
use go::iter::Seq;
use go::slog::Logger;
use go::sync::Done;
use go::time::{Time, Timer};
use parking_lot::{Mutex, RwLock};
use protocol::{BlockInfo, Connection, DeviceID, FileInfo, Hello, KeyGenerator, ShortID};
use semaphore::Semaphore;
use versioner::Versioner;

use crate::{
    DeviceDownloadState, FileError, FolderState, IndexHandlerRegistry, ProgressEmitter,
    RemoteFolderState, ServiceMap,
};

/// Go's `service` interface: what the model needs from a folder runner.
/// `folder` reaches the embedded `*folder`; the defaults are the methods
/// Go promotes from it, and each folder type overrides what Go overrides.
pub(crate) trait Service: suture::Service + Any {
    /// The embedded `*folder`.
    fn folder(&self) -> &crate::Folder;

    fn bring_to_front(&self, file: &str) {
        self.folder().bring_to_front(file)
    }
    fn r#override(&self) {
        self.folder().r#override()
    }
    fn revert(&self) {
        self.folder().revert()
    }
    fn delay_scan(&self, d: Duration) {
        self.folder().delay_scan(d)
    }
    fn schedule_scan(&self) {
        self.folder().schedule_scan()
    }
    /// something relevant changed, we should try a pull
    fn schedule_pull(&self) {
        self.folder().schedule_pull()
    }
    /// In progress, Queued, skipped
    fn jobs(&self, page: i64, perpage: i64) -> (Vec<String>, Vec<String>, i64) {
        self.folder().jobs(page, perpage)
    }
    fn scan(&self, subs: &[String]) -> Result<(), Error> {
        self.folder().scan(subs)
    }
    fn scan_complete(&self) -> bool {
        self.folder().scan_complete()
    }
    fn errors(&self) -> Vec<FileError> {
        self.folder().errors()
    }
    fn watch_error(&self) -> Option<Error> {
        self.folder().watch_error()
    }
    fn schedule_force_rescan(&self, path: &str) {
        self.folder().schedule_force_rescan(path)
    }
    fn get_statistics(&self) -> Result<stats::FolderStatistics, Error> {
        self.folder().get_statistics()
    }

    fn get_state(&self) -> (FolderState, Time, Option<Error>) {
        self.folder().get_state()
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, serde::Serialize)]
pub struct Availability {
    #[serde(rename = "id")]
    pub id: DeviceID,
    #[serde(rename = "fromTemporary")]
    pub from_temporary: bool,
}

/// Go's `Model` interface. `Any` lets tests reach the concrete
/// `ModelImpl` (Go's `.(*model)`).
pub trait Model: suture::Service + protocol::Model + Any {
    fn started(&self) -> Receiver<Infallible>;

    fn add_connection(&self, conn: Arc<dyn Connection>, hello: Hello) -> Receiver<Infallible>;
    fn on_hello(
        &self,
        remote_id: DeviceID,
        addr: Option<Arc<dyn protocol::Addr>>,
        hello: Hello,
    ) -> Result<(), Error>;

    fn reset_folder(&self, folder: &str) -> Result<(), Error>;
    fn delay_scan(&self, folder: &str, next: Duration);
    fn scan_folder(&self, folder: &str) -> Result<(), Error>;
    fn scan_folders(&self) -> HashMap<String, Error>;
    fn scan_folder_subdirs(&self, folder: &str, subs: &[String]) -> Result<(), Error>;
    /// The folder's state name, when it changed, and its error (Go's third
    /// return value is the folder's error state, not a failure of the call).
    fn state(&self, folder: &str) -> (String, Time, Option<Error>);
    fn scan_complete(&self, folder: &str) -> Result<bool, Error>;
    fn folder_errors(&self, folder: &str) -> Result<Vec<FileError>, Error>;
    fn watch_error(&self, folder: &str) -> Option<Error>;
    fn r#override(&self, folder: &str);
    fn revert(&self, folder: &str);
    fn bring_to_front(&self, folder: &str, file: &str);
    /// Lines, patterns and the parse error (Go returns the lines even with an error).
    fn load_ignores(&self, folder: &str) -> (Vec<String>, Vec<String>, Option<Error>);
    fn current_ignores(&self, folder: &str) -> (Vec<String>, Vec<String>, Option<Error>);
    fn set_ignores(&self, folder: &str, content: &[String]) -> Result<(), Error>;

    fn get_folder_versions(
        &self,
        folder: &str,
    ) -> Result<HashMap<String, Vec<versioner::FileVersion>>, Error>;
    fn restore_folder_versions(
        &self,
        folder: &str,
        versions: &HashMap<String, Time>,
    ) -> Result<HashMap<String, Error>, Error>;

    fn local_files(&self, folder: &str, device: DeviceID) -> (Seq<'_, FileInfo>, db::ErrFn<'_>);
    fn local_files_sequenced(
        &self,
        folder: &str,
        device: DeviceID,
        start_set: i64,
    ) -> (Seq<'_, FileInfo>, db::ErrFn<'_>);
    fn local_size(&self, folder: &str, device: DeviceID) -> Result<db::Counts, Error>;
    fn global_size(&self, folder: &str) -> Result<db::Counts, Error>;
    fn need_size(&self, folder: &str, device: DeviceID) -> Result<db::Counts, Error>;
    fn receive_only_size(&self, folder: &str) -> Result<db::Counts, Error>;
    fn sequence(&self, folder: &str, device: DeviceID) -> Result<i64, Error>;
    fn all_global_files(&self, folder: &str) -> (Seq<'_, db::FileMetadata>, db::ErrFn<'_>);
    fn remote_sequences(&self, folder: &str) -> Result<HashMap<DeviceID, i64>, Error>;

    /// Progress, queued and rest.
    #[allow(clippy::type_complexity)]
    fn need_folder_files(
        &self,
        folder: &str,
        page: i64,
        perpage: i64,
    ) -> Result<(Vec<FileInfo>, Vec<FileInfo>, Vec<FileInfo>), Error>;
    fn remote_need_folder_files(
        &self,
        folder: &str,
        device: DeviceID,
        page: i64,
        perpage: i64,
    ) -> Result<Vec<FileInfo>, Error>;
    fn local_changed_folder_files(
        &self,
        folder: &str,
        page: i64,
        perpage: i64,
    ) -> Result<Vec<FileInfo>, Error>;
    fn folder_progress_bytes_completed(&self, folder: &str) -> i64;

    /// Go's `(FileInfo, bool, error)`: `None` when the file is not there.
    fn current_folder_file(&self, folder: &str, file: &str) -> Result<Option<FileInfo>, Error>;
    fn current_global_file(&self, folder: &str, file: &str) -> Result<Option<FileInfo>, Error>;
    fn availability(
        &self,
        folder: &str,
        file: &FileInfo,
        block: &BlockInfo,
    ) -> Result<Vec<Availability>, Error>;

    fn completion(&self, device: DeviceID, folder: &str) -> Result<FolderCompletion, Error>;
    /// Go's `map[string]any`, which only the REST API reads, as JSON values.
    fn connection_stats(&self) -> HashMap<String, serde_json::Value>;
    fn device_statistics(&self) -> Result<HashMap<DeviceID, stats::DeviceStatistics>, Error>;
    fn folder_statistics(&self) -> Result<HashMap<String, stats::FolderStatistics>, Error>;
    fn usage_reporting_stats(&self, report: &mut contract::Report, version: i64, preview: bool);
    fn connected_to(&self, remote_id: DeviceID) -> bool;

    fn pending_devices(&self) -> Result<HashMap<DeviceID, db::ObservedDevice>, Error>;
    fn pending_folders(
        &self,
        device: DeviceID,
    ) -> Result<HashMap<String, db::PendingFolder>, Error>;
    fn dismiss_pending_device(&self, device: DeviceID) -> Result<(), Error>;
    fn dismiss_pending_folder(&self, device: DeviceID, folder: &str) -> Result<(), Error>;

    fn global_directory_tree(
        &self,
        folder: &str,
        prefix: &str,
        levels: i64,
        dirs_only: bool,
    ) -> Result<Vec<TreeEntry>, Error>;

    #[allow(clippy::too_many_arguments)]
    fn request_global(
        &self,
        ctx: &Context,
        device_id: DeviceID,
        folder: &str,
        name: &str,
        block_no: i64,
        offset: i64,
        size: i64,
        hash: &[u8],
        from_temporary: bool,
    ) -> Result<Vec<u8>, Error>;
}

/// Go's `model` struct. Built by [new_model] with `Arc::new_cyclic`;
/// `me` hands out the model to goroutines, folders and subscriptions.
pub(crate) struct ModelImpl {
    pub(crate) me: Weak<ModelImpl>,
    pub(crate) sl: Logger,
    /// Embedded `*suture.Supervisor`.
    pub(crate) supervisor: suture::Supervisor,

    // constructor parameters
    pub(crate) cfg: Arc<dyn config::Wrapper>,
    pub(crate) id: DeviceID,
    pub(crate) sdb: Arc<dyn db::DB>,
    pub(crate) protected_files: Vec<String>,
    pub(crate) ev_logger: Arc<dyn events::Logger>,

    // constant or concurrency safe fields
    pub(crate) progress_emitter: Arc<ProgressEmitter>,
    pub(crate) short_id: ShortID,
    /// globalRequestLimiter limits the amount of data in concurrent incoming
    /// requests
    pub(crate) global_request_limiter: Arc<Semaphore>,
    /// folderIOLimiter limits the number of concurrent I/O heavy operations,
    /// such as scans and pulls.
    pub(crate) folder_io_limiter: Arc<Semaphore>,
    /// Unbuffered, as in Go.
    pub(crate) fatal_chan: (Sender<Error>, Receiver<Error>),
    pub(crate) started: Done,
    pub(crate) key_gen: Arc<KeyGenerator>,
    pub(crate) promotion_timer: Timer,
    pub(crate) observed: db::ObservedDB,

    /// ccMut serializes generating and handing over ClusterConfigs, so the
    /// last ClusterConfig a connection is given is the newest. Take it
    /// before mut, never while holding mut.
    pub(crate) cc_mut: Mutex<()>,

    /// folder -> puller or scanner. Go guards the map with `mut`; the
    /// serviceMap here is internally synchronized and shared with the
    /// supervisor, so it sits outside the lock (callers still hold `mut_`
    /// where Go does).
    pub(crate) folder_runners: Arc<ServiceMap<String, Arc<dyn Service>>>,
    /// folder -> restart mutex (a sync.Map in Go)
    pub(crate) folder_restart_muts: SyncMutexMap,
    /// As folder_runners.
    pub(crate) index_handlers: Arc<ServiceMap<DeviceID, Arc<IndexHandlerRegistry>>>,

    /// fields protected by mut
    pub(crate) mut_: RwLock<ModelState>,

    /// for testing only
    pub(crate) folders_running: AtomicI32,
}

/// The fields of `model` that Go guards with `mut`.
#[derive(Default)]
pub(crate) struct ModelState {
    /// folder -> cfg
    pub(crate) folder_cfgs: HashMap<String, config::FolderConfiguration>,
    /// deviceID -> statsRef
    pub(crate) device_stat_refs: HashMap<DeviceID, Arc<stats::DeviceStatisticsReference>>,
    /// folder -> matcher object
    pub(crate) folder_ignores: HashMap<String, Arc<ignore::Matcher>>,
    /// folder -> versioner (may be nil)
    pub(crate) folder_versioners: HashMap<String, Option<Arc<dyn Versioner>>>,
    /// folder -> encryption token (may be missing, and only for encryption type folders)
    pub(crate) folder_encryption_password_tokens: HashMap<String, Vec<u8>>,
    /// folder -> device -> error regarding encryption consistency (may be missing)
    pub(crate) folder_encryption_failures: HashMap<String, HashMap<DeviceID, Error>>,
    /// connection ID -> connection
    pub(crate) connections: HashMap<String, Arc<dyn Connection>>,
    /// device -> connection IDs (invariant: if the key exists, the value is len >= 1, with the primary connection at the start of the slice)
    pub(crate) device_conn_ids: HashMap<DeviceID, Vec<String>>,
    /// device -> latest promoted connection ID
    pub(crate) promoted_conn_id: HashMap<DeviceID, String>,
    pub(crate) conn_request_limiters: HashMap<DeviceID, Arc<Semaphore>>,
    /// connection ID -> closed channel
    pub(crate) closed: HashMap<String, Arc<Done>>,
    pub(crate) hello_messages: HashMap<DeviceID, Hello>,
    pub(crate) device_downloads: HashMap<DeviceID, Arc<DeviceDownloadState>>,
    /// deviceID -> folders
    pub(crate) remote_folder_states: HashMap<DeviceID, HashMap<String, RemoteFolderState>>,
}

/// Go's `folderFactory`.
pub(crate) type FolderFactory = fn(
    &ModelImpl,
    Arc<ignore::Matcher>,
    config::FolderConfiguration,
    Option<Arc<dyn Versioner>>,
    Arc<dyn events::Logger>,
    Arc<Semaphore>,
) -> Arc<dyn Service>;

/// Go's `folderFactories`, which each folder file's `init` fills in. Rust
/// has no `init`, so the registrations are listed here.
pub(crate) static FOLDER_FACTORIES: LazyLock<HashMap<config::FolderType, FolderFactory>> =
    LazyLock::new(|| {
        let mut m: HashMap<config::FolderType, FolderFactory> = HashMap::new();
        m.insert(
            config::FOLDER_TYPE_SEND_RECEIVE,
            crate::new_send_receive_folder,
        );
        m.insert(config::FOLDER_TYPE_SEND_ONLY, crate::new_send_only_folder);
        m.insert(
            config::FOLDER_TYPE_RECEIVE_ONLY,
            crate::new_receive_only_folder,
        );
        m.insert(
            config::FOLDER_TYPE_RECEIVE_ENCRYPTED,
            crate::new_receive_encrypted_folder,
        );
        m
    });

macro_rules! sentinel {
    ($vis:vis $name:ident, $text:expr) => {
        $vis static $name: LazyLock<Error> = LazyLock::new(|| errors::new($text));
    };
}

sentinel!(pub(crate) ERR_DEVICE_UNKNOWN, "unknown device");
sentinel!(pub(crate) ERR_DEVICE_PAUSED, "device is paused");
sentinel!(pub ERR_FOLDER_PAUSED, "folder is paused");
sentinel!(pub ERR_FOLDER_NOT_RUNNING, "folder is not running");
sentinel!(pub ERR_FOLDER_MISSING, "no such folder");
sentinel!(pub(crate) ERR_NO_VERSIONER, "folder has no versioner");
// errors about why a connection is closed
sentinel!(pub(crate) ERR_STOPPED, "Syncthing is being stopped");
sentinel!(pub(crate) ERR_ENCRYPTION_INV_CONFIG_LOCAL, "can't encrypt outgoing data because local data is encrypted (folder-type receive-encrypted)");
sentinel!(pub(crate) ERR_ENCRYPTION_INV_CONFIG_REMOTE, "remote has encrypted data and encrypts that data for us - this is impossible");
sentinel!(pub(crate) ERR_ENCRYPTION_NOT_ENCRYPTED_LOCAL, "remote expects to exchange encrypted data, but is configured for plain data");
sentinel!(pub(crate) ERR_ENCRYPTION_PLAIN_FOR_RECEIVE_ENCRYPTED, "remote expects to exchange plain data, but is configured to be encrypted");
sentinel!(pub(crate) ERR_ENCRYPTION_PLAIN_FOR_REMOTE_ENCRYPTED, "remote expects to exchange plain data, but local data is encrypted (folder-type receive-encrypted)");
sentinel!(pub(crate) ERR_ENCRYPTION_NOT_ENCRYPTED_UNTRUSTED, "device is untrusted, but configured to receive plain data");
sentinel!(pub(crate) ERR_ENCRYPTION_PASSWORD, "different encryption passwords used");
sentinel!(pub(crate) ERR_ENCRYPTION_TOKEN_READ, "failed to read encryption token");
sentinel!(pub(crate) ERR_ENCRYPTION_TOKEN_WRITE, "failed to write encryption token");
sentinel!(pub(crate) ERR_MISSING_REMOTE_IN_CLUSTER_CONFIG, "remote device missing in cluster config");
sentinel!(pub(crate) ERR_MISSING_LOCAL_IN_CLUSTER_CONFIG, "local device missing in cluster config");

/// NewModel creates and starts a new model. The model starts in read-only mode,
/// where it sends index information to connected peers and responds to requests
/// for file data without altering the local folder in any way.
pub fn new_model(
    cfg: Arc<dyn config::Wrapper>,
    id: DeviceID,
    sdb: Arc<dyn db::DB>,
    protected_files: Vec<String>,
    ev_logger: Arc<dyn events::Logger>,
    key_gen: Arc<KeyGenerator>,
    loggers: Option<&Logger>,
) -> Arc<dyn Model> {
    let _ = (cfg, id, sdb, protected_files, ev_logger, key_gen, loggers);
    todo!("model.go:NewModel")
}

impl ModelImpl {
    /// The strong handle to the model (Go's `m`), for goroutines and closures.
    pub(crate) fn me(&self) -> Arc<ModelImpl> {
        self.me.upgrade().expect("model used after drop")
    }

    /// Go's `serve`, run by the supervisor as a function service.
    pub(crate) fn serve(&self, ctx: &Context) -> Result<(), Error> {
        let _ = ctx;
        todo!("model.go:model.serve")
    }

    pub(crate) fn init_folders(&self, cfg: &config::Configuration) -> Result<(), Error> {
        let _ = cfg;
        todo!("model.go:model.initFolders")
    }

    pub(crate) fn close_all_connections_and_wait(&self) {
        let closed: Vec<Arc<Done>> = {
            let st = self.mut_.read();
            let mut closed = Vec::with_capacity(st.connections.len());
            for (conn_id, conn) in &st.connections {
                if let Some(c) = st.closed.get(conn_id) {
                    closed.push(c.clone());
                }
                let conn = conn.clone();
                std::thread::Builder::new()
                    .name("model.closeConnection".to_string())
                    .spawn(move || conn.close(ERR_STOPPED.clone()))
                    .expect("spawn connection closer");
            }
            closed
        };
        for c in closed {
            c.wait();
        }
    }

    pub(crate) fn fatal(&self, err: Error) {
        let _ = self.fatal_chan.0.try_send(err);
    }

    /// Need to hold lock on m.mut when calling this.
    pub(crate) fn add_and_start_folder_locked(
        &self,
        st: &mut ModelState,
        cfg: config::FolderConfiguration,
    ) {
        let ignores = ignore::new(cfg.filesystem(&[]), Vec::new());
        if let Err(err) = ignores.parse_memory(&cfg.ignore_patterns) {
            panic!("{}", err);
        }

        self.add_and_start_folder_locked_with_ignores(st, cfg, ignores);
    }

    /// Only needed for testing, use addAndStartFolderLocked instead.
    pub(crate) fn add_and_start_folder_locked_with_ignores(
        &self,
        st: &mut ModelState,
        cfg: config::FolderConfiguration,
        ignores: Arc<ignore::Matcher>,
    ) {
        let _ = (st, cfg, ignores);
        todo!("model.go:model.addAndStartFolderLockedWithIgnores")
    }

    pub(crate) fn warn_about_overwriting_protected_files(
        &self,
        cfg: &config::FolderConfiguration,
        ignores: &ignore::Matcher,
    ) {
        let _ = (cfg, ignores);
        todo!("model.go:model.warnAboutOverwritingProtectedFiles")
    }

    pub(crate) fn remove_folder(&self, cfg: &config::FolderConfiguration) {
        let _ = cfg;
        todo!("model.go:model.removeFolder")
    }

    /// Need to hold lock on m.mut when calling this.
    pub(crate) fn cleanup_folder_locked(
        &self,
        st: &mut ModelState,
        cfg: &config::FolderConfiguration,
    ) {
        // clear up our config maps
        self.folder_runners.remove(&cfg.id);
        st.folder_cfgs.remove(&cfg.id);
        st.folder_ignores.remove(&cfg.id);
        st.folder_versioners.remove(&cfg.id);
        st.folder_encryption_password_tokens.remove(&cfg.id);
        st.folder_encryption_failures.remove(&cfg.id);
    }

    pub(crate) fn restart_folder(
        &self,
        from: &config::FolderConfiguration,
        to: &config::FolderConfiguration,
    ) -> Result<(), Error> {
        let _ = (from, to);
        todo!("model.go:model.restartFolder")
    }

    pub(crate) fn new_folder(&self, cfg: config::FolderConfiguration) -> Result<(), Error> {
        let _ = cfg;
        todo!("model.go:model.newFolder")
    }

    pub(crate) fn folder_completion(
        &self,
        device: DeviceID,
        folder: &str,
    ) -> Result<FolderCompletion, Error> {
        let _ = (device, folder);
        todo!("model.go:model.folderCompletion")
    }

    pub(crate) fn all_for_blocks_hash(
        &self,
        folder: &str,
        h: &[u8],
    ) -> (Seq<'_, db::FileMetadata>, db::ErrFn<'_>) {
        self.sdb.all_local_files_with_blocks_hash(folder, h)
    }

    pub(crate) fn handle_index(
        &self,
        conn: &Arc<dyn Connection>,
        folder: &str,
        fs: Vec<FileInfo>,
        update: bool,
        prev_sequence: i64,
        last_sequence: i64,
    ) -> Result<(), Error> {
        let _ = (conn, folder, fs, update, prev_sequence, last_sequence);
        todo!("model.go:model.handleIndex")
    }

    pub(crate) fn ensure_index_handler(
        &self,
        conn: &Arc<dyn Connection>,
    ) -> Arc<IndexHandlerRegistry> {
        let _ = conn;
        todo!("model.go:model.ensureIndexHandler")
    }

    pub(crate) fn get_index_handler_r_locked(
        &self,
        st: &ModelState,
        conn: &Arc<dyn Connection>,
    ) -> Option<Arc<IndexHandlerRegistry>> {
        let _ = (st, conn);
        todo!("model.go:model.getIndexHandlerRLocked")
    }

    /// Go's `([]string, map[string]remoteFolderState, error)`; the folders
    /// and states come back with the error too.
    #[allow(clippy::type_complexity)]
    pub(crate) fn cc_handle_folders(
        &self,
        folders: &[protocol::Folder],
        device_cfg: &config::DeviceConfiguration,
        cc_device_infos: &HashMap<String, Arc<ClusterConfigDeviceInfo>>,
        index_handlers: &Arc<IndexHandlerRegistry>,
    ) -> (
        Vec<String>,
        HashMap<String, RemoteFolderState>,
        Option<Error>,
    ) {
        let _ = (folders, device_cfg, cc_device_infos, index_handlers);
        todo!("model.go:model.ccHandleFolders")
    }

    pub(crate) fn cc_check_encryption(
        &self,
        fcfg: &config::FolderConfiguration,
        folder_device: &config::FolderDeviceConfiguration,
        cc_device_infos: &ClusterConfigDeviceInfo,
        device_untrusted: bool,
    ) -> Result<(), Error> {
        let _ = (fcfg, folder_device, cc_device_infos, device_untrusted);
        todo!("model.go:model.ccCheckEncryption")
    }

    pub(crate) fn send_cluster_config(&self, ids: &[DeviceID]) {
        let _ = ids;
        todo!("model.go:model.sendClusterConfig")
    }

    pub(crate) fn send_cluster_config_to(&self, conn: &Arc<dyn Connection>) {
        let _cc = self.cc_mut.lock();
        let (cm, passwords) = self.generate_cluster_config(conn.device_id());
        conn.cluster_config(cm, &passwords);
    }

    /// handleIntroductions handles adding devices/folders that are shared by an introducer device
    #[allow(clippy::type_complexity)]
    pub(crate) fn handle_introductions(
        &self,
        introducer_cfg: &config::DeviceConfiguration,
        cm: &protocol::ClusterConfig,
        folders: HashMap<String, config::FolderConfiguration>,
        devices: HashMap<DeviceID, config::DeviceConfiguration>,
    ) -> (
        HashMap<String, config::FolderConfiguration>,
        HashMap<DeviceID, config::DeviceConfiguration>,
        FolderDeviceSet,
        bool,
    ) {
        let _ = (introducer_cfg, cm, folders, devices);
        todo!("model.go:model.handleIntroductions")
    }

    /// handleDeintroductions handles removals of devices/shares that are removed by an introducer device
    #[allow(clippy::type_complexity)]
    pub(crate) fn handle_deintroductions(
        &self,
        introducer_cfg: &config::DeviceConfiguration,
        folders_devices: &FolderDeviceSet,
        folders: HashMap<String, config::FolderConfiguration>,
        devices: HashMap<DeviceID, config::DeviceConfiguration>,
    ) -> (
        HashMap<String, config::FolderConfiguration>,
        HashMap<DeviceID, config::DeviceConfiguration>,
        bool,
    ) {
        let _ = (introducer_cfg, folders_devices, folders, devices);
        todo!("model.go:model.handleDeintroductions")
    }

    /// handleAutoAccepts handles adding and sharing folders for devices that have
    /// AutoAcceptFolders set to true. Go's `(cfg, haveCfg)` is `cfg`; the
    /// result is Go's `(config.FolderConfiguration, bool)`.
    pub(crate) fn handle_auto_accepts(
        &self,
        device_id: DeviceID,
        folder: &protocol::Folder,
        cc_device_infos: &ClusterConfigDeviceInfo,
        cfg: Option<config::FolderConfiguration>,
        default_folder_cfg: &config::FolderConfiguration,
    ) -> Option<config::FolderConfiguration> {
        let _ = (device_id, folder, cc_device_infos, cfg, default_folder_cfg);
        todo!("model.go:model.handleAutoAccepts")
    }

    pub(crate) fn introduce_device(
        &self,
        device: &protocol::Device,
        introducer_cfg: &config::DeviceConfiguration,
    ) -> config::DeviceConfiguration {
        let _ = (device, introducer_cfg);
        todo!("model.go:model.introduceDevice")
    }

    pub(crate) fn recheck_file(
        &self,
        device_id: DeviceID,
        folder: &str,
        name: &str,
        offset: i64,
        hash: &[u8],
    ) {
        let _ = (device_id, folder, name, offset, hash);
        todo!("model.go:model.recheckFile")
    }

    pub(crate) fn set_ignores_cfg(
        &self,
        cfg: &config::FolderConfiguration,
        content: &[String],
    ) -> Result<(), Error> {
        let _ = (cfg, content);
        todo!("model.go:model.setIgnores")
    }

    pub(crate) fn schedule_connection_promotion(&self) {
        // Keeps deferring to prevent multiple executions in quick succession,
        // e.g. if multiple connections to a single device are closed.
        self.promotion_timer.reset(Duration::from_secs(1));
    }

    /// promoteConnections checks for devices that have connections, but where
    /// the primary connection hasn't started index handlers etc. yet, and
    /// promotes the primary connection to be the index handling one. This
    /// should be called after adding new connections, and after closing a
    /// primary device connection.
    pub(crate) fn promote_connections(&self) {
        todo!("model.go:model.promoteConnections")
    }

    pub(crate) fn device_was_seen(&self, device_id: DeviceID) {
        let sr = self.mut_.read().device_stat_refs.get(&device_id).cloned();
        if let Some(sr) = sr {
            let _ = sr.was_seen();
        }
    }

    pub(crate) fn device_did_close_r_locked(
        &self,
        st: &ModelState,
        device_id: DeviceID,
        duration: Duration,
    ) {
        if let Some(sr) = st.device_stat_refs.get(&device_id) {
            let _ = sr.last_connection_duration(duration);
            let _ = sr.was_seen();
        }
    }

    /// requestConnectionForDevice returns a connection to the given device, to
    /// be used for sending a request. If there is only one device connection,
    /// it is returned. If there are multiple connections, the returned one is
    /// selected randomly from the non-primary connections.
    pub(crate) fn request_connection_for_device(
        &self,
        device_id: DeviceID,
    ) -> Option<Arc<dyn Connection>> {
        let _ = device_id;
        todo!("model.go:model.requestConnectionForDevice")
    }

    pub(crate) fn num_hashers(&self, folder: &str) -> i64 {
        let _ = folder;
        todo!("model.go:model.numHashers")
    }

    /// generateClusterConfig returns a ClusterConfigMessage that is correct and the
    /// set of folder passwords for the given peer device
    pub(crate) fn generate_cluster_config(
        &self,
        device: DeviceID,
    ) -> (protocol::ClusterConfig, HashMap<String, String>) {
        let st = self.mut_.read();
        self.generate_cluster_config_r_locked(&st, device)
    }

    pub(crate) fn generate_cluster_config_r_locked(
        &self,
        st: &ModelState,
        device: DeviceID,
    ) -> (protocol::ClusterConfig, HashMap<String, String>) {
        let _ = (st, device);
        todo!("model.go:model.generateClusterConfigRLocked")
    }

    pub(crate) fn block_availability(
        &self,
        cfg: &config::FolderConfiguration,
        file: &FileInfo,
        block: &BlockInfo,
    ) -> Vec<Availability> {
        let st = self.mut_.read();
        self.block_availability_r_locked(&st, cfg, file, block)
    }

    pub(crate) fn block_availability_r_locked(
        &self,
        st: &ModelState,
        cfg: &config::FolderConfiguration,
        file: &FileInfo,
        block: &BlockInfo,
    ) -> Vec<Availability> {
        let mut candidates = self.file_availability_r_locked(st, cfg, file);
        candidates.extend(self.block_availability_from_temporary_r_locked(st, cfg, file, block));
        candidates
    }

    pub(crate) fn file_availability(
        &self,
        cfg: &config::FolderConfiguration,
        file: &FileInfo,
    ) -> Vec<Availability> {
        let st = self.mut_.read();
        self.file_availability_r_locked(&st, cfg, file)
    }

    pub(crate) fn file_availability_r_locked(
        &self,
        st: &ModelState,
        cfg: &config::FolderConfiguration,
        file: &FileInfo,
    ) -> Vec<Availability> {
        let _ = (st, cfg, file);
        todo!("model.go:model.fileAvailabilityRLocked")
    }

    pub(crate) fn block_availability_from_temporary_r_locked(
        &self,
        st: &ModelState,
        cfg: &config::FolderConfiguration,
        file: &FileInfo,
        block: &BlockInfo,
    ) -> Vec<Availability> {
        let _ = (st, cfg, file, block);
        todo!("model.go:model.blockAvailabilityFromTemporaryRLocked")
    }

    pub(crate) fn set_conn_request_limiters_locked(
        &self,
        st: &mut ModelState,
        cfg: &config::DeviceConfiguration,
    ) {
        // Touches connRequestLimiters which is protected by the mutex.
        // 0: default, <0: no limiting
        if cfg.max_request_kib > 0 {
            st.conn_request_limiters
                .insert(cfg.device_id, semaphore::new(1024 * cfg.max_request_kib));
        } else if cfg.max_request_kib == 0 {
            st.conn_request_limiters.insert(
                cfg.device_id,
                semaphore::new(1024 * crate::DEFAULT_PULLER_PENDING_KIB),
            );
        }
    }

    pub(crate) fn clean_pending(
        &self,
        existing_devices: &HashMap<DeviceID, config::DeviceConfiguration>,
        existing_folders: &HashMap<String, config::FolderConfiguration>,
        ignored_devices: &DeviceIDSet,
        removed_folders: &std::collections::HashSet<String>,
    ) {
        let _ = (
            existing_devices,
            existing_folders,
            ignored_devices,
            removed_folders,
        );
        todo!("model.go:model.cleanPending")
    }

    /// checkFolderRunningRLocked returns nil if the folder is up and running and a
    /// descriptive error if not.
    /// Need to hold (read) lock on m.mut when calling this.
    pub(crate) fn check_folder_running_r_locked(
        &self,
        st: &ModelState,
        folder: &str,
    ) -> Result<(), Error> {
        let _ = (st, folder);
        todo!("model.go:model.checkFolderRunningRLocked")
    }
}

/// Go's `ConnectionStats`; the embedded `protocol.Statistics` is
/// flattened into the JSON object as Go does.
#[derive(Clone, Debug, Default, PartialEq, serde::Serialize)]
pub struct ConnectionStats {
    /// Total for primary + secondaries
    #[serde(flatten)]
    pub statistics: protocol::Statistics,

    #[serde(rename = "connected")]
    pub connected: bool,
    #[serde(rename = "paused")]
    pub paused: bool,
    #[serde(rename = "clientVersion")]
    pub client_version: String,

    /// mirror values from Primary, for compatibility with <1.24.0
    #[serde(rename = "address")]
    pub address: String,
    #[serde(rename = "type")]
    pub r#type: String,
    #[serde(rename = "isLocal")]
    pub is_local: bool,
    #[serde(rename = "crypto")]
    pub crypto: String,

    #[serde(rename = "primary")]
    pub primary: ConnectionInfo,
    #[serde(rename = "secondary", skip_serializing_if = "Vec::is_empty")]
    pub secondary: Vec<ConnectionInfo>,
}

#[derive(Clone, Debug, Default, PartialEq, serde::Serialize)]
pub struct ConnectionInfo {
    #[serde(flatten)]
    pub statistics: protocol::Statistics,

    #[serde(rename = "address")]
    pub address: String,
    #[serde(rename = "type")]
    pub r#type: String,
    #[serde(rename = "isLocal")]
    pub is_local: bool,
    #[serde(rename = "crypto")]
    pub crypto: String,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, serde::Serialize)]
pub struct FolderCompletion {
    #[serde(rename = "CompletionPct")]
    pub completion_pct: f64,
    #[serde(rename = "GlobalBytes")]
    pub global_bytes: i64,
    #[serde(rename = "NeedBytes")]
    pub need_bytes: i64,
    #[serde(rename = "GlobalItems")]
    pub global_items: i64,
    #[serde(rename = "NeedItems")]
    pub need_items: i64,
    #[serde(rename = "NeedDeletes")]
    pub need_deletes: i64,
    #[serde(rename = "Sequence")]
    pub sequence: i64,
    #[serde(rename = "RemoteState")]
    pub remote_state: RemoteFolderState,
}

pub(crate) fn new_folder_completion(
    global: &db::Counts,
    need: &db::Counts,
    sequence: i64,
    state: RemoteFolderState,
) -> FolderCompletion {
    let mut comp = FolderCompletion {
        global_bytes: global.bytes,
        need_bytes: need.bytes,
        global_items: global.files + global.directories + global.symlinks,
        need_items: need.files + need.directories + need.symlinks,
        need_deletes: need.deleted,
        sequence,
        remote_state: state,
        completion_pct: 0.0,
    };
    comp.set_completion_pct();
    comp
}

impl FolderCompletion {
    pub(crate) fn add(&mut self, other: &FolderCompletion) {
        self.global_bytes += other.global_bytes;
        self.need_bytes += other.need_bytes;
        self.global_items += other.global_items;
        self.need_items += other.need_items;
        self.need_deletes += other.need_deletes;
        self.set_completion_pct();
    }

    pub(crate) fn set_completion_pct(&mut self) {
        todo!("model.go:FolderCompletion.setCompletionPct")
    }

    /// Map returns the members as a map, e.g. used in api to serialize as JSON.
    pub fn map(&self) -> HashMap<String, serde_json::Value> {
        HashMap::from([
            (
                "completion".to_string(),
                serde_json::json!(self.completion_pct),
            ),
            (
                "globalBytes".to_string(),
                serde_json::json!(self.global_bytes),
            ),
            ("needBytes".to_string(), serde_json::json!(self.need_bytes)),
            (
                "globalItems".to_string(),
                serde_json::json!(self.global_items),
            ),
            ("needItems".to_string(), serde_json::json!(self.need_items)),
            (
                "needDeletes".to_string(),
                serde_json::json!(self.need_deletes),
            ),
            ("sequence".to_string(), serde_json::json!(self.sequence)),
            (
                "remoteState".to_string(),
                serde_json::json!(self.remote_state),
            ),
        ])
    }
}

pub(crate) struct Pager {
    pub(crate) to_skip: i64,
    pub(crate) get: i64,
}

pub(crate) fn new_pager(page: i64, perpage: i64) -> Pager {
    Pager {
        to_skip: (page - 1) * perpage,
        get: perpage,
    }
}

impl Pager {
    pub(crate) fn skip(&mut self) -> bool {
        if self.to_skip == 0 {
            return false;
        }
        self.to_skip -= 1;
        true
    }

    pub(crate) fn done(&mut self) -> bool {
        if self.get > 0 {
            self.get -= 1;
        }
        self.get == 0
    }
}

#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct ClusterConfigDeviceInfo {
    pub(crate) local: protocol::Device,
    pub(crate) remote: protocol::Device,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, serde::Serialize)]
pub struct ClusterConfigReceivedEventData {
    #[serde(rename = "device")]
    pub device: DeviceID,
}

/// Go's `requestResponse`.
pub(crate) struct RequestResponse {
    pub(crate) data: Vec<u8>,
    pub(crate) closed: Done,
    pub(crate) once: std::sync::Once,
}

pub(crate) fn new_request_response(size: i64) -> Arc<RequestResponse> {
    Arc::new(RequestResponse {
        data: protocol::BUFFER_POOL.get(size as usize),
        closed: Done::new(),
        once: std::sync::Once::new(),
    })
}

impl protocol::RequestResponse for RequestResponse {
    fn data(&self) -> &[u8] {
        &self.data
    }

    fn close(&self) {
        self.once.call_once(|| {
            protocol::BUFFER_POOL.put(self.data.clone());
            self.closed.close();
        });
    }

    fn wait(&self) {
        self.closed.wait();
    }
}

pub(crate) fn new_limited_request_response(
    size: i64,
    limiters: Vec<Option<Arc<Semaphore>>>,
) -> Arc<RequestResponse> {
    let _ = (size, limiters);
    todo!("model.go:newLimitedRequestResponse")
}

#[derive(Clone, Debug, Default, PartialEq, serde::Serialize)]
pub struct TreeEntry {
    #[serde(rename = "name")]
    pub name: String,
    #[serde(rename = "modTime")]
    pub mod_time: Time,
    #[serde(rename = "size")]
    pub size: i64,
    #[serde(rename = "type")]
    pub r#type: String,
    #[serde(rename = "children", skip_serializing_if = "Vec::is_empty")]
    pub children: Vec<TreeEntry>,
}

pub(crate) fn find_by_name<'a>(
    slice: &'a mut [TreeEntry],
    name: &str,
) -> Option<&'a mut TreeEntry> {
    slice.iter_mut().find(|child| child.name == name)
}

impl fmt::Display for ModelImpl {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "model@{:p}", self)
    }
}

impl suture::Service for ModelImpl {
    /// The embedded supervisor's Serve.
    fn serve(&self, ctx: Context) -> Result<(), Error> {
        self.supervisor.serve(ctx)
    }

    fn name(&self) -> String {
        self.to_string()
    }

    fn supervisor(&self) -> Option<&suture::Supervisor> {
        Some(&self.supervisor)
    }
}

impl config::Verifier for ModelImpl {
    fn verify_configuration(
        &self,
        from: config::Configuration,
        to: config::Configuration,
    ) -> Result<(), Error> {
        let _ = (from, to);
        todo!("model.go:model.VerifyConfiguration")
    }
}

impl config::Committer for ModelImpl {
    fn commit_configuration(&self, from: config::Configuration, to: config::Configuration) -> bool {
        let _ = (from, to);
        todo!("model.go:model.CommitConfiguration")
    }

    fn as_verifier(&self) -> Option<&dyn config::Verifier> {
        Some(self)
    }
}

impl protocol::Model for ModelImpl {
    /// Index is called when a new device is connected and we receive their full index.
    /// Implements the protocol.Model interface.
    fn index(&self, conn: &Arc<dyn Connection>, idx: protocol::Index) -> Result<(), Error> {
        self.handle_index(conn, &idx.folder, idx.files, false, 0, idx.last_sequence)
    }

    /// IndexUpdate is called for incremental updates to connected devices' indexes.
    /// Implements the protocol.Model interface.
    fn index_update(
        &self,
        conn: &Arc<dyn Connection>,
        idx_up: protocol::IndexUpdate,
    ) -> Result<(), Error> {
        self.handle_index(
            conn,
            &idx_up.folder,
            idx_up.files,
            true,
            idx_up.prev_sequence,
            idx_up.last_sequence,
        )
    }

    /// Request returns the specified data segment by reading it from local disk.
    /// Implements the protocol.Model interface.
    fn request(
        &self,
        conn: &Arc<dyn Connection>,
        req: protocol::Request,
    ) -> Result<Arc<dyn protocol::RequestResponse>, Error> {
        let _ = (conn, req);
        todo!("model.go:model.Request")
    }

    fn cluster_config(
        &self,
        conn: &Arc<dyn Connection>,
        cm: protocol::ClusterConfig,
    ) -> Result<(), Error> {
        let _ = (conn, cm);
        todo!("model.go:model.ClusterConfig")
    }

    /// Closed is called when a connection has been closed
    fn closed(&self, conn: &Arc<dyn Connection>, err: Error) {
        let _ = (conn, err);
        todo!("model.go:model.Closed")
    }

    fn download_progress(
        &self,
        conn: &Arc<dyn Connection>,
        p: protocol::DownloadProgress,
    ) -> Result<(), Error> {
        let _ = (conn, p);
        todo!("model.go:model.DownloadProgress")
    }
}

impl Model for ModelImpl {
    fn started(&self) -> Receiver<Infallible> {
        self.started.chan().clone()
    }

    fn add_connection(&self, conn: Arc<dyn Connection>, hello: Hello) -> Receiver<Infallible> {
        let _ = (conn, hello);
        todo!("model.go:model.AddConnection")
    }

    /// OnHello is called when an device connects to us.
    /// This allows us to extract some information from the Hello message
    /// and add it to a list of known devices ahead of any checks.
    fn on_hello(
        &self,
        remote_id: DeviceID,
        addr: Option<Arc<dyn protocol::Addr>>,
        hello: Hello,
    ) -> Result<(), Error> {
        let _ = (remote_id, addr, hello);
        todo!("model.go:model.OnHello")
    }

    fn reset_folder(&self, folder: &str) -> Result<(), Error> {
        let _st = self.mut_.write();
        if self.folder_runners.get(&folder.to_string()).is_some() {
            return Err(errors::new("folder must be paused when resetting"));
        }
        slogutil::logger(Some(&self.sl)).info(
            "Cleaning metadata for reset folder",
            &[go::attr!("folder", folder)],
        );
        self.sdb.drop_folder(folder)
    }

    fn delay_scan(&self, folder: &str, next: Duration) {
        let runner = {
            let _st = self.mut_.read();
            self.folder_runners.get(&folder.to_string())
        };
        if let Some(runner) = runner {
            runner.delay_scan(next);
        }
    }

    fn scan_folder(&self, folder: &str) -> Result<(), Error> {
        self.scan_folder_subdirs(folder, &[])
    }

    fn scan_folders(&self) -> HashMap<String, Error> {
        todo!("model.go:model.ScanFolders")
    }

    fn scan_folder_subdirs(&self, folder: &str, subs: &[String]) -> Result<(), Error> {
        let (err, runner) = {
            let st = self.mut_.read();
            (
                self.check_folder_running_r_locked(&st, folder),
                self.folder_runners.get(&folder.to_string()),
            )
        };
        err?;
        runner.expect("running folder has a runner").scan(subs)
    }

    fn state(&self, folder: &str) -> (String, Time, Option<Error>) {
        let runner = {
            let _st = self.mut_.read();
            self.folder_runners.get(&folder.to_string())
        };
        let Some(runner) = runner else {
            // The returned error should be an actual folder error, so returning
            // errors.New("does not exist") or similar here would be
            // inappropriate.
            return (String::new(), Time::default(), None);
        };
        let (state, changed, err) = runner.get_state();
        (state.to_string(), changed, err)
    }

    fn scan_complete(&self, folder: &str) -> Result<bool, Error> {
        let (err, runner) = {
            let st = self.mut_.read();
            (
                self.check_folder_running_r_locked(&st, folder),
                self.folder_runners.get(&folder.to_string()),
            )
        };
        err?;
        Ok(runner.expect("running folder has a runner").scan_complete())
    }

    fn folder_errors(&self, folder: &str) -> Result<Vec<FileError>, Error> {
        let (err, runner) = {
            let st = self.mut_.read();
            (
                self.check_folder_running_r_locked(&st, folder),
                self.folder_runners.get(&folder.to_string()),
            )
        };
        err?;
        Ok(runner.expect("running folder has a runner").errors())
    }

    fn watch_error(&self, folder: &str) -> Option<Error> {
        let (err, runner) = {
            let st = self.mut_.read();
            (
                self.check_folder_running_r_locked(&st, folder),
                self.folder_runners.get(&folder.to_string()),
            )
        };
        if err.is_err() {
            // If the folder isn't running, there's no error to report.
            return None;
        }
        runner.expect("running folder has a runner").watch_error()
    }

    fn r#override(&self, folder: &str) {
        let _ = folder;
        todo!("model.go:model.Override")
    }

    fn revert(&self, folder: &str) {
        let _ = folder;
        todo!("model.go:model.Revert")
    }

    fn bring_to_front(&self, folder: &str, file: &str) {
        let runner = {
            let _st = self.mut_.read();
            self.folder_runners.get(&folder.to_string())
        };
        if let Some(runner) = runner {
            runner.bring_to_front(file);
        }
    }

    fn load_ignores(&self, folder: &str) -> (Vec<String>, Vec<String>, Option<Error>) {
        let Some(cfg) = self.cfg.folder(folder) else {
            return (
                Vec::new(),
                Vec::new(),
                Some(errors::new(format!("folder {} does not exist", folder))),
            );
        };
        let matcher = ignore::new(cfg.filesystem(&[]), Vec::new());
        let err = matcher.parse_memory(&cfg.ignore_patterns).err();
        (matcher.lines(), matcher.patterns(), err)
    }

    fn current_ignores(&self, folder: &str) -> (Vec<String>, Vec<String>, Option<Error>) {
        self.load_ignores(folder)
    }

    fn set_ignores(&self, folder: &str, content: &[String]) -> Result<(), Error> {
        let Some(cfg) = self.cfg.folder(folder) else {
            // Go formats the zero FolderConfiguration's description here.
            return Err(errors::new(format!(
                "folder {} does not exist",
                config::FolderConfiguration::default().description()
            )));
        };
        self.set_ignores_cfg(&cfg, content)
    }

    fn get_folder_versions(
        &self,
        folder: &str,
    ) -> Result<HashMap<String, Vec<versioner::FileVersion>>, Error> {
        let _ = folder;
        todo!("model.go:model.GetFolderVersions")
    }

    fn restore_folder_versions(
        &self,
        folder: &str,
        versions: &HashMap<String, Time>,
    ) -> Result<HashMap<String, Error>, Error> {
        let _ = (folder, versions);
        todo!("model.go:model.RestoreFolderVersions")
    }

    fn local_files(&self, folder: &str, device: DeviceID) -> (Seq<'_, FileInfo>, db::ErrFn<'_>) {
        self.sdb.all_local_files(folder, device)
    }

    fn local_files_sequenced(
        &self,
        folder: &str,
        device: DeviceID,
        start_seq: i64,
    ) -> (Seq<'_, FileInfo>, db::ErrFn<'_>) {
        self.sdb
            .all_local_files_by_sequence(folder, device, start_seq, 0)
    }

    fn local_size(&self, folder: &str, device: DeviceID) -> Result<db::Counts, Error> {
        self.sdb.count_local(folder, device)
    }

    fn global_size(&self, folder: &str) -> Result<db::Counts, Error> {
        self.sdb.count_global(folder)
    }

    fn need_size(&self, folder: &str, device: DeviceID) -> Result<db::Counts, Error> {
        self.sdb.count_need(folder, device)
    }

    fn receive_only_size(&self, folder: &str) -> Result<db::Counts, Error> {
        self.sdb.count_receive_only_changed(folder)
    }

    fn sequence(&self, folder: &str, device: DeviceID) -> Result<i64, Error> {
        self.sdb.get_device_sequence(folder, device)
    }

    fn all_global_files(&self, folder: &str) -> (Seq<'_, db::FileMetadata>, db::ErrFn<'_>) {
        self.sdb.all_global_files(folder)
    }

    fn remote_sequences(&self, folder: &str) -> Result<HashMap<DeviceID, i64>, Error> {
        self.sdb.remote_sequences(folder)
    }

    fn need_folder_files(
        &self,
        folder: &str,
        page: i64,
        perpage: i64,
    ) -> Result<(Vec<FileInfo>, Vec<FileInfo>, Vec<FileInfo>), Error> {
        let _ = (folder, page, perpage);
        todo!("model.go:model.NeedFolderFiles")
    }

    fn remote_need_folder_files(
        &self,
        folder: &str,
        device: DeviceID,
        page: i64,
        perpage: i64,
    ) -> Result<Vec<FileInfo>, Error> {
        if !self.mut_.read().folder_cfgs.contains_key(folder) {
            return Err(ERR_FOLDER_MISSING.clone());
        }

        let (it, err_fn) = self.sdb.all_needed_global_files(
            folder,
            device,
            config::PULL_ORDER_ALPHABETIC,
            perpage,
            (page - 1) * perpage,
        );
        let files = go::iter::collect(it);
        err_fn().map(|()| files)
    }

    fn local_changed_folder_files(
        &self,
        folder: &str,
        page: i64,
        perpage: i64,
    ) -> Result<Vec<FileInfo>, Error> {
        let _ = (folder, page, perpage);
        todo!("model.go:model.LocalChangedFolderFiles")
    }

    fn folder_progress_bytes_completed(&self, folder: &str) -> i64 {
        self.progress_emitter.bytes_completed(folder)
    }

    fn current_folder_file(&self, folder: &str, file: &str) -> Result<Option<FileInfo>, Error> {
        self.sdb
            .get_device_file(folder, protocol::LOCAL_DEVICE_ID, file)
    }

    fn current_global_file(&self, folder: &str, file: &str) -> Result<Option<FileInfo>, Error> {
        self.sdb.get_global_file(folder, file)
    }

    fn availability(
        &self,
        folder: &str,
        file: &FileInfo,
        block: &BlockInfo,
    ) -> Result<Vec<Availability>, Error> {
        let st = self.mut_.read();
        let Some(cfg) = st.folder_cfgs.get(folder) else {
            return Err(ERR_FOLDER_MISSING.clone());
        };
        Ok(self.block_availability_r_locked(&st, cfg, file, block))
    }

    /// Completion returns the completion status, in percent with some counters,
    /// for the given device and folder. The device can be any known device ID
    /// (including the local device) or explicitly protocol.LocalDeviceID. An
    /// empty folder string means the aggregate of all folders shared with the
    /// given device.
    fn completion(&self, device: DeviceID, folder: &str) -> Result<FolderCompletion, Error> {
        let _ = (device, folder);
        todo!("model.go:model.Completion")
    }

    /// ConnectionStats returns a map with connection statistics for each device.
    fn connection_stats(&self) -> HashMap<String, serde_json::Value> {
        todo!("model.go:model.ConnectionStats")
    }

    /// DeviceStatistics returns statistics about each device
    fn device_statistics(&self) -> Result<HashMap<DeviceID, stats::DeviceStatistics>, Error> {
        todo!("model.go:model.DeviceStatistics")
    }

    /// FolderStatistics returns statistics about each folder
    fn folder_statistics(&self) -> Result<HashMap<String, stats::FolderStatistics>, Error> {
        todo!("model.go:model.FolderStatistics")
    }

    fn usage_reporting_stats(&self, report: &mut contract::Report, version: i64, preview: bool) {
        let _ = (report, version, preview);
        todo!("model.go:model.UsageReportingStats")
    }

    fn connected_to(&self, device_id: DeviceID) -> bool {
        self.mut_.read().device_conn_ids.contains_key(&device_id)
    }

    fn pending_devices(&self) -> Result<HashMap<DeviceID, db::ObservedDevice>, Error> {
        self.observed.pending_devices()
    }

    fn pending_folders(
        &self,
        device: DeviceID,
    ) -> Result<HashMap<String, db::PendingFolder>, Error> {
        self.observed.pending_folders_for_device(device)
    }

    fn dismiss_pending_device(&self, device: DeviceID) -> Result<(), Error> {
        let _ = device;
        todo!("model.go:model.DismissPendingDevice")
    }

    fn dismiss_pending_folder(&self, device: DeviceID, folder: &str) -> Result<(), Error> {
        let _ = (device, folder);
        todo!("model.go:model.DismissPendingFolder")
    }

    fn global_directory_tree(
        &self,
        folder: &str,
        prefix: &str,
        levels: i64,
        dirs_only: bool,
    ) -> Result<Vec<TreeEntry>, Error> {
        let _ = (folder, prefix, levels, dirs_only);
        todo!("model.go:model.GlobalDirectoryTree")
    }

    fn request_global(
        &self,
        ctx: &Context,
        device_id: DeviceID,
        folder: &str,
        name: &str,
        block_no: i64,
        offset: i64,
        size: i64,
        hash: &[u8],
        from_temporary: bool,
    ) -> Result<Vec<u8>, Error> {
        let Some(conn) = self.request_connection_for_device(device_id) else {
            return Err(errors::new(format!(
                "requestGlobal: no connection to device: {}",
                device_id.short()
            )));
        };

        slogutil::adapter(Some(&self.sl)).debugf(format_args!(
            "{} REQ(out): {} ({}): {} / {} b={} o={} s={} h={} ft={}",
            self,
            device_id.short(),
            conn.string(),
            go::strconv::quote(folder),
            go::strconv::quote(name),
            block_no,
            offset,
            size,
            hash.iter()
                .map(|b| format!("{:02x}", b))
                .collect::<String>(),
            from_temporary
        ));
        conn.request(
            ctx,
            protocol::Request {
                folder: folder.to_string(),
                name: name.to_string(),
                block_no,
                offset,
                size,
                hash: hash.to_vec(),
                from_temporary,
                ..Default::default()
            },
        )
    }
}

pub(crate) fn map_folders(
    folders: &[config::FolderConfiguration],
) -> HashMap<String, config::FolderConfiguration> {
    folders
        .iter()
        .map(|cfg| (cfg.id.clone(), cfg.clone()))
        .collect()
}

pub(crate) fn map_devices(devices: &[DeviceID]) -> std::collections::HashSet<DeviceID> {
    devices.iter().copied().collect()
}

pub(crate) fn observed_device_set(devices: &[config::ObservedDevice]) -> DeviceIDSet {
    DeviceIDSet(devices.iter().map(|dev| dev.id).collect())
}

/// Go's `readOffsetIntoBuf`: the bytes read come back with the error.
pub(crate) fn read_offset_into_buf(
    fs: &Arc<dyn fs::Filesystem>,
    file: &str,
    offset: i64,
    buf: &mut [u8],
) -> (usize, Option<Error>) {
    let _ = (fs, file, offset, buf);
    todo!("model.go:readOffsetIntoBuf")
}

/// folderDeviceSet is a set of (folder, deviceID) pairs
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct FolderDeviceSet(pub(crate) HashMap<String, std::collections::HashSet<DeviceID>>);

impl FolderDeviceSet {
    /// set adds the (dev, folder) pair to the set
    pub(crate) fn set(&mut self, dev: DeviceID, folder: &str) {
        self.0.entry(folder.to_string()).or_default().insert(dev);
    }

    /// has returns true if the (dev, folder) pair is in the set
    pub(crate) fn has(&self, dev: DeviceID, folder: &str) -> bool {
        self.0.get(folder).is_some_and(|devs| devs.contains(&dev))
    }

    /// hasDevice returns true if the device is set on any folder
    pub(crate) fn has_device(&self, dev: DeviceID) -> bool {
        self.0.values().any(|devices| devices.contains(&dev))
    }
}

/// syncMutexMap is a type safe wrapper for a sync.Map that holds mutexes
#[derive(Default)]
pub(crate) struct SyncMutexMap {
    pub(crate) inner: Mutex<HashMap<String, Arc<Mutex<()>>>>,
}

impl SyncMutexMap {
    pub(crate) fn get(&self, key: &str) -> Arc<Mutex<()>> {
        self.inner
            .lock()
            .entry(key.to_string())
            .or_default()
            .clone()
    }
}

/// Go's `deviceIDSet`.
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct DeviceIDSet(pub(crate) std::collections::HashSet<DeviceID>);

impl DeviceIDSet {
    pub(crate) fn add(&mut self, ids: &[DeviceID]) {
        self.0.extend(ids.iter().copied());
    }

    pub(crate) fn as_slice(&self) -> Vec<DeviceID> {
        self.0.iter().copied().collect()
    }
}

pub(crate) fn encryption_token_path(cfg: &config::FolderConfiguration) -> String {
    go::filepath::join(&[cfg.marker_name.as_str(), config::ENCRYPTION_TOKEN_NAME])
}

/// Go's `storedEncryptionToken`, written as JSON with Go's field names.
#[derive(Clone, Debug, Default, PartialEq, serde::Serialize, serde::Deserialize)]
pub(crate) struct StoredEncryptionToken {
    #[serde(rename = "FolderID")]
    pub(crate) folder_id: String,
    /// Go's `[]byte` marshals as base64.
    #[serde(rename = "Token")]
    pub(crate) token: String,
}

pub(crate) fn read_encryption_token(cfg: &config::FolderConfiguration) -> Result<Vec<u8>, Error> {
    let _ = cfg;
    todo!("model.go:readEncryptionToken")
}

pub(crate) fn write_encryption_token(
    token: &[u8],
    cfg: &config::FolderConfiguration,
) -> Result<(), Error> {
    let _ = (token, cfg);
    todo!("model.go:writeEncryptionToken")
}

pub(crate) fn new_folder_configuration(
    w: &dyn config::Wrapper,
    id: &str,
    label: &str,
    fs_type: config::FilesystemType,
    path: &str,
) -> config::FolderConfiguration {
    let mut fcfg = w.default_folder();
    fcfg.id = id.to_string();
    fcfg.label = label.to_string();
    fcfg.filesystem_type = fs_type;
    fcfg.path = path.to_string();
    fcfg
}

#[derive(Clone, Debug, Default, PartialEq, serde::Serialize)]
pub(crate) struct UpdatedPendingFolder {
    #[serde(rename = "folderID")]
    pub(crate) folder_id: String,
    #[serde(rename = "folderLabel")]
    pub(crate) folder_label: String,
    #[serde(rename = "deviceID")]
    pub(crate) device_id: DeviceID,
    #[serde(rename = "receiveEncrypted")]
    pub(crate) receive_encrypted: bool,
    #[serde(rename = "remoteEncrypted")]
    pub(crate) remote_encrypted: bool,
}

/// redactPathError returns a new error that is redacted from the path, if
/// the error is a path error, plus a bool saying whether it was one.
pub(crate) fn redact_path_error(err: &Error) -> Option<Error> {
    let _ = err;
    todo!("model.go:redactPathError")
}

/// Go's `redactedError`: the error, and a version without the path for
/// sending to the peer.
#[derive(Debug)]
pub(crate) struct RedactedError {
    pub(crate) error: Error,
    pub(crate) redacted: Error,
}

impl fmt::Display for RedactedError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.error, f)
    }
}

impl errors::ErrorValue for RedactedError {
    fn unwrap(&self) -> Option<&Error> {
        Some(&self.error)
    }
}

/// Go's `without`: removes the first occurrence of e.
pub(crate) fn without<E: PartialEq>(mut s: Vec<E>, e: &E) -> Vec<E> {
    if let Some(i) = s.iter().position(|x| x == e) {
        s.remove(i);
    }
    s
}
