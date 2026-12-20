// Conversion of lib/model/model.go.

use std::any::Any;
use std::collections::{HashMap, HashSet};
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
    let sl = slogutil::logger(loggers);
    let spec = svcutil::spec_with_debug_logger(Some(&sl));
    let m = Arc::new_cyclic(|me: &Weak<ModelImpl>| ModelImpl {
        me: me.clone(),
        sl: sl.clone(),
        supervisor: suture::new("model", spec),

        // constructor parameters
        cfg: cfg.clone(),
        id,
        sdb: sdb.clone(),
        protected_files,
        ev_logger: ev_logger.clone(),

        // constant or concurrency safe fields
        progress_emitter: crate::new_progress_emitter(cfg.clone(), ev_logger.clone(), Some(&sl)),
        short_id: id.short(),
        global_request_limiter: semaphore::new(
            1024 * cfg.options().max_concurrent_incoming_request_kib(),
        ),
        folder_io_limiter: semaphore::new(cfg.options().max_folder_concurrency()),
        fatal_chan: go::chan::bounded(0),
        started: Done::new(),
        key_gen,
        promotion_timer: Timer::new(Duration::ZERO),
        observed: db::new_observed_db(sdb.clone()),
        cc_mut: Mutex::new(()),

        folder_runners: crate::new_service_map(ev_logger.clone(), Some(&sl)),
        folder_restart_muts: SyncMutexMap::default(),
        index_handlers: crate::new_service_map(ev_logger.clone(), Some(&sl)),

        // fields protected by mut
        mut_: RwLock::new(ModelState::default()),

        folders_running: AtomicI32::new(0),
    });
    {
        let mut st = m.mut_.write();
        for (dev_id, dev_cfg) in cfg.devices() {
            st.device_stat_refs.insert(
                dev_id,
                Arc::new(stats::new_device_statistics_reference(db::new_typed(
                    sdb.clone(),
                    &format!("devicestats/{}", dev_id),
                ))),
            );
            m.set_conn_request_limiters_locked(&mut st, &dev_cfg);
        }
    }
    m.supervisor.add(m.folder_runners.clone());
    m.supervisor.add(m.progress_emitter.clone());
    m.supervisor.add(m.index_handlers.clone());
    let weak = Arc::downgrade(&m);
    let serve: Arc<dyn suture::Service> = svcutil::as_service(
        move |ctx| match weak.upgrade() {
            Some(m) => m.serve(&ctx),
            None => Ok(()),
        },
        &m.to_string(),
    );
    m.supervisor.add(serve);

    m
}

impl ModelImpl {
    /// The strong handle to the model (Go's `m`), for goroutines and closures.
    pub(crate) fn me(&self) -> Arc<ModelImpl> {
        self.me.upgrade().expect("model used after drop")
    }

    /// Go's `serve`, run by the supervisor as a function service.
    pub(crate) fn serve(&self, ctx: &Context) -> Result<(), Error> {
        go::defer!(self.close_all_connections_and_wait());

        let committer: Arc<dyn config::Committer> = self.me();
        let cfg = self.cfg.subscribe(committer.clone());
        go::defer!(self.cfg.unsubscribe(&committer));

        if let Err(err) = self.init_folders(&cfg) {
            self.started.close();
            return Err(Error::from_value(svcutil::as_fatal_err(
                err,
                svcutil::EXIT_ERROR,
            )));
        }

        self.started.close();

        loop {
            go::chan::select! {
                recv(ctx.done()) -> _ => {
                    let err = ctx.err().expect("a done context has an error");
                    slogutil::adapter(Some(&self.sl)).debugln(&[
                        self as &dyn fmt::Display,
                        &"context closed, stopping",
                        &err,
                    ]);
                    return Err(err);
                }
                recv(self.fatal_chan.1) -> err => {
                    let err = err.expect("the model holds the fatal channel's sender");
                    slogutil::adapter(Some(&self.sl)).debugln(&[
                        self as &dyn fmt::Display,
                        &"fatal error, stopping",
                        &err,
                    ]);
                    return Err(Error::from_value(svcutil::as_fatal_err(
                        err,
                        svcutil::EXIT_ERROR,
                    )));
                }
                recv(self.promotion_timer.c()) -> _ => {
                    slogutil::logger(Some(&self.sl)).debug("Promotion timer fired", &[]);
                    self.promote_connections();
                }
            }
        }
    }

    pub(crate) fn init_folders(&self, cfg: &config::Configuration) -> Result<(), Error> {
        let mut cluster_config_devices = DeviceIDSet::default();
        for folder_cfg in &cfg.folders {
            if folder_cfg.paused {
                let _ = folder_cfg.create_root();
                continue;
            }
            self.new_folder(folder_cfg.clone())?;
            cluster_config_devices.add(&folder_cfg.device_ids());
        }

        let ignored_devices = observed_device_set(&self.cfg.ignored_devices());
        self.clean_pending(
            &cfg.device_map(),
            &cfg.folder_map(),
            &ignored_devices,
            &HashSet::new(),
        );

        self.send_cluster_config(&cluster_config_devices.as_slice());
        Ok(())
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
        st.folder_cfgs.insert(cfg.id.clone(), cfg.clone());
        st.folder_ignores.insert(cfg.id.clone(), ignores.clone());

        if self.folder_runners.get(&cfg.id).is_some() {
            slogutil::logger(Some(&self.sl))
                .error("Cannot start already running folder", &[cfg.log_attr()]);
            panic!("cannot start already running folder");
        }

        let Some(folder_factory) = FOLDER_FACTORIES.get(&cfg.r#type) else {
            panic!("unknown folder type 0x{:x}", cfg.r#type.0);
        };

        let folder = cfg.id.clone();

        // Find any devices for which we hold the index in the db, but the folder
        // is not shared, and drop it.
        let expected = map_devices(&cfg.device_ids());
        let devs = self
            .sdb
            .list_devices_for_folder(&cfg.id)
            .unwrap_or_default();
        for available in devs {
            if !expected.contains(&available) {
                slogutil::adapter(Some(&self.sl)).debugln(&[
                    &"dropping" as &dyn fmt::Display,
                    &folder,
                    &"state for",
                    &available,
                ]);
                let _ = self.sdb.drop_folder_device(&folder, available);
            }
        }

        let seq = match self
            .sdb
            .get_device_sequence(&folder, protocol::LOCAL_DEVICE_ID)
        {
            Ok(seq) => seq,
            Err(err) => panic!(
                "{}",
                go::errorf!(err.clone(); "error getting sequence number: {}", err)
            ),
        };
        if seq == 0 {
            // It's a blank folder, so this may the first time we're looking at
            // it. Attempt to create and tag with our marker as appropriate. We
            // don't really do anything with errors at this point except warn -
            // if these things don't work, we still want to start the folder and
            // it'll show up as errored later.

            if let Err(err) = cfg.create_root() {
                slogutil::logger(Some(&self.sl)).error(
                    "Failed to create folder root directory",
                    &[cfg.log_attr(), slogutil::error(err)],
                );
            } else if let Err(err) = cfg.create_marker() {
                slogutil::logger(Some(&self.sl)).error(
                    "Failed to create folder marker",
                    &[cfg.log_attr(), slogutil::error(err)],
                );
            }
        }

        if cfg.r#type == config::FOLDER_TYPE_RECEIVE_ENCRYPTED {
            match read_encryption_token(&cfg) {
                Ok(encryption_token) => {
                    st.folder_encryption_password_tokens
                        .insert(folder.clone(), encryption_token);
                }
                Err(err) if !fs::is_not_exist(&err) => {
                    slogutil::logger(Some(&self.sl)).error(
                        "Failed to read encryption token",
                        &[cfg.log_attr(), slogutil::error(err)],
                    );
                }
                Err(_) => {}
            }
        }

        // These are our metadata files, and they should always be hidden.
        let ffs = cfg.filesystem(&[]);
        let _ = ffs.hide(config::DEFAULT_MARKER_NAME);
        let _ = ffs.hide(versioner::DEFAULT_PATH);

        let mut ver: Option<Arc<dyn Versioner>> = None;
        if !cfg.versioning.r#type.is_empty() {
            match versioner::new(&cfg) {
                Ok(v) => ver = Some(v),
                Err(err) => panic!(
                    "{}",
                    go::errorf!(err.clone(); "creating versioner: {}", err)
                ),
            }
        }
        st.folder_versioners.insert(folder.clone(), ver.clone());

        self.warn_about_overwriting_protected_files(&cfg, &ignores);

        let log_attr = cfg.log_attr();
        let p = folder_factory(
            self,
            ignores,
            cfg,
            ver,
            self.ev_logger.clone(),
            self.folder_io_limiter.clone(),
        );
        self.folder_runners.add(folder, p);

        slogutil::logger(Some(&self.sl)).info("Ready to synchronize", &[log_attr]);
    }

    pub(crate) fn warn_about_overwriting_protected_files(
        &self,
        cfg: &config::FolderConfiguration,
        ignores: &ignore::Matcher,
    ) {
        if cfg.r#type == config::FOLDER_TYPE_SEND_ONLY {
            return;
        }

        // This is a bit of a hack.
        let ffs = cfg.filesystem(&[]);
        if ffs.type_() != fs::FILESYSTEM_TYPE_BASIC {
            return;
        }
        let folder_location = ffs.uri();

        let mut files_at_risk: Vec<String> = Vec::new();
        for protected_file_path in &self.protected_files {
            // check if file is synced in this folder
            if *protected_file_path != folder_location
                && !fs::is_parent(protected_file_path, &folder_location)
            {
                continue;
            }

            // check if file is ignored
            let rel_path =
                go::filepath::rel(&folder_location, protected_file_path).unwrap_or_default();
            if ignores.match_(&rel_path).is_ignored() {
                continue;
            }

            files_at_risk.push(protected_file_path.clone());
        }

        if !files_at_risk.is_empty() {
            slogutil::logger(Some(&self.sl)).warn(
                "Some protected files may be overwritten and cause issues; see https://docs.syncthing.net/users/config.html#syncing-configuration-files for more information",
                &[go::attr!("filesAtRisk", format!("[{}]", files_at_risk.join(" ")))],
            );
        }
    }

    pub(crate) fn remove_folder(&self, cfg: &config::FolderConfiguration) {
        slogutil::logger(Some(&self.sl)).info("Removing folder", &[cfg.log_attr()]);
        go::defer!(slogutil::logger(Some(&self.sl)).info("Removed folder", &[cfg.log_attr()]));

        let wait = {
            let _st = self.mut_.read();
            self.folder_runners
                .stop_and_wait_chan(&cfg.id, Duration::ZERO)
        };
        let _ = wait.recv();

        {
            let mut st = self.mut_.write();

            let is_path_unique = !st
                .folder_cfgs
                .iter()
                .any(|(folder_id, folder_cfg)| *folder_id != cfg.id && folder_cfg.path == cfg.path);
            if is_path_unique {
                // Remove (if empty and removable) or move away (if non-empty or
                // otherwise not removable) Syncthing-specific marker files.
                if let Err(err) = cfg.remove_marker()
                    && !errors::is(&err, &errors::ERR_NOT_EXIST)
                {
                    let moved = format!(
                        "{}{}",
                        config::DEFAULT_MARKER_NAME,
                        go::time::now().format(".removed-20060102-150405")
                    );
                    let fs = cfg.filesystem(&[]);
                    let _ = fs.rename(config::DEFAULT_MARKER_NAME, &moved);
                }
            }

            self.cleanup_folder_locked(&mut st, cfg);
            let _ = self.index_handlers.each(|_, r| {
                r.folder_removed(&cfg.id);
                Ok(())
            });
        }

        // Remove it from the database
        let _ = self.sdb.drop_folder(&cfg.id);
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
        if to.id.is_empty() {
            panic!("bug: cannot restart empty folder ID");
        }
        if to.id != from.id {
            slogutil::logger(Some(&self.sl)).error(
                "Bug: folder restart cannot change ID",
                &[go::attr!("from", &from.id), go::attr!("to", &to.id)],
            );
            panic!("bug: folder restart cannot change ID");
        }
        let folder = to.id.clone();

        // This mutex protects the entirety of the restart operation, preventing
        // there from being more than one folder restart operation in progress
        // at any given time. The usual locking stuff doesn't cover this,
        // because those locks are released while we are waiting for the folder
        // to shut down (and must be so because the folder might need them as
        // part of its operations before shutting down).
        let restart_mut = self.folder_restart_muts.get(&folder);
        let _restart_guard = restart_mut.lock();

        let wait = {
            let _st = self.mut_.read();
            self.folder_runners
                .stop_and_wait_chan(&from.id, Duration::ZERO)
        };
        let _ = wait.recv();

        let mut st = self.mut_.write();

        self.cleanup_folder_locked(&mut st, from);
        if !to.paused {
            self.add_and_start_folder_locked(&mut st, to.clone());
        }

        let runner = self.folder_runners.get(&to.id);
        let _ = self.index_handlers.each(|_, r| {
            r.register_folder_state(to, runner.clone());
            Ok(())
        });

        let l = slogutil::logger(Some(&self.sl));
        if to.paused {
            l.info("Paused folder", &[to.log_attr()]);
        } else if from.paused {
            l.info("Unpaused folder", &[to.log_attr()]);
        } else {
            l.info("Restarted folder", &[to.log_attr()]);
        }

        Ok(())
    }

    pub(crate) fn new_folder(&self, cfg: config::FolderConfiguration) -> Result<(), Error> {
        let mut st = self.mut_.write();

        self.add_and_start_folder_locked(&mut st, cfg.clone());

        // Cluster configs might be received and processed before reaching this
        // point, i.e. before the folder is started. If that's the case, start
        // index senders here.
        let _ = self.index_handlers.each(|_, r| {
            let runner = self.folder_runners.get(&cfg.id);
            r.register_folder_state(&cfg, runner);
            Ok(())
        });

        Ok(())
    }

    pub(crate) fn folder_completion(
        &self,
        device: DeviceID,
        folder: &str,
    ) -> Result<FolderCompletion, Error> {
        {
            let st = self.mut_.read();
            self.check_folder_running_r_locked(&st, folder)?;
        }

        let (state, downloaded) = {
            let st = self.mut_.read();
            let state = st
                .remote_folder_states
                .get(&device)
                .and_then(|states| states.get(folder))
                .copied()
                .unwrap_or_default();
            let downloaded = st
                .device_downloads
                .get(&device)
                .map_or(0, |d| d.bytes_downloaded(folder));
            (state, downloaded)
        };

        let mut need = self.sdb.count_need(folder, device)?;
        need.bytes -= downloaded;
        // This might be more than it really is, because some blocks can be of a smaller size.
        if need.bytes < 0 {
            need.bytes = 0;
        }

        let seq = self.sdb.get_device_sequence(folder, device)?;
        let glob = self.sdb.count_global(folder)?;
        let comp = new_folder_completion(&glob, &need, seq, state);

        slogutil::adapter(Some(&self.sl)).debugf(format_args!(
            "{} Completion({}, {}): {:?}",
            self,
            device,
            go::strconv::quote(folder),
            comp.map()
        ));
        Ok(comp)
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
        let mut op = "Index".to_string();
        if update {
            op += " update";
        }

        let device_id = conn.device_id();
        let dbg = slogutil::adapter(Some(&self.sl));
        dbg.debugf(format_args!(
            "{} (in): {} / {}: {} files",
            op,
            device_id,
            go::strconv::quote(folder),
            fs.len()
        ));

        // The sender learns that we stopped sharing or paused a folder from our
        // next ClusterConfig, and may send for it until then. Drop the index:
        // that ClusterConfig restarts the sender's index handler from our stored
        // sequence, so nothing is lost if the folder comes back.
        match self.cfg.folder(folder) {
            Some(cfg) if cfg.shared_with(device_id) => {
                if cfg.paused {
                    dbg.debugf(format_args!(
                        "{} (in): {} / {}: dropped, folder paused",
                        op,
                        device_id,
                        go::strconv::quote(folder)
                    ));
                    return Ok(());
                }
            }
            _ => {
                dbg.debugf(format_args!(
                    "{} (in): {} / {}: dropped, folder not shared with the device",
                    op,
                    device_id,
                    go::strconv::quote(folder)
                ));
                return Ok(());
            }
        }

        let index_handler = {
            let st = self.mut_.read();
            self.get_index_handler_r_locked(&st, conn)
        };
        let Some(index_handler) = index_handler else {
            // This should be impossible, as an index handler is registered when
            // we send a cluster config, and that is what triggers index
            // sending.
            self.ev_logger.log(
                events::FAILURE,
                events::data(
                    "index sender does not exist for connection on which indexes were received"
                        .to_string(),
                ),
            );
            dbg.debugf(format_args!(
                "{} for folder (ID {}) sent from device {}: missing index handler",
                op,
                go::strconv::quote(folder),
                go::strconv::quote(&device_id.to_string())
            ));
            return Err(
                go::errorf!(ERR_FOLDER_NOT_RUNNING.clone(); "{}: {}", folder, *ERR_FOLDER_NOT_RUNNING),
            );
        };

        index_handler.receive_index(folder, fs, update, &op, prev_sequence, last_sequence)
    }

    pub(crate) fn ensure_index_handler(
        &self,
        conn: &Arc<dyn Connection>,
    ) -> Arc<IndexHandlerRegistry> {
        let device_id = conn.device_id();
        let conn_id = conn.connection_id();

        let st = self.mut_.write();

        let existing = self.index_handlers.get(&device_id);
        if let Some(registry) = &existing
            && registry.conn.connection_id() == conn_id
        {
            // This is an existing and proper index handler for this connection.
            return registry.clone();
        }

        if let Some(registry) = existing {
            // A handler exists, but it's for another connection than the one we
            // now got a ClusterConfig on. This should be unusual as it means
            // the other side has decided to start using a new primary
            // connection but we haven't seen it close yet. Ideally it will
            // close shortly by itself...
            slogutil::logger(Some(&self.sl)).warn(
                "Abandoning old index handler in favour of new connection",
                &[
                    device_id.log_attr(),
                    go::attr!("old", registry.conn.connection_id()),
                    go::attr!("new", &conn_id),
                ],
            );
            let _ = self
                .index_handlers
                .remove_and_wait(&device_id, Duration::ZERO);
        }

        // Create a new index handler for this device. Go passes a nil
        // *deviceDownloadState for a device without one, whose methods do
        // nothing; an empty state that nothing else shares behaves the same.
        let downloads = st
            .device_downloads
            .get(&device_id)
            .cloned()
            .unwrap_or_default();
        let index_handler_registry = crate::new_index_handler_registry(
            conn.clone(),
            self.sdb.clone(),
            downloads,
            self.ev_logger.clone(),
            Some(&self.sl),
        );
        for (id, fcfg) in &st.folder_cfgs {
            slogutil::adapter(Some(&self.sl)).debugln(&[
                &"Registering folder" as &dyn fmt::Display,
                id,
                &"for",
                &device_id.short(),
            ]);
            let runner = self.folder_runners.get(id);
            index_handler_registry.register_folder_state(fcfg, runner);
        }
        self.index_handlers
            .add(device_id, index_handler_registry.clone());

        index_handler_registry
    }

    pub(crate) fn get_index_handler_r_locked(
        &self,
        st: &ModelState,
        conn: &Arc<dyn Connection>,
    ) -> Option<Arc<IndexHandlerRegistry>> {
        // Reads from index handlers, which requires the mutex to be read locked
        let _ = st;

        let device_id = conn.device_id();
        let conn_id = conn.connection_id();

        match self.index_handlers.get(&device_id) {
            // This is an existing and proper index handler for this connection.
            Some(registry) if registry.conn.connection_id() == conn_id => Some(registry),
            // There is no index handler, or it's not registered for this connection.
            _ => None,
        }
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
        let mut temp_index_folders: Vec<String> = Vec::with_capacity(folders.len());
        let mut seen_folders: HashMap<String, RemoteFolderState> =
            HashMap::with_capacity(folders.len());
        let mut updated_pending: Vec<UpdatedPendingFolder> = Vec::with_capacity(folders.len());
        let device_id = device_cfg.device_id;
        let mut expired_pending = match self.observed.pending_folders_for_device(device_id) {
            Ok(pending) => pending,
            Err(err) => {
                slogutil::logger(Some(&self.sl)).warn(
                    "Failed to list pending folders for cleanup",
                    &[slogutil::error(err)],
                );
                HashMap::new()
            }
        };
        let mut of = db::ObservedFolder {
            time: go::time::now().truncate(Duration::from_secs(1)),
            ..Default::default()
        };
        for folder in folders {
            seen_folders.insert(folder.id.clone(), crate::REMOTE_FOLDER_VALID);

            let found = self.cfg.folder(&folder.id).and_then(|cfg| {
                cfg.device(device_id)
                    .map(|folder_device| (cfg, folder_device))
            });
            let Some((cfg, folder_device)) = found else {
                index_handlers.remove(&folder.id);
                if device_cfg.ignored_folder(&folder.id) {
                    slogutil::logger(Some(&self.sl)).info(
                        "Ignoring announced folder",
                        &[folder.log_attr(), device_id.log_attr()],
                    );
                    continue;
                }
                expired_pending.remove(&folder.id);
                of.label = folder.label.clone();
                of.receive_encrypted = !cc_device_infos[&folder.id]
                    .local
                    .encryption_password_token
                    .is_empty();
                of.remote_encrypted = !cc_device_infos[&folder.id]
                    .remote
                    .encryption_password_token
                    .is_empty();
                if let Err(err) = self
                    .observed
                    .add_or_update_pending_folder(&folder.id, &of, device_id)
                {
                    slogutil::logger(Some(&self.sl)).warn(
                        "Failed to persist pending folder entry to database",
                        &[slogutil::error(err)],
                    );
                }
                if folder.is_running() {
                    index_handlers.add_index_info(&folder.id, cc_device_infos[&folder.id].clone());
                }
                updated_pending.push(UpdatedPendingFolder {
                    folder_id: folder.id.clone(),
                    folder_label: folder.label.clone(),
                    device_id,
                    receive_encrypted: of.receive_encrypted,
                    remote_encrypted: of.remote_encrypted,
                });
                // DEPRECATED: Only for backwards compatibility, should be removed.
                self.ev_logger.log(
                    events::FOLDER_REJECTED,
                    events::data(HashMap::from([
                        ("folder".to_string(), folder.id.clone()),
                        ("folderLabel".to_string(), folder.label.clone()),
                        ("device".to_string(), device_id.to_string()),
                    ])),
                );
                slogutil::logger(Some(&self.sl)).warn(
                    "Unexpected folder ID in ClusterConfig; ensure that the folder exists and that this device is selected under \"Share With\" in the folder configuration.",
                    &[folder.log_attr(), device_id.log_attr()],
                );
                continue;
            };

            if !folder.is_running() {
                index_handlers.remove(&folder.id);
                seen_folders.insert(cfg.id.clone(), crate::REMOTE_FOLDER_PAUSED);
                continue;
            }

            if cfg.paused {
                index_handlers.add_index_info(&folder.id, cc_device_infos[&folder.id].clone());
                continue;
            }

            if let Err(err) = self.cc_check_encryption(
                &cfg,
                &folder_device,
                &cc_device_infos[&folder.id],
                device_cfg.untrusted,
            ) {
                let same_error = {
                    let mut st = self.mut_.write();
                    let devs = st
                        .folder_encryption_failures
                        .entry(folder.id.clone())
                        .or_default();
                    let same_error = devs.get(&device_id).is_some_and(|prev| *prev == err);
                    devs.insert(device_id, err.clone());
                    same_error
                };
                const MSG: &str = "Failed to verify encryption consistency";
                let mut err = err;
                if same_error {
                    slogutil::logger(Some(&self.sl)).debug(
                        MSG,
                        &[cfg.log_attr(), device_id.log_attr(), slogutil::error(&err)],
                    );
                } else {
                    if let Some(rerr) = errors::as_ref::<RedactedError>(&err) {
                        err = rerr.redacted.clone();
                    }
                    self.ev_logger
                        .log(events::FAILURE, events::data(err.to_string()));
                    slogutil::logger(Some(&self.sl)).error(
                        MSG,
                        &[cfg.log_attr(), device_id.log_attr(), slogutil::error(&err)],
                    );
                }
                return (temp_index_folders, seen_folders, Some(err));
            }
            {
                let mut st = self.mut_.write();
                match st
                    .folder_encryption_failures
                    .get(&folder.id)
                    .map(|d| d.len())
                {
                    Some(1) => {
                        st.folder_encryption_failures.remove(&folder.id);
                    }
                    Some(_) => {
                        if let Some(dev_errs) = st.folder_encryption_failures.get_mut(&folder.id) {
                            dev_errs.remove(&device_id);
                        }
                    }
                    None => {}
                }
            }

            // Handle indexes

            if folder.r#type != protocol::FOLDER_TYPE_RECEIVE_ENCRYPTED {
                temp_index_folders.push(folder.id.clone());
            }
            index_handlers.add_index_info(&folder.id, cc_device_infos[&folder.id].clone());
        }

        index_handlers.remove_all_except(&seen_folders);

        // Explicitly mark folders we offer, but the remote has not accepted
        for (folder_id, cfg) in self.cfg.folders() {
            if !seen_folders.contains_key(&folder_id) && cfg.shared_with(device_id) {
                slogutil::adapter(Some(&self.sl)).debugf(format_args!(
                    "Remote device {} has not accepted sharing folder {}",
                    device_id.short(),
                    cfg.description()
                ));
                seen_folders.insert(folder_id, crate::REMOTE_FOLDER_NOT_SHARING);
            }
        }

        let mut expired_pending_list: Vec<HashMap<String, String>> =
            Vec::with_capacity(expired_pending.len());
        for folder in expired_pending.keys() {
            if let Err(err) = self
                .observed
                .remove_pending_folder_for_device(folder, device_id)
            {
                const MSG: &str = "Failed to remove pending folder-device entry";
                slogutil::logger(Some(&self.sl)).warn(
                    MSG,
                    &[
                        go::attr!("folder", folder),
                        device_id.log_attr(),
                        slogutil::error(err),
                    ],
                );
                self.ev_logger
                    .log(events::FAILURE, events::data(MSG.to_string()));
                continue;
            }
            expired_pending_list.push(HashMap::from([
                ("folderID".to_string(), folder.clone()),
                ("deviceID".to_string(), device_id.to_string()),
            ]));
        }
        if !updated_pending.is_empty() || !expired_pending_list.is_empty() {
            self.ev_logger.log(
                events::PENDING_FOLDERS_CHANGED,
                events::data(serde_json::json!({
                    "added": updated_pending,
                    "removed": expired_pending_list,
                })),
            );
        }

        (temp_index_folders, seen_folders, None)
    }

    pub(crate) fn cc_check_encryption(
        &self,
        fcfg: &config::FolderConfiguration,
        folder_device: &config::FolderDeviceConfiguration,
        cc_device_infos: &ClusterConfigDeviceInfo,
        device_untrusted: bool,
    ) -> Result<(), Error> {
        let has_token_remote = !cc_device_infos.remote.encryption_password_token.is_empty();
        let has_token_local = !cc_device_infos.local.encryption_password_token.is_empty();
        let is_encrypted_remote = !folder_device.encryption_password.is_empty();
        let is_encrypted_local = fcfg.r#type == config::FOLDER_TYPE_RECEIVE_ENCRYPTED;

        if !is_encrypted_remote && !is_encrypted_local && device_untrusted {
            return Err(ERR_ENCRYPTION_NOT_ENCRYPTED_UNTRUSTED.clone());
        }

        if !(has_token_remote || has_token_local || is_encrypted_remote || is_encrypted_local) {
            // No one cares about encryption here
            return Ok(());
        }

        if is_encrypted_remote && is_encrypted_local {
            // Should never happen, but config raciness and be safe.
            return Err(ERR_ENCRYPTION_INV_CONFIG_LOCAL.clone());
        }

        if has_token_remote && has_token_local {
            return Err(ERR_ENCRYPTION_INV_CONFIG_REMOTE.clone());
        }

        if !(has_token_remote || has_token_local) {
            if is_encrypted_remote {
                return Err(ERR_ENCRYPTION_PLAIN_FOR_REMOTE_ENCRYPTED.clone());
            } else {
                return Err(ERR_ENCRYPTION_PLAIN_FOR_RECEIVE_ENCRYPTED.clone());
            }
        }

        if !(is_encrypted_remote || is_encrypted_local) {
            return Err(ERR_ENCRYPTION_NOT_ENCRYPTED_LOCAL.clone());
        }

        if is_encrypted_remote {
            let password_token = protocol::password_token(
                &self.key_gen,
                &fcfg.id,
                &folder_device.encryption_password,
            );
            let matched = if has_token_local {
                password_token == cc_device_infos.local.encryption_password_token
            } else {
                // hasTokenRemote == true
                password_token == cc_device_infos.remote.encryption_password_token
            };
            if !matched {
                return Err(ERR_ENCRYPTION_PASSWORD.clone());
            }
            return Ok(());
        }

        // isEncryptedLocal == true

        let cc_token = if has_token_local {
            cc_device_infos.local.encryption_password_token.clone()
        } else {
            // hasTokenRemote == true
            cc_device_infos.remote.encryption_password_token.clone()
        };
        let token = self
            .mut_
            .read()
            .folder_encryption_password_tokens
            .get(&fcfg.id)
            .cloned();
        let token = match token {
            Some(token) => token,
            None => match read_encryption_token(fcfg) {
                Err(err) if !fs::is_not_exist(&err) => {
                    if let Some(rerr) = redact_path_error(&err) {
                        return Err(rerr);
                    }
                    return Err(Error::from_value(RedactedError {
                        error: err,
                        redacted: ERR_ENCRYPTION_TOKEN_READ.clone(),
                    }));
                }
                Ok(token) => {
                    self.mut_
                        .write()
                        .folder_encryption_password_tokens
                        .insert(fcfg.id.clone(), token.clone());
                    token
                }
                Err(_) => {
                    if let Err(err) = write_encryption_token(&cc_token, fcfg) {
                        if let Some(rerr) = redact_path_error(&err) {
                            return Err(rerr);
                        } else {
                            return Err(Error::from_value(RedactedError {
                                error: err,
                                redacted: ERR_ENCRYPTION_TOKEN_WRITE.clone(),
                            }));
                        }
                    }
                    self.mut_
                        .write()
                        .folder_encryption_password_tokens
                        .insert(fcfg.id.clone(), cc_token);
                    // We can only announce ourselves once we have the token,
                    // thus we need to resend CCs now that we have it.
                    self.send_cluster_config(&fcfg.device_ids());
                    return Ok(());
                }
            },
        };
        if token != cc_token {
            return Err(ERR_ENCRYPTION_PASSWORD.clone());
        }
        Ok(())
    }

    pub(crate) fn send_cluster_config(&self, ids: &[DeviceID]) {
        if ids.is_empty() {
            return;
        }
        let cc_conns: Vec<Arc<dyn Connection>> = {
            let st = self.mut_.read();
            ids.iter()
                .filter_map(|id| st.device_conn_ids.get(id))
                .filter_map(|conn_ids| st.connections.get(&conn_ids[0]).cloned())
                .collect()
        };
        for conn in &cc_conns {
            self.send_cluster_config_to(conn);
        }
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
        let mut folders = folders;
        let mut devices = devices;
        let mut changed = false;

        let mut folders_devices = FolderDeviceSet::default();

        for folder in &cm.folders {
            // Adds devices which we do not have, but the introducer has
            // for the folders that we have in common. Also, shares folders
            // with devices that we have in common, yet are currently not sharing
            // the folder.

            let Some(mut fcfg) = folders.get(&folder.id).cloned() else {
                // Don't have this folder, carry on.
                continue;
            };
            if !fcfg.shared_with(introducer_cfg.device_id) {
                // The folder exists but is not shared with the introducer, so
                // we don't trust them on the subject.
                continue;
            }

            let mut folder_changed = false;

            for device in &folder.devices {
                // No need to share with self.
                if device.id == self.id {
                    continue;
                }

                folders_devices.set(device.id, &folder.id);

                if let std::collections::hash_map::Entry::Vacant(e) = devices.entry(device.id) {
                    // The device is currently unknown. Add it to the config.
                    e.insert(self.introduce_device(device, introducer_cfg));
                } else if fcfg.shared_with(device.id) {
                    // We already share the folder with this device, so
                    // nothing to do.
                    continue;
                }

                if fcfg.r#type != config::FOLDER_TYPE_RECEIVE_ENCRYPTED
                    && !device.encryption_password_token.is_empty()
                {
                    slogutil::logger(Some(&self.sl)).warn(
                        "Cannot share folder in untrusted mode with introduced device because it requires a password",
                        &[
                            folder.log_attr(),
                            go::attr!("device", device.id.to_string()),
                            go::attr!("introducer", introducer_cfg.device_id.to_string()),
                        ],
                    );
                    continue;
                }

                // We don't yet share this folder with this device. Add the device
                // to sharing list of the folder.
                slogutil::logger(Some(&self.sl)).info(
                    "Sharing folder vouched for by introducer",
                    &[
                        folder.log_attr(),
                        go::attr!("device", device.id.to_string()),
                        go::attr!("introducer", introducer_cfg.device_id.to_string()),
                    ],
                );
                fcfg.devices.push(config::FolderDeviceConfiguration {
                    device_id: device.id,
                    introduced_by: introducer_cfg.device_id,
                    ..Default::default()
                });
                folder_changed = true;
            }

            if folder_changed {
                folders.insert(fcfg.id.clone(), fcfg);
                changed = true;
            }
        }

        (folders, devices, folders_devices, changed)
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
        if introducer_cfg.skip_introduction_removals {
            return (folders, devices, false);
        }

        let mut folders = folders;
        let mut devices = devices;
        let mut changed = false;
        let mut devices_not_introduced: HashSet<DeviceID> = HashSet::new();

        // Check if we should unshare some folders, if the introducer has unshared them.
        let folder_ids: Vec<String> = folders.keys().cloned().collect();
        for folder_id in folder_ids {
            let mut folder_cfg = folders[&folder_id].clone();
            let mut k = 0;
            while k < folder_cfg.devices.len() {
                if folder_cfg.devices[k].introduced_by != introducer_cfg.device_id {
                    devices_not_introduced.insert(folder_cfg.devices[k].device_id);
                    k += 1;
                    continue;
                }
                if !folders_devices.has(folder_cfg.devices[k].device_id, &folder_cfg.id) {
                    // We could not find that folder shared on the
                    // introducer with the device that was introduced to us.
                    // We should follow and unshare as well.
                    slogutil::logger(None).info(
                        "Unsharing folder as introducer no longer shares the folder with that device",
                        &[
                            folder_cfg.log_attr(),
                            go::attr!("device", folder_cfg.devices[k].device_id.to_string()),
                            go::attr!("introducer", folder_cfg.devices[k].introduced_by.to_string()),
                        ],
                    );
                    folder_cfg.devices.remove(k);
                    folders.insert(folder_id.clone(), folder_cfg.clone());
                    changed = true;
                    continue;
                }
                k += 1;
            }
        }

        // Check if we should remove some devices, if the introducer no longer
        // shares any folder with them. Yet do not remove if we share other
        // folders that haven't been introduced by the introducer.
        let device_ids: Vec<DeviceID> = devices.keys().copied().collect();
        for device_id in device_ids {
            let introduced_by = devices[&device_id].introduced_by;
            if introduced_by == introducer_cfg.device_id
                && !folders_devices.has_device(device_id)
                && !devices_not_introduced.contains(&device_id)
            {
                // The introducer no longer shares any folder with the
                // device, remove the device.
                slogutil::logger(None).info(
                    "Removing device as introducer no longer shares any folders with that device",
                    &[
                        go::attr!("device", device_id.to_string()),
                        go::attr!("introducer", introduced_by.to_string()),
                    ],
                );
                changed = true;
                devices.remove(&device_id);
            }
        }

        (folders, devices, changed)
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
        let has_tokens = !cc_device_infos.remote.encryption_password_token.is_empty()
            || !cc_device_infos.local.encryption_password_token.is_empty();
        let Some(mut cfg) = cfg else {
            let default_path_fs = fs::new_filesystem(
                &default_folder_cfg.filesystem_type.to_fs(),
                &default_folder_cfg.path,
                &[],
            );
            let mut path_alternatives: Vec<String> = Vec::new();
            let alt = fs::sanitize_path(&folder.label);
            if !alt.is_empty() {
                path_alternatives.push(alt);
            }
            let alt = fs::sanitize_path(&folder.id);
            if !alt.is_empty() {
                path_alternatives.push(alt);
            }
            if path_alternatives.is_empty() {
                slogutil::logger(Some(&self.sl)).error(
                    "Failed to auto-accept folder due to lack of path alternatives",
                    &[folder.log_attr(), device_id.log_attr()],
                );
                return None;
            }
            for path in &path_alternatives {
                // Make sure the folder path doesn't already exist.
                match default_path_fs.lstat(path) {
                    Err(err) if fs::is_not_exist(&err) => {}
                    _ => continue,
                }

                // Attempt to create it to make sure it does, now.
                let full_path = go::filepath::join(&[default_folder_cfg.path.as_str(), path]);
                if let Err(err) = default_path_fs.mkdir_all(path, fs::MODE_PERM) {
                    slogutil::logger(Some(&self.sl)).error(
                        "Failed to create path for auto-accepted folder",
                        &[
                            folder.log_attr(),
                            slogutil::file_path(&full_path),
                            slogutil::error(err),
                        ],
                    );
                    continue;
                }

                let mut fcfg = new_folder_configuration(
                    &*self.cfg,
                    &folder.id,
                    &folder.label,
                    default_folder_cfg.filesystem_type.clone(),
                    &full_path,
                );
                fcfg.devices.push(config::FolderDeviceConfiguration {
                    device_id,
                    ..Default::default()
                });

                if has_tokens {
                    fcfg.r#type = config::FOLDER_TYPE_RECEIVE_ENCRYPTED;
                    // Override the user-configured defaults, as normally done by the GUI
                    fcfg.fs_watcher_enabled = false;
                    if fcfg.rescan_interval_s != 0 {
                        let min_rescan_interval = 3600 * 24;
                        if fcfg.rescan_interval_s < min_rescan_interval {
                            fcfg.rescan_interval_s = min_rescan_interval;
                        }
                    }
                    fcfg.versioning.reset();
                    // Other necessary settings are ensured by FolderConfiguration itself
                } else {
                    fcfg.ignore_patterns = self.cfg.default_ignores().lines.clone();
                }

                slogutil::logger(Some(&self.sl)).info(
                    "Auto-accepted folder",
                    &[fcfg.log_attr(), slogutil::file_path(&fcfg.path)],
                );
                return Some(fcfg);
            }
            slogutil::logger(Some(&self.sl)).error(
                "Failed to auto-accept folder due to path conflict",
                &[folder.log_attr(), device_id.log_attr()],
            );
            return None;
        };

        if cfg.device_ids().contains(&device_id) {
            // Already shared nothing todo.
            return None;
        }
        if cfg.r#type == config::FOLDER_TYPE_RECEIVE_ENCRYPTED {
            if !has_tokens {
                slogutil::logger(Some(&self.sl)).info(
                    "Failed to auto-accept device on existing folder as the remote wants to send us unencrypted data, but the folder type is receive-encrypted",
                    &[folder.log_attr(), device_id.log_attr()],
                );
                return None;
            }
        } else if has_tokens {
            slogutil::logger(Some(&self.sl)).info(
                "Failed to auto-accept device on existing folder as the remote wants to send us encrypted data, but the folder type is not receive-encrypted",
                &[folder.log_attr(), device_id.log_attr()],
            );
            return None;
        }
        cfg.devices.push(config::FolderDeviceConfiguration {
            device_id,
            ..Default::default()
        });
        slogutil::logger(Some(&self.sl)).info(
            "Shared folder due to auto-accept",
            &[folder.log_attr(), device_id.log_attr()],
        );
        Some(cfg)
    }

    pub(crate) fn introduce_device(
        &self,
        device: &protocol::Device,
        introducer_cfg: &config::DeviceConfiguration,
    ) -> config::DeviceConfiguration {
        let mut addresses = vec!["dynamic".to_string()];
        for addr in &device.addresses {
            if addr != "dynamic" {
                addresses.push(addr.clone());
            }
        }

        slogutil::logger(Some(&self.sl)).info(
            "Adding device to config (vouched for by introducer)",
            &[
                device.id.log_attr(),
                go::attr!("introducer", introducer_cfg.device_id.short().to_string()),
            ],
        );
        let mut new_device_cfg = self.cfg.default_device();
        new_device_cfg.device_id = device.id;
        new_device_cfg.name = device.name.clone();
        new_device_cfg.compression = introducer_cfg.compression;
        new_device_cfg.addresses = addresses;
        new_device_cfg.cert_name = device.cert_name.clone();
        new_device_cfg.introduced_by = introducer_cfg.device_id;

        // The introducers' introducers are also our introducers.
        if device.introducer {
            slogutil::logger(Some(&self.sl))
                .info("Device is now also an introducer", &[device.id.log_attr()]);
            new_device_cfg.introducer = true;
            new_device_cfg.skip_introduction_removals = device.skip_introduction_removals;
        }

        new_device_cfg
    }

    pub(crate) fn recheck_file(
        &self,
        device_id: DeviceID,
        folder: &str,
        name: &str,
        offset: i64,
        hash: &[u8],
    ) {
        let dbg = slogutil::adapter(Some(&self.sl));
        let cf = match crate::Model::current_folder_file(self, folder, name) {
            Err(err) => {
                dbg.debugf(format_args!(
                    "{} recheckFile: {}: {} / {}: current file error: {}",
                    self,
                    device_id,
                    go::strconv::quote(folder),
                    go::strconv::quote(name),
                    err
                ));
                return;
            }
            Ok(None) => {
                dbg.debugf(format_args!(
                    "{} recheckFile: {}: {} / {}: no current file",
                    self,
                    device_id,
                    go::strconv::quote(folder),
                    go::strconv::quote(name)
                ));
                return;
            }
            Ok(Some(cf)) => cf,
        };

        if cf.is_deleted() || cf.is_invalid() || cf.is_symlink() || cf.is_directory() {
            dbg.debugf(format_args!(
                "{} recheckFile: {}: {} / {}: not a regular file",
                self,
                device_id,
                go::strconv::quote(folder),
                go::strconv::quote(name)
            ));
            return;
        }

        let block_index = offset / cf.block_size();
        if block_index >= cf.blocks.len() as i64 {
            dbg.debugf(format_args!(
                "{} recheckFile: {}: {} / {} i={}: block index too far",
                self,
                device_id,
                go::strconv::quote(folder),
                go::strconv::quote(name),
                block_index
            ));
            return;
        }

        let block = &cf.blocks[block_index as usize];

        // Seems to want a different version of the file, whatever.
        if block.hash != hash {
            dbg.debugf(format_args!(
                "{} recheckFile: {}: {} / {} i={}: hash mismatch {} != {}",
                self,
                device_id,
                go::strconv::quote(folder),
                go::strconv::quote(name),
                block_index,
                hex(&block.hash),
                hex(hash)
            ));
            return;
        }

        // The hashes provided part of the request match what we expect to find according
        // to what we have in the database, yet the content we've read off the filesystem doesn't
        // Something is fishy, invalidate the file and rescan it.
        // The file will temporarily become invalid, which is ok as the content is messed up.
        let runner = {
            let _st = self.mut_.read();
            self.folder_runners.get(&folder.to_string())
        };
        let Some(runner) = runner else {
            dbg.debugf(format_args!(
                "{} recheckFile: {}: {} / {}: Folder stopped before rescan could be scheduled",
                self,
                device_id,
                go::strconv::quote(folder),
                go::strconv::quote(name)
            ));
            return;
        };

        runner.schedule_force_rescan(name);

        dbg.debugf(format_args!(
            "{} recheckFile: {}: {} / {}",
            self,
            device_id,
            go::strconv::quote(folder),
            go::strconv::quote(name)
        ));
    }

    pub(crate) fn set_ignores_cfg(
        &self,
        cfg: &config::FolderConfiguration,
        content: &[String],
    ) -> Result<(), Error> {
        let matcher = ignore::new(cfg.filesystem(&[]), Vec::new());
        matcher.parse_memory(content)?;
        let id = cfg.id.clone();
        let content = content.to_vec();
        let w = self
            .cfg
            .modify(Box::new(move |c: &mut config::Configuration| {
                for folder in c.folders.iter_mut() {
                    if folder.id == id {
                        folder.ignore_patterns = content.clone();
                    }
                }
            }))?;
        w.wait();
        Ok(())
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
        // Slice of actions to take on connections after releasing the main
        // mutex. We do this so that we do not perform blocking network actions
        // inside the loop, and also to avoid a possible deadlock with calling
        // Start() on connections that are already executing a Close() with a
        // callback into the model...
        let mut post_lock_actions: Vec<Box<dyn FnOnce() + '_>> = Vec::new();

        {
            let mut st = self.mut_.write();

            let device_conn_ids: Vec<(DeviceID, Vec<String>)> = st
                .device_conn_ids
                .iter()
                .map(|(device_id, conn_ids)| (*device_id, conn_ids.clone()))
                .collect();
            for (device_id, conn_ids) in device_conn_ids {
                if st.promoted_conn_id.get(&device_id) != Some(&conn_ids[0]) {
                    // The previously promoted connection is not the current
                    // primary; we should promote the primary connection to be the
                    // index handling one. We do this by sending a ClusterConfig on
                    // it, which will cause the other side to start sending us index
                    // messages there. (On our side, we manage index handlers based
                    // on where we get ClusterConfigs from the peer.)
                    let conn = st.connections[&conn_ids[0]].clone();
                    slogutil::adapter(Some(&self.sl)).debugf(format_args!(
                        "Promoting connection to {} at {}",
                        device_id.short(),
                        conn.string()
                    ));
                    post_lock_actions.push(Box::new(move || {
                        if conn.statistics().started_at.is_zero() {
                            conn.start();
                        }
                        self.send_cluster_config_to(&conn);
                    }));
                    st.promoted_conn_id.insert(device_id, conn_ids[0].clone());
                }

                // Make sure any other new connections also get started, and that
                // they get a secondary-marked ClusterConfig.
                for conn_id in &conn_ids[1..] {
                    let conn = st.connections[conn_id].clone();
                    if conn.statistics().started_at.is_zero() {
                        post_lock_actions.push(Box::new(move || {
                            conn.start();
                            let _cc = self.cc_mut.lock();
                            let (_, passwords) = self.generate_cluster_config(device_id);
                            conn.cluster_config(
                                protocol::ClusterConfig {
                                    secondary: true,
                                    ..Default::default()
                                },
                                &passwords,
                            );
                        }));
                    }
                }
            }
        }

        for action in post_lock_actions {
            action();
        }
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
        let st = self.mut_.read();

        let conn_ids = st.device_conn_ids.get(&device_id)?;

        // If there is an entry in deviceConns, it always contains at least one
        // connection.
        let mut conn_id = &conn_ids[0];
        if conn_ids.len() > 1 {
            // Pick a random connection of the non-primary ones
            let idx = rand::intn(conn_ids.len() as i64 - 1) + 1;
            conn_id = &conn_ids[idx as usize];
        }

        st.connections.get(conn_id).cloned()
    }

    pub(crate) fn num_hashers(&self, folder: &str) -> i64 {
        let folder_cfg = self
            .mut_
            .read()
            .folder_cfgs
            .get(folder)
            .cloned()
            .unwrap_or_default();

        if folder_cfg.hashers > 0 {
            // Specific value set in the config, use that.
            return folder_cfg.hashers;
        }

        // Go's runtime.GOMAXPROCS(-1), which defaults to the number of CPUs.
        let num_cpus = std::thread::available_parallelism().map_or(1, |n| n.get() as i64);
        if build::IS_WINDOWS || build::IS_IOS || build::IS_ANDROID {
            // Use a quarter of the CPU cores on interactive or constrained OSes
            (num_cpus / 4).max(1)
        } else {
            // Otherwise use up to half
            (num_cpus / 2).max(1)
        }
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
        let mut message = protocol::ClusterConfig::default();
        let folders = self.cfg.folder_list();
        let mut passwords: HashMap<String, String> = HashMap::with_capacity(folders.len());
        for folder_cfg in &folders {
            if !folder_cfg.shared_with(device) {
                continue;
            }

            let encryption_token = st.folder_encryption_password_tokens.get(&folder_cfg.id);
            if folder_cfg.r#type == config::FOLDER_TYPE_RECEIVE_ENCRYPTED
                && encryption_token.is_none()
            {
                // We haven't gotten a token for us yet and without one the other
                // side can't validate us - pretend we don't have the folder yet.
                continue;
            }

            let mut protocol_folder = protocol::Folder {
                id: folder_cfg.id.clone(),
                label: folder_cfg.label.clone(),
                ..Default::default()
            };

            // Even if we aren't paused, if we haven't started the folder yet
            // pretend we are. Otherwise the remote might get confused about
            // the missing index info (and drop all the info). We will send
            // another cluster config once the folder is started.
            let running = self.folder_runners.get(&folder_cfg.id).is_some();
            if folder_cfg.paused || !running {
                protocol_folder.stop_reason = protocol::FOLDER_STOP_REASON_PAUSED;
            }

            for folder_device in &folder_cfg.devices {
                let device_cfg = self.cfg.device(folder_device.device_id).unwrap_or_default();

                let mut protocol_device = protocol::Device {
                    id: device_cfg.device_id,
                    name: device_cfg.name.clone(),
                    addresses: device_cfg.addresses.clone(),
                    compression: device_cfg.compression.to_protocol(),
                    cert_name: device_cfg.cert_name.clone(),
                    introducer: device_cfg.introducer,
                    ..Default::default()
                };

                if let Some(token) = encryption_token
                    && device_cfg.device_id == self.id
                {
                    protocol_device.encryption_password_token = token.clone();
                } else if !folder_device.encryption_password.is_empty() {
                    // For encrypted/untrusted devices we send the encryption
                    // token and prepare the password. We do not send any
                    // information about untrusted devices to _other_ devices,
                    // as they are not normal peers sharing the folder and we
                    // don't want things like the introducer features to kick in
                    // for them.
                    if folder_device.device_id == device {
                        protocol_device.encryption_password_token = protocol::password_token(
                            &self.key_gen,
                            &folder_cfg.id,
                            &folder_device.encryption_password,
                        );
                        passwords.insert(
                            folder_cfg.id.clone(),
                            folder_device.encryption_password.clone(),
                        );
                    } else {
                        continue;
                    }
                }

                let db_device = if device_cfg.device_id == self.id {
                    protocol::LOCAL_DEVICE_ID
                } else {
                    device_cfg.device_id
                };
                protocol_device.index_id = self
                    .sdb
                    .get_index_id(&folder_cfg.id, db_device)
                    .unwrap_or_default();
                protocol_device.max_sequence = self
                    .sdb
                    .get_device_sequence(&folder_cfg.id, db_device)
                    .unwrap_or_default();

                protocol_folder.devices.push(protocol_device);
            }

            message.folders.push(protocol_folder);
        }

        (message, passwords)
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
        let mut availabilities = Vec::new();
        let Ok(devs) = self.sdb.get_global_availability(&cfg.id, &file.name) else {
            return Vec::new();
        };
        for device in devs {
            let Some(states) = st.remote_folder_states.get(&device) else {
                continue;
            };
            if states.get(&cfg.id).copied().unwrap_or_default() != crate::REMOTE_FOLDER_VALID {
                continue;
            }
            if st.device_conn_ids.contains_key(&device) {
                availabilities.push(Availability {
                    id: device,
                    from_temporary: false,
                });
            }
        }
        availabilities
    }

    pub(crate) fn block_availability_from_temporary_r_locked(
        &self,
        st: &ModelState,
        cfg: &config::FolderConfiguration,
        file: &FileInfo,
        block: &BlockInfo,
    ) -> Vec<Availability> {
        let mut availabilities = Vec::new();
        for device in &cfg.devices {
            // Go calls Has on a nil *deviceDownloadState, which is false.
            let has = st.device_downloads.get(&device.device_id).is_some_and(|d| {
                d.has(
                    &cfg.id,
                    &file.name,
                    &file.version,
                    block.offset / file.block_size(),
                )
            });
            if has {
                availabilities.push(Availability {
                    id: device.device_id,
                    from_temporary: true,
                });
            }
        }
        availabilities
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
        let l = slogutil::logger(Some(&self.sl));
        let dbg = slogutil::adapter(Some(&self.sl));
        let mut removed_pending_folders: Vec<HashMap<String, String>> = Vec::new();
        let pending_folders = match self.observed.pending_folders() {
            Ok(pending) => pending,
            Err(err) => {
                const MSG: &str = "Could not iterate through pending folder entries for cleanup";
                l.warn(MSG, &[slogutil::error(err)]);
                self.ev_logger
                    .log(events::FAILURE, events::data(MSG.to_string()));
                // Continue with pending devices below, loop is skipped.
                HashMap::new()
            }
        };
        for (folder_id, pf) in &pending_folders {
            if removed_folders.contains(folder_id) {
                // Forget pending folder device associations for recently removed
                // folders as well, assuming the folder is no longer of interest
                // at all (but might become pending again).
                dbg.debugf(format_args!(
                    "Discarding pending removed folder {} from all devices",
                    folder_id
                ));
                if let Err(err) = self.observed.remove_pending_folder(folder_id) {
                    const MSG: &str = "Failed to remove pending folder entry";
                    l.warn(MSG, &[go::attr!("folder", folder_id), slogutil::error(err)]);
                    self.ev_logger
                        .log(events::FAILURE, events::data(MSG.to_string()));
                } else {
                    removed_pending_folders
                        .push(HashMap::from([("folderID".to_string(), folder_id.clone())]));
                }
                continue;
            }
            for device_id in pf.offered_by.keys() {
                // Go's goto removeFolderForDevice.
                let remove_folder_for_device = match existing_devices.get(device_id) {
                    None => {
                        dbg.debugf(format_args!(
                            "Discarding pending folder {} from unknown device {}",
                            folder_id, device_id
                        ));
                        true
                    }
                    Some(dev) if dev.ignored_folder(folder_id) => {
                        dbg.debugf(format_args!(
                            "Discarding now ignored pending folder {} for device {}",
                            folder_id, device_id
                        ));
                        true
                    }
                    Some(_) => match existing_folders.get(folder_id) {
                        Some(folder_cfg) if folder_cfg.shared_with(*device_id) => {
                            dbg.debugf(format_args!(
                                "Discarding now shared pending folder {} for device {}",
                                folder_id, device_id
                            ));
                            true
                        }
                        _ => false,
                    },
                };
                if !remove_folder_for_device {
                    continue;
                }
                if let Err(err) = self
                    .observed
                    .remove_pending_folder_for_device(folder_id, *device_id)
                {
                    const MSG: &str = "Failed to remove pending folder-device entry";
                    l.warn(
                        MSG,
                        &[
                            go::attr!("folder", folder_id),
                            device_id.log_attr(),
                            slogutil::error(err),
                        ],
                    );
                    self.ev_logger
                        .log(events::FAILURE, events::data(MSG.to_string()));
                    continue;
                }
                removed_pending_folders.push(HashMap::from([
                    ("folderID".to_string(), folder_id.clone()),
                    ("deviceID".to_string(), device_id.to_string()),
                ]));
            }
        }
        if !removed_pending_folders.is_empty() {
            self.ev_logger.log(
                events::PENDING_FOLDERS_CHANGED,
                events::data(serde_json::json!({
                    "removed": removed_pending_folders,
                })),
            );
        }

        let mut removed_pending_devices: Vec<HashMap<String, String>> = Vec::new();
        let pending_devices = match self.observed.pending_devices() {
            Ok(pending) => pending,
            Err(err) => {
                const MSG: &str = "Could not iterate through pending device entries for cleanup";
                l.warn(MSG, &[slogutil::error(err)]);
                self.ev_logger
                    .log(events::FAILURE, events::data(MSG.to_string()));
                return;
            }
        };
        for device_id in pending_devices.keys() {
            // Go's goto removeDevice.
            if ignored_devices.0.contains(device_id) {
                dbg.debugf(format_args!(
                    "Discarding now ignored pending device {}",
                    device_id
                ));
            } else if existing_devices.contains_key(device_id) {
                dbg.debugf(format_args!(
                    "Discarding now added pending device {}",
                    device_id
                ));
            } else {
                continue;
            }
            if let Err(err) = self.observed.remove_pending_device(*device_id) {
                const MSG: &str = "Failed to remove pending device entry";
                l.warn(MSG, &[slogutil::error(err)]);
                self.ev_logger
                    .log(events::FAILURE, events::data(MSG.to_string()));
                continue;
            }
            removed_pending_devices.push(HashMap::from([(
                "deviceID".to_string(),
                device_id.to_string(),
            )]));
        }
        if !removed_pending_devices.is_empty() {
            self.ev_logger.log(
                events::PENDING_DEVICES_CHANGED,
                events::data(serde_json::json!({
                    "removed": removed_pending_devices,
                })),
            );
        }
    }

    /// checkFolderRunningRLocked returns nil if the folder is up and running and a
    /// descriptive error if not.
    /// Need to hold (read) lock on m.mut when calling this.
    pub(crate) fn check_folder_running_r_locked(
        &self,
        st: &ModelState,
        folder: &str,
    ) -> Result<(), Error> {
        let _ = st;
        if self.folder_runners.get(&folder.to_string()).is_some() {
            return Ok(());
        }

        match self.cfg.folder(folder) {
            None => Err(ERR_FOLDER_MISSING.clone()),
            Some(cfg) if cfg.paused => Err(ERR_FOLDER_PAUSED.clone()),
            Some(_) => Err(ERR_FOLDER_NOT_RUNNING.clone()),
        }
    }

    /// The part of Go's Request after the response buffer is taken: fills
    /// data, or returns the error on which Go's deferred Close runs.
    fn read_request(
        &self,
        device_id: DeviceID,
        folder_cfg: &config::FolderConfiguration,
        req: &protocol::Request,
        data: &mut [u8],
    ) -> Result<(), Error> {
        let dbg = slogutil::adapter(Some(&self.sl));

        // Grab the FS after limiting, as it causes I/O and we want to minimize
        // the race time between the symlink check and the read.

        let folder_fs = folder_cfg.filesystem(&[]);

        if let Err(err) = osutil::traverses_symlink(&*folder_fs, &go::filepath::dir(&req.name)) {
            dbg.debugf(format_args!(
                "{} REQ(in) traversal check: {} - {}: {} / {} o={} s={}",
                self,
                err,
                device_id.short(),
                go::strconv::quote(&req.folder),
                go::strconv::quote(&req.name),
                req.offset,
                req.size
            ));
            return Err(protocol::ERR_NO_SUCH_FILE.clone());
        }

        // Only check temp files if the flag is set, and if we are set to advertise
        // the temp indexes.
        if req.from_temporary {
            let temp_fn = fs::temp_name(&req.name);

            match folder_fs.lstat(&temp_fn) {
                Ok(info) if info.is_regular() => {}
                other => {
                    // Reject reads for anything that doesn't exist or is something
                    // other than a regular file.
                    dbg.debugf(format_args!(
                        "{} REQ(in) failed stating temp file ({}): {}: {} / {} o={} s={}",
                        self,
                        nil_or(other.err()),
                        device_id.short(),
                        go::strconv::quote(&req.folder),
                        go::strconv::quote(&req.name),
                        req.offset,
                        req.size
                    ));
                    return Err(protocol::ERR_NO_SUCH_FILE.clone());
                }
            }
            let (_, err) = read_offset_into_buf(&folder_fs, &temp_fn, req.offset, data);
            if err.is_none() && scanner::validate(data, &req.hash) {
                return Ok(());
            }
            // Fall through to reading from a non-temp file, just in case the temp
            // file has finished downloading.
        }

        match folder_fs.lstat(&req.name) {
            Ok(info) if info.is_regular() => {}
            other => {
                // Reject reads for anything that doesn't exist or is something
                // other than a regular file.
                dbg.debugf(format_args!(
                    "{} REQ(in) failed stating file ({}): {}: {} / {} o={} s={}",
                    self,
                    nil_or(other.err()),
                    device_id.short(),
                    go::strconv::quote(&req.folder),
                    go::strconv::quote(&req.name),
                    req.offset,
                    req.size
                ));
                return Err(protocol::ERR_NO_SUCH_FILE.clone());
            }
        }

        let (n, err) = read_offset_into_buf(&folder_fs, &req.name, req.offset, data);
        match err {
            Some(err) if fs::is_not_exist(&err) => {
                dbg.debugf(format_args!(
                    "{} REQ(in) file doesn't exist: {}: {} / {} o={} s={}",
                    self,
                    device_id.short(),
                    go::strconv::quote(&req.folder),
                    go::strconv::quote(&req.name),
                    req.offset,
                    req.size
                ));
                return Err(protocol::ERR_NO_SUCH_FILE.clone());
            }
            Some(err) if errors::is(&err, &errors::EOF) => {
                // Read beyond end of file. This might indicate a problem, or it
                // might be a short block that gets padded when read for encrypted
                // folders. We ignore the error and let the hash validation in the
                // next step take care of it, by only hashing the part we actually
                // managed to read.
            }
            Some(err) => {
                dbg.debugf(format_args!(
                    "{} REQ(in) failed reading file ({}): {}: {} / {} o={} s={}",
                    self,
                    err,
                    device_id.short(),
                    go::strconv::quote(&req.folder),
                    go::strconv::quote(&req.name),
                    req.offset,
                    req.size
                ));
                return Err(protocol::ERR_GENERIC.clone());
            }
            None => {}
        }

        if folder_cfg.r#type != config::FOLDER_TYPE_RECEIVE_ENCRYPTED
            && !scanner::validate(&data[..n], &req.hash)
        {
            self.recheck_file(device_id, &req.folder, &req.name, req.offset, &req.hash);
            dbg.debugf(format_args!(
                "{} REQ(in) failed validating data: {}: {} / {} o={} s={}",
                self,
                device_id.short(),
                go::strconv::quote(&req.folder),
                go::strconv::quote(&req.name),
                req.offset,
                req.size
            ));
            return Err(protocol::ERR_NO_SUCH_FILE.clone());
        }

        Ok(())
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
        if self.global_bytes == 0 {
            self.completion_pct = 100.0;
        } else {
            let need_ratio = self.need_bytes as f64 / self.global_bytes as f64;
            self.completion_pct = 100.0 * (1.0 - need_ratio);
        }

        // If the completion is 100% but there are deletes we need to handle,
        // drop it down a notch. Hack for consumers that look only at the
        // percentage (our own GUI does the same calculation as here on its own
        // and needs the same fixup).
        if self.need_bytes == 0 && self.need_deletes > 0 {
            self.completion_pct = 95.0; // chosen by fair dice roll
        }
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
    let multi = semaphore::MultiSemaphore(limiters);
    multi.take(size);

    let res = new_request_response(size);

    // Go's goroutine holds the response to Wait on it; this one holds only
    // the closed channel, so the caller keeps the response unshared and can
    // fill its buffer.
    let closed = res.closed.chan().clone();
    std::thread::Builder::new()
        .name("model.limitedRequestResponse".to_string())
        .spawn(move || {
            let _ = closed.recv();
            multi.give(size);
        })
        .expect("spawn request response waiter");

    res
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
        for folder in &to.folders {
            if let Err(err) = ignore::new(folder.filesystem(&[]), Vec::new())
                .parse_memory(&folder.ignore_patterns)
            {
                return Err(go::errorf!(err.clone(); "folder {} ignores: {}", folder.id, err));
            }
        }
        let to_folders = to.folder_map();
        for from in &from.folders {
            if let Some(to) = to_folders.get(&from.id)
                && from.r#type != to.r#type
                && (from.r#type == config::FOLDER_TYPE_RECEIVE_ENCRYPTED
                    || to.r#type == config::FOLDER_TYPE_RECEIVE_ENCRYPTED)
            {
                return Err(errors::new(
                    "folder type must not be changed from/to receive-encrypted",
                ));
            }
        }

        // Verify that any requested versioning is possible to construct, or we
        // will panic later when starting the folder.
        for to in &to.folders {
            if !to.versioning.r#type.is_empty() {
                versioner::new(to)?;
            }
        }
        Ok(())
    }
}

impl config::Committer for ModelImpl {
    fn commit_configuration(&self, from: config::Configuration, to: config::Configuration) -> bool {
        // TODO: This should not use reflect, and should take more care to try to handle stuff without restart.

        // Delay processing config changes until after the initial setup
        self.started.wait();

        // Go through the folder configs and figure out if we need to restart or not.

        let l = slogutil::logger(Some(&self.sl));

        // Tracks devices affected by any configuration change to resend ClusterConfig.
        let mut cluster_config_devices = DeviceIDSet::default();
        let mut close_devices: Vec<DeviceID> = Vec::with_capacity(to.devices.len());

        let from_folders = map_folders(&from.folders);
        let to_folders = map_folders(&to.folders);
        for (folder_id, cfg) in &to_folders {
            if !from_folders.contains_key(folder_id) {
                // A folder was added.
                if cfg.paused {
                    l.info("Paused folder", &[cfg.log_attr()]);
                } else {
                    l.info("Adding folder", &[cfg.log_attr()]);
                    if let Err(err) = self.new_folder(cfg.clone()) {
                        self.fatal(err);
                        return true;
                    }
                }
                cluster_config_devices.add(&cfg.device_ids());
            }
        }

        let mut removed_folders: HashSet<String> = HashSet::new();
        for (folder_id, from_cfg) in &from_folders {
            let Some(to_cfg) = to_folders.get(folder_id) else {
                // The folder was removed.
                self.remove_folder(from_cfg);
                cluster_config_devices.add(&from_cfg.device_ids());
                removed_folders.insert(from_cfg.id.clone());
                continue;
            };

            if from_cfg.paused && to_cfg.paused {
                continue;
            }

            // This folder exists on both sides. Settings might have changed.
            // Check if anything differs that requires a restart.
            if from_cfg.requires_restart_only() != to_cfg.requires_restart_only() {
                if let Err(err) = self.restart_folder(from_cfg, to_cfg) {
                    self.fatal(err);
                    return true;
                }
                cluster_config_devices.add(&from_cfg.device_ids());
                if to_cfg.r#type != config::FOLDER_TYPE_RECEIVE_ENCRYPTED {
                    cluster_config_devices.add(&to_cfg.device_ids());
                } else {
                    // If we don't have the encryption token yet, we need to drop
                    // the connection to make the remote re-send the cluster-config
                    // and with it the token.
                    let ok = self
                        .mut_
                        .read()
                        .folder_encryption_password_tokens
                        .contains_key(&to_cfg.id);
                    if !ok {
                        close_devices.extend(to_cfg.device_ids());
                    } else {
                        cluster_config_devices.add(&to_cfg.device_ids());
                    }
                }
            }

            // Emit the folder pause/resume event
            if from_cfg.paused != to_cfg.paused {
                let event_type = if to_cfg.paused {
                    events::FOLDER_PAUSED
                } else {
                    events::FOLDER_RESUMED
                };
                self.ev_logger.log(
                    event_type,
                    events::data(HashMap::from([
                        ("id".to_string(), to_cfg.id.clone()),
                        ("label".to_string(), to_cfg.label.clone()),
                    ])),
                );
            }
        }

        // Pausing a device, unpausing is handled by the connection service.
        let mut from_devices = from.device_map();
        let to_devices = to.device_map();
        for (device_id, to_cfg) in &to_devices {
            let Some(from_cfg) = from_devices.remove(device_id) else {
                let sr = Arc::new(stats::new_device_statistics_reference(db::new_typed(
                    self.sdb.clone(),
                    &format!("devicestats/{}", device_id),
                )));
                self.mut_.write().device_stat_refs.insert(*device_id, sr);
                continue;
            };
            if from_cfg.paused == to_cfg.paused {
                continue;
            }

            if to_cfg.paused {
                l.info("Pausing device", &[device_id.log_attr()]);
                close_devices.push(*device_id);
                self.ev_logger.log(
                    events::DEVICE_PAUSED,
                    events::data(HashMap::from([(
                        "device".to_string(),
                        device_id.to_string(),
                    )])),
                );
            } else {
                // Ignored folder was removed, reconnect to retrigger the prompt.
                if from_cfg.ignored_folders.len() > to_cfg.ignored_folders.len() {
                    close_devices.push(*device_id);
                }

                l.info("Resuming device", &[device_id.log_attr()]);
                self.ev_logger.log(
                    events::DEVICE_RESUMED,
                    events::data(HashMap::from([(
                        "device".to_string(),
                        device_id.to_string(),
                    )])),
                );
            }

            if to_cfg.max_request_kib != from_cfg.max_request_kib {
                let mut st = self.mut_.write();
                self.set_conn_request_limiters_locked(&mut st, to_cfg);
            }
        }

        // Clean up after removed devices
        let mut removed_devices: Vec<DeviceID> = Vec::with_capacity(from_devices.len());
        {
            let mut st = self.mut_.write();
            for device_id in from_devices.keys() {
                st.device_stat_refs.remove(device_id);
                removed_devices.push(*device_id);
                cluster_config_devices.0.remove(device_id);
            }
        }

        {
            let st = self.mut_.read();
            for id in close_devices.iter().chain(removed_devices.iter()) {
                cluster_config_devices.0.remove(id);
                if let Some(conns) = st.device_conn_ids.get(id) {
                    for conn_id in conns {
                        let conn = st.connections[conn_id].clone();
                        std::thread::Builder::new()
                            .name("model.closeConnection".to_string())
                            .spawn(move || conn.close(ERR_DEVICE_PAUSED.clone()))
                            .expect("spawn connection closer");
                    }
                }
            }
        }
        // Generating cluster-configs acquires the mutex.
        self.send_cluster_config(&cluster_config_devices.as_slice());

        let ignored_devices = observed_device_set(&to.ignored_devices);
        self.clean_pending(&to_devices, &to_folders, &ignored_devices, &removed_folders);

        self.global_request_limiter
            .set_capacity(1024 * to.options.max_concurrent_incoming_request_kib());
        self.folder_io_limiter
            .set_capacity(to.options.max_folder_concurrency());

        // Some options don't require restart as those components handle it fine
        // by themselves. Compare the options structs containing only the
        // attributes that require restart and act appropriately.
        if from.options.requires_restart_only() != to.options.requires_restart_only() {
            slogutil::adapter(Some(&self.sl)).debugln(&[
                self as &dyn fmt::Display,
                &"requires restart, options differ",
            ]);
            return false;
        }

        true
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
        let mut req = req;
        if req.size < 0 || req.offset < 0 {
            return Err(protocol::ERR_INVALID.clone());
        }

        let device_id = conn.device_id();
        let dbg = slogutil::adapter(Some(&self.sl));

        let (folder_cfg, folder_ignores) = {
            let st = self.mut_.read();
            (
                st.folder_cfgs.get(&req.folder).cloned(),
                st.folder_ignores.get(&req.folder).cloned(),
            )
        };
        let Some(folder_cfg) = folder_cfg else {
            // The folder might be already unpaused in the config, but not yet
            // in the model.
            dbg.debugf(format_args!(
                "Request from {} for file {} in unstarted folder {}",
                device_id.short(),
                req.name,
                go::strconv::quote(&req.folder)
            ));
            return Err(protocol::ERR_GENERIC.clone());
        };

        if !folder_cfg.shared_with(device_id) {
            slogutil::logger(Some(&self.sl)).warn(
                "Request for file in unshared folder",
                &[
                    go::attr!("folder", &req.folder),
                    device_id.log_attr(),
                    slogutil::file_path(&req.name),
                ],
            );
            return Err(protocol::ERR_GENERIC.clone());
        }
        if folder_cfg.paused {
            dbg.debugf(format_args!(
                "Request from {} for file {} in paused folder {}",
                device_id.short(),
                req.name,
                go::strconv::quote(&req.folder)
            ));
            return Err(protocol::ERR_GENERIC.clone());
        }

        // Make sure the path is valid and in canonical form
        match fs::canonicalize(&req.name) {
            Err(_) => {
                dbg.debugf(format_args!(
                    "Request from {} in folder {} for invalid filename {}",
                    device_id.short(),
                    go::strconv::quote(&req.folder),
                    req.name
                ));
                return Err(protocol::ERR_GENERIC.clone());
            }
            Ok(name) => req.name = name,
        }

        if device_id != protocol::LOCAL_DEVICE_ID {
            dbg.debugf(format_args!(
                "{} REQ(in): {}: {} / {} o={} s={} t={}",
                self,
                device_id.short(),
                go::strconv::quote(&req.folder),
                go::strconv::quote(&req.name),
                req.offset,
                req.size,
                req.from_temporary
            ));
        }

        if fs::is_internal(&req.name) {
            dbg.debugf(format_args!(
                "{} REQ(in) for internal file: {}: {} / {} o={} s={}",
                self,
                device_id.short(),
                go::strconv::quote(&req.folder),
                go::strconv::quote(&req.name),
                req.offset,
                req.size
            ));
            return Err(protocol::ERR_INVALID.clone());
        }

        if folder_ignores.is_some_and(|ignores| ignores.match_(&req.name).is_ignored()) {
            dbg.debugf(format_args!(
                "{} REQ(in) for ignored file: {}: {} / {} o={} s={}",
                self,
                device_id.short(),
                go::strconv::quote(&req.folder),
                go::strconv::quote(&req.name),
                req.offset,
                req.size
            ));
            return Err(protocol::ERR_INVALID.clone());
        }

        // Restrict parallel requests by connection/device

        let limiter = self
            .mut_
            .read()
            .conn_request_limiters
            .get(&device_id)
            .cloned();

        // The requestResponse releases the bytes to the buffer pool and the
        // limiters when its Close method is called.
        let mut res = new_limited_request_response(
            req.size,
            vec![limiter, Some(self.global_request_limiter.clone())],
        );

        let data = &mut Arc::get_mut(&mut res)
            .expect("a new request response is not shared")
            .data;
        match self.read_request(device_id, &folder_cfg, &req, data) {
            Ok(()) => Ok(res),
            Err(err) => {
                // Close it ourselves if it isn't returned due to an error
                protocol::RequestResponse::close(&*res);
                Err(err)
            }
        }
    }

    fn cluster_config(
        &self,
        conn: &Arc<dyn Connection>,
        cm: protocol::ClusterConfig,
    ) -> Result<(), Error> {
        let device_id = conn.device_id();
        let dbg = slogutil::adapter(Some(&self.sl));

        if cm.secondary {
            // No handling of secondary connection ClusterConfigs; they merely
            // indicate the connection is ready to start.
            dbg.debugf(format_args!(
                "Skipping secondary ClusterConfig from {} at {}",
                device_id.short(),
                conn.string()
            ));
            return Ok(());
        }

        // Check the peer device's announced folders against our own. Emits events
        // for folders that we don't expect (unknown or not shared).
        // Also, collect a list of folders we do share, and if he's interested in
        // temporary indexes, subscribe the connection.

        dbg.debugf(format_args!(
            "Handling ClusterConfig from {} at {}",
            device_id.short(),
            conn.string()
        ));
        let index_handler_registry = self.ensure_index_handler(conn);

        let Some(device_cfg) = self.cfg.device(device_id) else {
            dbg.debugf(format_args!(
                "Device {} disappeared from config while processing cluster-config",
                device_id.short()
            ));
            return Err(ERR_DEVICE_UNKNOWN.clone());
        };

        // Assemble the device information from the connected device about
        // themselves and us for all folders.
        let mut cc_device_infos: HashMap<String, Arc<ClusterConfigDeviceInfo>> =
            HashMap::with_capacity(cm.folders.len());
        for folder in &cm.folders {
            let mut info = ClusterConfigDeviceInfo::default();
            for dev in &folder.devices {
                if dev.id == self.id {
                    info.local = dev.clone();
                } else if dev.id == device_id {
                    info.remote = dev.clone();
                }
                if info.local.id != protocol::EMPTY_DEVICE_ID
                    && info.remote.id != protocol::EMPTY_DEVICE_ID
                {
                    break;
                }
            }
            if info.remote.id == protocol::EMPTY_DEVICE_ID {
                slogutil::logger(Some(&self.sl)).warn(
                    "Device sent cluster-config without the device info for the remote",
                    &[folder.log_attr(), device_id.log_attr()],
                );
                return Err(ERR_MISSING_REMOTE_IN_CLUSTER_CONFIG.clone());
            }
            if info.local.id == protocol::EMPTY_DEVICE_ID {
                slogutil::logger(Some(&self.sl)).warn(
                    "Device sent cluster-config without the device info for us locally",
                    &[folder.log_attr(), device_id.log_attr()],
                );
                return Err(ERR_MISSING_LOCAL_IN_CLUSTER_CONFIG.clone());
            }
            cc_device_infos.insert(folder.id.clone(), Arc::new(info));
        }

        // Go looks at one (random) folder's info only.
        if let Some(info) = cc_device_infos.values().next()
            && device_cfg.introducer
            && info.local.introducer
        {
            slogutil::logger(Some(&self.sl)).error(
                "Remote is an introducer to us, and we are to them - only one should be introducer to the other, see https://docs.syncthing.net/users/introducer.html",
                &[device_cfg.device_id.log_attr()],
            );
        }

        // Needs to happen outside of the mut, as can cause CommitConfiguration
        if device_cfg.auto_accept_folders {
            let me = self.me();
            let folders = cm.folders.clone();
            let infos = cc_device_infos.clone();
            let w = self
                .cfg
                .modify(Box::new(move |cfg: &mut config::Configuration| {
                    let mut changed_fcfg: HashMap<String, config::FolderConfiguration> =
                        HashMap::new();
                    let have_fcfg = cfg.folder_map();
                    for folder in &folders {
                        let from = have_fcfg.get(&folder.id).cloned();
                        if let Some(to) = me.handle_auto_accepts(
                            device_id,
                            folder,
                            &infos[&folder.id],
                            from,
                            &cfg.defaults.folder,
                        ) {
                            changed_fcfg.insert(folder.id.clone(), to);
                        }
                    }
                    if changed_fcfg.is_empty() {
                        return;
                    }
                    for folder in cfg.folders.iter_mut() {
                        if let Some(fcfg) = changed_fcfg.remove(&folder.id) {
                            *folder = fcfg;
                        }
                    }
                    for (_, fcfg) in changed_fcfg {
                        cfg.folders.push(fcfg);
                    }
                }));
            // Need to wait for the waiter, as this calls CommitConfiguration,
            // which sets up the folder and as we return from this call,
            // ClusterConfig starts poking at m.folderFiles and other things
            // that might not exist until the config is committed.
            if let Ok(w) = w {
                w.wait();
            }
        }

        let (temp_index_folders, states, err) = self.cc_handle_folders(
            &cm.folders,
            &device_cfg,
            &cc_device_infos,
            &index_handler_registry,
        );
        if let Some(err) = err {
            return Err(err);
        }

        self.mut_
            .write()
            .remote_folder_states
            .insert(device_id, states);

        self.ev_logger.log(
            events::CLUSTER_CONFIG_RECEIVED,
            events::data(ClusterConfigReceivedEventData { device: device_id }),
        );

        if !temp_index_folders.is_empty() {
            let conn = {
                let st = self.mut_.read();
                st.device_conn_ids
                    .get(&device_id)
                    .and_then(|conn_ids| st.connections.get(&conn_ids[0]).cloned())
            };
            // In case we've got ClusterConfig, and the connection disappeared
            // from infront of our nose.
            if let Some(conn) = conn {
                self.progress_emitter
                    .temporary_index_subscribe(&conn, temp_index_folders);
            }
        }

        if device_cfg.introducer {
            let me = self.me();
            let cm = cm.clone();
            let _ = self
                .cfg
                .modify(Box::new(move |cfg: &mut config::Configuration| {
                    let (folders, devices, folders_devices, introduced) = me.handle_introductions(
                        &device_cfg,
                        &cm,
                        cfg.folder_map(),
                        cfg.device_map(),
                    );
                    let (folders, devices, deintroduced) =
                        me.handle_deintroductions(&device_cfg, &folders_devices, folders, devices);
                    if !introduced && !deintroduced {
                        return;
                    }
                    cfg.folders = folders.into_values().collect();
                    cfg.devices = devices.into_values().collect();
                }));
        }

        Ok(())
    }

    /// Closed is called when a connection has been closed
    fn closed(&self, conn: &Arc<dyn Connection>, err: Error) {
        let conn_id = conn.connection_id();
        let device_id = conn.device_id();

        let mut st = self.mut_.write();
        let Some(conn) = st.connections.get(&conn_id).cloned() else {
            return;
        };

        let closed = st.closed.remove(&conn_id);
        st.connections.remove(&conn_id);

        let removed_is_primary = st.promoted_conn_id.get(&device_id) == Some(&conn_id);
        let remaining_conns = without(
            st.device_conn_ids
                .get(&device_id)
                .cloned()
                .unwrap_or_default(),
            &conn_id,
        );
        let mut wait = None;
        if removed_is_primary {
            self.progress_emitter.temporary_index_unsubscribe(&conn);
            if let Some(idxh) = self.index_handlers.get(&device_id)
                && idxh.conn.connection_id() == conn_id
            {
                wait = Some(
                    self.index_handlers
                        .remove_and_wait_chan(&device_id, Duration::ZERO),
                );
            }
            self.schedule_connection_promotion();
        }
        if remaining_conns.is_empty() {
            // All device connections closed
            st.device_conn_ids.remove(&device_id);
            st.promoted_conn_id.remove(&device_id);
            st.conn_request_limiters.remove(&device_id);
            st.hello_messages.remove(&device_id);
            st.remote_folder_states.remove(&device_id);
            st.device_downloads.remove(&device_id);
        } else {
            // Some connections remain
            st.device_conn_ids
                .insert(device_id, remaining_conns.clone());
        }

        if remaining_conns.is_empty() {
            self.ev_logger.log(
                events::DEVICE_DISCONNECTED,
                events::data(HashMap::from([
                    ("id".to_string(), device_id.to_string()),
                    ("error".to_string(), err.to_string()),
                ])),
            );
        }

        drop(st);
        if let Some(wait) = wait {
            let _ = wait.recv();
        }

        {
            let st = self.mut_.read();
            self.device_did_close_r_locked(&st, device_id, go::time::since(conn.established_at()));
        }

        let k = if removed_is_primary {
            "primary"
        } else {
            "secondary"
        };
        slogutil::logger(Some(&self.sl)).info(
            "Lost device connection",
            &[
                go::attr!("kind", k),
                device_id.log_attr(),
                go::attr!("connection", conn.string()),
                slogutil::error(&err),
                go::attr!("remaining", remaining_conns.len() as i64),
            ],
        );

        if let Some(closed) = closed {
            closed.close();
        }
    }

    fn download_progress(
        &self,
        conn: &Arc<dyn Connection>,
        p: protocol::DownloadProgress,
    ) -> Result<(), Error> {
        let device_id = conn.device_id();

        let cfg = self.mut_.read().folder_cfgs.get(&p.folder).cloned();

        if !cfg.is_some_and(|cfg| cfg.shared_with(device_id)) {
            return Ok(());
        }

        let downloads = self.mut_.read().device_downloads.get(&device_id).cloned();
        // Go calls these on a possibly nil *deviceDownloadState, which does
        // nothing and has no block counts.
        let state = match &downloads {
            Some(downloads) => {
                downloads.update(&p.folder, &p.updates);
                downloads.get_block_counts(&p.folder)
            }
            None => HashMap::new(),
        };

        self.ev_logger.log(
            events::REMOTE_DOWNLOAD_PROGRESS,
            events::data(serde_json::json!({
                "device": device_id.to_string(),
                "folder": p.folder,
                "state": state,
            })),
        );

        Ok(())
    }
}

impl Model for ModelImpl {
    fn started(&self) -> Receiver<Infallible> {
        self.started.chan().clone()
    }

    fn add_connection(&self, conn: Arc<dyn Connection>, hello: Hello) -> Receiver<Infallible> {
        let device_id = conn.device_id();
        let Some(device_cfg) = self.cfg.device(device_id) else {
            slogutil::logger(Some(&self.sl))
                .info("Trying to add connection to unknown device", &[]);
            conn.close(ERR_DEVICE_UNKNOWN.clone());
            let closed = Done::new();
            closed.close();
            return closed.chan().clone();
        };

        let conn_id = conn.connection_id();
        let closed = Arc::new(Done::new());

        let mut st = self.mut_.write();

        st.connections.insert(conn_id.clone(), conn.clone());
        st.closed.insert(conn_id.clone(), closed.clone());
        st.hello_messages.insert(device_id, hello.clone());
        st.device_conn_ids
            .entry(device_id)
            .or_default()
            .push(conn_id);
        st.device_downloads
            .entry(device_id)
            .or_insert_with(|| Arc::new(crate::new_device_download_state()));

        let mut event = HashMap::from([
            ("id".to_string(), device_id.to_string()),
            ("deviceName".to_string(), hello.device_name.clone()),
            ("clientName".to_string(), hello.client_name.clone()),
            ("clientVersion".to_string(), hello.client_version.clone()),
            ("type".to_string(), conn.r#type()),
        ]);

        let addr = conn.remote_addr();
        if let Some(addr) = &addr {
            event.insert("addr".to_string(), addr.to_string());
        }

        self.ev_logger
            .log(events::DEVICE_CONNECTED, events::data(event));

        // Go's slog prints a nil net.Addr as <nil>.
        let addr = addr.map_or_else(|| "<nil>".to_string(), |a| a.to_string());
        let n = st.device_conn_ids[&device_id].len();
        if n == 1 {
            slogutil::logger(Some(&self.sl)).info(
                "New device connection",
                &[
                    device_id.log_attr(),
                    slogutil::address(addr),
                    go::slog::group(
                        "remote",
                        vec![
                            go::attr!("name", &hello.device_name),
                            go::attr!("client", &hello.client_name),
                            go::attr!("version", &hello.client_version),
                        ],
                    ),
                ],
            );
        } else {
            slogutil::logger(Some(&self.sl)).info(
                "Additional device connection",
                &[
                    device_id.log_attr(),
                    slogutil::address(addr),
                    go::attr!("count", n as i64 - 1),
                ],
            );
        }

        drop(st);

        if (device_cfg.name.is_empty() || self.cfg.options().overwrite_remote_dev_names)
            && !hello.device_name.is_empty()
        {
            let name = hello.device_name.clone();
            let _ = self
                .cfg
                .modify(Box::new(move |cfg: &mut config::Configuration| {
                    let overwrite = cfg.options.overwrite_remote_dev_names;
                    if let Some(dev) = cfg.devices.iter_mut().find(|d| d.device_id == device_id)
                        && (dev.name.is_empty() || overwrite)
                    {
                        dev.name = name;
                    }
                }));
        }

        self.device_was_seen(device_id);
        self.schedule_connection_promotion();
        closed.chan().clone()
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
        if self.cfg.device(remote_id).is_none() {
            // Go calls String on the net.Addr, which the caller never leaves nil.
            let addr = addr.map(|a| a.to_string()).unwrap_or_default();
            if let Err(err) =
                self.observed
                    .add_or_update_pending_device(remote_id, &hello.device_name, &addr)
            {
                slogutil::logger(Some(&self.sl)).warn(
                    "Failed to persist pending device entry to database",
                    &[slogutil::error(err)],
                );
            }
            self.ev_logger.log(
                events::PENDING_DEVICES_CHANGED,
                events::data(serde_json::json!({
                    "added": [{
                        "deviceID": remote_id.to_string(),
                        "name": hello.device_name,
                        "address": addr,
                    }],
                })),
            );
            // DEPRECATED: Only for backwards compatibility, should be removed.
            self.ev_logger.log(
                events::DEVICE_REJECTED,
                events::data(HashMap::from([
                    ("name".to_string(), hello.device_name.clone()),
                    ("device".to_string(), remote_id.to_string()),
                    ("address".to_string(), addr),
                ])),
            );
            return Err(ERR_DEVICE_UNKNOWN.clone());
        }
        Ok(())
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
        let folders: Vec<String> = self.mut_.read().folder_cfgs.keys().cloned().collect();

        let errors: Arc<Mutex<HashMap<String, Error>>> =
            Arc::new(Mutex::new(HashMap::with_capacity(folders.len())));

        let wg = go::sync::WaitGroup::new();
        wg.add(folders.len() as i64);
        for folder in folders {
            let me = self.me();
            let errors = errors.clone();
            let wg = wg.clone();
            std::thread::Builder::new()
                .name("model.ScanFolders".to_string())
                .spawn(move || {
                    if let Err(err) = me.scan_folder(&folder) {
                        errors.lock().insert(folder, err);
                    }
                    wg.done();
                })
                .expect("spawn folder scan");
        }
        wg.wait();
        std::mem::take(&mut *errors.lock())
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
        // Grab the runner and the file set.

        let runner = {
            let _st = self.mut_.read();
            self.folder_runners.get(&folder.to_string())
        };
        let Some(runner) = runner else {
            return;
        };

        // Run the override, taking updates as if they came from scanning.

        runner.r#override();
    }

    fn revert(&self, folder: &str) {
        // Grab the runner and the file set.

        let runner = {
            let _st = self.mut_.read();
            self.folder_runners.get(&folder.to_string())
        };
        let Some(runner) = runner else {
            return;
        };

        // Run the revert, taking updates as if they came from scanning.

        runner.revert();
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
        let (err, ver) = {
            let st = self.mut_.read();
            (
                self.check_folder_running_r_locked(&st, folder),
                st.folder_versioners.get(folder).cloned().flatten(),
            )
        };
        err?;
        let Some(ver) = ver else {
            return Err(ERR_NO_VERSIONER.clone());
        };

        ver.get_versions()
    }

    fn restore_folder_versions(
        &self,
        folder: &str,
        versions: &HashMap<String, Time>,
    ) -> Result<HashMap<String, Error>, Error> {
        let (err, fcfg, ver) = {
            let st = self.mut_.read();
            (
                self.check_folder_running_r_locked(&st, folder),
                st.folder_cfgs.get(folder).cloned().unwrap_or_default(),
                st.folder_versioners.get(folder).cloned().flatten(),
            )
        };
        err?;
        let Some(ver) = ver else {
            return Err(ERR_NO_VERSIONER.clone());
        };

        let mut restore_errors: HashMap<String, Error> = HashMap::new();

        for (file, version) in versions {
            if let Err(err) = ver.restore(file, *version) {
                restore_errors.insert(file.clone(), err);
            }
        }

        // Trigger scan
        if !fcfg.fs_watcher_enabled {
            let me = self.me();
            let folder = folder.to_string();
            std::thread::Builder::new()
                .name("model.RestoreFolderVersions.scan".to_string())
                .spawn(move || {
                    let _ = me.scan_folder(&folder);
                })
                .expect("spawn folder scan");
        }

        Ok(restore_errors)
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
        let (runner, cfg) = {
            let st = self.mut_.read();
            (
                self.folder_runners.get(&folder.to_string()),
                st.folder_cfgs.get(folder).cloned(),
            )
        };

        let Some(cfg) = cfg else {
            return Err(ERR_FOLDER_MISSING.clone());
        };

        let mut progress: Vec<FileInfo> = Vec::new();
        let mut queued: Vec<FileInfo> = Vec::new();
        let mut rest: Vec<FileInfo> = Vec::new();
        let mut seen: HashSet<String> = HashSet::new();

        let mut p = new_pager(page, perpage);

        if let Some(runner) = runner {
            let (progress_names, queued_names, skipped) = runner.jobs(page, perpage);

            progress = vec![FileInfo::default(); progress_names.len()];
            queued = vec![FileInfo::default(); queued_names.len()];
            seen = HashSet::with_capacity(progress_names.len() + queued_names.len());

            for (i, name) in progress_names.iter().enumerate() {
                if let Ok(Some(f)) = self.sdb.get_global_file(folder, name) {
                    progress[i] = f;
                    seen.insert(name.clone());
                }
            }

            for (i, name) in queued_names.iter().enumerate() {
                if let Ok(Some(f)) = self.sdb.get_global_file(folder, name) {
                    queued[i] = f;
                    seen.insert(name.clone());
                }
            }

            p.get -= seen.len() as i64;
            if p.get == 0 {
                return Ok((progress, queued, Vec::new()));
            }
            p.to_skip -= skipped;
        }

        if p.get > 0 {
            rest = Vec::with_capacity(p.get as usize);
            let (it, err_fn) = self.sdb.all_needed_global_files(
                folder,
                protocol::LOCAL_DEVICE_ID,
                config::PULL_ORDER_ALPHABETIC,
                0,
                0,
            );
            it(&mut |f: FileInfo| {
                if cfg.ignore_delete && f.is_deleted() {
                    return true;
                }

                if p.skip() {
                    return true;
                }
                if !seen.contains(&f.name) {
                    rest.push(f);
                    p.get -= 1;
                }
                p.get != 0
            });
            err_fn()?;
        }

        Ok((progress, queued, rest))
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
        if !self.mut_.read().folder_cfgs.contains_key(folder) {
            return Err(ERR_FOLDER_MISSING.clone());
        }

        let ros = self.sdb.count_receive_only_changed(folder)?;
        if ros.total_items() == 0 {
            return Ok(Vec::new());
        }

        let mut p = new_pager(page, perpage);
        let mut files: Vec<FileInfo> = Vec::with_capacity(perpage.max(0) as usize);

        // This could be made more efficient with a specifically targeted DB
        // call
        let (it, err_fn) = self.sdb.all_local_files(folder, protocol::LOCAL_DEVICE_ID);
        it(&mut |f: FileInfo| {
            if !f.is_receive_only_changed() {
                return true;
            }
            if p.skip() {
                return true;
            }
            files.push(f);
            !p.done()
        });
        err_fn()?;

        Ok(files)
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
        // The user specifically asked for our own device ID. Internally that is
        // known as protocol.LocalDeviceID so translate.
        let device = if device == self.id {
            protocol::LOCAL_DEVICE_ID
        } else {
            device
        };

        if !folder.is_empty() {
            // We want completion for a specific folder.
            return self.folder_completion(device, folder);
        }

        // We want completion for all (shared) folders as an aggregate.
        let mut comp = FolderCompletion::default();
        for fcfg in self.cfg.folder_list() {
            if fcfg.paused {
                continue;
            }
            if device == protocol::LOCAL_DEVICE_ID || fcfg.shared_with(device) {
                match self.folder_completion(device, &fcfg.id) {
                    Err(err) if errors::is(&err, &ERR_FOLDER_PAUSED) => continue,
                    Err(err) => return Err(err),
                    Ok(folder_comp) => comp.add(&folder_comp),
                }
            }
        }
        Ok(comp)
    }

    /// ConnectionStats returns a map with connection statistics for each device.
    fn connection_stats(&self) -> HashMap<String, serde_json::Value> {
        let st = self.mut_.read();

        let mut res: HashMap<String, serde_json::Value> = HashMap::new();
        let devs = self.cfg.devices();
        let mut conns: HashMap<String, ConnectionStats> = HashMap::with_capacity(devs.len());
        for (device, device_cfg) in &devs {
            if *device == self.id {
                continue;
            }
            let hello = st.hello_messages.get(device).cloned().unwrap_or_default();
            let mut version_string = hello.client_version.clone();
            if hello.client_name != "syncthing" {
                version_string = format!("{} {}", hello.client_name, hello.client_version);
            }
            let conn_ids = st.device_conn_ids.get(device);
            let mut cs = ConnectionStats {
                connected: conn_ids.is_some(),
                paused: device_cfg.paused,
                client_version: version_string.trim().to_string(),
                ..Default::default()
            };
            if let Some(conn_ids) = conn_ids {
                let conn = &st.connections[&conn_ids[0]];

                cs.primary.r#type = conn.r#type();
                cs.primary.is_local = conn.is_local();
                cs.primary.crypto = conn.crypto();
                cs.primary.statistics = conn.statistics();
                cs.primary.address = addr_string(conn.remote_addr());

                cs.r#type = cs.primary.r#type.clone();
                cs.is_local = cs.primary.is_local;
                cs.crypto = cs.primary.crypto.clone();
                cs.address = cs.primary.address.clone();
                cs.statistics = cs.primary.statistics;

                for conn_id in &conn_ids[1..] {
                    let conn = &st.connections[conn_id];
                    let sec = ConnectionInfo {
                        statistics: conn.statistics(),
                        address: addr_string(conn.remote_addr()),
                        r#type: conn.r#type(),
                        is_local: conn.is_local(),
                        crypto: conn.crypto(),
                    };
                    if sec.statistics.at.after(&cs.statistics.at) {
                        cs.statistics.at = sec.statistics.at;
                    }
                    if sec.statistics.started_at.before(&cs.statistics.started_at) {
                        cs.statistics.started_at = sec.statistics.started_at;
                    }
                    cs.statistics.in_bytes_total += sec.statistics.in_bytes_total;
                    cs.statistics.out_bytes_total += sec.statistics.out_bytes_total;
                    cs.secondary.push(sec);
                }
            }

            conns.insert(device.to_string(), cs);
        }

        res.insert(
            "connections".to_string(),
            serde_json::to_value(conns).expect("connection stats marshal as JSON"),
        );

        let (r#in, out) = protocol::total_in_out();
        res.insert(
            "total".to_string(),
            serde_json::json!({
                "at": go::time::now().truncate(Duration::from_secs(1)),
                "inBytesTotal": r#in,
                "outBytesTotal": out,
            }),
        );

        res
    }

    /// DeviceStatistics returns statistics about each device
    fn device_statistics(&self) -> Result<HashMap<DeviceID, stats::DeviceStatistics>, Error> {
        let st = self.mut_.read();
        let mut res: HashMap<DeviceID, stats::DeviceStatistics> =
            HashMap::with_capacity(st.device_stat_refs.len());
        for (id, sr) in &st.device_stat_refs {
            let mut stats = sr.get_statistics()?;
            if st
                .device_conn_ids
                .get(id)
                .is_some_and(|ids| !ids.is_empty())
            {
                // If a device is currently connected, we can see them right
                // now.
                stats.last_seen = go::time::now().truncate(Duration::from_secs(1));
            }
            res.insert(*id, stats);
        }
        Ok(res)
    }

    /// FolderStatistics returns statistics about each folder
    fn folder_statistics(&self) -> Result<HashMap<String, stats::FolderStatistics>, Error> {
        let mut res: HashMap<String, stats::FolderStatistics> = HashMap::new();
        let _st = self.mut_.read();
        self.folder_runners.each(|id, runner| {
            let stats = runner.get_statistics()?;
            res.insert(id.clone(), stats);
            Ok(())
        })?;
        Ok(res)
    }

    fn usage_reporting_stats(&self, report: &mut contract::Report, version: i64, preview: bool) {
        if version >= 3 {
            // Block stats
            {
                let mut block_stats = crate::BLOCK_STATS.lock();
                for (k, v) in block_stats.iter_mut() {
                    match k.as_str() {
                        "total" => report.block_stats.total = *v,
                        "renamed" => report.block_stats.renamed = *v,
                        "reused" => report.block_stats.reused = *v,
                        "pulled" => report.block_stats.pulled = *v,
                        "copyOrigin" => report.block_stats.copy_origin = *v,
                        "copyElsewhere" => report.block_stats.copy_elsewhere = *v,
                        _ => {}
                    }
                    // Reset counts, as these are incremental
                    if !preview {
                        *v = 0;
                    }
                }
            }

            // Transport stats
            {
                let st = self.mut_.read();
                for conn in st.connections.values() {
                    *report.transport_stats.entry(conn.transport()).or_default() += 1;
                }
            }

            // Ignore stats
            let mut seen_prefix = [false; 3];
            for folder in self.cfg.folders().keys() {
                let (lines, _, err) = self.current_ignores(folder);
                if err.is_some() {
                    continue;
                }
                report.ignore_stats.lines += lines.len() as i64;

                for line in &lines {
                    let mut line: &str = line;
                    // Allow prefixes to be specified in any order, but only once.
                    loop {
                        if line.starts_with('!') && !seen_prefix[0] {
                            seen_prefix[0] = true;
                            line = &line[1..];
                            report.ignore_stats.inverts += 1;
                        } else if line.starts_with("(?i)") && !seen_prefix[1] {
                            seen_prefix[1] = true;
                            line = &line[4..];
                            report.ignore_stats.folded += 1;
                        } else if line.starts_with("(?d)") && !seen_prefix[2] {
                            seen_prefix[2] = true;
                            line = &line[4..];
                            report.ignore_stats.deletable += 1;
                        } else {
                            seen_prefix = [false; 3];
                            break;
                        }
                    }

                    // Noops, remove
                    let line = line.strip_suffix("**").unwrap_or(line);
                    let mut line = line.strip_prefix("**/").unwrap_or(line).to_string();

                    if line.starts_with('/') {
                        report.ignore_stats.rooted += 1;
                    } else if line.starts_with("#include ") {
                        report.ignore_stats.includes += 1;
                        if line.contains("..") {
                            report.ignore_stats.escaped_includes += 1;
                        }
                    }

                    if line.contains("**") {
                        report.ignore_stats.double_stars += 1;
                        // Remove not to trip up star checks.
                        line = line.replace("**", "");
                    }

                    if line.contains('*') {
                        report.ignore_stats.stars += 1;
                    }
                }
            }
        }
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
        slogutil::adapter(Some(&self.sl))
            .debugf(format_args!("Discarding pending device {}", device));
        self.observed.remove_pending_device(device)?;
        let removed_pending_devices = vec![HashMap::from([(
            "deviceID".to_string(),
            device.to_string(),
        )])];
        self.ev_logger.log(
            events::PENDING_DEVICES_CHANGED,
            events::data(serde_json::json!({
                "removed": removed_pending_devices,
            })),
        );
        Ok(())
    }

    fn dismiss_pending_folder(&self, device: DeviceID, folder: &str) -> Result<(), Error> {
        let removed_pending_folders: Vec<HashMap<String, String>> =
            if device == protocol::EMPTY_DEVICE_ID {
                slogutil::adapter(Some(&self.sl)).debugf(format_args!(
                    "Discarding pending removed folder {} from all devices",
                    folder
                ));
                self.observed.remove_pending_folder(folder)?;
                vec![HashMap::from([(
                    "folderID".to_string(),
                    folder.to_string(),
                )])]
            } else {
                slogutil::adapter(Some(&self.sl)).debugf(format_args!(
                    "Discarding pending folder {} from device {}",
                    folder, device
                ));
                self.observed
                    .remove_pending_folder_for_device(folder, device)?;
                vec![HashMap::from([
                    ("folderID".to_string(), folder.to_string()),
                    ("deviceID".to_string(), device.to_string()),
                ])]
            };
        if !removed_pending_folders.is_empty() {
            self.ev_logger.log(
                events::PENDING_FOLDERS_CHANGED,
                events::data(serde_json::json!({
                    "removed": removed_pending_folders,
                })),
            );
        }
        Ok(())
    }

    fn global_directory_tree(
        &self,
        folder: &str,
        prefix: &str,
        levels: i64,
        dirs_only: bool,
    ) -> Result<Vec<TreeEntry>, Error> {
        if !self.mut_.read().folder_cfgs.contains_key(folder) {
            return Err(ERR_FOLDER_MISSING.clone());
        }

        let mut root = TreeEntry::default();
        let sep = "/";
        let mut prefix = osutil::native_filename(prefix);

        if !prefix.is_empty() && !prefix.ends_with(sep) {
            prefix += sep;
        }

        let mut result: Result<(), Error> = Ok(());
        let (it, err_fn) = self.sdb.all_global_files_prefix(folder, &prefix);
        itererr::zip(it, err_fn)(&mut |item| {
            let mut f = match item {
                Err(err) => {
                    result = Err(err);
                    return false;
                }
                Ok(f) => f,
            };

            // Don't include the prefix itself.
            if f.is_invalid() || f.deleted || prefix.starts_with(&f.name) {
                return true;
            }

            f.name = f.name.replacen(&prefix, "", 1);

            let dir = go::filepath::dir(&f.name);
            let base = go::filepath::base(&f.name);

            if levels > -1 && go::strings::count(&f.name, sep) as i64 > levels {
                return true;
            }

            let mut parent = &mut root;
            if dir != "." {
                for path in dir.split(sep) {
                    match find_by_name(&mut parent.children, path) {
                        Some(child) => parent = child,
                        None => {
                            result = Err(errors::new(format!(
                                "could not find child '{}' for path '{}' in parent '{}'",
                                path, f.name, parent.name
                            )));
                            return false;
                        }
                    }
                }
            }

            if dirs_only && !f.is_directory() {
                return true;
            }

            parent.children.push(TreeEntry {
                name: base.to_string(),
                r#type: f.r#type.to_string(),
                mod_time: f.mod_time(),
                size: f.size,
                children: Vec::new(),
            });
            true
        });
        result?;

        Ok(root.children)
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
    let fd = match fs.open(file) {
        Err(err) => {
            slogutil::adapter(None).debugln(&[
                &"readOffsetIntoBuf.Open" as &dyn fmt::Display,
                &file,
                &err,
            ]);
            return (0, Some(err));
        }
        Ok(fd) => fd,
    };

    go::defer!(let _ = fd.close());
    match fd.read_at(buf, offset) {
        Ok(n) => (n, None),
        Err(err) => {
            slogutil::adapter(None).debugln(&[
                &"readOffsetIntoBuf.ReadAt" as &dyn fmt::Display,
                &file,
                &err,
            ]);
            // Go's ReadAt hands back the bytes it read beside io.EOF; the
            // Rust File returns only the error, so the count at the end of
            // the file comes from the file's size.
            let n = if errors::is(&err, &errors::EOF) {
                fd.stat().map_or(0, |info| {
                    (info.size() - offset).clamp(0, buf.len() as i64) as usize
                })
            } else {
                0
            };
            (n, Some(err))
        }
    }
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
    let fd = cfg.filesystem(&[]).open(&encryption_token_path(cfg))?;
    go::defer!(let _ = fd.close());
    let mut data = Vec::new();
    let mut buf = [0u8; 4096];
    loop {
        match fd.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => data.extend_from_slice(&buf[..n]),
            Err(err) if errors::is(&err, &errors::EOF) => break,
            Err(err) => return Err(err),
        }
    }
    // Go's json.Decoder reads the first JSON value and ignores what follows.
    let mut values =
        serde_json::Deserializer::from_slice(&data).into_iter::<StoredEncryptionToken>();
    let stored = match values.next() {
        Some(Ok(stored)) => stored,
        Some(Err(err)) => return Err(errors::new(err.to_string())),
        None => return Err(errors::EOF.clone()),
    };
    base64::Engine::decode(&base64::engine::general_purpose::STANDARD, &stored.token)
        .map_err(|err| errors::new(err.to_string()))
}

pub(crate) fn write_encryption_token(
    token: &[u8],
    cfg: &config::FolderConfiguration,
) -> Result<(), Error> {
    let token_name = encryption_token_path(cfg);
    let fd = cfg.filesystem(&[]).open_file(
        &token_name,
        fs::OPT_READ_WRITE | fs::OPT_CREATE,
        fs::FileMode(0o666),
    )?;
    go::defer!(let _ = fd.close());
    let mut out = serde_json::to_vec(&StoredEncryptionToken {
        folder_id: cfg.id.clone(),
        token: base64::Engine::encode(&base64::engine::general_purpose::STANDARD, token),
    })
    .map_err(|err| errors::new(err.to_string()))?;
    // json.Encoder ends each value with a newline.
    out.push(b'\n');
    let mut written = 0;
    while written < out.len() {
        written += fd.write(&out[written..])?;
    }
    Ok(())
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
    let perr = errors::as_ref::<errors::PathError>(err)?;
    Some(Error::from_value(RedactedError {
        error: err.clone(),
        redacted: go::errorf!(perr.err.clone(); "{}: {}", perr.op, perr.err),
    }))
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

/// Go embeds the `error` interface, which promotes `Error()` only: a
/// redactedError does not unwrap to the error it holds.
impl errors::ErrorValue for RedactedError {}

/// Go's `without`: removes the first occurrence of e.
pub(crate) fn without<E: PartialEq>(mut s: Vec<E>, e: &E) -> Vec<E> {
    if let Some(i) = s.iter().position(|x| x == e) {
        s.remove(i);
    }
    s
}

/// Go's `%x` of a byte slice.
fn hex(b: &[u8]) -> String {
    b.iter().map(|b| format!("{:02x}", b)).collect()
}

/// Go's `conn.RemoteAddr().String()`; a connection without an address
/// gives "" (Go would call String on a nil interface).
fn addr_string(addr: Option<Arc<dyn protocol::Addr>>) -> String {
    addr.map(|a| a.to_string()).unwrap_or_default()
}

/// Go's `%v` of an error that may be nil.
fn nil_or(err: Option<Error>) -> String {
    err.map_or_else(|| "<nil>".to_string(), |e| e.to_string())
}
