// Conversion of lib/model/testutils_test.go.

use std::collections::HashSet;
use std::ops::Deref;
use std::sync::{Arc, LazyLock};

use go::context::{CancelFunc, Context};
use go::sync::Done;
use go::time::Time;
use parking_lot::{Condvar, Mutex};
use protocol::{DeviceID, FileInfo};

use crate::Model;
use crate::fakeconns_test::{FakeConnection, add_fake_conn};
use crate::testos_test::must;
use crate::{FolderCompletion, ModelImpl, new_folder_configuration};

/// Go's `testing.TB` as the helpers use it: cleanups that run when the
/// test's `T` drops (last registered first), temporary directories and
/// `t.Context()`. Every Go helper taking `t testing.TB` takes `&T`;
/// `t.Fatal` is a panic.
pub(crate) struct T {
    pub(crate) cleanups: Mutex<Vec<Box<dyn FnOnce() + Send>>>,
    pub(crate) temp_dirs: Mutex<Vec<tempfile::TempDir>>,
    pub(crate) ctx: (Context, CancelFunc),
    /// Held for the test's lifetime; declared last so it is released after
    /// the cleanups and temporary directories.
    #[allow(dead_code)]
    pub(crate) serial: SerialGuard,
}

/// `go test` runs a package's tests one at a time (none of the tests that
/// build a model call t.Parallel), and they rely on it: they share
/// package-level state such as the default configuration's folder, whose
/// fake filesystem every test using it reaches by the same URI. `cargo
/// test` runs tests on parallel threads, so each `T` takes this turn
/// for its test's lifetime; tests without a `T` still run in parallel.
static SERIAL: (Mutex<bool>, Condvar) = (Mutex::new(false), Condvar::new());

pub(crate) struct SerialGuard(());

impl SerialGuard {
    fn acquire() -> SerialGuard {
        let mut busy = SERIAL.0.lock();
        while *busy {
            SERIAL.1.wait(&mut busy);
        }
        *busy = true;
        SerialGuard(())
    }
}

impl Drop for SerialGuard {
    fn drop(&mut self) {
        *SERIAL.0.lock() = false;
        SERIAL.1.notify_one();
    }
}

impl T {
    pub(crate) fn new() -> T {
        let serial = SerialGuard::acquire();
        T {
            cleanups: Mutex::new(Vec::new()),
            temp_dirs: Mutex::new(Vec::new()),
            ctx: go::context::with_cancel(&go::context::background()),
            serial,
        }
    }

    /// Go's `t.Cleanup`.
    pub(crate) fn cleanup(&self, f: impl FnOnce() + Send + 'static) {
        self.cleanups.lock().push(Box::new(f));
    }

    /// Go's `t.TempDir`.
    pub(crate) fn temp_dir(&self) -> String {
        let dir = tempfile::tempdir().expect("create temp dir");
        let path = dir
            .path()
            .to_str()
            .expect("temp dir path is UTF-8")
            .to_string();
        self.temp_dirs.lock().push(dir);
        path
    }

    /// Go's `t.Context`: canceled when the test ends.
    pub(crate) fn context(&self) -> Context {
        self.ctx.0.clone()
    }
}

impl Drop for T {
    fn drop(&mut self) {
        self.ctx.1.cancel();
        let cleanups = std::mem::take(&mut *self.cleanups.lock());
        for f in cleanups.into_iter().rev() {
            f();
        }
    }
}

pub(crate) static MY_ID: LazyLock<DeviceID> = LazyLock::new(|| {
    protocol::device_id_from_string(
        "ZNWFSWE-RWRV2BD-45BLMCV-LTDE2UR-4LJDW6J-R5BPWEB-TXD27XJ-IZF5RA4",
    )
    .expect("valid device ID")
});
pub(crate) static DEVICE1: LazyLock<DeviceID> = LazyLock::new(|| {
    protocol::device_id_from_string(
        "AIR6LPZ-7K4PTTV-UXQSMUU-CPQ5YWH-OEDFIIQ-JUG777G-2YQXXR5-YD6AWQR",
    )
    .expect("valid device ID")
});
pub(crate) static DEVICE2: LazyLock<DeviceID> = LazyLock::new(|| {
    protocol::device_id_from_string(
        "GYRZZQB-IRNPV4Z-T7TC52W-EQYJ3TT-FDQW6MW-DFLMU42-SSSU6EM-FBK2VAY",
    )
    .expect("valid device ID")
});
pub(crate) static DEVICE1_CONN: LazyLock<Arc<protocol::mocks::Connection>> = LazyLock::new(|| {
    let c = Arc::new(protocol::mocks::Connection::default());
    c.device_id_returns(*DEVICE1);
    c.connection_id_returns(rand::string(16));
    c
});
pub(crate) static DEVICE2_CONN: LazyLock<Arc<protocol::mocks::Connection>> = LazyLock::new(|| {
    let c = Arc::new(protocol::mocks::Connection::default());
    c.device_id_returns(*DEVICE2);
    c.connection_id_returns(rand::string(16));
    c
});

/// The rest of Go's package `init`: the shared configuration.
pub(crate) struct Defaults {
    pub(crate) default_cfg_wrapper: Arc<dyn config::Wrapper>,
    /// Kept as in Go, which never calls it either.
    #[allow(dead_code)]
    pub(crate) default_cfg_wrapper_cancel: CancelFunc,
    pub(crate) default_folder_config: config::FolderConfiguration,
    pub(crate) default_cfg: config::Configuration,
    pub(crate) default_auto_accept_cfg: config::Configuration,
}

pub(crate) static DEFAULTS: LazyLock<Defaults> = LazyLock::new(init);

/// Go's `init`.
fn init() -> Defaults {
    let mut cfg = config::new(*MY_ID);
    cfg.options.min_home_disk_free.value = 0.0; // avoids unnecessary free space checks
    let (default_cfg_wrapper, default_cfg_wrapper_cancel) = new_config_wrapper(cfg);

    let default_folder_config = new_folder_config_from(&*default_cfg_wrapper);

    let fcfg = default_folder_config.clone();
    if let Ok(waiter) =
        default_cfg_wrapper.modify(Box::new(move |cfg: &mut config::Configuration| {
            let dev = new_device_configuration(&cfg.defaults.device, *DEVICE1, "device1");
            cfg.set_device(dev);
            cfg.set_folder(fcfg);
            cfg.options.keep_temporaries_h = 1;
        }))
    {
        waiter.wait();
    }

    let default_cfg = default_cfg_wrapper.raw_copy();

    let default_auto_accept_cfg = config::Configuration {
        version: config::CURRENT_VERSION,
        devices: vec![
            config::DeviceConfiguration {
                device_id: *MY_ID, // self
                ..Default::default()
            },
            config::DeviceConfiguration {
                device_id: *DEVICE1,
                auto_accept_folders: true,
                ..Default::default()
            },
            config::DeviceConfiguration {
                device_id: *DEVICE2,
                auto_accept_folders: true,
                ..Default::default()
            },
        ],
        defaults: config::Defaults {
            folder: config::FolderConfiguration {
                filesystem_type: config::FILESYSTEM_TYPE_FAKE,
                path: rand::string(32),
                ..Default::default()
            },
            ..Default::default()
        },
        options: config::OptionsConfiguration {
            min_home_disk_free: config::Size::default(), // avoids unnecessary free space checks
            ..Default::default()
        },
        ..Default::default()
    };

    Defaults {
        default_cfg_wrapper,
        default_cfg_wrapper_cancel,
        default_folder_config,
        default_cfg,
        default_auto_accept_cfg,
    }
}

pub(crate) fn new_config_wrapper(
    cfg: config::Configuration,
) -> (Arc<dyn config::Wrapper>, CancelFunc) {
    new_config_wrapper_from_context(&go::context::background(), cfg)
}

pub(crate) fn new_default_cfg_wrapper(
    t: &T,
) -> (Arc<dyn config::Wrapper>, config::FolderConfiguration) {
    let (w, cancel) =
        new_config_wrapper_from_context(&t.context(), DEFAULTS.default_cfg_wrapper.raw_copy());
    t.cleanup(move || cancel.cancel());
    let fcfg = new_folder_config();
    let f2 = fcfg.clone();
    let _ = w.modify(Box::new(move |cfg: &mut config::Configuration| {
        cfg.set_folder(f2);
    }));
    (w, fcfg)
}

pub(crate) fn new_config_wrapper_from_context(
    ctx: &Context,
    cfg: config::Configuration,
) -> (Arc<dyn config::Wrapper>, CancelFunc) {
    let wrapper = config::wrap("", cfg, *MY_ID, events::NOOP_LOGGER.clone(), None);
    let (ctx, cancel) = go::context::with_cancel(ctx);
    let w = wrapper.clone();
    std::thread::Builder::new()
        .name("config.Wrapper.Serve".to_string())
        .spawn(move || {
            let _ = suture::Service::serve(&*w, ctx);
        })
        .expect("spawn config wrapper");
    (wrapper, cancel)
}

/// Go's `newFolderConfig`; takes the default wrapper explicitly because
/// Go's `init` calls it before `defaultCfgWrapper` is set in DEFAULTS.
pub(crate) fn new_folder_config_from(w: &dyn config::Wrapper) -> config::FolderConfiguration {
    let mut cfg = new_folder_configuration(
        w,
        "default",
        "default",
        config::FILESYSTEM_TYPE_FAKE,
        &format!("{}?content=true", rand::string(32)),
    );
    cfg.fs_watcher_enabled = false;
    cfg.puller_delay_s = 0.0;
    cfg.devices.push(config::FolderDeviceConfiguration {
        device_id: *DEVICE1,
        ..Default::default()
    });
    cfg.block_indexing = true;
    cfg
}

pub(crate) fn new_folder_config() -> config::FolderConfiguration {
    new_folder_config_from(&*DEFAULTS.default_cfg_wrapper)
}

pub(crate) fn setup_model_with_connection(
    t: &T,
) -> (
    Arc<TestModel>,
    Arc<FakeConnection>,
    config::FolderConfiguration,
) {
    let (w, fcfg) = new_default_cfg_wrapper(t);
    let (m, fc) = setup_model_with_connection_from_wrapper(t, w);
    (m, fc, fcfg)
}

pub(crate) fn setup_model_with_connection_from_wrapper(
    t: &T,
    w: Arc<dyn config::Wrapper>,
) -> (Arc<TestModel>, Arc<FakeConnection>) {
    let m = setup_model(t, w);

    let fc = add_fake_conn(&m, *DEVICE1, "default");
    fc.mut_.lock().folder = "default".to_string();

    let _ = m.scan_folder("default");

    (m, fc)
}

pub(crate) fn setup_model(t: &T, w: Arc<dyn config::Wrapper>) -> Arc<TestModel> {
    let m = new_test_model(t, w, *MY_ID, Vec::new());
    m.serve_background();
    m.started.wait();

    m.scan_folders();

    m
}

/// Go's `testModel`, which embeds `*model` (here through `Deref`).
pub(crate) struct TestModel {
    pub(crate) model: Arc<ModelImpl>,
    pub(crate) cancel: Mutex<Option<CancelFunc>>,
    pub(crate) ev_cancel: CancelFunc,
    /// Shared with the serving thread, which closes it (Go's
    /// `chan struct{}`).
    pub(crate) stopped: Arc<Done>,
}

impl Deref for TestModel {
    type Target = ModelImpl;

    fn deref(&self) -> &ModelImpl {
        &self.model
    }
}

/// Go's `newModel` test helper, renamed: `new_model` is the crate's
/// `NewModel` (see NOTES.md).
pub(crate) fn new_test_model(
    t: &T,
    cfg: Arc<dyn config::Wrapper>,
    id: DeviceID,
    protected_files: Vec<String>,
) -> Arc<TestModel> {
    let ev_logger = events::new_logger(None);
    let mdb = match sqlite::open(&t.temp_dir(), &[]) {
        Ok(mdb) => mdb,
        Err(err) => panic!("{}", err),
    };
    let mdb2 = mdb.clone();
    t.cleanup(move || {
        let _ = db::DB::close(&*mdb2);
    });
    let m: Arc<dyn std::any::Any + Send + Sync> = crate::new_model(
        cfg,
        id,
        mdb,
        protected_files,
        ev_logger.clone(),
        protocol::new_key_generator(),
        None,
    );
    let m = m.downcast::<ModelImpl>().expect("NewModel returns *model");
    let (ctx, cancel) = go::context::with_cancel(&t.context());
    std::thread::Builder::new()
        .name("events.Logger.Serve".to_string())
        .spawn(move || {
            let _ = suture::Service::serve(&*ev_logger, ctx);
        })
        .expect("spawn event logger");
    Arc::new(TestModel {
        model: m,
        cancel: Mutex::new(None),
        ev_cancel: cancel,
        stopped: Arc::new(Done::new()),
    })
}

impl TestModel {
    pub(crate) fn serve_background(&self) {
        let (ctx, cancel) = go::context::with_cancel(&go::context::background());
        *self.cancel.lock() = Some(cancel);
        let model = self.model.clone();
        let stopped = self.stopped.clone();
        std::thread::Builder::new()
            .name("testModel.Serve".to_string())
            .spawn(move || {
                let _ = suture::Service::serve(&*model, ctx);
                stopped.close();
            })
            .expect("spawn model");
        self.model.started.wait();
    }

    pub(crate) fn test_current_folder_file(&self, folder: &str, file: &str) -> Option<FileInfo> {
        crate::testos_test::must_v(crate::Model::current_folder_file(
            &*self.model,
            folder,
            file,
        ))
    }

    pub(crate) fn test_completion(&self, device: DeviceID, folder: &str) -> FolderCompletion {
        crate::testos_test::must_v(crate::Model::completion(&*self.model, device, folder))
    }
}

pub(crate) fn cleanup_model(m: &TestModel) {
    let cancel = m.cancel.lock().clone();
    if let Some(cancel) = cancel {
        cancel.cancel();
        m.stopped.wait();
    }
    m.ev_cancel.cancel();
    let _ = m.sdb.close();
    let _ = std::fs::remove_file(m.cfg.config_path());
}

pub(crate) fn cleanup_model_and_remove_dir(m: &TestModel, dir: &str) {
    cleanup_model(m);
    let _ = std::fs::remove_dir_all(dir);
}

/// Go's `alwaysChangedKey`; the filesystem is keyed by its URI and type
/// (Go compares the interface values).
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct AlwaysChangedKey {
    pub(crate) fs: String,
    pub(crate) name: String,
}

#[derive(Default)]
pub(crate) struct AlwaysChanged {
    pub(crate) seen: HashSet<AlwaysChangedKey>,
}

pub(crate) fn new_always_changed() -> AlwaysChanged {
    AlwaysChanged::default()
}

fn always_changed_key(fs: &Arc<dyn fs::Filesystem>, name: &str) -> AlwaysChangedKey {
    AlwaysChangedKey {
        fs: format!("{}:{}", fs.type_(), fs.uri()),
        name: name.to_string(),
    }
}

impl ignore::ChangeDetector for AlwaysChanged {
    fn remember(&mut self, fs: &Arc<dyn fs::Filesystem>, name: &str, _modtime: Time) {
        self.seen.insert(always_changed_key(fs, name));
    }

    fn reset(&mut self) {
        self.seen = HashSet::new();
    }

    fn seen(&self, fs: &Arc<dyn fs::Filesystem>, name: &str) -> bool {
        self.seen.contains(&always_changed_key(fs, name))
    }

    fn changed(&self) -> bool {
        true
    }
}

pub(crate) fn folder_ignores_always_reload(
    t: &T,
    m: &TestModel,
    fcfg: &config::FolderConfiguration,
) {
    let _ = t;
    m.remove_folder(fcfg);
    let ignores = ignore::new(
        fcfg.filesystem(&[]),
        vec![ignore::with_change_detector(Box::new(new_always_changed()))],
    );
    let mut st = m.mut_.write();
    m.add_and_start_folder_locked_with_ignores(&mut st, fcfg.clone(), ignores);
}

pub(crate) fn basic_cluster_config(
    local: DeviceID,
    remote: DeviceID,
    folders: &[&str],
) -> protocol::ClusterConfig {
    let mut cc = protocol::ClusterConfig::default();
    for folder in folders {
        cc.folders.push(protocol::Folder {
            id: folder.to_string(),
            devices: vec![
                protocol::Device {
                    id: local,
                    ..Default::default()
                },
                protocol::Device {
                    id: remote,
                    ..Default::default()
                },
            ],
            ..Default::default()
        });
    }
    cc
}

pub(crate) fn local_index_update(m: &TestModel, folder: &str, fs: Vec<FileInfo>) {
    let _ = m.sdb.update(folder, protocol::LOCAL_DEVICE_ID, &fs, &[]);
    let seq = match m.sdb.get_device_sequence(folder, protocol::LOCAL_DEVICE_ID) {
        Ok(seq) => seq,
        Err(err) => panic!("{}", err),
    };
    let filenames: Vec<String> = fs.iter().map(|file| file.name.clone()).collect();
    m.ev_logger.log(
        events::LOCAL_INDEX_UPDATED,
        events::data(serde_json::json!({
            "folder": folder,
            "items": fs.len(),
            "filenames": filenames,
            "sequence": seq,
            "version": seq, // legacy for sequence
        })),
    );
}

pub(crate) fn new_device_configuration(
    default_cfg: &config::DeviceConfiguration,
    id: DeviceID,
    name: &str,
) -> config::DeviceConfiguration {
    let mut cfg = default_cfg.copy();
    cfg.device_id = id;
    cfg.name = name.to_string();
    cfg
}

fn modify_and_wait(w: &dyn config::Wrapper, f: config::ModifyFunction) {
    match w.modify(f) {
        Ok(waiter) => waiter.wait(),
        Err(err) => panic!("{}", err),
    }
}

pub(crate) fn replace(w: &dyn config::Wrapper, to: config::Configuration) {
    modify_and_wait(
        w,
        Box::new(move |cfg: &mut config::Configuration| *cfg = to),
    );
}

pub(crate) fn pause_folder(w: &dyn config::Wrapper, id: &str, paused: bool) {
    let id = id.to_string();
    modify_and_wait(
        w,
        Box::new(move |cfg: &mut config::Configuration| {
            let (_, i) = cfg.folder(&id).expect("folder exists");
            cfg.folders[i].paused = paused;
        }),
    );
}

pub(crate) fn set_folder(w: &dyn config::Wrapper, fcfg: config::FolderConfiguration) {
    modify_and_wait(
        w,
        Box::new(move |cfg: &mut config::Configuration| cfg.set_folder(fcfg)),
    );
}

pub(crate) fn pause_device(w: &dyn config::Wrapper, id: DeviceID, paused: bool) {
    modify_and_wait(
        w,
        Box::new(move |cfg: &mut config::Configuration| {
            let (_, i) = cfg.device(id).expect("device exists");
            cfg.devices[i].paused = paused;
        }),
    );
}

pub(crate) fn set_device(w: &dyn config::Wrapper, device: config::DeviceConfiguration) {
    modify_and_wait(
        w,
        Box::new(move |cfg: &mut config::Configuration| cfg.set_device(device)),
    );
}

pub(crate) fn add_device2(w: &dyn config::Wrapper, mut fcfg: config::FolderConfiguration) {
    modify_and_wait(
        w,
        Box::new(move |cfg: &mut config::Configuration| {
            let dev = new_device_configuration(&cfg.defaults.device, *DEVICE2, "device2");
            cfg.set_device(dev);
            fcfg.devices.push(config::FolderDeviceConfiguration {
                device_id: *DEVICE2,
                ..Default::default()
            });
            cfg.set_folder(fcfg);
        }),
    );
}

pub(crate) fn write_file(filesystem: &Arc<dyn fs::Filesystem>, name: &str, data: &[u8]) {
    let fd = match filesystem.create(name) {
        Ok(fd) => fd,
        Err(err) => panic!("{}", err),
    };
    let res = fd.write(data).map(|_| ());
    let _ = fd.close();
    must(res);
}

pub(crate) fn write_file_perm(
    filesystem: &Arc<dyn fs::Filesystem>,
    name: &str,
    data: &[u8],
    perm: fs::FileMode,
) {
    write_file(filesystem, name, data);
    must(filesystem.chmod(name, perm));
}
