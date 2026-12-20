// Conversion of lib/config/wrapper.go.

use std::collections::HashMap;
use std::fmt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use go::chan::{Receiver, Sender, bounded, select};
use go::context::Context;
use go::errors::{self, Error};
use go::slog::Logger;
use go::sync::{Done, WaitGroup};
use parking_lot::Mutex;

use crate::{
    Configuration, DeviceConfiguration, FolderConfiguration, GUIConfiguration, Ignores,
    LDAPConfiguration, ObservedDevice, OptionsConfiguration,
};

const MAX_MODIFICATIONS: usize = 1000;
const MIN_SAVE_INTERVAL: Duration = Duration::from_secs(5);

static ERR_TOO_MANY_MODIFICATIONS: LazyLock<Error> =
    LazyLock::new(|| errors::new("too many concurrent config modifications"));

/// The Committer and Verifier interfaces are implemented by objects
/// that need to know about or have a say in configuration changes.
///
/// When the configuration is about to be changed, VerifyConfiguration() is
/// called for each subscribing object that implements it, with copies of the
/// old and new configuration. A nil error is returned if the new configuration
/// is acceptable (i.e., does not contain any errors that would prevent it from
/// being a valid config). Otherwise an error describing the problem is returned.
///
/// If any subscriber returns an error from VerifyConfiguration(), the
/// configuration change is not committed and an error is returned to whoever
/// tried to commit the broken config.
///
/// If all verification calls returns nil, CommitConfiguration() is called for
/// each subscribing object. The callee returns true if the new configuration
/// has been successfully applied, otherwise false. Any Commit() call returning
/// false will result in a "restart needed" response to the API/user. Note that
/// the new configuration will still have been applied by those who were
/// capable of doing so.
///
/// A Committer must take care not to hold any locks while changing the
/// configuration (e.g. calling Wrapper.SetFolder), that are also acquired in any
/// methods of the Committer interface.
///
/// Go's `String()` is `Display`. Go finds a Verifier by type assertion; a
/// Committer that is also a [Verifier] returns itself from `as_verifier`.
pub trait Committer: fmt::Display + Send + Sync {
    fn commit_configuration(&self, from: Configuration, to: Configuration) -> bool;

    fn as_verifier(&self) -> Option<&dyn Verifier> {
        None
    }
}

/// A Verifier can determine if a new configuration is acceptable.
/// See the description for Committer, above.
pub trait Verifier {
    fn verify_configuration(&self, from: Configuration, to: Configuration) -> Result<(), Error>;
}

/// Waiter allows to wait for the given config operation to complete.
pub trait Waiter: Send + Sync {
    fn wait(&self);
}

struct NoopWaiter;

impl Waiter for NoopWaiter {
    fn wait(&self) {}
}

/// Go returns its `*sync.WaitGroup` as the Waiter.
impl Waiter for WaitGroup {
    fn wait(&self) {
        WaitGroup::wait(self);
    }
}

pub(crate) fn noop_waiter() -> Arc<dyn Waiter> {
    Arc::new(NoopWaiter)
}

/// ModifyFunction gets a pointer to a copy of the currently active configuration
/// for modification.
pub type ModifyFunction = Box<dyn FnOnce(&mut Configuration) + Send>;

/// Wrapper handles a Configuration, i.e. it provides methods to access, change
/// and save the config, and notifies registered subscribers (Committer) of
/// changes.
///
/// Modify allows changing the currently active configuration through the given
/// ModifyFunction. It can be called concurrently: All calls will be queued and
/// called in order.
///
/// Go's `(value, ok)` lookups return an `Option`; Go's `(Waiter, error)`
/// a `Result` (Go's waiter on error is a no-op).
pub trait Wrapper: suture::Service {
    fn config_path(&self) -> String;
    fn my_id(&self) -> protocol::DeviceID;

    fn raw_copy(&self) -> Configuration;
    fn requires_restart(&self) -> bool;
    fn save(&self) -> Result<(), Error>;

    fn modify(&self, f: ModifyFunction) -> Result<Arc<dyn Waiter>, Error>;
    fn remove_folder(&self, id: &str) -> Result<Arc<dyn Waiter>, Error>;
    fn remove_device(&self, id: protocol::DeviceID) -> Result<Arc<dyn Waiter>, Error>;

    fn gui(&self) -> GUIConfiguration;
    fn ldap(&self) -> LDAPConfiguration;
    fn options(&self) -> OptionsConfiguration;
    fn default_ignores(&self) -> Ignores;

    fn folder(&self, id: &str) -> Option<FolderConfiguration>;
    fn folders(&self) -> HashMap<String, FolderConfiguration>;
    fn folder_list(&self) -> Vec<FolderConfiguration>;
    fn folder_passwords(&self, device: protocol::DeviceID) -> HashMap<String, String>;
    fn default_folder(&self) -> FolderConfiguration;

    fn device(&self, id: protocol::DeviceID) -> Option<DeviceConfiguration>;
    fn devices(&self) -> HashMap<protocol::DeviceID, DeviceConfiguration>;
    fn device_list(&self) -> Vec<DeviceConfiguration>;
    fn default_device(&self) -> DeviceConfiguration;

    fn ignored_devices(&self) -> Vec<ObservedDevice>;
    fn ignored_device(&self, id: protocol::DeviceID) -> bool;
    fn ignored_folder(&self, device: protocol::DeviceID, folder: &str) -> bool;

    fn subscribe(&self, c: Arc<dyn Committer>) -> Configuration;
    fn unsubscribe(&self, c: &Arc<dyn Committer>);
}

/// Go's `wrapper`.
struct WrapperImpl {
    sl: Logger,
    path: String,
    ev_logger: Arc<dyn events::Logger>,
    my_id: protocol::DeviceID,
    queue: (Sender<ModifyEntry>, Receiver<ModifyEntry>),
    done: Done,

    mut_: Mutex<WrapperState>,

    requires_restart: Arc<AtomicBool>,
}

/// The fields Go's `mut` guards.
struct WrapperState {
    cfg: Configuration,
    waiter: Arc<dyn Waiter>, // Latest ongoing config change
    subs: Vec<Arc<dyn Committer>>,
}

/// Wrap wraps an existing Configuration structure and ties it to a file on
/// disk.
/// The returned Wrapper is a suture.Service, thus needs to be started (added to
/// a supervisor).
///
/// Go's variadic `loggers ...*slog.Logger` is the optional `logger`.
pub fn wrap(
    path: &str,
    cfg: Configuration,
    my_id: protocol::DeviceID,
    ev_logger: Arc<dyn events::Logger>,
    logger: Option<&Logger>,
) -> Arc<dyn Wrapper> {
    Arc::new(WrapperImpl {
        sl: slogutil::logger(logger),
        path: path.to_string(),
        ev_logger,
        my_id,
        queue: bounded(MAX_MODIFICATIONS),
        done: Done::new(),
        mut_: Mutex::new(WrapperState {
            cfg,
            waiter: noop_waiter(), // Noop until first config change
            subs: Vec::new(),
        }),
        requires_restart: Arc::new(AtomicBool::new(false)),
    })
}

/// Load loads an existing file on disk and returns a new configuration
/// wrapper.
/// The returned Wrapper is a suture.Service, thus needs to be started (added to
/// a supervisor).
pub fn load(
    path: &str,
    my_id: protocol::DeviceID,
    ev_logger: Arc<dyn events::Logger>,
) -> Result<(Arc<dyn Wrapper>, i64), Error> {
    let fd = std::fs::File::open(path).map_err(|err| {
        Error::from(errors::PathError {
            op: "open".to_string(),
            path: path.to_string(),
            err: Error::from(err),
        })
    })?;

    let (cfg, original_version) = crate::read_xml(fd, my_id)?;

    Ok((wrap(path, cfg, my_id, ev_logger, None), original_version))
}

impl Wrapper for WrapperImpl {
    fn config_path(&self) -> String {
        self.path.clone()
    }

    fn my_id(&self) -> protocol::DeviceID {
        self.my_id
    }

    /// Subscribe registers the given handler to be called on any future
    /// configuration changes. It returns the config that is in effect while
    /// subscribing, that can be used for initial setup.
    fn subscribe(&self, c: Arc<dyn Committer>) -> Configuration {
        let mut st = self.mut_.lock();
        st.subs.push(c);
        st.cfg.copy()
    }

    /// Unsubscribe de-registers the given handler from any future calls to
    /// configuration changes and only returns after a potential ongoing config
    /// change is done.
    fn unsubscribe(&self, c: &Arc<dyn Committer>) {
        let mut st = self.mut_.lock();
        if let Some(i) = st
            .subs
            .iter()
            .position(|s| std::ptr::addr_eq(Arc::as_ptr(s), Arc::as_ptr(c)))
        {
            st.subs = sliceutil::remove_and_zero(std::mem::take(&mut st.subs), i);
        }
        let waiter = st.waiter.clone();
        drop(st);
        // Waiting mustn't be done under lock, as the goroutines in notifyListener
        // may dead-lock when trying to access lock on config read operations.
        waiter.wait();
    }

    /// RawCopy returns a copy of the currently wrapped Configuration object.
    fn raw_copy(&self) -> Configuration {
        self.mut_.lock().cfg.copy()
    }

    fn modify(&self, f: ModifyFunction) -> Result<Arc<dyn Waiter>, Error> {
        self.modify_queued(f)
    }

    /// Devices returns a map of devices.
    fn devices(&self) -> HashMap<protocol::DeviceID, DeviceConfiguration> {
        let st = self.mut_.lock();
        let mut device_map = HashMap::with_capacity(st.cfg.devices.len());
        for dev in &st.cfg.devices {
            device_map.insert(dev.device_id, dev.copy());
        }
        device_map
    }

    /// DeviceList returns a slice of devices.
    fn device_list(&self) -> Vec<DeviceConfiguration> {
        self.mut_.lock().cfg.copy().devices
    }

    /// RemoveDevice removes the device from the configuration
    fn remove_device(&self, id: protocol::DeviceID) -> Result<Arc<dyn Waiter>, Error> {
        self.modify_queued(Box::new(move |cfg: &mut Configuration| {
            if let Some((_, i)) = cfg.device(id) {
                cfg.devices.remove(i);
            }
        }))
    }

    fn default_device(&self) -> DeviceConfiguration {
        self.mut_.lock().cfg.defaults.device.copy()
    }

    /// Folders returns a map of folders.
    fn folders(&self) -> HashMap<String, FolderConfiguration> {
        let st = self.mut_.lock();
        let mut folder_map = HashMap::with_capacity(st.cfg.folders.len());
        for fld in &st.cfg.folders {
            folder_map.insert(fld.id.clone(), fld.copy());
        }
        folder_map
    }

    /// FolderList returns a slice of folders.
    fn folder_list(&self) -> Vec<FolderConfiguration> {
        self.mut_.lock().cfg.copy().folders
    }

    /// RemoveFolder removes the folder from the configuration
    fn remove_folder(&self, id: &str) -> Result<Arc<dyn Waiter>, Error> {
        let id = id.to_string();
        self.modify_queued(Box::new(move |cfg: &mut Configuration| {
            if let Some((_, i)) = cfg.folder(&id) {
                cfg.folders.remove(i);
            }
        }))
    }

    /// FolderPasswords returns the folder passwords set for this device, for
    /// folders that have an encryption password set.
    fn folder_passwords(&self, device: protocol::DeviceID) -> HashMap<String, String> {
        self.mut_.lock().cfg.folder_passwords(device)
    }

    fn default_folder(&self) -> FolderConfiguration {
        self.mut_.lock().cfg.defaults.folder.copy()
    }

    /// Options returns the current options configuration object.
    fn options(&self) -> OptionsConfiguration {
        self.mut_.lock().cfg.options.copy()
    }

    fn ldap(&self) -> LDAPConfiguration {
        self.mut_.lock().cfg.ldap.copy()
    }

    /// GUI returns the current GUI configuration object.
    fn gui(&self) -> GUIConfiguration {
        self.mut_.lock().cfg.gui.copy()
    }

    /// DefaultIgnores returns the list of ignore patterns to be used by default on folders.
    fn default_ignores(&self) -> Ignores {
        self.mut_.lock().cfg.defaults.ignores.copy()
    }

    /// IgnoredDevice returns whether or not connection attempts from the given
    /// device should be silently ignored.
    fn ignored_device(&self, id: protocol::DeviceID) -> bool {
        let st = self.mut_.lock();
        st.cfg.ignored_devices.iter().any(|device| device.id == id)
    }

    /// IgnoredDevices returns a slice of ignored devices.
    fn ignored_devices(&self) -> Vec<ObservedDevice> {
        self.mut_.lock().cfg.ignored_devices.clone()
    }

    /// IgnoredFolder returns whether or not share attempts for the given
    /// folder should be silently ignored.
    fn ignored_folder(&self, device: protocol::DeviceID, folder: &str) -> bool {
        let Some(dev) = self.device(device) else {
            return false;
        };
        dev.ignored_folder(folder)
    }

    /// Device returns the configuration for the given device and an "ok" bool.
    fn device(&self, id: protocol::DeviceID) -> Option<DeviceConfiguration> {
        let st = self.mut_.lock();
        let (device, _) = st.cfg.device(id)?;
        Some(device.copy())
    }

    /// Folder returns the configuration for the given folder and an "ok" bool.
    fn folder(&self, id: &str) -> Option<FolderConfiguration> {
        let st = self.mut_.lock();
        let (fcfg, _) = st.cfg.folder(id)?;
        Some(fcfg.copy())
    }

    /// Save writes the configuration to disk, and generates a ConfigSaved event.
    fn save(&self) -> Result<(), Error> {
        if self.path.is_empty() {
            return Ok(());
        }
        let st = self.mut_.lock();
        let debug = slogutil::adapter(Some(&self.sl));

        let mut fd = tmp_osutil::create_atomic(&self.path).inspect_err(|err| {
            debug.debugln(&[&"CreateAtomic:", err]);
        })?;

        if let Err(err) = st
            .cfg
            .write_xml(&mut tmp_osutil::line_endings_writer(&mut fd))
        {
            debug.debugln(&[&"WriteXML:", &err]);
            let _ = fd.close();
            return Err(err);
        }

        if let Err(err) = fd.close() {
            debug.debugln(&[&"Close:", &err]);
            return Err(err);
        }

        self.ev_logger
            .log(events::CONFIG_SAVED, events::data(st.cfg.clone()));
        Ok(())
    }

    fn requires_restart(&self) -> bool {
        self.requires_restart.load(Ordering::SeqCst)
    }
}

impl WrapperImpl {
    fn modify_queued(&self, modify_func: ModifyFunction) -> Result<Arc<dyn Waiter>, Error> {
        let (res_tx, res_rx) = bounded(1);
        let e = ModifyEntry {
            modify_func,
            res: res_tx,
        };
        select! {
            recv(self.done.chan()) -> _ => return Err(errors::new("configuration service stopped")),
            send(self.queue.0, e) -> _ => {}
            default => return Err(ERR_TOO_MANY_MODIFICATIONS.clone()),
        }
        select! {
            recv(res_rx) -> res => {
                let res: ModifyResult = res.expect("the configuration service answers every queued modification");
                match res.err {
                    Some(err) => Err(err),
                    None => Ok(res.w),
                }
            }
            recv(self.done.chan()) -> _ => Err(errors::new("configuration service stopped")),
        }
    }

    fn serve_save(&self) {
        if self.path.is_empty() {
            return;
        }
        if let Err(err) = self.save() {
            self.sl
                .error("Failed to save config", &[slogutil::error(err)]);
        }
    }

    fn replace_locked(
        &self,
        st: &mut WrapperState,
        mut to: Configuration,
    ) -> Result<Arc<dyn Waiter>, Error> {
        let from = st.cfg.clone();

        to.prepare(self.my_id)?;

        let debug = slogutil::adapter(Some(&self.sl));
        for sub in &st.subs {
            let Some(verifier) = sub.as_verifier() else {
                continue;
            };
            debug.debugln(&[sub, &"verifying configuration"]);
            if let Err(err) = verifier.verify_configuration(from.copy(), to.copy()) {
                debug.debugln(&[sub, &"rejected config:", &err]);
                return Err(err);
            }
        }

        st.cfg = to;

        st.waiter = self.notify_listeners(&st.subs, from.copy(), st.cfg.copy());

        Ok(st.waiter.clone())
    }

    fn notify_listeners(
        &self,
        subs: &[Arc<dyn Committer>],
        from: Configuration,
        to: Configuration,
    ) -> Arc<dyn Waiter> {
        let wg = WaitGroup::new();
        for sub in subs {
            let (sub, from, to) = (sub.clone(), from.clone(), to.clone());
            let (sl, requires_restart) = (self.sl.clone(), self.requires_restart.clone());
            wg.go("config commit", move || {
                notify_listener(&sl, &requires_restart, &sub, from, to);
            });
        }
        Arc::new(wg)
    }
}

fn notify_listener(
    sl: &Logger,
    requires_restart: &AtomicBool,
    sub: &Arc<dyn Committer>,
    from: Configuration,
    to: Configuration,
) {
    let debug = slogutil::adapter(Some(sl));
    debug.debugln(&[sub, &"committing configuration"]);
    if !sub.commit_configuration(from, to) {
        debug.debugln(&[sub, &"requires restart"]);
        requires_restart.store(true, Ordering::SeqCst);
    }
}

impl suture::Service for WrapperImpl {
    fn serve(&self, ctx: Context) -> Result<(), Error> {
        go::defer!(self.done.close());
        go::defer!(self.serve_save());

        let save_timer = go::time::Timer::new(Duration::ZERO);
        let _ = save_timer.c().recv();
        let mut save_timer_running = false;
        loop {
            let e: ModifyEntry = select! {
                recv(self.queue.1) -> e => e.expect("the wrapper holds a sender"),
                recv(save_timer.c()) -> _ => {
                    self.serve_save();
                    save_timer_running = false;
                    continue;
                }
                recv(ctx.done()) -> _ => return Err(ctx.err().expect("a done context has an error")),
            };

            let mut waiter: Arc<dyn Waiter> = noop_waiter();
            let mut err = None;

            // Let the caller modify the config.
            let mut to = self.raw_copy();
            (e.modify_func)(&mut to);

            // Check if the config was actually changed at all.
            {
                let mut st = self.mut_.lock();
                if st.cfg != to {
                    match self.replace_locked(&mut st, to) {
                        Ok(w) => waiter = w,
                        Err(e) => err = Some(e),
                    }
                    if !save_timer_running {
                        save_timer.reset(MIN_SAVE_INTERVAL);
                        save_timer_running = true;
                    }
                }
            }

            let _ = e.res.send(ModifyResult {
                w: waiter.clone(),
                err,
            });

            // Wait for all subscriber to handle the config change before continuing
            // to process the next change.
            let (done_tx, done_rx) = bounded::<()>(0);
            std::thread::Builder::new()
                .name("config commit wait".to_string())
                .spawn(move || {
                    waiter.wait();
                    drop(done_tx);
                })
                .expect("spawning a thread");
            select! {
                recv(done_rx) -> _ => {}
                recv(ctx.done()) -> _ => return Err(ctx.err().expect("a done context has an error")),
            }
        }
    }
}

struct ModifyEntry {
    modify_func: ModifyFunction,
    res: Sender<ModifyResult>,
}

struct ModifyResult {
    w: Arc<dyn Waiter>,
    err: Option<Error>,
}

// TEMP-OSUTIL: stand-in for osutil's CreateAtomic and LineEndingsWriter until
// lib/osutil is converted. It writes in place, not atomically. To remove:
// change `tmp_osutil::` to `osutil::` in `save` and delete this module.
mod tmp_osutil {
    use go::errors::Error;
    pub struct AtomicWriter(std::fs::File);
    impl AtomicWriter {
        pub fn close(self) -> Result<(), Error> {
            Ok(())
        }
    }
    impl std::io::Write for AtomicWriter {
        fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
            self.0.write(b)
        }
        fn flush(&mut self) -> std::io::Result<()> {
            self.0.flush()
        }
    }
    pub fn create_atomic(p: &str) -> Result<AtomicWriter, Error> {
        Ok(AtomicWriter(std::fs::File::create(p).map_err(Error::from)?))
    }
    pub fn line_endings_writer<W: std::io::Write>(w: W) -> W {
        w
    }
}
