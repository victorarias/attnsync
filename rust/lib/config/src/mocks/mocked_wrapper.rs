// Conversion of lib/config/mocks/mocked_wrapper.go (counterfeiter).

// Every method has the same shape, as counterfeiter's do, whatever the
// argument and return types.
#![allow(
    clippy::clone_on_copy,
    clippy::redundant_closure,
    clippy::unnecessary_lazy_evaluations
)]

use std::collections::HashMap;
use std::sync::{Arc, Mutex, RwLock};

use go::context::Context;
use go::errors::Error;
use protocol::DeviceID;

use crate::wrapper::noop_waiter;
use crate::{
    Committer, Configuration, DeviceConfiguration, FolderConfiguration, GUIConfiguration, Ignores,
    LDAPConfiguration, ModifyFunction, ObservedDevice, OptionsConfiguration, Waiter,
};

type ConfigPathStub = Arc<dyn Fn() -> String + Send + Sync>;
type DefaultDeviceStub = Arc<dyn Fn() -> DeviceConfiguration + Send + Sync>;
type DefaultFolderStub = Arc<dyn Fn() -> FolderConfiguration + Send + Sync>;
type DefaultIgnoresStub = Arc<dyn Fn() -> Ignores + Send + Sync>;
type DeviceStub = Arc<dyn Fn(DeviceID) -> Option<DeviceConfiguration> + Send + Sync>;
type DeviceListStub = Arc<dyn Fn() -> Vec<DeviceConfiguration> + Send + Sync>;
type DevicesStub = Arc<dyn Fn() -> HashMap<DeviceID, DeviceConfiguration> + Send + Sync>;
type FolderStub = Arc<dyn Fn(String) -> Option<FolderConfiguration> + Send + Sync>;
type FolderListStub = Arc<dyn Fn() -> Vec<FolderConfiguration> + Send + Sync>;
type FolderPasswordsStub = Arc<dyn Fn(DeviceID) -> HashMap<String, String> + Send + Sync>;
type FoldersStub = Arc<dyn Fn() -> HashMap<String, FolderConfiguration> + Send + Sync>;
type GuiStub = Arc<dyn Fn() -> GUIConfiguration + Send + Sync>;
type IgnoredDeviceStub = Arc<dyn Fn(DeviceID) -> bool + Send + Sync>;
type IgnoredDevicesStub = Arc<dyn Fn() -> Vec<ObservedDevice> + Send + Sync>;
type IgnoredFolderStub = Arc<dyn Fn(DeviceID, String) -> bool + Send + Sync>;
type LdapStub = Arc<dyn Fn() -> LDAPConfiguration + Send + Sync>;
type ModifyStub = Arc<dyn Fn(ModifyFunction) -> Result<Arc<dyn Waiter>, Error> + Send + Sync>;
type MyIdStub = Arc<dyn Fn() -> DeviceID + Send + Sync>;
type OptionsStub = Arc<dyn Fn() -> OptionsConfiguration + Send + Sync>;
type RawCopyStub = Arc<dyn Fn() -> Configuration + Send + Sync>;
type RemoveDeviceStub = Arc<dyn Fn(DeviceID) -> Result<Arc<dyn Waiter>, Error> + Send + Sync>;
type RemoveFolderStub = Arc<dyn Fn(String) -> Result<Arc<dyn Waiter>, Error> + Send + Sync>;
type RequiresRestartStub = Arc<dyn Fn() -> bool + Send + Sync>;
type SaveStub = Arc<dyn Fn() -> Result<(), Error> + Send + Sync>;
type ServeStub = Arc<dyn Fn(Context) -> Result<(), Error> + Send + Sync>;
type SubscribeStub = Arc<dyn Fn(Arc<dyn Committer>) -> Configuration + Send + Sync>;
type UnsubscribeStub = Arc<dyn Fn(Arc<dyn Committer>) + Send + Sync>;

/// A recorded call's arguments, as Go's `[]interface{}`. A Modify call's
/// function is handed to the stub (or dropped) and is not recorded.
#[derive(Clone)]
pub enum Invocation {
    ConfigPath,
    DefaultDevice,
    DefaultFolder,
    DefaultIgnores,
    Device(DeviceID),
    DeviceList,
    Devices,
    Folder(String),
    FolderList,
    FolderPasswords(DeviceID),
    Folders,
    GUI,
    IgnoredDevice(DeviceID),
    IgnoredDevices,
    IgnoredFolder(DeviceID, String),
    LDAP,
    Modify,
    MyID,
    Options,
    RawCopy,
    RemoveDevice(DeviceID),
    RemoveFolder(String),
    RequiresRestart,
    Save,
    Serve(Context),
    Subscribe(Arc<dyn Committer>),
    Unsubscribe(Arc<dyn Committer>),
}

#[derive(Default)]
struct ConfigPathState {
    stub: Option<ConfigPathStub>,
    args_for_call: Vec<()>,
    returns: Option<String>,
    returns_on_call: HashMap<usize, String>,
}

#[derive(Default)]
struct DefaultDeviceState {
    stub: Option<DefaultDeviceStub>,
    args_for_call: Vec<()>,
    returns: Option<DeviceConfiguration>,
    returns_on_call: HashMap<usize, DeviceConfiguration>,
}

#[derive(Default)]
struct DefaultFolderState {
    stub: Option<DefaultFolderStub>,
    args_for_call: Vec<()>,
    returns: Option<FolderConfiguration>,
    returns_on_call: HashMap<usize, FolderConfiguration>,
}

#[derive(Default)]
struct DefaultIgnoresState {
    stub: Option<DefaultIgnoresStub>,
    args_for_call: Vec<()>,
    returns: Option<Ignores>,
    returns_on_call: HashMap<usize, Ignores>,
}

#[derive(Default)]
struct DeviceState {
    stub: Option<DeviceStub>,
    args_for_call: Vec<DeviceID>,
    returns: Option<Option<DeviceConfiguration>>,
    returns_on_call: HashMap<usize, Option<DeviceConfiguration>>,
}

#[derive(Default)]
struct DeviceListState {
    stub: Option<DeviceListStub>,
    args_for_call: Vec<()>,
    returns: Option<Vec<DeviceConfiguration>>,
    returns_on_call: HashMap<usize, Vec<DeviceConfiguration>>,
}

#[derive(Default)]
struct DevicesState {
    stub: Option<DevicesStub>,
    args_for_call: Vec<()>,
    returns: Option<HashMap<DeviceID, DeviceConfiguration>>,
    returns_on_call: HashMap<usize, HashMap<DeviceID, DeviceConfiguration>>,
}

#[derive(Default)]
struct FolderState {
    stub: Option<FolderStub>,
    args_for_call: Vec<String>,
    returns: Option<Option<FolderConfiguration>>,
    returns_on_call: HashMap<usize, Option<FolderConfiguration>>,
}

#[derive(Default)]
struct FolderListState {
    stub: Option<FolderListStub>,
    args_for_call: Vec<()>,
    returns: Option<Vec<FolderConfiguration>>,
    returns_on_call: HashMap<usize, Vec<FolderConfiguration>>,
}

#[derive(Default)]
struct FolderPasswordsState {
    stub: Option<FolderPasswordsStub>,
    args_for_call: Vec<DeviceID>,
    returns: Option<HashMap<String, String>>,
    returns_on_call: HashMap<usize, HashMap<String, String>>,
}

#[derive(Default)]
struct FoldersState {
    stub: Option<FoldersStub>,
    args_for_call: Vec<()>,
    returns: Option<HashMap<String, FolderConfiguration>>,
    returns_on_call: HashMap<usize, HashMap<String, FolderConfiguration>>,
}

#[derive(Default)]
struct GuiState {
    stub: Option<GuiStub>,
    args_for_call: Vec<()>,
    returns: Option<GUIConfiguration>,
    returns_on_call: HashMap<usize, GUIConfiguration>,
}

#[derive(Default)]
struct IgnoredDeviceState {
    stub: Option<IgnoredDeviceStub>,
    args_for_call: Vec<DeviceID>,
    returns: Option<bool>,
    returns_on_call: HashMap<usize, bool>,
}

#[derive(Default)]
struct IgnoredDevicesState {
    stub: Option<IgnoredDevicesStub>,
    args_for_call: Vec<()>,
    returns: Option<Vec<ObservedDevice>>,
    returns_on_call: HashMap<usize, Vec<ObservedDevice>>,
}

#[derive(Default)]
struct IgnoredFolderState {
    stub: Option<IgnoredFolderStub>,
    args_for_call: Vec<(DeviceID, String)>,
    returns: Option<bool>,
    returns_on_call: HashMap<usize, bool>,
}

#[derive(Default)]
struct LdapState {
    stub: Option<LdapStub>,
    args_for_call: Vec<()>,
    returns: Option<LDAPConfiguration>,
    returns_on_call: HashMap<usize, LDAPConfiguration>,
}

#[derive(Default)]
struct ModifyState {
    stub: Option<ModifyStub>,
    args_for_call: Vec<()>,
    returns: Option<Result<Arc<dyn Waiter>, Error>>,
    returns_on_call: HashMap<usize, Result<Arc<dyn Waiter>, Error>>,
}

#[derive(Default)]
struct MyIdState {
    stub: Option<MyIdStub>,
    args_for_call: Vec<()>,
    returns: Option<DeviceID>,
    returns_on_call: HashMap<usize, DeviceID>,
}

#[derive(Default)]
struct OptionsState {
    stub: Option<OptionsStub>,
    args_for_call: Vec<()>,
    returns: Option<OptionsConfiguration>,
    returns_on_call: HashMap<usize, OptionsConfiguration>,
}

#[derive(Default)]
struct RawCopyState {
    stub: Option<RawCopyStub>,
    args_for_call: Vec<()>,
    returns: Option<Configuration>,
    returns_on_call: HashMap<usize, Configuration>,
}

#[derive(Default)]
struct RemoveDeviceState {
    stub: Option<RemoveDeviceStub>,
    args_for_call: Vec<DeviceID>,
    returns: Option<Result<Arc<dyn Waiter>, Error>>,
    returns_on_call: HashMap<usize, Result<Arc<dyn Waiter>, Error>>,
}

#[derive(Default)]
struct RemoveFolderState {
    stub: Option<RemoveFolderStub>,
    args_for_call: Vec<String>,
    returns: Option<Result<Arc<dyn Waiter>, Error>>,
    returns_on_call: HashMap<usize, Result<Arc<dyn Waiter>, Error>>,
}

#[derive(Default)]
struct RequiresRestartState {
    stub: Option<RequiresRestartStub>,
    args_for_call: Vec<()>,
    returns: Option<bool>,
    returns_on_call: HashMap<usize, bool>,
}

#[derive(Default)]
struct SaveState {
    stub: Option<SaveStub>,
    args_for_call: Vec<()>,
    returns: Option<Result<(), Error>>,
    returns_on_call: HashMap<usize, Result<(), Error>>,
}

#[derive(Default)]
struct ServeState {
    stub: Option<ServeStub>,
    args_for_call: Vec<Context>,
    returns: Option<Result<(), Error>>,
    returns_on_call: HashMap<usize, Result<(), Error>>,
}

#[derive(Default)]
struct SubscribeState {
    stub: Option<SubscribeStub>,
    args_for_call: Vec<Arc<dyn Committer>>,
    returns: Option<Configuration>,
    returns_on_call: HashMap<usize, Configuration>,
}

#[derive(Default)]
struct UnsubscribeState {
    stub: Option<UnsubscribeStub>,
    args_for_call: Vec<Arc<dyn Committer>>,
}

/// Go's `mocks.Wrapper`: a counterfeiter fake of [crate::Wrapper]. Unset
/// returns are the zero values; a waiter is a no-op one, as Go's nil waiter
/// would panic.
#[derive(Default)]
pub struct Wrapper {
    config_path_mutex: RwLock<ConfigPathState>,
    default_device_mutex: RwLock<DefaultDeviceState>,
    default_folder_mutex: RwLock<DefaultFolderState>,
    default_ignores_mutex: RwLock<DefaultIgnoresState>,
    device_mutex: RwLock<DeviceState>,
    device_list_mutex: RwLock<DeviceListState>,
    devices_mutex: RwLock<DevicesState>,
    folder_mutex: RwLock<FolderState>,
    folder_list_mutex: RwLock<FolderListState>,
    folder_passwords_mutex: RwLock<FolderPasswordsState>,
    folders_mutex: RwLock<FoldersState>,
    gui_mutex: RwLock<GuiState>,
    ignored_device_mutex: RwLock<IgnoredDeviceState>,
    ignored_devices_mutex: RwLock<IgnoredDevicesState>,
    ignored_folder_mutex: RwLock<IgnoredFolderState>,
    ldap_mutex: RwLock<LdapState>,
    modify_mutex: RwLock<ModifyState>,
    my_id_mutex: RwLock<MyIdState>,
    options_mutex: RwLock<OptionsState>,
    raw_copy_mutex: RwLock<RawCopyState>,
    remove_device_mutex: RwLock<RemoveDeviceState>,
    remove_folder_mutex: RwLock<RemoveFolderState>,
    requires_restart_mutex: RwLock<RequiresRestartState>,
    save_mutex: RwLock<SaveState>,
    serve_mutex: RwLock<ServeState>,
    subscribe_mutex: RwLock<SubscribeState>,
    unsubscribe_mutex: RwLock<UnsubscribeState>,
    invocations: Mutex<HashMap<String, Vec<Invocation>>>,
}

impl crate::Wrapper for Wrapper {
    fn config_path(&self) -> String {
        let mut m = self.config_path_mutex.write().unwrap();
        let specific = m.returns_on_call.get(&m.args_for_call.len()).cloned();
        m.args_for_call.push(());
        let stub = m.stub.clone();
        let fake_returns = m.returns.clone();
        self.record_invocation("ConfigPath", Invocation::ConfigPath);
        drop(m);
        if let Some(stub) = stub {
            return stub();
        }
        specific.or(fake_returns).unwrap_or_else(|| String::new())
    }

    fn default_device(&self) -> DeviceConfiguration {
        let mut m = self.default_device_mutex.write().unwrap();
        let specific = m.returns_on_call.get(&m.args_for_call.len()).cloned();
        m.args_for_call.push(());
        let stub = m.stub.clone();
        let fake_returns = m.returns.clone();
        self.record_invocation("DefaultDevice", Invocation::DefaultDevice);
        drop(m);
        if let Some(stub) = stub {
            return stub();
        }
        specific
            .or(fake_returns)
            .unwrap_or_else(|| Default::default())
    }

    fn default_folder(&self) -> FolderConfiguration {
        let mut m = self.default_folder_mutex.write().unwrap();
        let specific = m.returns_on_call.get(&m.args_for_call.len()).cloned();
        m.args_for_call.push(());
        let stub = m.stub.clone();
        let fake_returns = m.returns.clone();
        self.record_invocation("DefaultFolder", Invocation::DefaultFolder);
        drop(m);
        if let Some(stub) = stub {
            return stub();
        }
        specific
            .or(fake_returns)
            .unwrap_or_else(|| Default::default())
    }

    fn default_ignores(&self) -> Ignores {
        let mut m = self.default_ignores_mutex.write().unwrap();
        let specific = m.returns_on_call.get(&m.args_for_call.len()).cloned();
        m.args_for_call.push(());
        let stub = m.stub.clone();
        let fake_returns = m.returns.clone();
        self.record_invocation("DefaultIgnores", Invocation::DefaultIgnores);
        drop(m);
        if let Some(stub) = stub {
            return stub();
        }
        specific
            .or(fake_returns)
            .unwrap_or_else(|| Default::default())
    }

    fn device(&self, arg1: DeviceID) -> Option<DeviceConfiguration> {
        let mut m = self.device_mutex.write().unwrap();
        let specific = m.returns_on_call.get(&m.args_for_call.len()).cloned();
        m.args_for_call.push(arg1);
        let stub = m.stub.clone();
        let fake_returns = m.returns.clone();
        self.record_invocation("Device", Invocation::Device(arg1));
        drop(m);
        if let Some(stub) = stub {
            return stub(arg1);
        }
        specific.or(fake_returns).unwrap_or_else(|| None)
    }

    fn device_list(&self) -> Vec<DeviceConfiguration> {
        let mut m = self.device_list_mutex.write().unwrap();
        let specific = m.returns_on_call.get(&m.args_for_call.len()).cloned();
        m.args_for_call.push(());
        let stub = m.stub.clone();
        let fake_returns = m.returns.clone();
        self.record_invocation("DeviceList", Invocation::DeviceList);
        drop(m);
        if let Some(stub) = stub {
            return stub();
        }
        specific.or(fake_returns).unwrap_or_else(|| Vec::new())
    }

    fn devices(&self) -> HashMap<DeviceID, DeviceConfiguration> {
        let mut m = self.devices_mutex.write().unwrap();
        let specific = m.returns_on_call.get(&m.args_for_call.len()).cloned();
        m.args_for_call.push(());
        let stub = m.stub.clone();
        let fake_returns = m.returns.clone();
        self.record_invocation("Devices", Invocation::Devices);
        drop(m);
        if let Some(stub) = stub {
            return stub();
        }
        specific.or(fake_returns).unwrap_or_else(|| HashMap::new())
    }

    fn folder(&self, arg1: &str) -> Option<FolderConfiguration> {
        let mut m = self.folder_mutex.write().unwrap();
        let specific = m.returns_on_call.get(&m.args_for_call.len()).cloned();
        m.args_for_call.push(arg1.to_string());
        let stub = m.stub.clone();
        let fake_returns = m.returns.clone();
        self.record_invocation("Folder", Invocation::Folder(arg1.to_string()));
        drop(m);
        if let Some(stub) = stub {
            return stub(arg1.to_string());
        }
        specific.or(fake_returns).unwrap_or_else(|| None)
    }

    fn folder_list(&self) -> Vec<FolderConfiguration> {
        let mut m = self.folder_list_mutex.write().unwrap();
        let specific = m.returns_on_call.get(&m.args_for_call.len()).cloned();
        m.args_for_call.push(());
        let stub = m.stub.clone();
        let fake_returns = m.returns.clone();
        self.record_invocation("FolderList", Invocation::FolderList);
        drop(m);
        if let Some(stub) = stub {
            return stub();
        }
        specific.or(fake_returns).unwrap_or_else(|| Vec::new())
    }

    fn folder_passwords(&self, arg1: DeviceID) -> HashMap<String, String> {
        let mut m = self.folder_passwords_mutex.write().unwrap();
        let specific = m.returns_on_call.get(&m.args_for_call.len()).cloned();
        m.args_for_call.push(arg1);
        let stub = m.stub.clone();
        let fake_returns = m.returns.clone();
        self.record_invocation("FolderPasswords", Invocation::FolderPasswords(arg1));
        drop(m);
        if let Some(stub) = stub {
            return stub(arg1);
        }
        specific.or(fake_returns).unwrap_or_else(|| HashMap::new())
    }

    fn folders(&self) -> HashMap<String, FolderConfiguration> {
        let mut m = self.folders_mutex.write().unwrap();
        let specific = m.returns_on_call.get(&m.args_for_call.len()).cloned();
        m.args_for_call.push(());
        let stub = m.stub.clone();
        let fake_returns = m.returns.clone();
        self.record_invocation("Folders", Invocation::Folders);
        drop(m);
        if let Some(stub) = stub {
            return stub();
        }
        specific.or(fake_returns).unwrap_or_else(|| HashMap::new())
    }

    fn gui(&self) -> GUIConfiguration {
        let mut m = self.gui_mutex.write().unwrap();
        let specific = m.returns_on_call.get(&m.args_for_call.len()).cloned();
        m.args_for_call.push(());
        let stub = m.stub.clone();
        let fake_returns = m.returns.clone();
        self.record_invocation("GUI", Invocation::GUI);
        drop(m);
        if let Some(stub) = stub {
            return stub();
        }
        specific
            .or(fake_returns)
            .unwrap_or_else(|| Default::default())
    }

    fn ignored_device(&self, arg1: DeviceID) -> bool {
        let mut m = self.ignored_device_mutex.write().unwrap();
        let specific = m.returns_on_call.get(&m.args_for_call.len()).cloned();
        m.args_for_call.push(arg1);
        let stub = m.stub.clone();
        let fake_returns = m.returns.clone();
        self.record_invocation("IgnoredDevice", Invocation::IgnoredDevice(arg1));
        drop(m);
        if let Some(stub) = stub {
            return stub(arg1);
        }
        specific.or(fake_returns).unwrap_or_else(|| false)
    }

    fn ignored_devices(&self) -> Vec<ObservedDevice> {
        let mut m = self.ignored_devices_mutex.write().unwrap();
        let specific = m.returns_on_call.get(&m.args_for_call.len()).cloned();
        m.args_for_call.push(());
        let stub = m.stub.clone();
        let fake_returns = m.returns.clone();
        self.record_invocation("IgnoredDevices", Invocation::IgnoredDevices);
        drop(m);
        if let Some(stub) = stub {
            return stub();
        }
        specific.or(fake_returns).unwrap_or_else(|| Vec::new())
    }

    fn ignored_folder(&self, arg1: DeviceID, arg2: &str) -> bool {
        let mut m = self.ignored_folder_mutex.write().unwrap();
        let specific = m.returns_on_call.get(&m.args_for_call.len()).cloned();
        m.args_for_call.push((arg1, arg2.to_string()));
        let stub = m.stub.clone();
        let fake_returns = m.returns.clone();
        self.record_invocation(
            "IgnoredFolder",
            Invocation::IgnoredFolder(arg1, arg2.to_string()),
        );
        drop(m);
        if let Some(stub) = stub {
            return stub(arg1, arg2.to_string());
        }
        specific.or(fake_returns).unwrap_or_else(|| false)
    }

    fn ldap(&self) -> LDAPConfiguration {
        let mut m = self.ldap_mutex.write().unwrap();
        let specific = m.returns_on_call.get(&m.args_for_call.len()).cloned();
        m.args_for_call.push(());
        let stub = m.stub.clone();
        let fake_returns = m.returns.clone();
        self.record_invocation("LDAP", Invocation::LDAP);
        drop(m);
        if let Some(stub) = stub {
            return stub();
        }
        specific
            .or(fake_returns)
            .unwrap_or_else(|| Default::default())
    }

    fn modify(&self, arg1: ModifyFunction) -> Result<Arc<dyn Waiter>, Error> {
        let mut m = self.modify_mutex.write().unwrap();
        let specific = m.returns_on_call.get(&m.args_for_call.len()).cloned();
        m.args_for_call.push(());
        let stub = m.stub.clone();
        let fake_returns = m.returns.clone();
        self.record_invocation("Modify", Invocation::Modify);
        drop(m);
        if let Some(stub) = stub {
            return stub(arg1);
        }
        specific
            .or(fake_returns)
            .unwrap_or_else(|| Ok(noop_waiter()))
    }

    fn my_id(&self) -> DeviceID {
        let mut m = self.my_id_mutex.write().unwrap();
        let specific = m.returns_on_call.get(&m.args_for_call.len()).cloned();
        m.args_for_call.push(());
        let stub = m.stub.clone();
        let fake_returns = m.returns.clone();
        self.record_invocation("MyID", Invocation::MyID);
        drop(m);
        if let Some(stub) = stub {
            return stub();
        }
        specific
            .or(fake_returns)
            .unwrap_or_else(|| DeviceID::default())
    }

    fn options(&self) -> OptionsConfiguration {
        let mut m = self.options_mutex.write().unwrap();
        let specific = m.returns_on_call.get(&m.args_for_call.len()).cloned();
        m.args_for_call.push(());
        let stub = m.stub.clone();
        let fake_returns = m.returns.clone();
        self.record_invocation("Options", Invocation::Options);
        drop(m);
        if let Some(stub) = stub {
            return stub();
        }
        specific
            .or(fake_returns)
            .unwrap_or_else(|| Default::default())
    }

    fn raw_copy(&self) -> Configuration {
        let mut m = self.raw_copy_mutex.write().unwrap();
        let specific = m.returns_on_call.get(&m.args_for_call.len()).cloned();
        m.args_for_call.push(());
        let stub = m.stub.clone();
        let fake_returns = m.returns.clone();
        self.record_invocation("RawCopy", Invocation::RawCopy);
        drop(m);
        if let Some(stub) = stub {
            return stub();
        }
        specific
            .or(fake_returns)
            .unwrap_or_else(|| Default::default())
    }

    fn remove_device(&self, arg1: DeviceID) -> Result<Arc<dyn Waiter>, Error> {
        let mut m = self.remove_device_mutex.write().unwrap();
        let specific = m.returns_on_call.get(&m.args_for_call.len()).cloned();
        m.args_for_call.push(arg1);
        let stub = m.stub.clone();
        let fake_returns = m.returns.clone();
        self.record_invocation("RemoveDevice", Invocation::RemoveDevice(arg1));
        drop(m);
        if let Some(stub) = stub {
            return stub(arg1);
        }
        specific
            .or(fake_returns)
            .unwrap_or_else(|| Ok(noop_waiter()))
    }

    fn remove_folder(&self, arg1: &str) -> Result<Arc<dyn Waiter>, Error> {
        let mut m = self.remove_folder_mutex.write().unwrap();
        let specific = m.returns_on_call.get(&m.args_for_call.len()).cloned();
        m.args_for_call.push(arg1.to_string());
        let stub = m.stub.clone();
        let fake_returns = m.returns.clone();
        self.record_invocation("RemoveFolder", Invocation::RemoveFolder(arg1.to_string()));
        drop(m);
        if let Some(stub) = stub {
            return stub(arg1.to_string());
        }
        specific
            .or(fake_returns)
            .unwrap_or_else(|| Ok(noop_waiter()))
    }

    fn requires_restart(&self) -> bool {
        let mut m = self.requires_restart_mutex.write().unwrap();
        let specific = m.returns_on_call.get(&m.args_for_call.len()).cloned();
        m.args_for_call.push(());
        let stub = m.stub.clone();
        let fake_returns = m.returns.clone();
        self.record_invocation("RequiresRestart", Invocation::RequiresRestart);
        drop(m);
        if let Some(stub) = stub {
            return stub();
        }
        specific.or(fake_returns).unwrap_or_else(|| false)
    }

    fn save(&self) -> Result<(), Error> {
        let mut m = self.save_mutex.write().unwrap();
        let specific = m.returns_on_call.get(&m.args_for_call.len()).cloned();
        m.args_for_call.push(());
        let stub = m.stub.clone();
        let fake_returns = m.returns.clone();
        self.record_invocation("Save", Invocation::Save);
        drop(m);
        if let Some(stub) = stub {
            return stub();
        }
        specific.or(fake_returns).unwrap_or_else(|| Ok(()))
    }

    fn subscribe(&self, arg1: Arc<dyn Committer>) -> Configuration {
        let mut m = self.subscribe_mutex.write().unwrap();
        let specific = m.returns_on_call.get(&m.args_for_call.len()).cloned();
        m.args_for_call.push(arg1.clone());
        let stub = m.stub.clone();
        let fake_returns = m.returns.clone();
        self.record_invocation("Subscribe", Invocation::Subscribe(arg1.clone()));
        drop(m);
        if let Some(stub) = stub {
            return stub(arg1);
        }
        specific
            .or(fake_returns)
            .unwrap_or_else(|| Default::default())
    }

    fn unsubscribe(&self, arg1: &Arc<dyn Committer>) {
        let mut m = self.unsubscribe_mutex.write().unwrap();
        m.args_for_call.push(arg1.clone());
        let stub = m.stub.clone();
        self.record_invocation("Unsubscribe", Invocation::Unsubscribe(arg1.clone()));
        drop(m);
        if let Some(stub) = stub {
            stub(arg1.clone());
        }
    }
}

impl suture::Service for Wrapper {
    fn serve(&self, arg1: Context) -> Result<(), Error> {
        let mut m = self.serve_mutex.write().unwrap();
        let specific = m.returns_on_call.get(&m.args_for_call.len()).cloned();
        m.args_for_call.push(arg1.clone());
        let stub = m.stub.clone();
        let fake_returns = m.returns.clone();
        self.record_invocation("Serve", Invocation::Serve(arg1.clone()));
        drop(m);
        if let Some(stub) = stub {
            return stub(arg1);
        }
        specific.or(fake_returns).unwrap_or_else(|| Ok(()))
    }
}

impl Wrapper {
    pub fn config_path_call_count(&self) -> usize {
        self.config_path_mutex.read().unwrap().args_for_call.len()
    }

    pub fn config_path_calls(&self, stub: impl Fn() -> String + Send + Sync + 'static) {
        self.config_path_mutex.write().unwrap().stub = Some(Arc::new(stub));
    }

    pub fn config_path_returns(&self, result: String) {
        let mut m = self.config_path_mutex.write().unwrap();
        m.stub = None;
        m.returns = Some(result);
    }

    pub fn config_path_returns_on_call(&self, i: usize, result: String) {
        let mut m = self.config_path_mutex.write().unwrap();
        m.stub = None;
        m.returns_on_call.insert(i, result);
    }

    pub fn default_device_call_count(&self) -> usize {
        self.default_device_mutex
            .read()
            .unwrap()
            .args_for_call
            .len()
    }

    pub fn default_device_calls(
        &self,
        stub: impl Fn() -> DeviceConfiguration + Send + Sync + 'static,
    ) {
        self.default_device_mutex.write().unwrap().stub = Some(Arc::new(stub));
    }

    pub fn default_device_returns(&self, result: DeviceConfiguration) {
        let mut m = self.default_device_mutex.write().unwrap();
        m.stub = None;
        m.returns = Some(result);
    }

    pub fn default_device_returns_on_call(&self, i: usize, result: DeviceConfiguration) {
        let mut m = self.default_device_mutex.write().unwrap();
        m.stub = None;
        m.returns_on_call.insert(i, result);
    }

    pub fn default_folder_call_count(&self) -> usize {
        self.default_folder_mutex
            .read()
            .unwrap()
            .args_for_call
            .len()
    }

    pub fn default_folder_calls(
        &self,
        stub: impl Fn() -> FolderConfiguration + Send + Sync + 'static,
    ) {
        self.default_folder_mutex.write().unwrap().stub = Some(Arc::new(stub));
    }

    pub fn default_folder_returns(&self, result: FolderConfiguration) {
        let mut m = self.default_folder_mutex.write().unwrap();
        m.stub = None;
        m.returns = Some(result);
    }

    pub fn default_folder_returns_on_call(&self, i: usize, result: FolderConfiguration) {
        let mut m = self.default_folder_mutex.write().unwrap();
        m.stub = None;
        m.returns_on_call.insert(i, result);
    }

    pub fn default_ignores_call_count(&self) -> usize {
        self.default_ignores_mutex
            .read()
            .unwrap()
            .args_for_call
            .len()
    }

    pub fn default_ignores_calls(&self, stub: impl Fn() -> Ignores + Send + Sync + 'static) {
        self.default_ignores_mutex.write().unwrap().stub = Some(Arc::new(stub));
    }

    pub fn default_ignores_returns(&self, result: Ignores) {
        let mut m = self.default_ignores_mutex.write().unwrap();
        m.stub = None;
        m.returns = Some(result);
    }

    pub fn default_ignores_returns_on_call(&self, i: usize, result: Ignores) {
        let mut m = self.default_ignores_mutex.write().unwrap();
        m.stub = None;
        m.returns_on_call.insert(i, result);
    }

    pub fn device_call_count(&self) -> usize {
        self.device_mutex.read().unwrap().args_for_call.len()
    }

    pub fn device_calls(
        &self,
        stub: impl Fn(DeviceID) -> Option<DeviceConfiguration> + Send + Sync + 'static,
    ) {
        self.device_mutex.write().unwrap().stub = Some(Arc::new(stub));
    }

    pub fn device_args_for_call(&self, i: usize) -> DeviceID {
        self.device_mutex.read().unwrap().args_for_call[i].clone()
    }

    pub fn device_returns(&self, result: Option<DeviceConfiguration>) {
        let mut m = self.device_mutex.write().unwrap();
        m.stub = None;
        m.returns = Some(result);
    }

    pub fn device_returns_on_call(&self, i: usize, result: Option<DeviceConfiguration>) {
        let mut m = self.device_mutex.write().unwrap();
        m.stub = None;
        m.returns_on_call.insert(i, result);
    }

    pub fn device_list_call_count(&self) -> usize {
        self.device_list_mutex.read().unwrap().args_for_call.len()
    }

    pub fn device_list_calls(
        &self,
        stub: impl Fn() -> Vec<DeviceConfiguration> + Send + Sync + 'static,
    ) {
        self.device_list_mutex.write().unwrap().stub = Some(Arc::new(stub));
    }

    pub fn device_list_returns(&self, result: Vec<DeviceConfiguration>) {
        let mut m = self.device_list_mutex.write().unwrap();
        m.stub = None;
        m.returns = Some(result);
    }

    pub fn device_list_returns_on_call(&self, i: usize, result: Vec<DeviceConfiguration>) {
        let mut m = self.device_list_mutex.write().unwrap();
        m.stub = None;
        m.returns_on_call.insert(i, result);
    }

    pub fn devices_call_count(&self) -> usize {
        self.devices_mutex.read().unwrap().args_for_call.len()
    }

    pub fn devices_calls(
        &self,
        stub: impl Fn() -> HashMap<DeviceID, DeviceConfiguration> + Send + Sync + 'static,
    ) {
        self.devices_mutex.write().unwrap().stub = Some(Arc::new(stub));
    }

    pub fn devices_returns(&self, result: HashMap<DeviceID, DeviceConfiguration>) {
        let mut m = self.devices_mutex.write().unwrap();
        m.stub = None;
        m.returns = Some(result);
    }

    pub fn devices_returns_on_call(
        &self,
        i: usize,
        result: HashMap<DeviceID, DeviceConfiguration>,
    ) {
        let mut m = self.devices_mutex.write().unwrap();
        m.stub = None;
        m.returns_on_call.insert(i, result);
    }

    pub fn folder_call_count(&self) -> usize {
        self.folder_mutex.read().unwrap().args_for_call.len()
    }

    pub fn folder_calls(
        &self,
        stub: impl Fn(String) -> Option<FolderConfiguration> + Send + Sync + 'static,
    ) {
        self.folder_mutex.write().unwrap().stub = Some(Arc::new(stub));
    }

    pub fn folder_args_for_call(&self, i: usize) -> String {
        self.folder_mutex.read().unwrap().args_for_call[i].clone()
    }

    pub fn folder_returns(&self, result: Option<FolderConfiguration>) {
        let mut m = self.folder_mutex.write().unwrap();
        m.stub = None;
        m.returns = Some(result);
    }

    pub fn folder_returns_on_call(&self, i: usize, result: Option<FolderConfiguration>) {
        let mut m = self.folder_mutex.write().unwrap();
        m.stub = None;
        m.returns_on_call.insert(i, result);
    }

    pub fn folder_list_call_count(&self) -> usize {
        self.folder_list_mutex.read().unwrap().args_for_call.len()
    }

    pub fn folder_list_calls(
        &self,
        stub: impl Fn() -> Vec<FolderConfiguration> + Send + Sync + 'static,
    ) {
        self.folder_list_mutex.write().unwrap().stub = Some(Arc::new(stub));
    }

    pub fn folder_list_returns(&self, result: Vec<FolderConfiguration>) {
        let mut m = self.folder_list_mutex.write().unwrap();
        m.stub = None;
        m.returns = Some(result);
    }

    pub fn folder_list_returns_on_call(&self, i: usize, result: Vec<FolderConfiguration>) {
        let mut m = self.folder_list_mutex.write().unwrap();
        m.stub = None;
        m.returns_on_call.insert(i, result);
    }

    pub fn folder_passwords_call_count(&self) -> usize {
        self.folder_passwords_mutex
            .read()
            .unwrap()
            .args_for_call
            .len()
    }

    pub fn folder_passwords_calls(
        &self,
        stub: impl Fn(DeviceID) -> HashMap<String, String> + Send + Sync + 'static,
    ) {
        self.folder_passwords_mutex.write().unwrap().stub = Some(Arc::new(stub));
    }

    pub fn folder_passwords_args_for_call(&self, i: usize) -> DeviceID {
        self.folder_passwords_mutex.read().unwrap().args_for_call[i].clone()
    }

    pub fn folder_passwords_returns(&self, result: HashMap<String, String>) {
        let mut m = self.folder_passwords_mutex.write().unwrap();
        m.stub = None;
        m.returns = Some(result);
    }

    pub fn folder_passwords_returns_on_call(&self, i: usize, result: HashMap<String, String>) {
        let mut m = self.folder_passwords_mutex.write().unwrap();
        m.stub = None;
        m.returns_on_call.insert(i, result);
    }

    pub fn folders_call_count(&self) -> usize {
        self.folders_mutex.read().unwrap().args_for_call.len()
    }

    pub fn folders_calls(
        &self,
        stub: impl Fn() -> HashMap<String, FolderConfiguration> + Send + Sync + 'static,
    ) {
        self.folders_mutex.write().unwrap().stub = Some(Arc::new(stub));
    }

    pub fn folders_returns(&self, result: HashMap<String, FolderConfiguration>) {
        let mut m = self.folders_mutex.write().unwrap();
        m.stub = None;
        m.returns = Some(result);
    }

    pub fn folders_returns_on_call(&self, i: usize, result: HashMap<String, FolderConfiguration>) {
        let mut m = self.folders_mutex.write().unwrap();
        m.stub = None;
        m.returns_on_call.insert(i, result);
    }

    pub fn gui_call_count(&self) -> usize {
        self.gui_mutex.read().unwrap().args_for_call.len()
    }

    pub fn gui_calls(&self, stub: impl Fn() -> GUIConfiguration + Send + Sync + 'static) {
        self.gui_mutex.write().unwrap().stub = Some(Arc::new(stub));
    }

    pub fn gui_returns(&self, result: GUIConfiguration) {
        let mut m = self.gui_mutex.write().unwrap();
        m.stub = None;
        m.returns = Some(result);
    }

    pub fn gui_returns_on_call(&self, i: usize, result: GUIConfiguration) {
        let mut m = self.gui_mutex.write().unwrap();
        m.stub = None;
        m.returns_on_call.insert(i, result);
    }

    pub fn ignored_device_call_count(&self) -> usize {
        self.ignored_device_mutex
            .read()
            .unwrap()
            .args_for_call
            .len()
    }

    pub fn ignored_device_calls(&self, stub: impl Fn(DeviceID) -> bool + Send + Sync + 'static) {
        self.ignored_device_mutex.write().unwrap().stub = Some(Arc::new(stub));
    }

    pub fn ignored_device_args_for_call(&self, i: usize) -> DeviceID {
        self.ignored_device_mutex.read().unwrap().args_for_call[i].clone()
    }

    pub fn ignored_device_returns(&self, result: bool) {
        let mut m = self.ignored_device_mutex.write().unwrap();
        m.stub = None;
        m.returns = Some(result);
    }

    pub fn ignored_device_returns_on_call(&self, i: usize, result: bool) {
        let mut m = self.ignored_device_mutex.write().unwrap();
        m.stub = None;
        m.returns_on_call.insert(i, result);
    }

    pub fn ignored_devices_call_count(&self) -> usize {
        self.ignored_devices_mutex
            .read()
            .unwrap()
            .args_for_call
            .len()
    }

    pub fn ignored_devices_calls(
        &self,
        stub: impl Fn() -> Vec<ObservedDevice> + Send + Sync + 'static,
    ) {
        self.ignored_devices_mutex.write().unwrap().stub = Some(Arc::new(stub));
    }

    pub fn ignored_devices_returns(&self, result: Vec<ObservedDevice>) {
        let mut m = self.ignored_devices_mutex.write().unwrap();
        m.stub = None;
        m.returns = Some(result);
    }

    pub fn ignored_devices_returns_on_call(&self, i: usize, result: Vec<ObservedDevice>) {
        let mut m = self.ignored_devices_mutex.write().unwrap();
        m.stub = None;
        m.returns_on_call.insert(i, result);
    }

    pub fn ignored_folder_call_count(&self) -> usize {
        self.ignored_folder_mutex
            .read()
            .unwrap()
            .args_for_call
            .len()
    }

    pub fn ignored_folder_calls(
        &self,
        stub: impl Fn(DeviceID, String) -> bool + Send + Sync + 'static,
    ) {
        self.ignored_folder_mutex.write().unwrap().stub = Some(Arc::new(stub));
    }

    pub fn ignored_folder_args_for_call(&self, i: usize) -> (DeviceID, String) {
        self.ignored_folder_mutex.read().unwrap().args_for_call[i].clone()
    }

    pub fn ignored_folder_returns(&self, result: bool) {
        let mut m = self.ignored_folder_mutex.write().unwrap();
        m.stub = None;
        m.returns = Some(result);
    }

    pub fn ignored_folder_returns_on_call(&self, i: usize, result: bool) {
        let mut m = self.ignored_folder_mutex.write().unwrap();
        m.stub = None;
        m.returns_on_call.insert(i, result);
    }

    pub fn ldap_call_count(&self) -> usize {
        self.ldap_mutex.read().unwrap().args_for_call.len()
    }

    pub fn ldap_calls(&self, stub: impl Fn() -> LDAPConfiguration + Send + Sync + 'static) {
        self.ldap_mutex.write().unwrap().stub = Some(Arc::new(stub));
    }

    pub fn ldap_returns(&self, result: LDAPConfiguration) {
        let mut m = self.ldap_mutex.write().unwrap();
        m.stub = None;
        m.returns = Some(result);
    }

    pub fn ldap_returns_on_call(&self, i: usize, result: LDAPConfiguration) {
        let mut m = self.ldap_mutex.write().unwrap();
        m.stub = None;
        m.returns_on_call.insert(i, result);
    }

    pub fn modify_call_count(&self) -> usize {
        self.modify_mutex.read().unwrap().args_for_call.len()
    }

    pub fn modify_calls(
        &self,
        stub: impl Fn(ModifyFunction) -> Result<Arc<dyn Waiter>, Error> + Send + Sync + 'static,
    ) {
        self.modify_mutex.write().unwrap().stub = Some(Arc::new(stub));
    }

    pub fn modify_returns(&self, result: Result<Arc<dyn Waiter>, Error>) {
        let mut m = self.modify_mutex.write().unwrap();
        m.stub = None;
        m.returns = Some(result);
    }

    pub fn modify_returns_on_call(&self, i: usize, result: Result<Arc<dyn Waiter>, Error>) {
        let mut m = self.modify_mutex.write().unwrap();
        m.stub = None;
        m.returns_on_call.insert(i, result);
    }

    pub fn my_id_call_count(&self) -> usize {
        self.my_id_mutex.read().unwrap().args_for_call.len()
    }

    pub fn my_id_calls(&self, stub: impl Fn() -> DeviceID + Send + Sync + 'static) {
        self.my_id_mutex.write().unwrap().stub = Some(Arc::new(stub));
    }

    pub fn my_id_returns(&self, result: DeviceID) {
        let mut m = self.my_id_mutex.write().unwrap();
        m.stub = None;
        m.returns = Some(result);
    }

    pub fn my_id_returns_on_call(&self, i: usize, result: DeviceID) {
        let mut m = self.my_id_mutex.write().unwrap();
        m.stub = None;
        m.returns_on_call.insert(i, result);
    }

    pub fn options_call_count(&self) -> usize {
        self.options_mutex.read().unwrap().args_for_call.len()
    }

    pub fn options_calls(&self, stub: impl Fn() -> OptionsConfiguration + Send + Sync + 'static) {
        self.options_mutex.write().unwrap().stub = Some(Arc::new(stub));
    }

    pub fn options_returns(&self, result: OptionsConfiguration) {
        let mut m = self.options_mutex.write().unwrap();
        m.stub = None;
        m.returns = Some(result);
    }

    pub fn options_returns_on_call(&self, i: usize, result: OptionsConfiguration) {
        let mut m = self.options_mutex.write().unwrap();
        m.stub = None;
        m.returns_on_call.insert(i, result);
    }

    pub fn raw_copy_call_count(&self) -> usize {
        self.raw_copy_mutex.read().unwrap().args_for_call.len()
    }

    pub fn raw_copy_calls(&self, stub: impl Fn() -> Configuration + Send + Sync + 'static) {
        self.raw_copy_mutex.write().unwrap().stub = Some(Arc::new(stub));
    }

    pub fn raw_copy_returns(&self, result: Configuration) {
        let mut m = self.raw_copy_mutex.write().unwrap();
        m.stub = None;
        m.returns = Some(result);
    }

    pub fn raw_copy_returns_on_call(&self, i: usize, result: Configuration) {
        let mut m = self.raw_copy_mutex.write().unwrap();
        m.stub = None;
        m.returns_on_call.insert(i, result);
    }

    pub fn remove_device_call_count(&self) -> usize {
        self.remove_device_mutex.read().unwrap().args_for_call.len()
    }

    pub fn remove_device_calls(
        &self,
        stub: impl Fn(DeviceID) -> Result<Arc<dyn Waiter>, Error> + Send + Sync + 'static,
    ) {
        self.remove_device_mutex.write().unwrap().stub = Some(Arc::new(stub));
    }

    pub fn remove_device_args_for_call(&self, i: usize) -> DeviceID {
        self.remove_device_mutex.read().unwrap().args_for_call[i].clone()
    }

    pub fn remove_device_returns(&self, result: Result<Arc<dyn Waiter>, Error>) {
        let mut m = self.remove_device_mutex.write().unwrap();
        m.stub = None;
        m.returns = Some(result);
    }

    pub fn remove_device_returns_on_call(&self, i: usize, result: Result<Arc<dyn Waiter>, Error>) {
        let mut m = self.remove_device_mutex.write().unwrap();
        m.stub = None;
        m.returns_on_call.insert(i, result);
    }

    pub fn remove_folder_call_count(&self) -> usize {
        self.remove_folder_mutex.read().unwrap().args_for_call.len()
    }

    pub fn remove_folder_calls(
        &self,
        stub: impl Fn(String) -> Result<Arc<dyn Waiter>, Error> + Send + Sync + 'static,
    ) {
        self.remove_folder_mutex.write().unwrap().stub = Some(Arc::new(stub));
    }

    pub fn remove_folder_args_for_call(&self, i: usize) -> String {
        self.remove_folder_mutex.read().unwrap().args_for_call[i].clone()
    }

    pub fn remove_folder_returns(&self, result: Result<Arc<dyn Waiter>, Error>) {
        let mut m = self.remove_folder_mutex.write().unwrap();
        m.stub = None;
        m.returns = Some(result);
    }

    pub fn remove_folder_returns_on_call(&self, i: usize, result: Result<Arc<dyn Waiter>, Error>) {
        let mut m = self.remove_folder_mutex.write().unwrap();
        m.stub = None;
        m.returns_on_call.insert(i, result);
    }

    pub fn requires_restart_call_count(&self) -> usize {
        self.requires_restart_mutex
            .read()
            .unwrap()
            .args_for_call
            .len()
    }

    pub fn requires_restart_calls(&self, stub: impl Fn() -> bool + Send + Sync + 'static) {
        self.requires_restart_mutex.write().unwrap().stub = Some(Arc::new(stub));
    }

    pub fn requires_restart_returns(&self, result: bool) {
        let mut m = self.requires_restart_mutex.write().unwrap();
        m.stub = None;
        m.returns = Some(result);
    }

    pub fn requires_restart_returns_on_call(&self, i: usize, result: bool) {
        let mut m = self.requires_restart_mutex.write().unwrap();
        m.stub = None;
        m.returns_on_call.insert(i, result);
    }

    pub fn save_call_count(&self) -> usize {
        self.save_mutex.read().unwrap().args_for_call.len()
    }

    pub fn save_calls(&self, stub: impl Fn() -> Result<(), Error> + Send + Sync + 'static) {
        self.save_mutex.write().unwrap().stub = Some(Arc::new(stub));
    }

    pub fn save_returns(&self, result: Result<(), Error>) {
        let mut m = self.save_mutex.write().unwrap();
        m.stub = None;
        m.returns = Some(result);
    }

    pub fn save_returns_on_call(&self, i: usize, result: Result<(), Error>) {
        let mut m = self.save_mutex.write().unwrap();
        m.stub = None;
        m.returns_on_call.insert(i, result);
    }

    pub fn serve_call_count(&self) -> usize {
        self.serve_mutex.read().unwrap().args_for_call.len()
    }

    pub fn serve_calls(&self, stub: impl Fn(Context) -> Result<(), Error> + Send + Sync + 'static) {
        self.serve_mutex.write().unwrap().stub = Some(Arc::new(stub));
    }

    pub fn serve_args_for_call(&self, i: usize) -> Context {
        self.serve_mutex.read().unwrap().args_for_call[i].clone()
    }

    pub fn serve_returns(&self, result: Result<(), Error>) {
        let mut m = self.serve_mutex.write().unwrap();
        m.stub = None;
        m.returns = Some(result);
    }

    pub fn serve_returns_on_call(&self, i: usize, result: Result<(), Error>) {
        let mut m = self.serve_mutex.write().unwrap();
        m.stub = None;
        m.returns_on_call.insert(i, result);
    }

    pub fn subscribe_call_count(&self) -> usize {
        self.subscribe_mutex.read().unwrap().args_for_call.len()
    }

    pub fn subscribe_calls(
        &self,
        stub: impl Fn(Arc<dyn Committer>) -> Configuration + Send + Sync + 'static,
    ) {
        self.subscribe_mutex.write().unwrap().stub = Some(Arc::new(stub));
    }

    pub fn subscribe_args_for_call(&self, i: usize) -> Arc<dyn Committer> {
        self.subscribe_mutex.read().unwrap().args_for_call[i].clone()
    }

    pub fn subscribe_returns(&self, result: Configuration) {
        let mut m = self.subscribe_mutex.write().unwrap();
        m.stub = None;
        m.returns = Some(result);
    }

    pub fn subscribe_returns_on_call(&self, i: usize, result: Configuration) {
        let mut m = self.subscribe_mutex.write().unwrap();
        m.stub = None;
        m.returns_on_call.insert(i, result);
    }

    pub fn unsubscribe_call_count(&self) -> usize {
        self.unsubscribe_mutex.read().unwrap().args_for_call.len()
    }

    pub fn unsubscribe_calls(&self, stub: impl Fn(Arc<dyn Committer>) + Send + Sync + 'static) {
        self.unsubscribe_mutex.write().unwrap().stub = Some(Arc::new(stub));
    }

    pub fn unsubscribe_args_for_call(&self, i: usize) -> Arc<dyn Committer> {
        self.unsubscribe_mutex.read().unwrap().args_for_call[i].clone()
    }

    pub fn invocations(&self) -> HashMap<String, Vec<Invocation>> {
        self.invocations.lock().unwrap().clone()
    }

    fn record_invocation(&self, key: &str, args: Invocation) {
        self.invocations
            .lock()
            .unwrap()
            .entry(key.to_string())
            .or_default()
            .push(args);
    }
}
