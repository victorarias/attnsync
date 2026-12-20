// Conversion of lib/config/config.go.

//! Package config implements reading and writing of the syncthing configuration file.

use std::collections::HashMap;
use std::io::{Read, Write};
use std::sync::{Arc, LazyLock};

use go::errors::{self, Error};
use go::slog::Logger;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::debug::InstanceLogger;
use crate::encoding::{XmlStruct, json_error, json_merge_value_into};
use crate::migrations::MIGRATIONS;
use crate::net::{join_host_port, parse_url, split_host_port};
use crate::{
    DeviceConfiguration, FOLDER_TYPE_RECEIVE_ENCRYPTED, FolderConfiguration,
    FolderDeviceConfiguration, GUIConfiguration, LDAPConfiguration, ObservedDevice,
    OptionsConfiguration,
};

pub const OLDEST_HANDLED_VERSION: i64 = 10;
pub const CURRENT_VERSION: i64 = 52;
pub const MAX_RESCAN_INTERVAL_S: i64 = 365 * 24 * 60 * 60;

/// DefaultTCPPort defines default TCP port used if the URI does not specify one, for example tcp://0.0.0.0
pub const DEFAULT_TCP_PORT: i64 = 22000;
/// DefaultQUICPort defines default QUIC port used if the URI does not specify one, for example quic://0.0.0.0
pub const DEFAULT_QUIC_PORT: i64 = 22000;
/// DefaultListenAddresses should be substituted when the configuration
/// contains <listenAddress>default</listenAddress>. This is done by the
/// "consumer" of the configuration as we don't want these saved to the
/// config.
pub static DEFAULT_LISTEN_ADDRESSES: LazyLock<Vec<String>> = LazyLock::new(|| {
    vec![
        netutil::address_url(
            "tcp",
            &join_host_port("0.0.0.0", &DEFAULT_TCP_PORT.to_string()),
        ),
        "dynamic+https://relays.syncthing.net/endpoint".to_string(),
        netutil::address_url(
            "quic",
            &join_host_port("0.0.0.0", &DEFAULT_QUIC_PORT.to_string()),
        ),
    ]
});
/// DefaultDiscoveryServersV4 should be substituted when the configuration
/// contains <globalAnnounceServer>default-v4</globalAnnounceServer>.
pub const DEFAULT_DISCOVERY_SERVERS_V4: &[&str] = &[
    "https://discovery-lookup.syncthing.net/v2/?noannounce",
    "https://discovery-announce-v4.syncthing.net/v2/?nolookup",
];
/// DefaultDiscoveryServersV6 should be substituted when the configuration
/// contains <globalAnnounceServer>default-v6</globalAnnounceServer>.
pub const DEFAULT_DISCOVERY_SERVERS_V6: &[&str] = &[
    "https://discovery-lookup.syncthing.net/v2/?noannounce",
    "https://discovery-announce-v6.syncthing.net/v2/?nolookup",
];
/// DefaultDiscoveryServers should be substituted when the configuration
/// contains <globalAnnounceServer>default</globalAnnounceServer>.
/// (Go: `append(DefaultDiscoveryServersV4, DefaultDiscoveryServersV6...)`.)
pub const DEFAULT_DISCOVERY_SERVERS: &[&str] = &[
    DEFAULT_DISCOVERY_SERVERS_V4[0],
    DEFAULT_DISCOVERY_SERVERS_V4[1],
    DEFAULT_DISCOVERY_SERVERS_V6[0],
    DEFAULT_DISCOVERY_SERVERS_V6[1],
];
/// DefaultTheme is the default and fallback theme for the web UI.
pub const DEFAULT_THEME: &str = "default";
/// Default stun servers should be substituted when the configuration
/// contains <stunServer>default</stunServer>.
/// The primary stun servers are provided by us and are resolved via an SRV record
/// The fallback stun servers are used if the primary ones can't be resolved or are down.
pub const DEFAULT_FALLBACK_STUN_SERVERS: &[&str] = &[
    "stun.counterpath.com:3478",
    "stun.hitv.com:3478",
    "stun.internetcalls.com:3478",
    "stun.miwifi.com:3478",
    "stun.schlund.de:3478",
    "stun.sipgate.net:3478",
    "stun.voip.aebc.com:3478",
    "stun.voipbuster.com:3478",
    "stun.voipstunt.com:3478",
];

pub(crate) static ERR_FOLDER_ID_EMPTY: LazyLock<Error> =
    LazyLock::new(|| errors::new("folder has empty ID"));
pub(crate) static ERR_FOLDER_ID_DUPLICATE: LazyLock<Error> =
    LazyLock::new(|| errors::new("folder has duplicate ID"));
pub(crate) static ERR_FOLDER_PATH_EMPTY: LazyLock<Error> =
    LazyLock::new(|| errors::new("folder has empty path"));

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct Configuration {
    #[doc(hidden)]
    #[serde(skip)]
    pub sl: InstanceLogger,
    #[serde(rename = "version")]
    pub version: i64,
    #[serde(rename = "folders")]
    pub folders: Vec<FolderConfiguration>,
    #[serde(rename = "devices")]
    pub devices: Vec<DeviceConfiguration>,
    #[serde(rename = "gui")]
    pub gui: GUIConfiguration,
    #[serde(rename = "ldap")]
    pub ldap: LDAPConfiguration,
    #[serde(rename = "options")]
    pub options: OptionsConfiguration,
    #[serde(rename = "remoteIgnoredDevices")]
    pub ignored_devices: Vec<ObservedDevice>,
    /// Deprecated: Do not use.
    #[serde(skip)]
    pub deprecated_pending_devices: Vec<ObservedDevice>,
    #[serde(rename = "defaults")]
    pub defaults: Defaults,
}

// FillNil has nothing to fill: Rust's Vecs and maps are never nil.
structutil::structutil!(Configuration {
    nested { gui, ldap, options, defaults }
});

crate::encoding::xml_struct!(Configuration {
    version: "version,attr",
    folders: "folder",
    devices: "device",
    gui: "gui",
    ldap: "ldap",
    options: "options",
    ignored_devices: "remoteIgnoredDevice",
    deprecated_pending_devices: "pendingDevice,omitempty",
    defaults: "defaults",
});

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct Defaults {
    #[serde(rename = "folder")]
    pub folder: FolderConfiguration,
    #[serde(rename = "device")]
    pub device: DeviceConfiguration,
    #[serde(rename = "ignores")]
    pub ignores: Ignores,
}

structutil::structutil!(Defaults {
    nested { folder, device, ignores }
});

crate::encoding::xml_struct!(Defaults {
    folder: "folder",
    device: "device",
    ignores: "ignores",
});

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct Ignores {
    #[serde(rename = "lines")]
    pub lines: Vec<String>,
}

structutil::structutil!(Ignores {});

crate::encoding::xml_struct!(Ignores { lines: "line" });

pub fn new(my_id: protocol::DeviceID) -> Configuration {
    let mut cfg = Configuration {
        version: CURRENT_VERSION,
        ..Default::default()
    };

    cfg.options.unacked_notification_ids = vec!["authenticationUserAndPassword".to_string()];

    structutil::set_defaults(&mut cfg);

    // Can't happen.
    if cfg.prepare(my_id).is_err() {
        panic!("bug: error in preparing new folder");
    }

    cfg
}

impl Configuration {
    pub fn probe_free_ports(&mut self) -> Result<(), Error> {
        if self.gui.network() == "tcp" {
            let (gui_host, gui_port) = split_host_port(&self.gui.address())
                .map_err(|err| go::errorf!(err; "get default port (GUI): {}", err))?;
            let port = go::strconv::atoi(&gui_port)
                .map_err(|err| go::errorf!(err; "convert default port (GUI): {}", err))?;
            let port = get_free_port(&gui_host, &[port])
                .map_err(|err| go::errorf!(err; "get free port (GUI): {}", err))?;
            self.gui.raw_address = join_host_port(&gui_host, &port.to_string());
        }

        let port = get_free_port("0.0.0.0", &[DEFAULT_TCP_PORT])
            .map_err(|err| go::errorf!(err; "get free port (BEP): {}", err))?;
        if port == DEFAULT_TCP_PORT {
            self.options.raw_listen_addresses = vec!["default".to_string()];
        } else {
            self.options.raw_listen_addresses = vec![
                netutil::address_url("tcp", &join_host_port("0.0.0.0", &port.to_string())),
                "dynamic+https://relays.syncthing.net/endpoint".to_string(),
                netutil::address_url("quic", &join_host_port("0.0.0.0", &port.to_string())),
            ];
        }

        Ok(())
    }
}

/// The root element of the XML file (Go's `xmlConfiguration`, which embeds
/// Configuration with `XMLName xml.Name \`xml:"configuration"\``).
const XML_ROOT: &str = "configuration";

pub fn read_xml(
    mut r: impl Read,
    my_id: protocol::DeviceID,
) -> Result<(Configuration, i64), Error> {
    let mut cfg = Configuration::default();

    structutil::set_defaults(&mut cfg);

    let mut data = Vec::new();
    r.read_to_end(&mut data)?;
    let root = crate::encoding::parse_document(&data)?;
    if root.name != XML_ROOT {
        return Err(errors::new(format!(
            "expected element type <{XML_ROOT}> but have <{}>",
            root.name
        )));
    }
    cfg.unmarshal_xml(&root)?;

    let original_version = cfg.version;

    cfg.prepare(my_id)?;
    Ok((cfg, original_version))
}

pub fn read_json(mut r: impl Read, my_id: protocol::DeviceID) -> Result<Configuration, Error> {
    let mut bs = Vec::new();
    r.read_to_end(&mut bs)?;

    let mut cfg = Configuration::default();

    structutil::set_defaults(&mut cfg);

    let v: Value = serde_json::from_slice(&bs).map_err(json_error)?;
    json_merge_value_into(&mut cfg, v.clone())?;

    // Unmarshal list of devices and folders separately to set defaults
    #[derive(Deserialize)]
    struct RawFoldersDevices {
        #[serde(default)]
        folders: Option<Vec<Value>>,
        #[serde(default)]
        devices: Option<Vec<Value>>,
    }
    let raw_folders_devices: RawFoldersDevices = serde_json::from_value(v).map_err(json_error)?;

    let raw_folders = raw_folders_devices.folders.unwrap_or_default();
    cfg.folders = Vec::with_capacity(raw_folders.len());
    for bs in raw_folders {
        let mut folder = cfg.defaults.folder.copy();
        json_merge_value_into(&mut folder, bs)?;
        cfg.folders.push(folder);
    }

    let raw_devices = raw_folders_devices.devices.unwrap_or_default();
    cfg.devices = Vec::with_capacity(raw_devices.len());
    for bs in raw_devices {
        let mut device = cfg.defaults.device.copy();
        json_merge_value_into(&mut device, bs)?;
        cfg.devices.push(device);
    }

    cfg.prepare(my_id)?;
    Ok(cfg)
}

impl Configuration {
    pub fn copy(&self) -> Configuration {
        // Go deep-copies the defaults, folders, devices, options, GUI and
        // ignored devices; a Rust clone is already deep.
        self.clone()
    }

    pub fn write_xml(&self, w: &mut dyn Write) -> Result<(), Error> {
        let s = crate::encoding::marshal_indent(self, XML_ROOT, "", "    ");
        w.write_all(s.as_bytes())?;
        w.write_all(b"\n")?;
        Ok(())
    }

    /// Go has both `Prepare` and the unexported `prepare` it calls.
    pub fn prepare(&mut self, my_id: protocol::DeviceID) -> Result<(), Error> {
        self.ensure_my_device(my_id);

        let existing_devices = self.prepare_folders_and_devices(my_id)?;

        self.gui.prepare();

        let gui_pw_is_set = !self.gui.user.is_empty() && !self.gui.password.is_empty();
        self.options.prepare(gui_pw_is_set);

        self.prepare_ignored_devices(&existing_devices);

        self.defaults.prepare(my_id, &existing_devices);

        self.remove_deprecated_protocols();

        structutil::fill_nil_except_deprecated(self);

        // TestIssue1750 relies on migrations happening after preparing options.
        self.apply_migrations();

        Ok(())
    }

    fn ensure_my_device(&mut self, my_id: protocol::DeviceID) {
        if my_id == protocol::EMPTY_DEVICE_ID {
            return;
        }
        if self.devices.iter().any(|device| device.device_id == my_id) {
            return;
        }

        let my_name = hostname().unwrap_or_default();
        self.devices.push(DeviceConfiguration {
            device_id: my_id,
            name: my_name,
            ..Default::default()
        });
    }

    fn prepare_folders_and_devices(
        &mut self,
        my_id: protocol::DeviceID,
    ) -> Result<HashMap<protocol::DeviceID, DeviceConfiguration>, Error> {
        let existing_devices = self.prepare_device_list();

        let shared_folders = self.prepare_folders(my_id, &existing_devices)?;

        self.prepare_devices(&shared_folders);

        Ok(existing_devices)
    }

    /// Go maps device IDs to pointers into the device list; the folders only
    /// read them before the devices are prepared, so a copy serves.
    fn prepare_device_list(&mut self) -> HashMap<protocol::DeviceID, DeviceConfiguration> {
        // Ensure that the device list is
        // - free from duplicates
        // - no devices with empty ID
        // - sorted by ID
        // Happen before preparing folders as that needs a correct device list.
        self.devices = ensure_no_duplicate_or_empty_id_devices(std::mem::take(&mut self.devices));
        self.devices
            .sort_by(|a, b| a.device_id.compare(&b.device_id));

        // Build a list of available devices
        let mut existing_devices = HashMap::with_capacity(self.devices.len());
        for device in &self.devices {
            existing_devices.insert(device.device_id, device.clone());
        }
        existing_devices
    }

    fn prepare_folders(
        &mut self,
        my_id: protocol::DeviceID,
        existing_devices: &HashMap<protocol::DeviceID, DeviceConfiguration>,
    ) -> Result<HashMap<protocol::DeviceID, Vec<String>>, Error> {
        // Prepare folders and check for duplicates. Duplicates are bad and
        // dangerous, can't currently be resolved in the GUI, and shouldn't
        // happen when configured by the GUI. We return with an error in that
        // situation.
        let mut shared_folders: HashMap<protocol::DeviceID, Vec<String>> =
            HashMap::with_capacity(self.devices.len());
        let mut existing_folders: HashMap<String, ()> = HashMap::with_capacity(self.folders.len());
        for folder in &mut self.folders {
            if folder.id.is_empty() {
                return Err(ERR_FOLDER_ID_EMPTY.clone());
            }

            if folder.path.is_empty() {
                let err = ERR_FOLDER_PATH_EMPTY.clone();
                return Err(go::errorf!(err; "folder {}: {}", go::strconv::quote(&folder.id), err));
            }

            if existing_folders.contains_key(&folder.id) {
                let err = ERR_FOLDER_ID_DUPLICATE.clone();
                return Err(go::errorf!(err; "folder {}: {}", go::strconv::quote(&folder.id), err));
            }

            folder.prepare(my_id, existing_devices);

            existing_folders.insert(folder.id.clone(), ());

            for dev in &folder.devices {
                shared_folders
                    .entry(dev.device_id)
                    .or_default()
                    .push(folder.id.clone());
            }
        }
        // Ensure that the folder list is sorted by ID
        self.folders.sort_by(|a, b| a.id.cmp(&b.id));
        Ok(shared_folders)
    }

    fn prepare_devices(&mut self, shared_folders: &HashMap<protocol::DeviceID, Vec<String>>) {
        for device in &mut self.devices {
            let shared = shared_folders
                .get(&device.device_id)
                .map_or(&[][..], Vec::as_slice);
            device.prepare(shared);
        }
    }

    fn prepare_ignored_devices(
        &mut self,
        existing_devices: &HashMap<protocol::DeviceID, DeviceConfiguration>,
    ) -> HashMap<protocol::DeviceID, bool> {
        // The list of ignored devices should not contain any devices that have
        // been manually added to the config.
        let mut new_ignored_devices = Vec::with_capacity(self.ignored_devices.len());
        let mut ignored_devices = HashMap::with_capacity(self.ignored_devices.len());
        for dev in std::mem::take(&mut self.ignored_devices) {
            if !existing_devices.contains_key(&dev.id) {
                ignored_devices.insert(dev.id, true);
                new_ignored_devices.push(dev);
            }
        }
        self.ignored_devices = new_ignored_devices;
        ignored_devices
    }

    fn remove_deprecated_protocols(&mut self) {
        // Deprecated protocols are removed from the list of listeners and
        // device addresses. So far just kcp*.
        for prefix in ["kcp"] {
            self.options.raw_listen_addresses = filter_url_scheme_prefix(
                std::mem::take(&mut self.options.raw_listen_addresses),
                prefix,
            );
            for dev in &mut self.devices {
                dev.addresses =
                    filter_url_scheme_prefix(std::mem::take(&mut dev.addresses), prefix);
            }
        }
    }

    fn apply_migrations(&mut self) {
        if self.version > 0 && self.version < OLDEST_HANDLED_VERSION {
            self.logger().warn(
                "Loaded deprecated configuration version; attempting best effort conversion, but please verify manually",
                &[go::attr!("version", self.version)],
            );
        }

        // Upgrade configuration versions as appropriate
        let mut migrations = MIGRATIONS.lock().unwrap_or_else(|e| e.into_inner());
        migrations.apply(self);
    }

    /// Go returns (device, index, ok).
    pub fn device(&self, id: protocol::DeviceID) -> Option<(DeviceConfiguration, usize)> {
        self.devices
            .iter()
            .position(|device| device.device_id == id)
            .map(|i| (self.devices[i].clone(), i))
    }

    /// DeviceMap returns a map of device ID to device configuration for the given configuration.
    pub fn device_map(&self) -> HashMap<protocol::DeviceID, DeviceConfiguration> {
        let mut m = HashMap::with_capacity(self.devices.len());
        for dev in &self.devices {
            m.insert(dev.device_id, dev.clone());
        }
        m
    }

    pub fn set_device(&mut self, device: DeviceConfiguration) {
        self.set_devices(vec![device]);
    }

    pub fn set_devices(&mut self, devices: Vec<DeviceConfiguration>) {
        let mut inds = HashMap::with_capacity(self.devices.len());
        for (i, device) in self.devices.iter().enumerate() {
            inds.insert(device.device_id, i);
        }
        let mut filtered = Vec::new();
        for device in devices {
            if let Some(&i) = inds.get(&device.device_id) {
                self.devices[i] = device;
            } else {
                filtered.push(device);
            }
        }
        self.devices.extend(filtered);
    }

    /// Go returns (folder, index, ok).
    pub fn folder(&self, id: &str) -> Option<(FolderConfiguration, usize)> {
        self.folders
            .iter()
            .position(|folder| folder.id == id)
            .map(|i| (self.folders[i].clone(), i))
    }

    /// FolderMap returns a map of folder ID to folder configuration for the given configuration.
    pub fn folder_map(&self) -> HashMap<String, FolderConfiguration> {
        let mut m = HashMap::with_capacity(self.folders.len());
        for folder in &self.folders {
            m.insert(folder.id.clone(), folder.clone());
        }
        m
    }

    /// FolderPasswords returns the folder passwords set for this device, for
    /// folders that have an encryption password set.
    pub fn folder_passwords(&self, device: protocol::DeviceID) -> HashMap<String, String> {
        let mut res = HashMap::with_capacity(self.folders.len());
        for folder in &self.folders {
            if let Some(dev) = folder.device(device)
                && !dev.encryption_password.is_empty()
            {
                res.insert(folder.id.clone(), dev.encryption_password);
            }
        }
        res
    }

    pub fn set_folder(&mut self, folder: FolderConfiguration) {
        self.set_folders(vec![folder]);
    }

    pub fn set_folders(&mut self, folders: Vec<FolderConfiguration>) {
        let mut inds = HashMap::with_capacity(self.folders.len());
        for (i, folder) in self.folders.iter().enumerate() {
            inds.insert(folder.id.clone(), i);
        }
        let mut filtered = Vec::new();
        for folder in folders {
            if let Some(&i) = inds.get(&folder.id) {
                self.folders[i] = folder;
            } else {
                filtered.push(folder);
            }
        }
        self.folders.extend(filtered);
    }
}

pub(crate) fn ensure_device_present(
    mut devices: Vec<FolderDeviceConfiguration>,
    my_id: protocol::DeviceID,
) -> Vec<FolderDeviceConfiguration> {
    if my_id == protocol::EMPTY_DEVICE_ID {
        return devices;
    }
    if devices.iter().any(|device| device.device_id.equals(&my_id)) {
        return devices;
    }

    devices.push(FolderDeviceConfiguration {
        device_id: my_id,
        ..Default::default()
    });

    devices
}

pub(crate) fn ensure_existing_devices(
    mut devices: Vec<FolderDeviceConfiguration>,
    existing_devices: &HashMap<protocol::DeviceID, DeviceConfiguration>,
) -> Vec<FolderDeviceConfiguration> {
    let mut count = devices.len();
    let mut i = 0;
    while i < count {
        if !existing_devices.contains_key(&devices[i].device_id) {
            devices.swap(i, count - 1);
            count -= 1;
            continue;
        }
        i += 1;
    }
    devices.truncate(count);
    devices
}

pub(crate) fn ensure_no_duplicate_folder_devices(
    mut devices: Vec<FolderDeviceConfiguration>,
) -> Vec<FolderDeviceConfiguration> {
    let mut count = devices.len();
    let mut i = 0;
    let mut seen_devices = HashMap::new();
    while i < count {
        let id = devices[i].device_id;
        if seen_devices.contains_key(&id) {
            devices.swap(i, count - 1);
            count -= 1;
            continue;
        }
        seen_devices.insert(id, true);
        i += 1;
    }
    devices.truncate(count);
    devices
}

fn ensure_no_duplicate_or_empty_id_devices(
    mut devices: Vec<DeviceConfiguration>,
) -> Vec<DeviceConfiguration> {
    let mut count = devices.len();
    let mut i = 0;
    let mut seen_devices = HashMap::new();
    while i < count {
        let id = devices[i].device_id;
        if seen_devices.contains_key(&id) || id == protocol::EMPTY_DEVICE_ID {
            devices.swap(i, count - 1);
            count -= 1;
            continue;
        }
        seen_devices.insert(id, true);
        i += 1;
    }
    devices.truncate(count);
    devices
}

pub(crate) fn ensure_no_untrusted_trusting_sharing(
    f: &FolderConfiguration,
    mut devices: Vec<FolderDeviceConfiguration>,
    existing_devices: &HashMap<protocol::DeviceID, DeviceConfiguration>,
) -> Vec<FolderDeviceConfiguration> {
    let mut i = 0;
    while i < devices.len() {
        let dev = &devices[i];
        if !dev.encryption_password.is_empty() || f.r#type == FOLDER_TYPE_RECEIVE_ENCRYPTED {
            // There's a password set or the folder is received encrypted, no check required
            i += 1;
            continue;
        }
        if existing_devices[&dev.device_id].untrusted {
            f.logger().error(
                "Folder is shared in trusted mode with untrusted device; unsharing",
                &[dev.device_id.log_attr(), f.log_attr()],
            );
            devices = sliceutil::remove_and_zero(devices, i);
            continue;
        }
        i += 1;
    }
    devices
}

pub(crate) fn clean_symlinks(filesystem: &dyn fs::Filesystem, dir: &str) {
    if build::IS_WINDOWS {
        // We don't do symlinks on Windows. Additionally, there may
        // be things that look like symlinks that are not, which we
        // should leave alone. Deduplicated files, for example.
        return;
    }
    let _ = filesystem.walk(
        dir,
        &mut |path: &str, info: Option<Arc<dyn fs::FileInfo>>, err: Option<Error>| {
            if let Some(err) = err {
                return Err(err);
            }
            if let Some(info) = info
                && info.is_symlink()
            {
                fs::logger(filesystem).warn(
                    "Removing incorrectly versioned symlink",
                    &[slogutil::file_path(path)],
                );
                let _ = filesystem.remove(path);
                return Err(fs::SKIP_DIR.clone());
            }
            Ok(())
        },
    );
}

/// filterURLSchemePrefix returns the list of addresses after removing all
/// entries whose URL scheme matches the given prefix.
pub(crate) fn filter_url_scheme_prefix(mut addrs: Vec<String>, prefix: &str) -> Vec<String> {
    let mut i = 0;
    while i < addrs.len() {
        let Ok(uri) = parse_url(&addrs[i]) else {
            i += 1;
            continue;
        };
        if uri.scheme.starts_with(prefix) {
            addrs = sliceutil::remove_and_zero(addrs, i);
            continue;
        }
        i += 1;
    }
    addrs
}

/// tried in succession and the first to succeed is returned. If none succeed,
/// a random high port is returned.
fn get_free_port(host: &str, ports: &[i64]) -> Result<i64, Error> {
    for &port in ports {
        if listen_tcp(&join_host_port(host, &port.to_string())).is_ok() {
            return Ok(port);
        }
    }

    let c = listen_tcp(&format!("{host}:0"))?;
    let port = c.local_addr()?.port();
    Ok(i64::from(port))
}

/// Go's `net.Listen("tcp", address)`; an empty host listens on all
/// addresses.
fn listen_tcp(address: &str) -> Result<std::net::TcpListener, Error> {
    let address = if address.starts_with(':') {
        format!("0.0.0.0{address}")
    } else {
        address.to_string()
    };
    Ok(std::net::TcpListener::bind(address)?)
}

impl Defaults {
    fn prepare(
        &mut self,
        my_id: protocol::DeviceID,
        existing_devices: &HashMap<protocol::DeviceID, DeviceConfiguration>,
    ) {
        ensure_zero_for_nodefault_folder(&mut self.folder);
        ensure_zero_for_nodefault_device(&mut self.device);
        self.folder.prepare(my_id, existing_devices);
        self.device.prepare(&[]);
    }
}

/// Go's `ensureZeroForNodefault` copies the fields tagged
/// `nodefault:"true"` from a blank value by reflection: the folder's ID.
fn ensure_zero_for_nodefault_folder(target: &mut FolderConfiguration) {
    target.id = String::new();
}

/// The device's `nodefault:"true"` fields: DeviceID and IntroducedBy.
fn ensure_zero_for_nodefault_device(target: &mut DeviceConfiguration) {
    target.device_id = protocol::DeviceID::default();
    target.introduced_by = protocol::DeviceID::default();
}

impl Ignores {
    pub fn copy(&self) -> Ignores {
        self.clone()
    }
}

impl Configuration {
    pub fn logger(&self) -> Logger {
        slogutil::logger(self.sl.0.as_ref())
    }

    pub fn set_logger(&mut self, logger: Option<&Logger>) {
        self.sl = InstanceLogger(Some(slogutil::logger(logger)));
        self.defaults.folder.sl = self.sl.clone();
        self.defaults.device.sl = self.sl.clone();
        for folder in &mut self.folders {
            folder.sl = self.sl.clone();
        }
        for device in &mut self.devices {
            device.sl = self.sl.clone();
        }
    }
}

/// Go's `os.Hostname`.
pub(crate) fn hostname() -> Result<String, Error> {
    let mut buf = [0u8; 256];
    // SAFETY: buf is valid for writes of its length.
    let rc = unsafe { libc::gethostname(buf.as_mut_ptr().cast(), buf.len()) };
    if rc != 0 {
        return Err(Error::from(std::io::Error::last_os_error()));
    }
    let n = buf.iter().position(|&b| b == 0).unwrap_or(buf.len());
    Ok(String::from_utf8_lossy(&buf[..n]).into_owned())
}
