// Conversion of lib/config/migrations.go.

use std::sync::{LazyLock, Mutex};

use crate::config::clean_symlinks;
use crate::folderconfiguration::MAX_CONCURRENT_WRITES_DEFAULT;
use crate::net::parse_url;
use crate::{
    Configuration, DEFAULT_MARKER_NAME, FILESYSTEM_TYPE_BASIC, FOLDER_TYPE_SEND_ONLY,
    FOLDER_TYPE_SEND_RECEIVE, FilesystemType, Size,
};

/// migrations is the set of config migration functions, with their target
/// config version. The conversion function can be nil in which case we just
/// update the config version. The order of migrations doesn't matter here,
/// put the newest on top for readability.
///
/// Go's `migrations` and the `migrationsMut` that guards it.
pub(crate) static MIGRATIONS: LazyLock<Mutex<MigrationSet>> = LazyLock::new(|| {
    Mutex::new(MigrationSet(vec![
        Migration::new(52, Some(migrate_to_config_v52)),
        Migration::new(51, Some(migrate_to_config_v51)),
        Migration::new(50, Some(migrate_to_config_v50)),
        Migration::new(37, Some(migrate_to_config_v37)),
        Migration::new(36, Some(migrate_to_config_v36)),
        Migration::new(35, Some(migrate_to_config_v35)),
        Migration::new(34, Some(migrate_to_config_v34)),
        Migration::new(33, Some(migrate_to_config_v33)),
        Migration::new(32, Some(migrate_to_config_v32)),
        Migration::new(31, Some(migrate_to_config_v31)),
        Migration::new(30, Some(migrate_to_config_v30)),
        Migration::new(29, Some(migrate_to_config_v29)),
        Migration::new(28, Some(migrate_to_config_v28)),
        Migration::new(27, Some(migrate_to_config_v27)),
        Migration::new(26, None), // triggers database update
        Migration::new(25, Some(migrate_to_config_v25)),
        Migration::new(24, Some(migrate_to_config_v24)),
        Migration::new(23, Some(migrate_to_config_v23)),
        Migration::new(22, Some(migrate_to_config_v22)),
        Migration::new(21, Some(migrate_to_config_v21)),
        Migration::new(20, Some(migrate_to_config_v20)),
        Migration::new(19, None), // Triggers a database tweak
        Migration::new(18, Some(migrate_to_config_v18)),
        Migration::new(17, None), // Fsync = true removed
        Migration::new(16, None), // Triggers a database tweak
        Migration::new(15, Some(migrate_to_config_v15)),
        Migration::new(14, Some(migrate_to_config_v14)),
        Migration::new(13, Some(migrate_to_config_v13)),
        Migration::new(12, Some(migrate_to_config_v12)),
        Migration::new(11, Some(migrate_to_config_v11)),
    ]))
});

pub(crate) struct MigrationSet(pub Vec<Migration>);

impl MigrationSet {
    /// apply applies all the migrations in the set, as required by the current
    /// version and target version, in the correct order.
    pub fn apply(&mut self, cfg: &mut Configuration) {
        // Make sure we apply the migrations in target version order regardless
        // of how it was defined.
        self.0.sort_by_key(|m| m.target_version);

        // Apply all migrations.
        for m in &self.0 {
            m.apply(cfg);
        }
    }
}

/// A migration is a target config version and a function to do the needful
/// to reach that version. The function does not need to change the actual
/// cfg.Version field.
pub(crate) struct Migration {
    pub target_version: i64,
    pub convert: Option<fn(&mut Configuration)>,
}

impl Migration {
    pub const fn new(target_version: i64, convert: Option<fn(&mut Configuration)>) -> Migration {
        Migration {
            target_version,
            convert,
        }
    }

    /// apply applies the conversion function if the current version is below the
    /// target version and the function is not nil, and updates the current
    /// version.
    pub fn apply(&self, cfg: &mut Configuration) {
        if cfg.version >= self.target_version {
            return;
        }
        if let Some(convert) = self.convert {
            convert(cfg);
        }
        cfg.version = self.target_version;
    }
}

fn migrate_to_config_v52(cfg: &mut Configuration) {
    let old_quic_interval = (cfg.options.reconnect_interval_s / 3).max(10);
    cfg.options.reconnect_interval_s = cfg.options.reconnect_interval_s.min(old_quic_interval);
}

fn migrate_to_config_v51(cfg: &mut Configuration) {
    let old_default = 2;
    for fcfg in &mut cfg.folders {
        if fcfg.max_concurrent_writes == old_default {
            fcfg.max_concurrent_writes = MAX_CONCURRENT_WRITES_DEFAULT;
        }
    }
    if cfg.defaults.folder.max_concurrent_writes == old_default {
        cfg.defaults.folder.max_concurrent_writes = MAX_CONCURRENT_WRITES_DEFAULT;
    }
}

fn migrate_to_config_v50(_cfg: &mut Configuration) {
    // v50 is Syncthing 2.0
}

fn migrate_to_config_v37(cfg: &mut Configuration) {
    // "scan ownership" changed name to "send ownership"
    for f in &mut cfg.folders {
        f.send_ownership = f.deprecated_scan_ownership;
        f.deprecated_scan_ownership = false;
    }
}

fn migrate_to_config_v36(cfg: &mut Configuration) {
    for f in &mut cfg.folders {
        f.versioning.params.remove("cleanInterval");
    }
}

fn migrate_to_config_v35(cfg: &mut Configuration) {
    // Go's params[k] of a missing key is "".
    fn param(params: &std::collections::BTreeMap<String, String>, k: &str) -> String {
        params.get(k).cloned().unwrap_or_default()
    }
    for f in &mut cfg.folders {
        let v = &mut f.versioning;
        if !param(&v.params, "fsType").is_empty() {
            let mut fs_type = FilesystemType::default();
            let _ = fs_type.unmarshal_text(param(&v.params, "fsType").as_bytes());
            v.fs_type = fs_type;
        }
        if !param(&v.params, "versionsPath").is_empty() && param(&v.params, "fsPath").is_empty() {
            let versions_path = param(&v.params, "versionsPath");
            v.params.insert("fsPath".to_string(), versions_path);
        }
        v.fs_path = param(&v.params, "fsPath");
        v.params.remove("fsType");
        v.params.remove("fsPath");
        v.params.remove("versionsPath");
    }
}

fn migrate_to_config_v34(cfg: &mut Configuration) {
    cfg.defaults.folder.path = std::mem::take(&mut cfg.options.deprecated_default_folder_path);
}

fn migrate_to_config_v33(cfg: &mut Configuration) {
    for d in &mut cfg.devices {
        d.deprecated_pending_folders = Vec::new();
    }
    cfg.deprecated_pending_devices = Vec::new();
}

fn migrate_to_config_v32(cfg: &mut Configuration) {
    for f in &mut cfg.folders {
        f.junctions_as_dirs = true;
    }
}

fn migrate_to_config_v31(cfg: &mut Configuration) {
    // Show a notification about setting User and Password
    cfg.options
        .unacked_notification_ids
        .push("authenticationUserAndPassword".to_string());
}

fn migrate_to_config_v30(cfg: &mut Configuration) {
    // The "max concurrent scans" option is now spelled "max folder concurrency"
    // to be more general.
    cfg.options.raw_max_folder_concurrency = cfg.options.deprecated_max_concurrent_scans;
    cfg.options.deprecated_max_concurrent_scans = 0;
}

fn migrate_to_config_v29(cfg: &mut Configuration) {
    // The new crash reporting option should follow the state of global
    // discovery / usage reporting, and we should display an appropriate
    // notification.
    if cfg.options.global_ann_enabled || cfg.options.ur_accepted > 0 {
        cfg.options.cr_enabled = true;
        cfg.options
            .unacked_notification_ids
            .push("crAutoEnabled".to_string());
    } else {
        cfg.options.cr_enabled = false;
        cfg.options
            .unacked_notification_ids
            .push("crAutoDisabled".to_string());
    }
}

fn migrate_to_config_v28(cfg: &mut Configuration) {
    // Show a notification about enabling filesystem watching
    cfg.options
        .unacked_notification_ids
        .push("fsWatcherNotification".to_string());
}

fn migrate_to_config_v27(cfg: &mut Configuration) {
    for f in &mut cfg.folders {
        if f.deprecated_pullers != 0 {
            f.puller_max_pending_kib = 128 * f.deprecated_pullers;
            f.deprecated_pullers = 0;
        }
    }
}

fn migrate_to_config_v25(cfg: &mut Configuration) {
    for f in &mut cfg.folders {
        f.fs_watcher_delay_s = 10.0;
    }
}

fn migrate_to_config_v24(cfg: &mut Configuration) {
    cfg.options.ur_seen = 2;
}

fn migrate_to_config_v23(cfg: &mut Configuration) {
    // Upgrade code remains hardcoded for .stfolder despite configurable
    // marker name in later versions.

    for i in 0..cfg.folders.len() {
        let ffs = cfg.folders[i].filesystem(&[]);
        // Go skips a nil filesystem ("Invalid config posted, or tests");
        // the fs package always returns one.
        if let Ok(stat) = ffs.stat(DEFAULT_MARKER_NAME)
            && !stat.is_dir()
        {
            let mut res = ffs.remove(DEFAULT_MARKER_NAME);
            if res.is_ok() {
                res = ffs.mkdir(DEFAULT_MARKER_NAME, fs::MODE_PERM);
                let _ = ffs.hide(DEFAULT_MARKER_NAME); // ignore error
            }
            if let Err(err) = res {
                cfg.logger()
                    .warn("Failed to upgrade folder marker", &[slogutil::error(err)]);
            }
        }
    }
}

fn migrate_to_config_v22(cfg: &mut Configuration) {
    for f in &mut cfg.folders {
        f.filesystem_type = FILESYSTEM_TYPE_BASIC;
        // Migrate to templated external versioner commands
        if f.versioning.r#type == "external" {
            f.versioning
                .params
                .entry("command".to_string())
                .or_default()
                .push_str(" %FOLDER_PATH% %FILE_PATH%");
        }
    }
}

fn migrate_to_config_v21(cfg: &mut Configuration) {
    for folder in &cfg.folders {
        if folder.filesystem_type != FILESYSTEM_TYPE_BASIC {
            continue;
        }
        match folder.versioning.r#type.as_str() {
            "simple" | "trashcan" => {
                // Clean out symlinks in the known place
                clean_symlinks(&*folder.filesystem(&[]), ".stversions");
            }
            "staggered" => {
                let version_dir = folder
                    .versioning
                    .params
                    .get("versionsPath")
                    .cloned()
                    .unwrap_or_default();
                if version_dir.is_empty() {
                    // default place
                    clean_symlinks(&*folder.filesystem(&[]), ".stversions");
                } else if go::filepath::is_abs(&version_dir) {
                    // absolute
                    clean_symlinks(
                        &*fs::new_filesystem(&fs::FILESYSTEM_TYPE_BASIC, &version_dir, &[]),
                        ".",
                    );
                } else {
                    // relative to folder
                    clean_symlinks(&*folder.filesystem(&[]), &version_dir);
                }
            }
            _ => {}
        }
    }
}

fn migrate_to_config_v20(cfg: &mut Configuration) {
    cfg.options.min_home_disk_free = Size {
        value: cfg.options.deprecated_min_home_disk_free_pct,
        unit: "%".to_string(),
    };
    cfg.options.deprecated_min_home_disk_free_pct = 0.0;

    for f in &mut cfg.folders {
        f.min_disk_free = Size {
            value: f.deprecated_min_disk_free_pct,
            unit: "%".to_string(),
        };
        f.deprecated_min_disk_free_pct = 0.0;
    }
}

fn migrate_to_config_v18(cfg: &mut Configuration) {
    // Do channel selection for existing users. Those who have auto upgrades
    // and usage reporting on default to the candidate channel. Others get
    // stable.
    if cfg.options.ur_accepted > 0 && cfg.options.auto_upgrade_enabled() {
        cfg.options.upgrade_to_pre_releases = true;
    }
}

fn migrate_to_config_v15(cfg: &mut Configuration) {
    // Undo v0.13.0 broken migration

    for addr in &mut cfg.options.raw_global_ann_servers {
        match addr.as_str() {
            "default-v4v2/" => *addr = "default-v4".to_string(),
            "default-v6v2/" => *addr = "default-v6".to_string(),
            _ => {}
        }
    }
}

pub(crate) fn migrate_to_config_v14(cfg: &mut Configuration) {
    // Migrate UPnP -> NAT options
    let o = &mut cfg.options;
    o.nat_enabled = o.deprecated_upnp_enabled;
    o.deprecated_upnp_enabled = false;
    o.nat_lease_m = o.deprecated_upnp_lease_m;
    o.deprecated_upnp_lease_m = 0;
    o.nat_renewal_m = o.deprecated_upnp_renewal_m;
    o.deprecated_upnp_renewal_m = 0;
    o.nat_timeout_s = o.deprecated_upnp_timeout_s;
    o.deprecated_upnp_timeout_s = 0;

    // Replace the default listen address "tcp://0.0.0.0:22000" with the
    // string "default", but only if we also have the default relay pool
    // among the relay servers as this is implied by the new "default"
    // entry.
    let mut has_default = false;
    if o.deprecated_relay_servers
        .iter()
        .any(|raddr| raddr == "dynamic+https://relays.syncthing.net/endpoint")
        && let Some(addr) = o
            .raw_listen_addresses
            .iter_mut()
            .find(|addr| *addr == "tcp://0.0.0.0:22000")
    {
        *addr = "default".to_string();
        has_default = true;
    }

    // Copy relay addresses into listen addresses.
    for addr in &o.deprecated_relay_servers {
        if has_default && addr == "dynamic+https://relays.syncthing.net/endpoint" {
            // Skip the default relay address if we already have the
            // "default" entry in the list.
            continue;
        }
        if addr.is_empty() {
            continue;
        }
        o.raw_listen_addresses.push(addr.clone());
    }

    o.deprecated_relay_servers = Vec::new();

    // For consistency
    o.raw_listen_addresses.sort();

    let mut new_addrs = Vec::new();
    for addr in &o.raw_global_ann_servers {
        let Ok(mut uri) = parse_url(addr) else {
            // That's odd. Skip the broken address.
            continue;
        };
        let mut addr = addr.clone();
        if uri.scheme == "https" {
            uri.path = go::path::join(&[uri.path.as_str(), "v2"]) + "/";
            addr = uri.string();
        }

        new_addrs.push(addr);
    }
    o.raw_global_ann_servers = new_addrs;

    for f in &mut cfg.folders {
        if f.deprecated_read_only {
            f.r#type = FOLDER_TYPE_SEND_ONLY;
        } else {
            f.r#type = FOLDER_TYPE_SEND_RECEIVE;
        }
        f.deprecated_read_only = false;
    }
    // v0.13-beta already had config version 13 but did not get the new URL
    if cfg.options.releases_url
        == "https://api.github.com/repos/syncthing/syncthing/releases?per_page=30"
    {
        cfg.options.releases_url = "https://upgrades.syncthing.net/meta.json".to_string();
    }
}

fn migrate_to_config_v13(cfg: &mut Configuration) {
    if cfg.options.releases_url
        == "https://api.github.com/repos/syncthing/syncthing/releases?per_page=30"
    {
        cfg.options.releases_url = "https://upgrades.syncthing.net/meta.json".to_string();
    }
}

fn migrate_to_config_v12(cfg: &mut Configuration) {
    // Change listen address schema
    for addr in &mut cfg.options.raw_listen_addresses {
        if !addr.is_empty() && !addr.starts_with("tcp://") {
            *addr = netutil::address_url("tcp", addr);
        }
    }

    for device in &mut cfg.devices {
        for addr in &mut device.addresses {
            if addr != "dynamic" && !addr.is_empty() {
                *addr = netutil::address_url("tcp", addr);
            }
        }
    }

    // Use new discovery server
    let mut new_disco_servers = Vec::new();
    let mut use_default = false;
    for addr in &cfg.options.raw_global_ann_servers {
        match addr.as_str() {
            "udp4://announce.syncthing.net:22026" => use_default = true,
            "udp6://announce-v6.syncthing.net:22026" => use_default = true,
            _ => new_disco_servers.push(addr.clone()),
        }
    }
    if use_default {
        new_disco_servers.push("default".to_string());
    }
    cfg.options.raw_global_ann_servers = new_disco_servers;

    // Use new multicast group
    if cfg.options.local_ann_mc_addr == "[ff32::5222]:21026" {
        cfg.options.local_ann_mc_addr = "[ff12::8384]:21027".to_string();
    }

    // Use new local discovery port
    if cfg.options.local_ann_port == 21025 {
        cfg.options.local_ann_port = 21027;
    }

    // Set MaxConflicts to unlimited
    for f in &mut cfg.folders {
        f.max_conflicts = -1;
    }
}

fn migrate_to_config_v11(cfg: &mut Configuration) {
    // Set minimum disk free of existing folders to 1%
    for f in &mut cfg.folders {
        f.deprecated_min_disk_free_pct = 1.0;
    }
}
