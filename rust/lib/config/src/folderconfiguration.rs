// Conversion of lib/config/folderconfiguration.go.

use std::collections::HashMap;
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use go::errors::{self, Error};
use go::slog::{self, Attr, Logger};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::debug::InstanceLogger;
use crate::size::check_available_space;
use crate::{
    BlockPullOrder, CopyRangeMethod, DeviceConfiguration, FILESYSTEM_TYPE_BASIC,
    FOLDER_TYPE_RECEIVE_ENCRYPTED, FilesystemType, FolderType, MAX_RESCAN_INTERVAL_S, PullOrder,
    Size, VersioningConfiguration,
};

pub static ERR_PATH_NOT_DIRECTORY: LazyLock<Error> =
    LazyLock::new(|| errors::new("folder path not a directory"));
pub static ERR_PATH_MISSING: LazyLock<Error> = LazyLock::new(|| errors::new("folder path missing"));
pub static ERR_MARKER_MISSING: LazyLock<Error> = LazyLock::new(|| {
    errors::new(
        "folder marker missing (this indicates potential data loss, search docs/forum to get information about how to proceed)",
    )
});

pub const DEFAULT_MARKER_NAME: &str = ".stfolder";
pub const ENCRYPTION_TOKEN_NAME: &str = "syncthing-encryption_password_token";
pub(crate) const MAX_CONCURRENT_WRITES_DEFAULT: i64 = 16;
const MAX_CONCURRENT_WRITES_LIMIT: i64 = 256;

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct FolderDeviceConfiguration {
    #[serde(rename = "deviceID")]
    pub device_id: protocol::DeviceID,
    #[serde(rename = "introducedBy")]
    pub introduced_by: protocol::DeviceID,
    #[serde(rename = "encryptionPassword")]
    pub encryption_password: String,
}

crate::encoding::xml_struct!(FolderDeviceConfiguration {
    device_id: "id,attr",
    introduced_by: "introducedBy,attr",
    encryption_password: "encryptionPassword",
});

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct FolderConfiguration {
    #[doc(hidden)]
    #[serde(skip)]
    pub sl: InstanceLogger,
    #[serde(rename = "ignorePatterns")]
    pub ignore_patterns: Vec<String>,
    #[serde(rename = "id")]
    pub id: String,
    #[serde(rename = "label")]
    pub label: String,
    #[serde(rename = "filesystemType")]
    pub filesystem_type: FilesystemType,
    #[serde(rename = "path")]
    pub path: String,
    #[serde(rename = "type")]
    pub r#type: FolderType,
    #[serde(rename = "devices")]
    pub devices: Vec<FolderDeviceConfiguration>,
    #[serde(rename = "group")]
    pub group: String,
    #[serde(rename = "rescanIntervalS")]
    pub rescan_interval_s: i64,
    #[serde(rename = "fsWatcherEnabled")]
    pub fs_watcher_enabled: bool,
    #[serde(
        rename = "fsWatcherDelayS",
        serialize_with = "crate::encoding::go_float"
    )]
    pub fs_watcher_delay_s: f64,
    #[serde(
        rename = "fsWatcherTimeoutS",
        serialize_with = "crate::encoding::go_float"
    )]
    pub fs_watcher_timeout_s: f64,
    #[serde(rename = "ignorePerms")]
    pub ignore_perms: bool,
    #[serde(rename = "autoNormalize")]
    pub auto_normalize: bool,
    #[serde(rename = "minDiskFree")]
    pub min_disk_free: Size,
    #[serde(rename = "versioning")]
    pub versioning: VersioningConfiguration,
    #[serde(rename = "copiers")]
    pub copiers: i64,
    #[serde(rename = "pullerMaxPendingKiB")]
    pub puller_max_pending_kib: i64,
    #[serde(rename = "hashers")]
    pub hashers: i64,
    #[serde(rename = "order")]
    pub order: PullOrder,
    #[serde(rename = "ignoreDelete")]
    pub ignore_delete: bool,
    #[serde(rename = "scanProgressIntervalS")]
    pub scan_progress_interval_s: i64,
    #[serde(rename = "pullerPauseS")]
    pub puller_pause_s: i64,
    #[serde(rename = "pullerDelayS", serialize_with = "crate::encoding::go_float")]
    pub puller_delay_s: f64,
    #[serde(rename = "maxConflicts")]
    pub max_conflicts: i64,
    #[serde(rename = "disableSparseFiles")]
    pub disable_sparse_files: bool,
    #[serde(rename = "paused")]
    pub paused: bool,
    #[serde(rename = "markerName")]
    pub marker_name: String,
    #[serde(rename = "copyOwnershipFromParent")]
    pub copy_ownership_from_parent: bool,
    #[serde(rename = "modTimeWindowS")]
    pub raw_mod_time_window_s: i64,
    #[serde(rename = "maxConcurrentWrites")]
    pub max_concurrent_writes: i64,
    #[serde(rename = "disableFsync")]
    pub disable_fsync: bool,
    #[serde(rename = "blockPullOrder")]
    pub block_pull_order: BlockPullOrder,
    #[serde(rename = "copyRangeMethod")]
    pub copy_range_method: CopyRangeMethod,
    #[serde(rename = "caseSensitiveFS")]
    pub case_sensitive_fs: bool,
    #[serde(rename = "junctionsAsDirs")]
    pub junctions_as_dirs: bool,
    #[serde(rename = "syncOwnership")]
    pub sync_ownership: bool,
    #[serde(rename = "sendOwnership")]
    pub send_ownership: bool,
    #[serde(rename = "syncXattrs")]
    pub sync_xattrs: bool,
    #[serde(rename = "sendXattrs")]
    pub send_xattrs: bool,
    #[serde(rename = "blockIndexing")]
    pub block_indexing: bool,
    #[serde(rename = "xattrFilter")]
    pub xattr_filter: XattrFilter,
    // Legacy deprecated
    /// Deprecated: Do not use.
    #[serde(skip)]
    pub deprecated_read_only: bool,
    /// Deprecated: Do not use.
    #[serde(skip)]
    pub deprecated_min_disk_free_pct: f64,
    /// Deprecated: Do not use.
    #[serde(skip)]
    pub deprecated_pullers: i64,
    /// Deprecated: Do not use.
    #[serde(skip)]
    pub deprecated_scan_ownership: bool,
}

structutil::structutil!(FolderConfiguration {
    defaults {
        filesystem_type = "basic",
        rescan_interval_s = "3600",
        fs_watcher_enabled = "true",
        fs_watcher_delay_s = "10",
        auto_normalize = "true",
        min_disk_free = "1 %",
        puller_delay_s = "1",
        max_conflicts = "10",
        max_concurrent_writes = "0",
        copy_range_method = "standard",
        block_indexing = "true",
    }
    nested { versioning, xattr_filter }
});

crate::encoding::xml_struct!(FolderConfiguration, before_unmarshal = |f| structutil::set_defaults(f), {
    id: "id,attr",
    label: "label,attr",
    filesystem_type: "filesystemType",
    path: "path,attr",
    r#type: "type,attr",
    devices: "device",
    group: "group,attr,omitempty",
    rescan_interval_s: "rescanIntervalS,attr",
    fs_watcher_enabled: "fsWatcherEnabled,attr",
    fs_watcher_delay_s: "fsWatcherDelayS,attr",
    fs_watcher_timeout_s: "fsWatcherTimeoutS,attr",
    ignore_perms: "ignorePerms,attr",
    auto_normalize: "autoNormalize,attr",
    min_disk_free: "minDiskFree",
    versioning: "versioning",
    copiers: "copiers",
    puller_max_pending_kib: "pullerMaxPendingKiB",
    hashers: "hashers",
    order: "order",
    ignore_delete: "ignoreDelete",
    scan_progress_interval_s: "scanProgressIntervalS",
    puller_pause_s: "pullerPauseS",
    puller_delay_s: "pullerDelayS",
    max_conflicts: "maxConflicts",
    disable_sparse_files: "disableSparseFiles",
    paused: "paused",
    marker_name: "markerName",
    copy_ownership_from_parent: "copyOwnershipFromParent",
    raw_mod_time_window_s: "modTimeWindowS",
    max_concurrent_writes: "maxConcurrentWrites",
    disable_fsync: "disableFsync",
    block_pull_order: "blockPullOrder",
    copy_range_method: "copyRangeMethod",
    case_sensitive_fs: "caseSensitiveFS",
    junctions_as_dirs: "junctionsAsDirs",
    sync_ownership: "syncOwnership",
    send_ownership: "sendOwnership",
    sync_xattrs: "syncXattrs",
    send_xattrs: "sendXattrs",
    block_indexing: "blockIndexing",
    xattr_filter: "xattrFilter",
    deprecated_read_only: "ro,attr,omitempty",
    deprecated_min_disk_free_pct: "minDiskFreePct,omitempty",
    deprecated_pullers: "pullers,omitempty",
    deprecated_scan_ownership: "scanOwnership,omitempty",
});

/// Extended attribute filter. This is a list of patterns to match (glob
/// style), each with an action (permit or deny). First match is used. If the
/// filter is empty, all strings are permitted. If the filter is non-empty,
/// the default action becomes deny. To counter this, you can use the "*"
/// pattern to match all strings at the end of the filter. There are also
/// limits on the size of accepted attributes.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct XattrFilter {
    #[serde(rename = "entries")]
    pub entries: Vec<XattrFilterEntry>,
    #[serde(rename = "maxSingleEntrySize")]
    pub max_single_entry_size: i64,
    #[serde(rename = "maxTotalSize")]
    pub max_total_size: i64,
}

structutil::structutil!(XattrFilter {
    defaults { max_single_entry_size = "1024", max_total_size = "4096" }
});

crate::encoding::xml_struct!(XattrFilter {
    entries: "entry",
    max_single_entry_size: "maxSingleEntrySize",
    max_total_size: "maxTotalSize",
});

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct XattrFilterEntry {
    #[serde(rename = "match")]
    pub r#match: String,
    #[serde(rename = "permit")]
    pub permit: bool,
}

crate::encoding::xml_struct!(XattrFilterEntry {
    r#match: "match,attr",
    permit: "permit,attr",
});

impl FolderConfiguration {
    pub fn copy(&self) -> FolderConfiguration {
        // Go copies the slices and the versioning params; a Rust clone is
        // already deep.
        self.clone()
    }

    /// Filesystem creates a filesystem for the path and options of this folder.
    /// The fset parameter may be nil, in which case no mtime handling on top of
    /// the filesystem is provided.
    pub fn filesystem(&self, extra_opts: &[Arc<dyn fs::Option>]) -> Arc<dyn fs::Filesystem> {
        // This is intentionally not a pointer method, because things like
        // cfg.Folders["default"].Filesystem(nil) should be valid.
        let mut opts: Vec<Arc<dyn fs::Option>> = vec![Arc::new(fs::OptionLogger {
            logger: self.logger(),
        })];
        if self.filesystem_type == FILESYSTEM_TYPE_BASIC && self.junctions_as_dirs {
            opts.push(Arc::new(fs::OptionJunctionsAsDirs));
        }
        if !self.case_sensitive_fs {
            opts.push(Arc::new(fs::OptionDetectCaseConflicts));
        }
        opts.extend(extra_opts.iter().cloned());
        fs::new_filesystem(&self.filesystem_type.to_fs(), &self.path, &opts)
    }

    /// Go's `time.Duration` can be negative; a negative window is zero here.
    /// The Android branch of Go (detecting the filesystem type through
    /// gopsutil) is not converted: attn ships on linux and macOS.
    pub fn mod_time_window(&self) -> Duration {
        Duration::from_secs(self.raw_mod_time_window_s.max(0) as u64)
    }

    pub fn create_marker(&self) -> Result<(), Error> {
        match self.check_path() {
            Err(err) if errors::is(&err, &ERR_MARKER_MISSING) => {}
            res => return res,
        }
        if self.marker_name != DEFAULT_MARKER_NAME {
            // Folder uses a non-default marker so we shouldn't mess with it.
            // Pretend we created it and let the subsequent health checks sort
            // out the actual situation.
            return Ok(());
        }

        let ffs = self.filesystem(&[]);

        // Create the marker as a directory
        ffs.mkdir(DEFAULT_MARKER_NAME, fs::MODE_PERM)?;

        // Create a file inside it, reducing the risk of the marker directory
        // being removed by automated cleanup tools.
        let marker_file = go::filepath::join(&[DEFAULT_MARKER_NAME, &self.marker_filename()]);
        fs::write_file(
            &*ffs,
            &marker_file,
            &self.marker_contents(),
            fs::FileMode(0o666),
        )?;

        // Sync & hide the containing directory
        match ffs.open(".") {
            Err(err) => slogutil::adapter(Some(&self.logger()))
                .debugln(&[&"folder marker: open . failed:", &err]),
            Ok(dir) => {
                if let Err(err) = dir.sync() {
                    slogutil::adapter(Some(&self.logger()))
                        .debugln(&[&"folder marker: fsync . failed:", &err]);
                }
            }
        }
        let _ = ffs.hide(DEFAULT_MARKER_NAME);

        Ok(())
    }

    pub fn remove_marker(&self) -> Result<(), Error> {
        let ffs = self.filesystem(&[]);
        let _ = ffs.remove(&go::filepath::join(&[
            DEFAULT_MARKER_NAME,
            &self.marker_filename(),
        ]));
        ffs.remove(DEFAULT_MARKER_NAME)
    }

    fn marker_filename(&self) -> String {
        let h = Sha256::digest(self.id.as_bytes());
        format!("syncthing-folder-{:02x}{:02x}{:02x}.txt", h[0], h[1], h[2])
    }

    fn marker_contents(&self) -> Vec<u8> {
        let mut buf = String::new();
        buf.push_str("# This directory is a Syncthing folder marker.\n# Do not delete.\n\n");
        buf.push_str(&format!("folderID: {}\n", self.id));
        buf.push_str(&format!(
            "created: {}\n",
            go::time::now().format(go::time::RFC3339)
        ));
        buf.into_bytes()
    }

    /// CheckPath returns nil if the folder root exists and contains the marker file
    pub fn check_path(&self) -> Result<(), Error> {
        self.check_filesystem_path(&*self.filesystem(&[]), ".")
    }

    pub(crate) fn check_filesystem_path(
        &self,
        ffs: &dyn fs::Filesystem,
        path: &str,
    ) -> Result<(), Error> {
        let fi = match ffs.stat(path) {
            Ok(fi) => fi,
            Err(err) => {
                if !fs::is_not_exist(&err) {
                    return Err(err);
                }
                return Err(ERR_PATH_MISSING.clone());
            }
        };

        // Users might have the root directory as a symlink or reparse point.
        // Furthermore, OneDrive bullcrap uses a magic reparse point to the cloudz...
        // Yet it's impossible for this to happen, as filesystem adds a trailing
        // path separator to the root, so even if you point the filesystem at a file
        // Stat ends up calling stat on C:\dir\file\ which, fails with "is not a directory"
        // in the error check above, and we don't even get to here.
        if !fi.is_dir() && !fi.is_symlink() {
            return Err(ERR_PATH_NOT_DIRECTORY.clone());
        }

        if let Err(err) = ffs.stat(&go::filepath::join(&[path, &self.marker_name])) {
            if !fs::is_not_exist(&err) {
                return Err(err);
            }
            return Err(ERR_MARKER_MISSING.clone());
        }

        Ok(())
    }

    pub fn create_root(&self) -> Result<(), Error> {
        let filesystem = self.filesystem(&[]);

        match filesystem.stat(".") {
            Err(err) if fs::is_not_exist(&err) => filesystem.mkdir_all(".", fs::MODE_PERM),
            Err(err) => Err(err),
            Ok(_) => Ok(()),
        }
    }

    pub fn description(&self) -> String {
        if self.label.is_empty() {
            return self.id.clone();
        }
        format!("{} ({})", go::strconv::quote(&self.label), self.id)
    }

    pub fn log_attr(&self) -> Attr {
        if self.label.is_empty() || self.label == self.id {
            return slog::group(
                "folder",
                vec![
                    Attr::new("id", self.id.clone()),
                    Attr::new("type", self.r#type.to_string()),
                ],
            );
        }
        slog::group(
            "folder",
            vec![
                Attr::new("label", self.label.clone()),
                Attr::new("id", self.id.clone()),
                Attr::new("type", self.r#type.to_string()),
            ],
        )
    }

    pub fn device_ids(&self) -> Vec<protocol::DeviceID> {
        self.devices.iter().map(|n| n.device_id).collect()
    }

    pub(crate) fn prepare(
        &mut self,
        my_id: protocol::DeviceID,
        existing_devices: &HashMap<protocol::DeviceID, DeviceConfiguration>,
    ) {
        // Ensure that
        // - any loose devices are not present in the wrong places
        // - there are no duplicate devices
        // - we are part of the devices
        // - folder is not shared in trusted mode with an untrusted device
        let devices = std::mem::take(&mut self.devices);
        let devices = crate::config::ensure_existing_devices(devices, existing_devices);
        let devices = crate::config::ensure_no_duplicate_folder_devices(devices);
        let devices = crate::config::ensure_device_present(devices, my_id);
        self.devices =
            crate::config::ensure_no_untrusted_trusting_sharing(self, devices, existing_devices);

        self.devices
            .sort_by(|a, b| a.device_id.compare(&b.device_id));

        self.rescan_interval_s = self.rescan_interval_s.clamp(0, MAX_RESCAN_INTERVAL_S);

        if self.fs_watcher_delay_s <= 0.0 {
            self.fs_watcher_enabled = false;
            self.fs_watcher_delay_s = 10.0;
        } else if self.fs_watcher_delay_s < 0.01 {
            self.fs_watcher_delay_s = 0.01;
        }

        self.versioning.cleanup_interval_s = self
            .versioning
            .cleanup_interval_s
            .clamp(0, MAX_RESCAN_INTERVAL_S);

        if self.marker_name.is_empty() {
            self.marker_name = DEFAULT_MARKER_NAME.to_string();
        }

        if self.max_concurrent_writes <= 0 {
            self.max_concurrent_writes = MAX_CONCURRENT_WRITES_DEFAULT;
        } else if self.max_concurrent_writes > MAX_CONCURRENT_WRITES_LIMIT {
            self.max_concurrent_writes = MAX_CONCURRENT_WRITES_LIMIT;
        }

        if self.r#type == FOLDER_TYPE_RECEIVE_ENCRYPTED {
            self.ignore_perms = true;
        }
    }

    /// RequiresRestartOnly returns a copy with only the attributes that require
    /// restart on change.
    ///
    /// Go copies the fields tagged `restart:"false"` (Label and Group) from
    /// a blank value by reflection.
    pub fn requires_restart_only(&self) -> FolderConfiguration {
        let mut copy = self.clone();

        // Manual handling for things that are not taken care of by the tag
        // copier, yet should not cause a restart.

        let blank = FolderConfiguration::default();
        copy.label = blank.label;
        copy.group = blank.group;
        copy
    }

    pub fn device(&self, device: protocol::DeviceID) -> Option<FolderDeviceConfiguration> {
        self.devices
            .iter()
            .find(|dev| dev.device_id == device)
            .cloned()
    }

    pub fn shared_with(&self, device: protocol::DeviceID) -> bool {
        self.device(device).is_some()
    }

    pub fn check_available_space(&self, req: u64) -> Result<(), Error> {
        let val = self.min_disk_free.base_value();
        if val <= 0.0 {
            return Ok(());
        }
        let fs = self.filesystem(&[]);
        let Ok(usage) = fs.usage(".") else {
            return Ok(());
        };
        if let Err(err) = check_available_space(req, &self.min_disk_free, usage) {
            return Err(
                go::errorf!(err; "insufficient space in folder {} ({}): {}", self.description(), fs.uri(), err),
            );
        }
        Ok(())
    }

    pub fn logger(&self) -> Logger {
        slogutil::logger(self.sl.0.as_ref())
    }
}

impl XattrFilter {
    pub fn permit(&self, s: &str) -> bool {
        if self.entries.is_empty() {
            return true;
        }

        for entry in &self.entries {
            if go::path::is_match(&entry.r#match, s).unwrap_or(false) {
                return entry.permit;
            }
        }
        false
    }

    pub fn get_max_single_entry_size(&self) -> i64 {
        self.max_single_entry_size
    }

    pub fn get_max_total_size(&self) -> i64 {
        self.max_total_size
    }
}

/// XattrFilter is the fs package's `XattrFilter` interface.
impl fs::XattrFilter for XattrFilter {
    fn permit(&self, name: &str) -> bool {
        XattrFilter::permit(self, name)
    }
    fn get_max_single_entry_size(&self) -> i64 {
        XattrFilter::get_max_single_entry_size(self)
    }
    fn get_max_total_size(&self) -> i64 {
        XattrFilter::get_max_total_size(self)
    }
}
