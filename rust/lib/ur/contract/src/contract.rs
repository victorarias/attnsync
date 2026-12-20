// Conversion of lib/ur/contract/contract.go.

use std::collections::BTreeMap;

use go::errors::{self, Error};
use go::time::Time;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct Report {
    // v1 fields
    /// `metric:"-" since:"1"`
    #[serde(rename = "uniqueID", skip_serializing_if = "String::is_empty")]
    pub unique_id: String,
    /// `metric:"reports_total,gaugeVec:version" since:"1"`
    #[serde(rename = "version", skip_serializing_if = "String::is_empty")]
    pub version: String,
    /// `metric:"-" since:"1"`
    #[serde(rename = "longVersion", skip_serializing_if = "String::is_empty")]
    pub long_version: String,
    /// `metric:"-" since:"1"`
    #[serde(rename = "platform", skip_serializing_if = "String::is_empty")]
    pub platform: String,
    /// `metric:"num_folders,summary" since:"1"`
    #[serde(rename = "numFolders", skip_serializing_if = "is_zero_i64")]
    pub num_folders: i64,
    /// `metric:"num_devices,summary" since:"1"`
    #[serde(rename = "numDevices", skip_serializing_if = "is_zero_i64")]
    pub num_devices: i64,
    /// `metric:"total_files,summary" since:"1"`
    #[serde(rename = "totFiles", skip_serializing_if = "is_zero_i64")]
    pub tot_files: i64,
    /// `metric:"folder_max_files,summary" since:"1"`
    #[serde(rename = "folderMaxFiles", skip_serializing_if = "is_zero_i64")]
    pub folder_max_files: i64,
    /// `metric:"total_data_mib,summary" since:"1"`
    #[serde(rename = "totMiB", skip_serializing_if = "is_zero_i64")]
    pub tot_mib: i64,
    /// `metric:"folder_max_data_mib,summary" since:"1"`
    #[serde(rename = "folderMaxMiB", skip_serializing_if = "is_zero_i64")]
    pub folder_max_mib: i64,
    /// `metric:"memory_usage_mib,summary" since:"1"`
    #[serde(rename = "memoryUsageMiB", skip_serializing_if = "is_zero_i64")]
    pub memory_usage_mib: i64,
    /// `metric:"sha256_perf_mibps,summary" since:"1"`
    #[serde(rename = "sha256Perf", skip_serializing_if = "is_zero_f64")]
    pub sha256_perf: f64,
    /// `metric:"hash_perf_mibps,summary" since:"1"`
    #[serde(rename = "hashPerf", skip_serializing_if = "is_zero_f64")]
    pub hash_perf: f64,
    /// `metric:"memory_size_mib,summary" since:"1"`
    #[serde(rename = "memorySize", skip_serializing_if = "is_zero_i64")]
    pub memory_size: i64,
    /// `metric:"process_rss_mib,summary" since:"1"`
    #[serde(rename = "processRSSMiB", skip_serializing_if = "is_zero_i64")]
    pub process_rss_mib: i64,

    // v2 fields
    /// `metric:"reports_by_urversion_total,gaugeVec:version" since:"2"`
    #[serde(rename = "urVersion", skip_serializing_if = "is_zero_i64")]
    pub ur_version: i64,
    /// `metric:"num_cpu,summary" since:"2"`
    #[serde(rename = "numCPU", skip_serializing_if = "is_zero_i64")]
    pub num_cpu: i64,

    /// `since:"2"`
    #[serde(rename = "folderUses", skip_serializing_if = "is_zero_struct")]
    pub folder_uses: FolderUses,

    /// `since:"2"`
    #[serde(rename = "deviceUses", skip_serializing_if = "is_zero_struct")]
    pub device_uses: DeviceUses,

    /// `since:"2"`
    #[serde(rename = "announce", skip_serializing_if = "is_zero_struct")]
    pub announce: Announce,

    /// `since:"2"`
    #[serde(rename = "relays", skip_serializing_if = "is_zero_struct")]
    pub relays: Relays,

    /// `metric:"feature_count{feature=RateLimitsEnabled},gauge" since:"2"`
    #[serde(rename = "usesRateLimit", skip_serializing_if = "is_false")]
    pub uses_rate_limit: bool,
    /// `metric:"feature_count{feature=UpgradeAllowedManual},gauge" since:"2"`
    #[serde(rename = "upgradeAllowedManual", skip_serializing_if = "is_false")]
    pub upgrade_allowed_manual: bool,
    /// `metric:"feature_count{feature=UpgradeAllowedAuto},gauge" since:"2"`
    #[serde(rename = "upgradeAllowedAuto", skip_serializing_if = "is_false")]
    pub upgrade_allowed_auto: bool,

    // V2.5 fields (fields that were in v2 but never added to the database
    /// `metric:"upgrade_allowed_pre,gauge" since:"2"`
    #[serde(rename = "upgradeAllowedPre", skip_serializing_if = "is_false")]
    pub upgrade_allowed_pre: bool,
    /// `metric:"folder_rescan_intervals,summary" since:"2"`
    #[serde(rename = "rescanIntvs", skip_serializing_if = "Vec::is_empty")]
    pub rescan_intvs: Vec<i64>,

    // v3 fields
    /// `metric:"uptime_seconds,summary" since:"3"`
    #[serde(rename = "uptime", skip_serializing_if = "is_zero_i64")]
    pub uptime: i64,
    /// `metric:"nat_detection,gaugeVec:type" since:"3"`
    #[serde(rename = "natType", skip_serializing_if = "String::is_empty")]
    pub nat_type: String,

    /// `metric:"feature_count{feature=AlwaysLocalNets},gauge" since:"3"`
    #[serde(rename = "alwaysLocalNets", skip_serializing_if = "is_false")]
    pub always_local_nets: bool,
    /// `metric:"feature_count{feature=OverwriteRemoteDeviceNames},gauge" since:"3"`
    #[serde(
        rename = "overwriteRemoteDeviceNames",
        skip_serializing_if = "is_false"
    )]
    pub overwrite_remote_device_names: bool,
    /// `metric:"feature_count{feature=ProgressEmitterEnabled},gauge" since:"3"`
    #[serde(rename = "progressEmitterEnabled", skip_serializing_if = "is_false")]
    pub progress_emitter_enabled: bool,
    /// `metric:"feature_count{feature=CustomDefaultFolderPath},gauge" since:"3"`
    #[serde(rename = "customDefaultFolderPath", skip_serializing_if = "is_false")]
    pub custom_default_folder_path: bool,
    /// `metric:"feature_count{feature=CustomTrafficClass},gauge" since:"3"`
    #[serde(rename = "customTrafficClass", skip_serializing_if = "is_false")]
    pub custom_traffic_class: bool,
    /// `metric:"feature_count{feature=CustomTempIndexMinBlocks},gauge" since:"3"`
    #[serde(rename = "customTempIndexMinBlocks", skip_serializing_if = "is_false")]
    pub custom_temp_index_min_blocks: bool,
    /// `metric:"feature_count{feature=TemporariesDisabled},gauge" since:"3"`
    #[serde(rename = "temporariesDisabled", skip_serializing_if = "is_false")]
    pub temporaries_disabled: bool,
    /// `metric:"feature_count{feature=TemporariesCustom},gauge" since:"3"`
    #[serde(rename = "temporariesCustom", skip_serializing_if = "is_false")]
    pub temporaries_custom: bool,
    /// `metric:"feature_count{feature=LimitBandwidthInLAN},gauge" since:"3"`
    #[serde(rename = "limitBandwidthInLan", skip_serializing_if = "is_false")]
    pub limit_bandwidth_in_lan: bool,
    /// `metric:"feature_count{feature=CustomReleaseURL},gauge" since:"3"`
    #[serde(rename = "customReleaseURL", skip_serializing_if = "is_false")]
    pub custom_release_url: bool,
    /// `metric:"feature_count{feature=RestartOnWakeup},gauge" since:"3"`
    #[serde(rename = "restartOnWakeup", skip_serializing_if = "is_false")]
    pub restart_on_wakeup: bool,
    /// `metric:"feature_count{feature=CustomSTUNServers},gauge" since:"3"`
    #[serde(rename = "customStunServers", skip_serializing_if = "is_false")]
    pub custom_stun_servers: bool,

    /// `since:"3"`
    #[serde(rename = "folderUsesV3", skip_serializing_if = "is_zero_struct")]
    pub folder_uses_v3: FolderUsesV3,

    /// `since:"3"`
    #[serde(rename = "deviceUsesV3", skip_serializing_if = "is_zero_struct")]
    pub device_uses_v3: DeviceUsesV3,

    /// `since:"3"`
    #[serde(rename = "guiStats", skip_serializing_if = "is_zero_struct")]
    pub gui_stats: GuiStats,

    /// `since:"3"`
    #[serde(rename = "blockStats", skip_serializing_if = "is_zero_struct")]
    pub block_stats: BlockStats,

    /// `since:"3"`
    #[serde(rename = "transportStats", skip_serializing_if = "BTreeMap::is_empty")]
    pub transport_stats: BTreeMap<String, i64>,

    /// `since:"3"`
    #[serde(rename = "ignoreStats", skip_serializing_if = "is_zero_struct")]
    pub ignore_stats: IgnoreStats,

    // Added in post processing
    #[serde(rename = "received", skip_serializing_if = "Time::is_zero")]
    pub received: Time,
    #[serde(rename = "date", skip_serializing_if = "String::is_empty")]
    pub date: String,
    #[serde(rename = "address", skip_serializing_if = "String::is_empty")]
    pub address: String,
    /// `metric:"reports_total,gaugeVec:os"`
    #[serde(rename = "os", skip_serializing_if = "String::is_empty")]
    pub os: String,
    /// `metric:"reports_total,gaugeVec:arch"`
    #[serde(rename = "arch", skip_serializing_if = "String::is_empty")]
    pub arch: String,
    /// `metric:"builder,gaugeVec:compiler"`
    #[serde(rename = "compiler", skip_serializing_if = "String::is_empty")]
    pub compiler: String,
    /// `metric:"builder,gaugeVec:builder"`
    #[serde(rename = "builder", skip_serializing_if = "String::is_empty")]
    pub builder: String,
    /// `metric:"builder,gaugeVec:distribution"`
    #[serde(rename = "distribution", skip_serializing_if = "String::is_empty")]
    pub distribution: String,
    /// `metric:"location,gaugeVec:country"`
    #[serde(rename = "country", skip_serializing_if = "String::is_empty")]
    pub country: String,
    /// `metric:"location,gaugeVec:countryCode"`
    #[serde(rename = "countryCode", skip_serializing_if = "String::is_empty")]
    pub country_code: String,
    /// `metric:"reports_by_major_total,gaugeVec:version"`
    #[serde(rename = "majorVersion", skip_serializing_if = "String::is_empty")]
    pub major_version: String,

    // Once more to create a metric on OS, arch, distribution
    /// `metric:"distribution,gaugeVec:distribution"`
    #[serde(rename = "distDist", skip_serializing_if = "String::is_empty")]
    pub dist_dist: String,
    /// `metric:"distribution,gaugeVec:os"`
    #[serde(rename = "distOS", skip_serializing_if = "String::is_empty")]
    pub dist_os: String,
    /// `metric:"distribution,gaugeVec:arch"`
    #[serde(rename = "distArch", skip_serializing_if = "String::is_empty")]
    pub dist_arch: String,

    // Database counts
    #[serde(rename = "database", skip_serializing_if = "is_zero_struct")]
    pub database: Database,
}

/// Go's anonymous struct type of `Report.FolderUses`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct FolderUses {
    /// `metric:"folder_feature{feature=ModeSendonly},summary" since:"2"`
    #[serde(rename = "sendonly", skip_serializing_if = "is_zero_i64")]
    pub send_only: i64,
    /// `metric:"folder_feature{feature=ModeSendReceive},summary" since:"2"`
    #[serde(rename = "sendreceive", skip_serializing_if = "is_zero_i64")]
    pub send_receive: i64,
    /// `metric:"folder_feature{feature=ModeReceiveOnly},summary" since:"2"`
    #[serde(rename = "receiveonly", skip_serializing_if = "is_zero_i64")]
    pub receive_only: i64,
    /// `metric:"folder_feature{feature=IgnorePerms},summary" since:"2"`
    #[serde(rename = "ignorePerms", skip_serializing_if = "is_zero_i64")]
    pub ignore_perms: i64,
    /// `metric:"folder_feature{feature=IgnoreDelete},summary" since:"2"`
    #[serde(rename = "ignoreDelete", skip_serializing_if = "is_zero_i64")]
    pub ignore_delete: i64,
    /// `metric:"folder_feature{feature=AutoNormalize},summary" since:"2"`
    #[serde(rename = "autoNormalize", skip_serializing_if = "is_zero_i64")]
    pub auto_normalize: i64,
    /// `metric:"folder_feature{feature=VersioningSimple},summary" since:"2"`
    #[serde(rename = "simpleVersioning", skip_serializing_if = "is_zero_i64")]
    pub simple_versioning: i64,
    /// `metric:"folder_feature{feature=VersioningExternal},summary" since:"2"`
    #[serde(rename = "externalVersioning", skip_serializing_if = "is_zero_i64")]
    pub external_versioning: i64,
    /// `metric:"folder_feature{feature=VersioningStaggered},summary" since:"2"`
    #[serde(rename = "staggeredVersioning", skip_serializing_if = "is_zero_i64")]
    pub staggered_versioning: i64,
    /// `metric:"folder_feature{feature=VersioningTrashcan},summary" since:"2"`
    #[serde(rename = "trashcanVersioning", skip_serializing_if = "is_zero_i64")]
    pub trashcan_versioning: i64,
}

/// Go's anonymous struct type of `Report.DeviceUses`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct DeviceUses {
    /// `metric:"device_feature{feature=Introducer},summary" since:"2"`
    #[serde(rename = "introducer", skip_serializing_if = "is_zero_i64")]
    pub introducer: i64,
    /// `metric:"device_feature{feature=CustomCertName},summary" since:"2"`
    #[serde(rename = "customCertName", skip_serializing_if = "is_zero_i64")]
    pub custom_cert_name: i64,
    /// `metric:"device_feature{feature=CompressAlways},summary" since:"2"`
    #[serde(rename = "compressAlways", skip_serializing_if = "is_zero_i64")]
    pub compress_always: i64,
    /// `metric:"device_feature{feature=CompressMetadata},summary" since:"2"`
    #[serde(rename = "compressMetadata", skip_serializing_if = "is_zero_i64")]
    pub compress_metadata: i64,
    /// `metric:"device_feature{feature=CompressNever},summary" since:"2"`
    #[serde(rename = "compressNever", skip_serializing_if = "is_zero_i64")]
    pub compress_never: i64,
    /// `metric:"device_feature{feature=AddressDynamic},summary" since:"2"`
    #[serde(rename = "dynamicAddr", skip_serializing_if = "is_zero_i64")]
    pub dynamic_addr: i64,
    /// `metric:"device_feature{feature=AddressStatic},summary" since:"2"`
    #[serde(rename = "staticAddr", skip_serializing_if = "is_zero_i64")]
    pub static_addr: i64,
}

/// Go's anonymous struct type of `Report.Announce`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct Announce {
    /// `metric:"discovery_feature_count{feature=GlobalEnabled},gauge" since:"2"`
    #[serde(rename = "globalEnabled", skip_serializing_if = "is_false")]
    pub global_enabled: bool,
    /// `metric:"discovery_feature_count{feature=LocalEnabled},gauge" since:"2"`
    #[serde(rename = "localEnabled", skip_serializing_if = "is_false")]
    pub local_enabled: bool,
    /// `metric:"discovery_default_servers,summary" since:"2"`
    #[serde(rename = "defaultServersDNS", skip_serializing_if = "is_zero_i64")]
    pub default_servers_dns: i64,
    /// `metric:"discovery_other_servers,summary" since:"2"`
    #[serde(rename = "otherServers", skip_serializing_if = "is_zero_i64")]
    pub other_servers: i64,
}

/// Go's anonymous struct type of `Report.Relays`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct Relays {
    /// `metric:"relay_feature_enabled,gauge" since:"2"`
    #[serde(rename = "enabled", skip_serializing_if = "is_false")]
    pub enabled: bool,
    /// `metric:"relay_feature_count{feature=DefaultServers},summary" since:"2"`
    #[serde(rename = "defaultServers", skip_serializing_if = "is_zero_i64")]
    pub default_servers: i64,
    /// `metric:"relay_feature_count{feature=OtherServers},summary" since:"2"`
    #[serde(rename = "otherServers", skip_serializing_if = "is_zero_i64")]
    pub other_servers: i64,
}

/// Go's anonymous struct type of `Report.FolderUsesV3`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct FolderUsesV3 {
    /// `metric:"folder_feature{feature=ScanProgressDisabled},summary" since:"3"`
    #[serde(rename = "scanProgressDisabled", skip_serializing_if = "is_zero_i64")]
    pub scan_progress_disabled: i64,
    /// `metric:"folder_feature{feature=ConflictsDisabled},summary" since:"3"`
    #[serde(rename = "conflictsDisabled", skip_serializing_if = "is_zero_i64")]
    pub conflicts_disabled: i64,
    /// `metric:"folder_feature{feature=ConflictsUnlimited},summary" since:"3"`
    #[serde(rename = "conflictsUnlimited", skip_serializing_if = "is_zero_i64")]
    pub conflicts_unlimited: i64,
    /// `metric:"folder_feature{feature=ConflictsOther},summary" since:"3"`
    #[serde(rename = "conflictsOther", skip_serializing_if = "is_zero_i64")]
    pub conflicts_other: i64,
    /// `metric:"folder_feature{feature=DisableSparseFiles},summary" since:"3"`
    #[serde(rename = "disableSparseFiles", skip_serializing_if = "is_zero_i64")]
    pub disable_sparse_files: i64,
    /// `metric:"folder_feature{feature=FSWatcherEnabled},summary" since:"3"`
    #[serde(rename = "fsWatcherEnabled", skip_serializing_if = "is_zero_i64")]
    pub fs_watcher_enabled: i64,
    /// `metric:"folder_pull_order,summaryVec:order" since:"3"`
    #[serde(rename = "pullOrder", skip_serializing_if = "BTreeMap::is_empty")]
    pub pull_order: BTreeMap<String, i64>,
    /// `metric:"folder_file_system_type,summaryVec:type" since:"3"`
    #[serde(rename = "filesystemType", skip_serializing_if = "BTreeMap::is_empty")]
    pub filesystem_type: BTreeMap<String, i64>,
    /// `metric:"folder_fswatcher_delays,summary" since:"3"`
    #[serde(rename = "fsWatcherDelays", skip_serializing_if = "Vec::is_empty")]
    pub fs_watcher_delays: Vec<i64>,
    /// `metric:"folder_feature{feature=CustomMarkername},summary" since:"3"`
    #[serde(rename = "customMarkerName", skip_serializing_if = "is_zero_i64")]
    pub custom_marker_name: i64,
    /// `metric:"folder_feature{feature=CopyParentOwnership},summary" since:"3"`
    #[serde(
        rename = "copyOwnershipFromParent",
        skip_serializing_if = "is_zero_i64"
    )]
    pub copy_ownership_from_parent: i64,
    /// `metric:"folder_modtime_window_s,summary" since:"3"`
    #[serde(rename = "modTimeWindowS", skip_serializing_if = "Vec::is_empty")]
    pub mod_time_window_s: Vec<i64>,
    /// `metric:"folder_max_concurrent_writes,summary" since:"3"`
    #[serde(rename = "maxConcurrentWrites", skip_serializing_if = "Vec::is_empty")]
    pub max_concurrent_writes: Vec<i64>,
    /// `metric:"folder_feature{feature=DisableFsync},summary" since:"3"`
    #[serde(rename = "disableFsync", skip_serializing_if = "is_zero_i64")]
    pub disable_fsync: i64,
    /// `metric:"folder_block_pull_order:summaryVec:order" since:"3"`
    #[serde(rename = "blockPullOrder", skip_serializing_if = "BTreeMap::is_empty")]
    pub block_pull_order: BTreeMap<String, i64>,
    /// `metric:"folder_copy_range_method:summaryVec:method" since:"3"`
    #[serde(rename = "copyRangeMethod", skip_serializing_if = "BTreeMap::is_empty")]
    pub copy_range_method: BTreeMap<String, i64>,
    /// `metric:"folder_feature{feature=CaseSensitiveFS},summary" since:"3"`
    #[serde(rename = "caseSensitiveFS", skip_serializing_if = "is_zero_i64")]
    pub case_sensitive_fs: i64,
    /// `metric:"folder_feature{feature=ReceiveEncrypted},summary" since:"3"`
    #[serde(rename = "receiveencrypted", skip_serializing_if = "is_zero_i64")]
    pub receive_encrypted: i64,
    /// `metric:"folder_feature{feature=SendXattrs},summary" since:"3"`
    #[serde(rename = "sendXattrs", skip_serializing_if = "is_zero_i64")]
    pub send_xattrs: i64,
    /// `metric:"folder_feature{feature=SyncXattrs},summary" since:"3"`
    #[serde(rename = "syncXattrs", skip_serializing_if = "is_zero_i64")]
    pub sync_xattrs: i64,
    /// `metric:"folder_feature{feature=SendOwnership},summary" since:"3"`
    #[serde(rename = "sendOwnership", skip_serializing_if = "is_zero_i64")]
    pub send_ownership: i64,
    /// `metric:"folder_feature{feature=SyncOwnership},summary" since:"3"`
    #[serde(rename = "syncOwnership", skip_serializing_if = "is_zero_i64")]
    pub sync_ownership: i64,
    /// `metric:"folder_feature{feature=NoBlockIndexing},summary" since:"3"`
    #[serde(rename = "noBlockIndexing", skip_serializing_if = "is_zero_i64")]
    pub no_block_indexing: i64,
}

/// Go's anonymous struct type of `Report.DeviceUsesV3`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct DeviceUsesV3 {
    /// `metric:"device_feature{feature=Untrusted},summary" since:"3"`
    #[serde(rename = "untrusted", skip_serializing_if = "is_zero_i64")]
    pub untrusted: i64,
    /// `metric:"device_feature{feature=RateLimitsEnabled},summary" since:"3"`
    #[serde(rename = "usesRateLimit", skip_serializing_if = "is_zero_i64")]
    pub uses_rate_limit: i64,
    /// `metric:"device_feature{feature=MultipleConnections},summary" since:"3"`
    #[serde(rename = "multipleConnections", skip_serializing_if = "is_zero_i64")]
    pub multiple_connections: i64,
}

/// Go's anonymous struct type of `Report.GUIStats`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct GuiStats {
    /// `metric:"gui_feature_count{feature=Enabled},summary" since:"3"`
    #[serde(rename = "enabled", skip_serializing_if = "is_zero_i64")]
    pub enabled: i64,
    /// `metric:"gui_feature_count{feature=TLS},summary" since:"3"`
    #[serde(rename = "useTLS", skip_serializing_if = "is_zero_i64")]
    pub use_tls: i64,
    /// `metric:"gui_feature_count{feature=Authentication},summary" since:"3"`
    #[serde(rename = "useAuth", skip_serializing_if = "is_zero_i64")]
    pub use_auth: i64,
    /// `metric:"gui_feature_count{feature=InsecureAdminAccess},summary" since:"3"`
    #[serde(rename = "insecureAdminAccess", skip_serializing_if = "is_zero_i64")]
    pub insecure_admin_access: i64,
    /// `metric:"gui_feature_count{feature=Debugging},summary" since:"3"`
    #[serde(rename = "debugging", skip_serializing_if = "is_zero_i64")]
    pub debugging: i64,
    /// `metric:"gui_feature_count{feature=InsecureSkipHostCheck},summary" since:"3"`
    #[serde(rename = "insecureSkipHostCheck", skip_serializing_if = "is_zero_i64")]
    pub insecure_skip_host_check: i64,
    /// `metric:"gui_feature_count{feature=InsecureAllowFrameLoading},summary" since:"3"`
    #[serde(
        rename = "insecureAllowFrameLoading",
        skip_serializing_if = "is_zero_i64"
    )]
    pub insecure_allow_frame_loading: i64,
    /// `metric:"gui_feature_count{feature=ListenLocal},summary" since:"3"`
    #[serde(rename = "listenLocal", skip_serializing_if = "is_zero_i64")]
    pub listen_local: i64,
    /// `metric:"gui_feature_count{feature=ListenUnspecified},summary" since:"3"`
    #[serde(rename = "listenUnspecified", skip_serializing_if = "is_zero_i64")]
    pub listen_unspecified: i64,
    /// `metric:"gui_theme,summaryVec:theme" since:"3"`
    #[serde(rename = "theme", skip_serializing_if = "BTreeMap::is_empty")]
    pub theme: BTreeMap<String, i64>,
}

/// Go's anonymous struct type of `Report.BlockStats`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct BlockStats {
    /// `metric:"blocks_processed_total,gauge" since:"3"`
    #[serde(rename = "total", skip_serializing_if = "is_zero_i64")]
    pub total: i64,
    /// `metric:"blocks_processed{source=renamed},gauge" since:"3"`
    #[serde(rename = "renamed", skip_serializing_if = "is_zero_i64")]
    pub renamed: i64,
    /// `metric:"blocks_processed{source=reused},gauge" since:"3"`
    #[serde(rename = "reused", skip_serializing_if = "is_zero_i64")]
    pub reused: i64,
    /// `metric:"blocks_processed{source=pulled},gauge" since:"3"`
    #[serde(rename = "pulled", skip_serializing_if = "is_zero_i64")]
    pub pulled: i64,
    /// `metric:"blocks_processed{source=copy_origin},gauge" since:"3"`
    #[serde(rename = "copyOrigin", skip_serializing_if = "is_zero_i64")]
    pub copy_origin: i64,
    /// `metric:"blocks_processed{source=copy_elsewhere},gauge" since:"3"`
    #[serde(rename = "copyElsewhere", skip_serializing_if = "is_zero_i64")]
    pub copy_elsewhere: i64,
}

/// Go's anonymous struct type of `Report.IgnoreStats`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct IgnoreStats {
    /// `metric:"folder_ignore_lines_total,summary" since:"3"`
    #[serde(rename = "lines", skip_serializing_if = "is_zero_i64")]
    pub lines: i64,
    /// `metric:"folder_ignore_lines{kind=inverts},summary" since:"3"`
    #[serde(rename = "inverts", skip_serializing_if = "is_zero_i64")]
    pub inverts: i64,
    /// `metric:"folder_ignore_lines{kind=folded},summary" since:"3"`
    #[serde(rename = "folded", skip_serializing_if = "is_zero_i64")]
    pub folded: i64,
    /// `metric:"folder_ignore_lines{kind=deletable},summary" since:"3"`
    #[serde(rename = "deletable", skip_serializing_if = "is_zero_i64")]
    pub deletable: i64,
    /// `metric:"folder_ignore_lines{kind=rooted},summary" since:"3"`
    #[serde(rename = "rooted", skip_serializing_if = "is_zero_i64")]
    pub rooted: i64,
    /// `metric:"folder_ignore_lines{kind=includes},summary" since:"3"`
    #[serde(rename = "includes", skip_serializing_if = "is_zero_i64")]
    pub includes: i64,
    /// `metric:"folder_ignore_lines{kind=escapedIncludes},summary" since:"3"`
    #[serde(rename = "escapedIncludes", skip_serializing_if = "is_zero_i64")]
    pub escaped_includes: i64,
    /// `metric:"folder_ignore_lines{kind=doubleStars},summary" since:"3"`
    #[serde(rename = "doubleStars", skip_serializing_if = "is_zero_i64")]
    pub double_stars: i64,
    /// `metric:"folder_ignore_lines{kind=stars},summary" since:"3"`
    #[serde(rename = "stars", skip_serializing_if = "is_zero_i64")]
    pub stars: i64,
}

/// Go's anonymous struct type of `Report.Database`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct Database {
    /// `metric:"database_engine{engine=modernc-sqlite},gauge"`
    #[serde(rename = "modernCSQLite", skip_serializing_if = "is_false")]
    pub modern_c_sqlite: bool,
    /// `metric:"database_engine{engine=mattn-sqlite},gauge"`
    #[serde(rename = "mattnSQLite", skip_serializing_if = "is_false")]
    pub mattn_sqlite: bool,
    /// `metric:"database_engine{engine=leveldb},gauge"`
    #[serde(rename = "levelDB", skip_serializing_if = "is_false")]
    pub level_db: bool,
}

fn is_zero_i64(v: &i64) -> bool {
    *v == 0
}

fn is_zero_f64(v: &f64) -> bool {
    *v == 0.0
}

fn is_false(v: &bool) -> bool {
    !*v
}

/// Go's `omitzero` for a struct: every field is its zero value.
fn is_zero_struct<T: Default + PartialEq>(v: &T) -> bool {
    *v == T::default()
}

pub fn new() -> Report {
    Report::default()
}

impl Report {
    pub fn validate(&mut self) -> Result<(), Error> {
        if self.unique_id.is_empty() || self.version.is_empty() || self.platform.is_empty() {
            return Err(errors::new("missing required field"));
        }
        if self.date.len() != 8 {
            return Err(errors::new("date not initialized"));
        }

        // Some fields may not be null. (A Rust Vec never is: Go's
        // RescanIntvs and FsWatcherDelays nil checks have nothing to do.)

        Ok(())
    }

    pub fn clear_for_version(&mut self, version: i64) -> Result<(), Error> {
        clear(self, version)
    }

    /// Go's `driver.Valuer`: the report as JSON text.
    pub fn value(&self) -> Result<String, Error> {
        // This needs to be string, yet we read back bytes..
        serde_json::to_string(self).map_err(|e| errors::new(e.to_string()))
    }

    /// Go's `sql.Scanner`, from the JSON bytes `value` wrote.
    pub fn scan(&mut self, value: &[u8]) -> Result<(), Error> {
        // Zero out the previous value
        // JSON un-marshaller does not touch fields that are not in the payload, so we carry over values from a previous
        // scan.
        *self = Report::default();

        *self = serde_json::from_slice(value).map_err(|e| errors::new(e.to_string()))?;
        Ok(())
    }
}

/// Go's reflection over `since` tags: a struct with [`since_fields!`]
/// zeroes the fields newer than `since` and those without a tag, and walks
/// into the nested structs it keeps.
pub(crate) trait Clear {
    fn clear(&mut self, since: i64) -> Result<(), Error>;
}

impl<T: Clear> Clear for Option<T> {
    /// A nil pointer has nothing to walk into.
    fn clear(&mut self, since: i64) -> Result<(), Error> {
        match self {
            Some(v) => v.clear(since),
            None => Ok(()),
        }
    }
}

impl<T: Clear> Clear for Box<T> {
    fn clear(&mut self, since: i64) -> Result<(), Error> {
        (**self).clear(since)
    }
}

/// Lists a struct's fields with their `since` tags, in Go's order:
/// `field` (no tag: always zeroed), `field = N`, and `field = N => nested`
/// for a struct (or pointer to one) that is walked when kept.
macro_rules! since_fields {
    ($t:ty { $($f:ident $(= $since:literal $(=> $nested:ident)?)?),* $(,)? }) => {
        impl $crate::contract::Clear for $t {
            fn clear(&mut self, since: i64) -> Result<(), go::errors::Error> {
                $(since_fields!(@field self, since, $f $(= $since $(=> $nested)?)?);)*
                Ok(())
            }
        }
    };
    (@field $s:ident, $since:ident, $f:ident) => {
        $s.$f = Default::default();
    };
    (@field $s:ident, $since:ident, $f:ident = $vn:literal) => {
        if $vn > $since {
            $s.$f = Default::default();
        }
    };
    (@field $s:ident, $since:ident, $f:ident = $vn:literal => nested) => {
        if $vn > $since {
            $s.$f = Default::default();
        } else {
            // Dive deeper
            $crate::contract::Clear::clear(&mut $s.$f, $since)?;
        }
    };
}
#[cfg(test)]
pub(crate) use since_fields;

since_fields!(Report {
    unique_id = 1,
    version = 1,
    long_version = 1,
    platform = 1,
    num_folders = 1,
    num_devices = 1,
    tot_files = 1,
    folder_max_files = 1,
    tot_mib = 1,
    folder_max_mib = 1,
    memory_usage_mib = 1,
    sha256_perf = 1,
    hash_perf = 1,
    memory_size = 1,
    process_rss_mib = 1,
    ur_version = 2,
    num_cpu = 2,
    folder_uses = 2 => nested,
    device_uses = 2 => nested,
    announce = 2 => nested,
    relays = 2 => nested,
    uses_rate_limit = 2,
    upgrade_allowed_manual = 2,
    upgrade_allowed_auto = 2,
    upgrade_allowed_pre = 2,
    rescan_intvs = 2,
    uptime = 3,
    nat_type = 3,
    always_local_nets = 3,
    overwrite_remote_device_names = 3,
    progress_emitter_enabled = 3,
    custom_default_folder_path = 3,
    custom_traffic_class = 3,
    custom_temp_index_min_blocks = 3,
    temporaries_disabled = 3,
    temporaries_custom = 3,
    limit_bandwidth_in_lan = 3,
    custom_release_url = 3,
    restart_on_wakeup = 3,
    custom_stun_servers = 3,
    folder_uses_v3 = 3 => nested,
    device_uses_v3 = 3 => nested,
    gui_stats = 3 => nested,
    block_stats = 3 => nested,
    transport_stats = 3,
    ignore_stats = 3 => nested,
    received,
    date,
    address,
    os,
    arch,
    compiler,
    builder,
    distribution,
    country,
    country_code,
    major_version,
    dist_dist,
    dist_os,
    dist_arch,
    database,
});
since_fields!(FolderUses {
    send_only = 2,
    send_receive = 2,
    receive_only = 2,
    ignore_perms = 2,
    ignore_delete = 2,
    auto_normalize = 2,
    simple_versioning = 2,
    external_versioning = 2,
    staggered_versioning = 2,
    trashcan_versioning = 2,
});
since_fields!(DeviceUses {
    introducer = 2,
    custom_cert_name = 2,
    compress_always = 2,
    compress_metadata = 2,
    compress_never = 2,
    dynamic_addr = 2,
    static_addr = 2,
});
since_fields!(Announce {
    global_enabled = 2,
    local_enabled = 2,
    default_servers_dns = 2,
    other_servers = 2,
});
since_fields!(Relays {
    enabled = 2,
    default_servers = 2,
    other_servers = 2,
});
since_fields!(FolderUsesV3 {
    scan_progress_disabled = 3,
    conflicts_disabled = 3,
    conflicts_unlimited = 3,
    conflicts_other = 3,
    disable_sparse_files = 3,
    fs_watcher_enabled = 3,
    pull_order = 3,
    filesystem_type = 3,
    fs_watcher_delays = 3,
    custom_marker_name = 3,
    copy_ownership_from_parent = 3,
    mod_time_window_s = 3,
    max_concurrent_writes = 3,
    disable_fsync = 3,
    block_pull_order = 3,
    copy_range_method = 3,
    case_sensitive_fs = 3,
    receive_encrypted = 3,
    send_xattrs = 3,
    sync_xattrs = 3,
    send_ownership = 3,
    sync_ownership = 3,
    no_block_indexing = 3,
});
since_fields!(DeviceUsesV3 {
    untrusted = 3,
    uses_rate_limit = 3,
    multiple_connections = 3,
});
since_fields!(GuiStats {
    enabled = 3,
    use_tls = 3,
    use_auth = 3,
    insecure_admin_access = 3,
    debugging = 3,
    insecure_skip_host_check = 3,
    insecure_allow_frame_loading = 3,
    listen_local = 3,
    listen_unspecified = 3,
    theme = 3,
});
since_fields!(BlockStats {
    total = 3,
    renamed = 3,
    reused = 3,
    pulled = 3,
    copy_origin = 3,
    copy_elsewhere = 3,
});
since_fields!(IgnoreStats {
    lines = 3,
    inverts = 3,
    folded = 3,
    deletable = 3,
    rooted = 3,
    includes = 3,
    escaped_includes = 3,
    double_stars = 3,
    stars = 3,
});

pub(crate) fn clear(v: &mut impl Clear, since: i64) -> Result<(), Error> {
    v.clear(since)
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct FailureReport {
    #[serde(flatten)]
    pub failure_data: FailureData,

    #[serde(rename = "Count")]
    pub count: i64,
    #[serde(rename = "Version")]
    pub version: String,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct FailureData {
    #[serde(rename = "Description")]
    pub description: String,
    #[serde(rename = "Goroutines")]
    pub goroutines: String,
    #[serde(rename = "Extra")]
    pub extra: BTreeMap<String, String>,
}
