// Conversion of lib/config/optionsconfiguration.go.

use go::errors::{self, Error};
use serde::{Deserialize, Serialize};

use crate::Size;
use crate::config::{
    DEFAULT_DISCOVERY_SERVERS, DEFAULT_DISCOVERY_SERVERS_V4, DEFAULT_DISCOVERY_SERVERS_V6,
    DEFAULT_FALLBACK_STUN_SERVERS, DEFAULT_LISTEN_ADDRESSES,
};

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct OptionsConfiguration {
    #[serde(rename = "listenAddresses")]
    pub raw_listen_addresses: Vec<String>,
    #[serde(rename = "globalAnnounceServers")]
    pub raw_global_ann_servers: Vec<String>,
    #[serde(rename = "globalAnnounceEnabled")]
    pub global_ann_enabled: bool,
    #[serde(rename = "localAnnounceEnabled")]
    pub local_ann_enabled: bool,
    #[serde(rename = "localAnnouncePort")]
    pub local_ann_port: i64,
    #[serde(rename = "localAnnounceMCAddr")]
    pub local_ann_mc_addr: String,
    #[serde(rename = "maxSendKbps")]
    pub max_send_kbps: i64,
    #[serde(rename = "maxRecvKbps")]
    pub max_recv_kbps: i64,
    #[serde(rename = "reconnectionIntervalS")]
    pub reconnect_interval_s: i64,
    #[serde(rename = "relaysEnabled")]
    pub relays_enabled: bool,
    #[serde(rename = "relayReconnectIntervalM")]
    pub relay_reconnect_interval_m: i64,
    #[serde(rename = "startBrowser")]
    pub start_browser: bool,
    #[serde(rename = "natEnabled")]
    pub nat_enabled: bool,
    #[serde(rename = "natLeaseMinutes")]
    pub nat_lease_m: i64,
    #[serde(rename = "natRenewalMinutes")]
    pub nat_renewal_m: i64,
    #[serde(rename = "natTimeoutSeconds")]
    pub nat_timeout_s: i64,
    #[serde(rename = "urAccepted")]
    pub ur_accepted: i64,
    #[serde(rename = "urSeen")]
    pub ur_seen: i64,
    #[serde(rename = "urUniqueId")]
    pub ur_unique_id: String,
    #[serde(rename = "urURL")]
    pub ur_url: String,
    #[serde(rename = "urInitialDelayS")]
    pub ur_initial_delay_s: i64,
    #[serde(rename = "autoUpgradeIntervalH")]
    pub auto_upgrade_interval_h: i64,
    #[serde(rename = "upgradeToPreReleases")]
    pub upgrade_to_pre_releases: bool,
    #[serde(rename = "keepTemporariesH")]
    pub keep_temporaries_h: i64,
    #[serde(rename = "progressUpdateIntervalS")]
    pub progress_update_interval_s: i64,
    #[serde(rename = "limitBandwidthInLan")]
    pub limit_bandwidth_in_lan: bool,
    #[serde(rename = "minHomeDiskFree")]
    pub min_home_disk_free: Size,
    #[serde(rename = "releasesURL")]
    pub releases_url: String,
    #[serde(rename = "alwaysLocalNets")]
    pub always_local_nets: Vec<String>,
    #[serde(rename = "overwriteRemoteDeviceNamesOnConnect")]
    pub overwrite_remote_dev_names: bool,
    #[serde(rename = "tempIndexMinBlocks")]
    pub temp_index_min_blocks: i64,
    #[serde(rename = "unackedNotificationIDs")]
    pub unacked_notification_ids: Vec<String>,
    #[serde(rename = "trafficClass")]
    pub traffic_class: i64,
    /// Deprecated: Do not use.
    #[serde(skip)]
    pub deprecated_default_folder_path: String,
    #[serde(rename = "setLowPriority")]
    pub set_low_priority: bool,
    #[serde(rename = "maxFolderConcurrency")]
    pub raw_max_folder_concurrency: i64,
    #[serde(rename = "crURL")]
    pub cr_url: String,
    #[serde(rename = "crashReportingEnabled")]
    pub cr_enabled: bool,
    #[serde(rename = "stunKeepaliveStartS")]
    pub stun_keepalive_start_s: i64,
    #[serde(rename = "stunKeepaliveMinS")]
    pub stun_keepalive_min_s: i64,
    #[serde(rename = "stunServers")]
    pub raw_stun_servers: Vec<String>,
    #[serde(rename = "maxConcurrentIncomingRequestKiB")]
    pub raw_max_ci_request_kib: i64,
    #[serde(rename = "announceLANAddresses")]
    pub announce_lan_addresses: bool,
    #[serde(rename = "sendFullIndexOnUpgrade")]
    pub send_full_index_on_upgrade: bool,
    #[serde(rename = "featureFlags")]
    pub feature_flags: Vec<String>,
    #[serde(rename = "auditEnabled")]
    pub audit_enabled: bool,
    #[serde(rename = "auditFile")]
    pub audit_file: String,
    /// The number of connections at which we stop trying to connect to more
    /// devices, zero meaning no limit. Does not affect incoming connections.
    #[serde(rename = "connectionLimitEnough")]
    pub connection_limit_enough: i64,
    /// The maximum number of connections which we will allow in total, zero
    /// meaning no limit. Affects incoming connections and prevents
    /// attempting outgoing connections.
    #[serde(rename = "connectionLimitMax")]
    pub connection_limit_max: i64,
    #[serde(rename = "connectionPriorityTcpLan")]
    pub connection_priority_tcp_lan: i64,
    #[serde(rename = "connectionPriorityQuicLan")]
    pub connection_priority_quic_lan: i64,
    #[serde(rename = "connectionPriorityTcpWan")]
    pub connection_priority_tcp_wan: i64,
    #[serde(rename = "connectionPriorityQuicWan")]
    pub connection_priority_quic_wan: i64,
    #[serde(rename = "connectionPriorityRelay")]
    pub connection_priority_relay: i64,
    #[serde(rename = "connectionPriorityUpgradeThreshold")]
    pub connection_priority_upgrade_threshold: i64,
    // Legacy deprecated
    /// Deprecated: Do not use.
    #[serde(skip)]
    pub deprecated_upnp_enabled: bool,
    /// Deprecated: Do not use.
    #[serde(skip)]
    pub deprecated_upnp_lease_m: i64,
    /// Deprecated: Do not use.
    #[serde(skip)]
    pub deprecated_upnp_renewal_m: i64,
    /// Deprecated: Do not use.
    #[serde(skip)]
    pub deprecated_upnp_timeout_s: i64,
    /// Deprecated: Do not use.
    #[serde(skip)]
    pub deprecated_relay_servers: Vec<String>,
    /// Deprecated: Do not use.
    #[serde(skip)]
    pub deprecated_min_home_disk_free_pct: f64,
    /// Deprecated: Do not use.
    #[serde(skip)]
    pub deprecated_max_concurrent_scans: i64,
}

structutil::structutil!(OptionsConfiguration {
    defaults {
        raw_listen_addresses = "default",
        raw_global_ann_servers = "default",
        global_ann_enabled = "true",
        local_ann_enabled = "true",
        local_ann_port = "21027",
        local_ann_mc_addr = "[ff12::8384]:21027",
        reconnect_interval_s = "20",
        relays_enabled = "true",
        relay_reconnect_interval_m = "10",
        start_browser = "true",
        nat_enabled = "true",
        nat_lease_m = "60",
        nat_renewal_m = "30",
        nat_timeout_s = "10",
        ur_url = "https://data.syncthing.net/newdata",
        ur_initial_delay_s = "1800",
        auto_upgrade_interval_h = "12",
        keep_temporaries_h = "24",
        progress_update_interval_s = "5",
        limit_bandwidth_in_lan = "false",
        min_home_disk_free = "1 %",
        releases_url = "https://upgrades.syncthing.net/meta.json",
        overwrite_remote_dev_names = "false",
        temp_index_min_blocks = "10",
        set_low_priority = "true",
        cr_url = "https://crash.syncthing.net/newcrash",
        cr_enabled = "true",
        stun_keepalive_start_s = "180",
        stun_keepalive_min_s = "20",
        raw_stun_servers = "default",
        announce_lan_addresses = "true",
        audit_enabled = "false",
        connection_priority_tcp_lan = "10",
        connection_priority_quic_lan = "20",
        connection_priority_tcp_wan = "30",
        connection_priority_quic_wan = "40",
        connection_priority_relay = "50",
        connection_priority_upgrade_threshold = "0",
    }
});

crate::encoding::xml_struct!(OptionsConfiguration {
    raw_listen_addresses: "listenAddress",
    raw_global_ann_servers: "globalAnnounceServer",
    global_ann_enabled: "globalAnnounceEnabled",
    local_ann_enabled: "localAnnounceEnabled",
    local_ann_port: "localAnnouncePort",
    local_ann_mc_addr: "localAnnounceMCAddr",
    max_send_kbps: "maxSendKbps",
    max_recv_kbps: "maxRecvKbps",
    reconnect_interval_s: "reconnectionIntervalS",
    relays_enabled: "relaysEnabled",
    relay_reconnect_interval_m: "relayReconnectIntervalM",
    start_browser: "startBrowser",
    nat_enabled: "natEnabled",
    nat_lease_m: "natLeaseMinutes",
    nat_renewal_m: "natRenewalMinutes",
    nat_timeout_s: "natTimeoutSeconds",
    ur_accepted: "urAccepted",
    ur_seen: "urSeen",
    ur_unique_id: "urUniqueID",
    ur_url: "urURL",
    ur_initial_delay_s: "urInitialDelayS",
    auto_upgrade_interval_h: "autoUpgradeIntervalH",
    upgrade_to_pre_releases: "upgradeToPreReleases",
    keep_temporaries_h: "keepTemporariesH",
    progress_update_interval_s: "progressUpdateIntervalS",
    limit_bandwidth_in_lan: "limitBandwidthInLan",
    min_home_disk_free: "minHomeDiskFree",
    releases_url: "releasesURL",
    always_local_nets: "alwaysLocalNet",
    overwrite_remote_dev_names: "overwriteRemoteDeviceNamesOnConnect",
    temp_index_min_blocks: "tempIndexMinBlocks",
    unacked_notification_ids: "unackedNotificationID",
    traffic_class: "trafficClass",
    deprecated_default_folder_path: "defaultFolderPath,omitempty",
    set_low_priority: "setLowPriority",
    raw_max_folder_concurrency: "maxFolderConcurrency",
    cr_url: "crashReportingURL",
    cr_enabled: "crashReportingEnabled",
    stun_keepalive_start_s: "stunKeepaliveStartS",
    stun_keepalive_min_s: "stunKeepaliveMinS",
    raw_stun_servers: "stunServer",
    raw_max_ci_request_kib: "maxConcurrentIncomingRequestKiB",
    announce_lan_addresses: "announceLANAddresses",
    send_full_index_on_upgrade: "sendFullIndexOnUpgrade",
    feature_flags: "featureFlag",
    audit_enabled: "auditEnabled",
    audit_file: "auditFile",
    connection_limit_enough: "connectionLimitEnough",
    connection_limit_max: "connectionLimitMax",
    connection_priority_tcp_lan: "connectionPriorityTcpLan",
    connection_priority_quic_lan: "connectionPriorityQuicLan",
    connection_priority_tcp_wan: "connectionPriorityTcpWan",
    connection_priority_quic_wan: "connectionPriorityQuicWan",
    connection_priority_relay: "connectionPriorityRelay",
    connection_priority_upgrade_threshold: "connectionPriorityUpgradeThreshold",
    deprecated_upnp_enabled: "upnpEnabled,omitempty",
    deprecated_upnp_lease_m: "upnpLeaseMinutes,omitempty",
    deprecated_upnp_renewal_m: "upnpRenewalMinutes,omitempty",
    deprecated_upnp_timeout_s: "upnpTimeoutSeconds,omitempty",
    deprecated_relay_servers: "relayServer,omitempty",
    deprecated_min_home_disk_free_pct: "minHomeDiskFreePct,omitempty",
    deprecated_max_concurrent_scans: "maxConcurrentScans,omitempty",
});

impl OptionsConfiguration {
    pub fn copy(&self) -> OptionsConfiguration {
        // Go copies the four slices; a Rust clone is already deep.
        self.clone()
    }

    pub(crate) fn prepare(&mut self, gui_pw_is_set: bool) {
        let _ = structutil::fill_nil_slices(self);

        self.raw_listen_addresses = stringutil::unique_trimmed_strings(&self.raw_listen_addresses);
        self.raw_global_ann_servers =
            stringutil::unique_trimmed_strings(&self.raw_global_ann_servers);

        // Very short reconnection intervals are annoying
        if self.reconnect_interval_s < 5 {
            self.reconnect_interval_s = 5;
        }

        if gui_pw_is_set
            && !self.unacked_notification_ids.is_empty()
            && let Some(i) = self
                .unacked_notification_ids
                .iter()
                .position(|key| key == "authenticationUserAndPassword")
        {
            self.unacked_notification_ids.remove(i);
        }

        // Negative limits are meaningless, zero means unlimited.
        if self.connection_limit_enough < 0 {
            self.connection_limit_enough = 0;
        }
        if self.connection_limit_max < 0 {
            self.connection_limit_max = 0;
        }

        if self.connection_priority_quic_wan <= self.connection_priority_quic_lan {
            self.connection_priority_quic_wan = self.connection_priority_quic_lan + 1;
        }
        if self.connection_priority_tcp_wan <= self.connection_priority_tcp_lan {
            self.connection_priority_tcp_wan = self.connection_priority_tcp_lan + 1;
        }

        // If usage reporting is enabled we must have a unique ID.
        if self.ur_accepted > 0 && self.ur_unique_id.is_empty() {
            self.ur_unique_id = rand::string(8);
        }
    }

    /// RequiresRestartOnly returns a copy with only the attributes that require
    /// restart on change.
    ///
    /// Go copies every field without a `restart:"true"` tag from a blank
    /// value by reflection; the tagged fields are AuditEnabled and AuditFile.
    pub fn requires_restart_only(&self) -> OptionsConfiguration {
        OptionsConfiguration {
            audit_enabled: self.audit_enabled,
            audit_file: self.audit_file.clone(),
            ..Default::default()
        }
    }

    pub fn is_stun_disabled(&self) -> bool {
        self.stun_keepalive_min_s < 1 || self.stun_keepalive_start_s < 1 || !self.nat_enabled
    }

    pub fn listen_addresses(&self) -> Vec<String> {
        let mut addresses = Vec::new();
        for addr in &self.raw_listen_addresses {
            match addr.as_str() {
                "default" => addresses.extend(DEFAULT_LISTEN_ADDRESSES.iter().cloned()),
                _ => addresses.push(addr.clone()),
            }
        }
        stringutil::unique_trimmed_strings(&addresses)
    }

    pub fn stun_servers(&self) -> Vec<String> {
        let mut addresses = Vec::new();
        for addr in &self.raw_stun_servers {
            match addr.as_str() {
                "default" => {
                    let records = match lookup_srv("stun", "udp", "syncthing.net") {
                        Ok(records) => records,
                        Err(err) => {
                            slogutil::adapter(None).debugln(&[
                                &"Unable to resolve primary STUN servers via DNS:",
                                &err,
                            ]);
                            Vec::new()
                        }
                    };

                    for record in records {
                        let priority = record.priority;
                        let target = record.target.strip_suffix('.').unwrap_or(&record.target);
                        let address = format!("{target}:{}", record.port);
                        slogutil::adapter(None).debugf(format_args!(
                            "Resolved primary STUN server {address} with priority {priority}"
                        ));
                        addresses.push(address);
                    }

                    let mut fallback_addresses: Vec<String> = DEFAULT_FALLBACK_STUN_SERVERS
                        .iter()
                        .map(|s| s.to_string())
                        .collect();
                    rand::shuffle(&mut fallback_addresses);
                    addresses.extend(fallback_addresses);
                }
                _ => addresses.push(addr.clone()),
            }
        }

        stringutil::unique_trimmed_strings(&addresses)
    }

    pub fn global_discovery_servers(&self) -> Vec<String> {
        let mut servers = Vec::new();
        for srv in &self.raw_global_ann_servers {
            match srv.as_str() {
                "default" => {
                    servers.extend(DEFAULT_DISCOVERY_SERVERS.iter().map(|s| s.to_string()))
                }
                "default-v4" => {
                    servers.extend(DEFAULT_DISCOVERY_SERVERS_V4.iter().map(|s| s.to_string()))
                }
                "default-v6" => {
                    servers.extend(DEFAULT_DISCOVERY_SERVERS_V6.iter().map(|s| s.to_string()))
                }
                _ => servers.push(srv.clone()),
            }
        }
        stringutil::unique_trimmed_strings(&servers)
    }

    pub fn max_folder_concurrency(&self) -> i64 {
        // If a value is set, trust that.
        if self.raw_max_folder_concurrency > 0 {
            return self.raw_max_folder_concurrency;
        }
        if self.raw_max_folder_concurrency < 0 {
            // -1 etc means unlimited, which in the implementation means zero
            return 0;
        }
        // Otherwise default to the number of CPU cores in the system as a rough
        // approximation of system powerfulness. (Go: runtime.GOMAXPROCS(-1).)
        if let Ok(n) = std::thread::available_parallelism() {
            return n.get() as i64;
        }
        // We should never get here to begin with, but since we're here let's
        // use some sort of reasonable compromise between the old "no limit" and
        // getting nothing done... (Median number of folders out there at time
        // of writing is two, 95-percentile at 12 folders.)
        4 // https://xkcd.com/221/
    }

    pub fn max_concurrent_incoming_request_kib(&self) -> i64 {
        // Negative is disabled, which in limiter land is spelled zero
        if self.raw_max_ci_request_kib < 0 {
            return 0;
        }

        if self.raw_max_ci_request_kib == 0 {
            // The default is 256 MiB
            return 256 * 1024; // KiB
        }

        // We can't really do less than a couple of concurrent blocks or we'll
        // pretty much stall completely. Check that an explicit value is large
        // enough.
        const MIN_ALLOWED: i64 = 2 * protocol::MAX_BLOCK_SIZE / 1024;
        if self.raw_max_ci_request_kib < MIN_ALLOWED {
            return MIN_ALLOWED;
        }

        // Roll with it.
        self.raw_max_ci_request_kib
    }

    pub fn auto_upgrade_enabled(&self) -> bool {
        self.auto_upgrade_interval_h > 0
    }

    pub fn feature_flag(&self, name: &str) -> bool {
        self.feature_flags.iter().any(|f| f == name)
    }

    /// LowestConnectionLimit is the lower of ConnectionLimitEnough or
    /// ConnectionLimitMax, or whichever of them is actually set if only one of
    /// them is set. It's the point where we should stop dialing.
    pub fn lowest_connection_limit(&self) -> i64 {
        let mut limit = self.connection_limit_enough;
        if limit == 0 || (self.connection_limit_max != 0 && self.connection_limit_max < limit) {
            // It doesn't really make sense to set Max lower than Enough but
            // someone might do it while experimenting and it's easy for us to
            // do the right thing.
            limit = self.connection_limit_max;
        }
        limit
    }
}

/// A DNS SRV record, as Go's `net.SRV`.
struct Srv {
    target: String,
    port: u16,
    priority: u16,
}

/// Go's `net.LookupSRV(service, proto, name)`. The standard library has no
/// SRV lookup and nothing in the engine resolves STUN servers, so the
/// lookup reports an error and the fallback servers are used.
fn lookup_srv(service: &str, proto: &str, name: &str) -> Result<Vec<Srv>, Error> {
    Err(errors::new(format!(
        "lookup _{service}._{proto}.{name}: SRV lookup not supported"
    )))
}
