// Conversion of lib/config/deviceconfiguration.go.

use std::collections::HashMap;

use go::slog::Logger;
use serde::{Deserialize, Serialize};

use crate::debug::InstanceLogger;
use crate::{Compression, ObservedFolder};

const DEFAULT_NUM_CONNECTIONS: i64 = 3; // number of connections to use by default

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct DeviceConfiguration {
    #[doc(hidden)]
    #[serde(skip)]
    pub sl: InstanceLogger,
    #[serde(rename = "deviceID")]
    pub device_id: protocol::DeviceID,
    #[serde(rename = "name")]
    pub name: String,
    #[serde(rename = "addresses")]
    pub addresses: Vec<String>,
    #[serde(rename = "compression")]
    pub compression: Compression,
    #[serde(rename = "certName")]
    pub cert_name: String,
    #[serde(rename = "introducer")]
    pub introducer: bool,
    #[serde(rename = "skipIntroductionRemovals")]
    pub skip_introduction_removals: bool,
    #[serde(rename = "introducedBy")]
    pub introduced_by: protocol::DeviceID,
    #[serde(rename = "paused")]
    pub paused: bool,
    #[serde(rename = "allowedNetworks")]
    pub allowed_networks: Vec<String>,
    #[serde(rename = "autoAcceptFolders")]
    pub auto_accept_folders: bool,
    #[serde(rename = "maxSendKbps")]
    pub max_send_kbps: i64,
    #[serde(rename = "maxRecvKbps")]
    pub max_recv_kbps: i64,
    #[serde(rename = "ignoredFolders")]
    pub ignored_folders: Vec<ObservedFolder>,
    /// Deprecated: Do not use.
    #[serde(skip)]
    pub deprecated_pending_folders: Vec<ObservedFolder>,
    #[serde(rename = "maxRequestKiB")]
    pub max_request_kib: i64,
    #[serde(rename = "untrusted")]
    pub untrusted: bool,
    #[serde(rename = "remoteGUIPort")]
    pub remote_gui_port: i64,
    #[serde(rename = "numConnections")]
    pub raw_num_connections: i64,
    #[serde(rename = "group")]
    pub group: String,
}

// No field has a default tag. FillNil has nothing to fill: Rust's Vecs are
// never nil.
structutil::structutil!(DeviceConfiguration {});

crate::encoding::xml_struct!(DeviceConfiguration {
    device_id: "id,attr",
    name: "name,attr,omitempty",
    addresses: "address,omitempty",
    compression: "compression,attr",
    cert_name: "certName,attr,omitempty",
    introducer: "introducer,attr",
    skip_introduction_removals: "skipIntroductionRemovals,attr",
    introduced_by: "introducedBy,attr",
    paused: "paused",
    allowed_networks: "allowedNetwork,omitempty",
    auto_accept_folders: "autoAcceptFolders",
    max_send_kbps: "maxSendKbps",
    max_recv_kbps: "maxRecvKbps",
    ignored_folders: "ignoredFolder",
    deprecated_pending_folders: "pendingFolder,omitempty",
    max_request_kib: "maxRequestKiB",
    untrusted: "untrusted",
    remote_gui_port: "remoteGUIPort",
    raw_num_connections: "numConnections",
    group: "group,attr,omitempty",
});

impl DeviceConfiguration {
    pub fn copy(&self) -> DeviceConfiguration {
        // Go copies the three slices; a Rust clone is already deep.
        self.clone()
    }

    pub(crate) fn prepare(&mut self, shared_folders: &[String]) {
        if self.addresses.is_empty() || self.addresses.len() == 1 && self.addresses[0].is_empty() {
            self.addresses = vec!["dynamic".to_string()];
        }

        let mut ignored_folders = deduplicate_observed_folders_to_map(&self.ignored_folders);

        for shared_folder in shared_folders {
            ignored_folders.remove(shared_folder);
        }

        self.ignored_folders = sorted_observed_folder_slice(ignored_folders);

        // A device cannot be simultaneously untrusted and an introducer, nor
        // auto accept folders.
        if self.untrusted {
            if self.introducer {
                self.logger().warn(
                    "Device is both untrusted and an introducer, removing introducer flag",
                    &[self.device_id.log_attr()],
                );
                self.introducer = false;
            }
            if self.auto_accept_folders {
                self.logger().warn(
                    "Device is both untrusted and auto-accepting folders, removing auto-accept flag",
                    &[self.device_id.log_attr()],
                );
                self.auto_accept_folders = false;
            }
        }
    }

    pub fn num_connections(&self) -> i64 {
        match self.raw_num_connections {
            0 => DEFAULT_NUM_CONNECTIONS,
            n if n < 0 => 1,
            n => n,
        }
    }

    pub fn ignored_folder(&self, folder: &str) -> bool {
        self.ignored_folders.iter().any(|f| f.id == folder)
    }

    pub fn description(&self) -> String {
        if self.name.is_empty() {
            return self.device_id.short().to_string();
        }
        format!("{} ({})", self.name, self.device_id.short())
    }

    pub fn logger(&self) -> Logger {
        slogutil::logger(self.sl.0.as_ref())
    }
}

/// Go ranges over a map, so folders with equal times come out in random
/// order; here ties keep the ID order of the map.
fn sorted_observed_folder_slice(input: HashMap<String, ObservedFolder>) -> Vec<ObservedFolder> {
    let mut output: Vec<ObservedFolder> = input.into_values().collect();
    output.sort_by(|a, b| a.id.cmp(&b.id));
    output.sort_by(|a, b| a.time.compare(&b.time));
    output
}

fn deduplicate_observed_folders_to_map(
    input: &[ObservedFolder],
) -> HashMap<String, ObservedFolder> {
    let mut output: HashMap<String, ObservedFolder> = HashMap::with_capacity(input.len());
    for folder in input {
        match output.get(&folder.id) {
            Some(existing) if !existing.time.before(&folder.time) => {}
            _ => {
                output.insert(folder.id.clone(), folder.clone());
            }
        }
    }

    output
}
