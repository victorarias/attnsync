use go::slog;
use go::strconv::quote;

use crate::deviceid::DeviceID;
use crate::indexid::IndexID;

/// A Go type defined over a protobuf enum. The value is the wire's `i32`,
/// so values this version does not know survive, as in Go. `Display` and
/// `Debug` are Go's `String()`: the enum value's name, or the number.
macro_rules! wire_enum {
    ($(#[$meta:meta])* $name:ident, $wire:ty) => {
        $(#[$meta])*
        #[derive(Clone, Copy, Default, PartialEq, Eq, Hash, PartialOrd, Ord)]
        pub struct $name(pub i32);

        impl ::std::fmt::Display for $name {
            fn fmt(&self, f: &mut ::std::fmt::Formatter<'_>) -> ::std::fmt::Result {
                match <$wire>::try_from(self.0) {
                    Ok(e) => f.write_str(e.as_str_name()),
                    Err(_) => write!(f, "{}", self.0),
                }
            }
        }

        impl ::std::fmt::Debug for $name {
            fn fmt(&self, f: &mut ::std::fmt::Formatter<'_>) -> ::std::fmt::Result {
                ::std::fmt::Display::fmt(self, f)
            }
        }

        impl From<$wire> for $name {
            fn from(e: $wire) -> $name {
                $name(e as i32)
            }
        }
    };
}
pub(crate) use wire_enum;

wire_enum!(Compression, bep::Compression);

pub const COMPRESSION_METADATA: Compression = Compression(bep::Compression::Metadata as i32);
pub const COMPRESSION_NEVER: Compression = Compression(bep::Compression::Never as i32);
pub const COMPRESSION_ALWAYS: Compression = Compression(bep::Compression::Always as i32);

wire_enum!(FolderType, bep::FolderType);

pub const FOLDER_TYPE_SEND_RECEIVE: FolderType = FolderType(bep::FolderType::SendReceive as i32);
pub const FOLDER_TYPE_SEND_ONLY: FolderType = FolderType(bep::FolderType::SendOnly as i32);
pub const FOLDER_TYPE_RECEIVE_ONLY: FolderType = FolderType(bep::FolderType::ReceiveOnly as i32);
pub const FOLDER_TYPE_RECEIVE_ENCRYPTED: FolderType =
    FolderType(bep::FolderType::ReceiveEncrypted as i32);

wire_enum!(FolderStopReason, bep::FolderStopReason);

pub const FOLDER_STOP_REASON_RUNNING: FolderStopReason =
    FolderStopReason(bep::FolderStopReason::Running as i32);
pub const FOLDER_STOP_REASON_PAUSED: FolderStopReason =
    FolderStopReason(bep::FolderStopReason::Paused as i32);

#[derive(Clone, Debug, Default, PartialEq)]
pub struct ClusterConfig {
    pub folders: Vec<Folder>,
    pub secondary: bool,
}

impl ClusterConfig {
    pub(crate) fn to_wire(&self) -> bep::ClusterConfig {
        bep::ClusterConfig {
            folders: self.folders.iter().map(Folder::to_wire).collect(),
            secondary: self.secondary,
        }
    }
}

pub(crate) fn cluster_config_from_wire(w: &bep::ClusterConfig) -> ClusterConfig {
    ClusterConfig {
        secondary: w.secondary,
        folders: w.folders.iter().map(folder_from_wire).collect(),
    }
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct Folder {
    pub id: String,
    pub label: String,
    pub r#type: FolderType,
    pub stop_reason: FolderStopReason,
    pub devices: Vec<Device>,
}

impl Folder {
    fn to_wire(&self) -> bep::Folder {
        bep::Folder {
            id: self.id.clone(),
            label: self.label.clone(),
            r#type: self.r#type.0,
            stop_reason: self.stop_reason.0,
            devices: self.devices.iter().map(Device::to_wire).collect(),
        }
    }
}

fn folder_from_wire(w: &bep::Folder) -> Folder {
    Folder {
        id: w.id.clone(),
        label: w.label.clone(),
        r#type: FolderType(w.r#type),
        stop_reason: FolderStopReason(w.stop_reason),
        devices: w.devices.iter().map(device_from_wire).collect(),
    }
}

impl Folder {
    pub fn description(&self) -> String {
        // used by logging stuff
        if self.label.is_empty() {
            return self.id.clone();
        }
        format!("{} ({})", quote(&self.label), self.id)
    }

    pub fn log_attr(&self) -> slog::Attr {
        if self.label.is_empty() || self.label == self.id {
            return slog::group("folder", vec![slog::Attr::new("id", &self.id)]);
        }
        slog::group(
            "folder",
            vec![
                slog::Attr::new("label", &self.label),
                slog::Attr::new("id", &self.id),
            ],
        )
    }

    pub fn is_running(&self) -> bool {
        !matches!(self.stop_reason, FOLDER_STOP_REASON_PAUSED)
    }
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct Device {
    pub id: DeviceID,
    pub name: String,
    pub addresses: Vec<String>,
    pub compression: Compression,
    pub cert_name: String,
    pub max_sequence: i64,
    pub introducer: bool,
    pub index_id: IndexID,
    pub skip_introduction_removals: bool,
    pub encryption_password_token: Vec<u8>,
}

impl Device {
    fn to_wire(&self) -> bep::Device {
        bep::Device {
            id: self.id.0.to_vec(),
            name: self.name.clone(),
            addresses: self.addresses.clone(),
            compression: self.compression.0,
            cert_name: self.cert_name.clone(),
            max_sequence: self.max_sequence,
            introducer: self.introducer,
            index_id: self.index_id.0,
            skip_introduction_removals: self.skip_introduction_removals,
            encryption_password_token: self.encryption_password_token.clone(),
        }
    }
}

fn device_from_wire(w: &bep::Device) -> Device {
    // Go's slice-to-array conversion: panics on fewer than 32 bytes.
    let id: [u8; 32] = w.id[..32].try_into().expect("32 bytes");
    Device {
        id: DeviceID(id),
        name: w.name.clone(),
        addresses: w.addresses.clone(),
        compression: Compression(w.compression),
        cert_name: w.cert_name.clone(),
        max_sequence: w.max_sequence,
        introducer: w.introducer,
        index_id: IndexID(w.index_id),
        skip_introduction_removals: w.skip_introduction_removals,
        encryption_password_token: w.encryption_password_token.clone(),
    }
}
