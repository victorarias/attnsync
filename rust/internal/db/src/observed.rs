// Conversion of internal/db/observed.go.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use go::errors::Error;
use go::time::Time;
use prost::Message;
use protocol::{DeviceID, EMPTY_DEVICE_ID, device_id_from_string};
use serde::{Deserialize, Serialize};

use crate::KV;

pub struct ObservedDB {
    kv: Arc<dyn KV>,
}

pub fn new_observed_db(kv: Arc<dyn KV>) -> ObservedDB {
    ObservedDB { kv }
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct ObservedFolder {
    pub time: Time,
    pub label: String,
    #[serde(rename = "receiveEncrypted")]
    pub receive_encrypted: bool,
    #[serde(rename = "remoteEncrypted")]
    pub remote_encrypted: bool,
}

impl ObservedFolder {
    fn to_wire(&self) -> dbproto::ObservedFolder {
        dbproto::ObservedFolder {
            time: Some(timestamppb_new(self.time)),
            label: self.label.clone(),
            receive_encrypted: self.receive_encrypted,
            remote_encrypted: self.remote_encrypted,
        }
    }

    #[allow(clippy::wrong_self_convention)] // Go's fromWire fills the receiver
    fn from_wire(&mut self, w: &dbproto::ObservedFolder) {
        self.time = as_time(w.time.as_ref());
        self.label = w.label.clone();
        self.receive_encrypted = w.receive_encrypted;
        self.remote_encrypted = w.remote_encrypted;
    }
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct ObservedDevice {
    pub time: Time,
    pub name: String,
    pub address: String,
}

impl ObservedDevice {
    #[allow(clippy::wrong_self_convention)] // Go's fromWire fills the receiver
    fn from_wire(&mut self, w: &dbproto::ObservedDevice) {
        self.time = as_time(w.time.as_ref());
        self.name = w.name.clone();
        self.address = w.address.clone();
    }
}

impl ObservedDB {
    pub fn add_or_update_pending_device(
        &self,
        device: DeviceID,
        name: &str,
        address: &str,
    ) -> Result<(), Error> {
        let key = format!("device/{device}");
        let od = dbproto::ObservedDevice {
            time: Some(timestamppb_new(
                go::time::now().truncate(Duration::from_secs(1)),
            )),
            name: name.to_string(),
            address: address.to_string(),
        };
        self.kv.put_kv(&key, &must_marshal(&od))
    }

    pub fn remove_pending_device(&self, device: DeviceID) -> Result<(), Error> {
        let key = format!("device/{device}");
        self.kv.delete_kv(&key)
    }

    /// PendingDevices enumerates all entries.  Invalid ones are dropped from the database
    /// after a warning log message, as a side-effect.
    pub fn pending_devices(&self) -> Result<HashMap<DeviceID, ObservedDevice>, Error> {
        let mut res = HashMap::new();
        let mut ret: Option<Error> = None;
        let (it, err_fn) = self.kv.prefix_kv("device/");
        it(&mut |kv| {
            let Some((_, key_dev)) = kv.key.split_once('/') else {
                if let Err(err) = self.kv.delete_kv(&kv.key) {
                    ret = Some(go::errorf!(err; "delete invalid pending device: {}", err));
                    return false;
                }
                return true;
            };

            let parsed = device_id_from_string(key_dev).ok().and_then(|device_id| {
                let proto_d = dbproto::ObservedDevice::decode(kv.value.as_slice()).ok()?;
                Some((device_id, proto_d))
            });
            if let Some((device_id, proto_d)) = parsed {
                let mut od = ObservedDevice::default();
                od.from_wire(&proto_d);
                res.insert(device_id, od);
                return true;
            }
            // Deleting invalid entries is the only possible "repair" measure and
            // appropriate for the importance of pending entries.  They will come back
            // soon if still relevant.
            if let Err(err) = self.kv.delete_kv(&kv.key) {
                ret = Some(go::errorf!(err; "delete invalid pending device: {}", err));
                return false;
            }
            true
        });
        if let Some(err) = ret {
            return Err(err);
        }
        err_fn()?;
        Ok(res)
    }

    pub fn add_or_update_pending_folder(
        &self,
        id: &str,
        of: &ObservedFolder,
        device: DeviceID,
    ) -> Result<(), Error> {
        let key = format!("folder/{device}/{id}");
        self.kv.put_kv(&key, &must_marshal(&of.to_wire()))
    }

    /// RemovePendingFolderForDevice removes entries for specific folder / device combinations.
    pub fn remove_pending_folder_for_device(
        &self,
        id: &str,
        device: DeviceID,
    ) -> Result<(), Error> {
        let key = format!("folder/{device}/{id}");
        self.kv.delete_kv(&key)
    }

    /// RemovePendingFolder removes all entries matching a specific folder ID.
    pub fn remove_pending_folder(&self, id: &str) -> Result<(), Error> {
        let mut ret: Option<Error> = None;
        let (it, err_fn) = self.kv.prefix_kv("folder/");
        it(&mut |kv| {
            let parts: Vec<&str> = kv.key.split('/').collect();
            if parts.len() != 3 || parts[2] != id {
                return true;
            }
            if let Err(err) = self.kv.delete_kv(&kv.key) {
                ret = Some(go::errorf!(err; "delete pending folder: {}", err));
                return false;
            }
            true
        });
        if let Some(err) = ret {
            return Err(err);
        }
        err_fn()
    }
}

/// Consolidated information about a pending folder
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct PendingFolder {
    #[serde(rename = "offeredBy")]
    pub offered_by: HashMap<DeviceID, ObservedFolder>,
}

impl ObservedDB {
    pub fn pending_folders(&self) -> Result<HashMap<String, PendingFolder>, Error> {
        self.pending_folders_for_device(EMPTY_DEVICE_ID)
    }

    /// PendingFoldersForDevice enumerates only entries matching the given device ID, unless it
    /// is EmptyDeviceID.  Invalid ones are dropped from the database after a info log
    /// message, as a side-effect.
    pub fn pending_folders_for_device(
        &self,
        device: DeviceID,
    ) -> Result<HashMap<String, PendingFolder>, Error> {
        let mut prefix = "folder/".to_string();
        if device != EMPTY_DEVICE_ID {
            prefix += &format!("{device}/");
        }
        let mut res: HashMap<String, PendingFolder> = HashMap::new();
        let mut ret: Option<Error> = None;
        let (it, err_fn) = self.kv.prefix_kv(&prefix);
        it(&mut |kv| {
            let parts: Vec<&str> = kv.key.split('/').collect();
            if parts.len() != 3 {
                return true;
            }
            let key_dev = parts[1];
            let parsed = device_id_from_string(key_dev).ok().and_then(|device_id| {
                let folder_id = parts[2];
                if folder_id.is_empty() {
                    return None;
                }
                let proto_f = dbproto::ObservedFolder::decode(kv.value.as_slice()).ok()?;
                Some((device_id, folder_id, proto_f))
            });
            if let Some((device_id, folder_id, proto_f)) = parsed {
                let mut of = ObservedFolder::default();
                of.from_wire(&proto_f);
                res.entry(folder_id.to_string())
                    .or_default()
                    .offered_by
                    .insert(device_id, of);
                return true;
            }
            // Deleting invalid entries is the only possible "repair" measure and
            // appropriate for the importance of pending entries.  They will come back
            // soon if still relevant.
            if let Err(err) = self.kv.delete_kv(&kv.key) {
                ret = Some(go::errorf!(err; "delete invalid pending folder: {}", err));
                return false;
            }
            true
        });
        if let Some(err) = ret {
            return Err(err);
        }
        err_fn()?;
        Ok(res)
    }
}

fn must_marshal(m: &impl Message) -> Vec<u8> {
    m.encode_to_vec()
}

/// Go's `timestamppb.New`.
fn timestamppb_new(t: Time) -> prost_types::Timestamp {
    prost_types::Timestamp {
        seconds: t.unix(),
        nanos: t.nanosecond() as i32,
    }
}

/// Go's `(*timestamppb.Timestamp).AsTime`, where a nil timestamp reads as
/// the Unix epoch.
fn as_time(ts: Option<&prost_types::Timestamp>) -> Time {
    let ts = ts.cloned().unwrap_or_default();
    go::time::unix(ts.seconds, ts.nanos as i64).utc()
}
