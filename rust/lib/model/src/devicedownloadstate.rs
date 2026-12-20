// Conversion of lib/model/devicedownloadstate.go.

use std::collections::HashMap;
use std::sync::Arc;

use parking_lot::RwLock;
use protocol::{FileDownloadProgressUpdate, Vector};

/// deviceFolderFileDownloadState holds current download state of a file that
/// a remote device has advertised. blockIndexes represends indexes within
/// FileInfo.Blocks that the remote device already has, and version represents
/// the version of the file that the remote device is downloading.
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct DeviceFolderFileDownloadState {
    pub(crate) block_indexes: Vec<i64>,
    pub(crate) version: Vector,
    pub(crate) block_size: i64,
}

/// deviceFolderDownloadState holds current download state of all files that
/// a remote device is currently downloading in a specific folder.
#[derive(Default)]
pub(crate) struct DeviceFolderDownloadState {
    pub(crate) mut_: RwLock<HashMap<String, DeviceFolderFileDownloadState>>,
}

impl DeviceFolderDownloadState {
    /// Has returns whether a block at that specific index, and that specific version of the file
    /// is currently available on the remote device for pulling from a temporary file.
    pub(crate) fn has(&self, file: &str, version: &Vector, index: i64) -> bool {
        let files = self.mut_.read();
        match files.get(file) {
            Some(local) if local.version.equal(version) => local.block_indexes.contains(&index),
            _ => false,
        }
    }

    /// Update updates internal state of what has been downloaded into the temporary
    /// files by the remote device for this specific folder.
    pub(crate) fn update(&self, updates: &[FileDownloadProgressUpdate]) {
        let mut files = self.mut_.write();

        for update in updates {
            let local = files.get(&update.name).cloned();
            if update.update_type == protocol::FILE_DOWNLOAD_PROGRESS_UPDATE_TYPE_FORGET
                && local
                    .as_ref()
                    .is_some_and(|local| local.version.equal(&update.version))
            {
                files.remove(&update.name);
            } else if update.update_type == protocol::FILE_DOWNLOAD_PROGRESS_UPDATE_TYPE_APPEND {
                let local = match local {
                    None => DeviceFolderFileDownloadState {
                        block_indexes: update.block_indexes.clone(),
                        version: update.version.clone(),
                        block_size: update.block_size,
                    },
                    Some(mut local) if !local.version.equal(&update.version) => {
                        local.block_indexes.clear();
                        local.block_indexes.extend_from_slice(&update.block_indexes);
                        local.version = update.version.clone();
                        local.block_size = update.block_size;
                        local
                    }
                    Some(mut local) => {
                        local.block_indexes.extend_from_slice(&update.block_indexes);
                        local
                    }
                };
                files.insert(update.name.clone(), local);
            }
        }
    }

    pub(crate) fn bytes_downloaded(&self) -> i64 {
        let files = self.mut_.read();

        let mut res: i64 = 0;
        for state in files.values() {
            // BlockSize is a new field introduced in 1.4.1, thus a fallback
            // is required (will potentially underrepresent downloaded bytes).
            if state.block_size != 0 {
                res += state.block_indexes.len() as i64 * state.block_size;
            } else {
                res += state.block_indexes.len() as i64 * protocol::MIN_BLOCK_SIZE;
            }
        }
        res
    }

    /// GetBlockCounts returns a map filename -> number of blocks downloaded.
    pub(crate) fn get_block_counts(&self) -> HashMap<String, i64> {
        let files = self.mut_.read();
        files
            .iter()
            .map(|(name, state)| (name.clone(), state.block_indexes.len() as i64))
            .collect()
    }
}

/// deviceDownloadState represents the state of all in progress downloads
/// for all folders of a specific device.
#[derive(Default)]
pub(crate) struct DeviceDownloadState {
    pub(crate) mut_: RwLock<HashMap<String, Arc<DeviceFolderDownloadState>>>,
}

impl DeviceDownloadState {
    /// Update updates internal state of what has been downloaded into the temporary
    /// files by the remote device for this specific folder.
    pub(crate) fn update(&self, folder: &str, updates: &[FileDownloadProgressUpdate]) {
        let f = self.mut_.read().get(folder).cloned();

        let f = match f {
            Some(f) => f,
            None => {
                let f = Arc::new(DeviceFolderDownloadState::default());
                self.mut_.write().insert(folder.to_string(), f.clone());
                f
            }
        };

        f.update(updates);
    }

    /// Has returns whether block at that specific index, and that specific version of the file
    /// is currently available on the remote device for pulling from a temporary file.
    pub(crate) fn has(&self, folder: &str, file: &str, version: &Vector, index: i64) -> bool {
        let f = self.mut_.read().get(folder).cloned();

        match f {
            Some(f) => f.has(file, version, index),
            None => false,
        }
    }

    /// GetBlockCounts returns a map filename -> number of blocks downloaded for the
    /// given folder.
    pub(crate) fn get_block_counts(&self, folder: &str) -> HashMap<String, i64> {
        let folders = self.mut_.read();
        match folders.get(folder) {
            Some(state) => state.get_block_counts(),
            None => HashMap::new(),
        }
    }

    pub(crate) fn bytes_downloaded(&self, folder: &str) -> i64 {
        let folders = self.mut_.read();
        match folders.get(folder) {
            Some(state) => state.bytes_downloaded(),
            None => 0,
        }
    }
}

pub(crate) fn new_device_download_state() -> DeviceDownloadState {
    DeviceDownloadState::default()
}
