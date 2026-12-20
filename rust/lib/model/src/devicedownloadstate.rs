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
        let _ = updates;
        todo!("devicedownloadstate.go:deviceFolderDownloadState.Update")
    }

    pub(crate) fn bytes_downloaded(&self) -> i64 {
        todo!("devicedownloadstate.go:deviceFolderDownloadState.BytesDownloaded")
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
        let _ = (folder, updates);
        todo!("devicedownloadstate.go:deviceDownloadState.Update")
    }

    /// Has returns whether block at that specific index, and that specific version of the file
    /// is currently available on the remote device for pulling from a temporary file.
    pub(crate) fn has(&self, folder: &str, file: &str, version: &Vector, index: i64) -> bool {
        let _ = (folder, file, version, index);
        todo!("devicedownloadstate.go:deviceDownloadState.Has")
    }

    /// GetBlockCounts returns a map filename -> number of blocks downloaded for the
    /// given folder.
    pub(crate) fn get_block_counts(&self, folder: &str) -> HashMap<String, i64> {
        let _ = folder;
        todo!("devicedownloadstate.go:deviceDownloadState.GetBlockCounts")
    }

    pub(crate) fn bytes_downloaded(&self, folder: &str) -> i64 {
        let _ = folder;
        todo!("devicedownloadstate.go:deviceDownloadState.BytesDownloaded")
    }
}

pub(crate) fn new_device_download_state() -> DeviceDownloadState {
    DeviceDownloadState::default()
}
