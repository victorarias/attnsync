// Conversion of lib/model/sentdownloadstate.go.

use std::collections::HashMap;
use std::sync::Arc;

use go::time::Time;
use protocol::{FileDownloadProgressUpdate, Vector};

use crate::SharedPullerState;

/// sentFolderFileDownloadState represents a state of what we've announced as available
/// to some remote device for a specific file.
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct SentFolderFileDownloadState {
    pub(crate) block_indexes: Vec<i64>,
    pub(crate) version: Vector,
    pub(crate) updated: Time,
    pub(crate) created: Time,
    pub(crate) block_size: i64,
}

/// sentFolderDownloadState represents a state of what we've announced as available
/// to some remote device for a specific folder. Not locked: the
/// ProgressEmitter that owns it holds its own lock.
#[derive(Default)]
pub(crate) struct SentFolderDownloadState {
    pub(crate) files: HashMap<String, SentFolderFileDownloadState>,
}

impl SentFolderDownloadState {
    /// update takes a set of currently active sharedPullerStates, and returns a list
    /// of updates which we need to send to the client to become up to date.
    pub(crate) fn update(
        &mut self,
        pullers: &[Arc<SharedPullerState>],
    ) -> Vec<FileDownloadProgressUpdate> {
        let _ = pullers;
        todo!("sentdownloadstate.go:sentFolderDownloadState.update")
    }

    /// destroy removes all stored state, and returns a set of updates we need to send to the
    /// client to ensure it is in sync
    pub(crate) fn destroy(&mut self) -> Vec<FileDownloadProgressUpdate> {
        let mut updates = Vec::with_capacity(self.files.len());
        for (name, info) in self.files.drain() {
            updates.push(FileDownloadProgressUpdate {
                name,
                version: info.version,
                update_type: protocol::FILE_DOWNLOAD_PROGRESS_UPDATE_TYPE_FORGET,
                ..Default::default()
            });
        }
        updates
    }
}

/// sentDownloadState represents a state of what we've announced as available
/// to some remote device. It is used from within the progress emitter
/// which only has one routine, hence is deemed threadsafe.
#[derive(Default)]
pub(crate) struct SentDownloadState {
    pub(crate) folder_states: HashMap<String, SentFolderDownloadState>,
}

impl SentDownloadState {
    /// update receives a folder, and a slice of pullers that are currently available
    /// for the given folder, and according to the state of what we've seen before
    /// returns a set of updates which we should send to the remote device to make
    /// it aware of everything that we currently have available.
    pub(crate) fn update(
        &mut self,
        folder: &str,
        pullers: &[Arc<SharedPullerState>],
    ) -> Vec<FileDownloadProgressUpdate> {
        self.folder_states
            .entry(folder.to_string())
            .or_default()
            .update(pullers)
    }

    /// folders returns a set of folders this state is currently aware off.
    pub(crate) fn folders(&self) -> Vec<String> {
        self.folder_states.keys().cloned().collect()
    }

    /// cleanup cleans up all state related to a folder, and returns a set of updates
    /// which would clean up the state on the remote device.
    pub(crate) fn cleanup(&mut self, folder: &str) -> Vec<FileDownloadProgressUpdate> {
        match self.folder_states.remove(folder) {
            Some(mut fs) => fs.destroy(),
            None => Vec::new(),
        }
    }
}
