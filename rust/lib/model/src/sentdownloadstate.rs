// Conversion of lib/model/sentdownloadstate.go.

use std::collections::{HashMap, HashSet};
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
        let mut updates = Vec::new();
        let mut seen = HashSet::with_capacity(pullers.len());

        for puller in pullers {
            let (name, puller_version, puller_block_size) = {
                let st = puller.mut_.read();
                (
                    st.file.name.clone(),
                    st.file.version.clone(),
                    st.file.block_size(),
                )
            };

            seen.insert(name.clone());

            let puller_block_indexes = puller.available();
            let puller_block_indexes_updated = puller.available_updated();
            let puller_created = puller.created;

            // New file we haven't seen before
            let Some(local_file) = self.files.get_mut(&name) else {
                // Only send an update if the file actually has some blocks.
                if !puller_block_indexes.is_empty() {
                    self.files.insert(
                        name.clone(),
                        SentFolderFileDownloadState {
                            block_indexes: puller_block_indexes.clone(),
                            updated: puller_block_indexes_updated,
                            version: puller_version.clone(),
                            created: puller_created,
                            block_size: puller_block_size,
                        },
                    );

                    updates.push(FileDownloadProgressUpdate {
                        name,
                        version: puller_version,
                        update_type: protocol::FILE_DOWNLOAD_PROGRESS_UPDATE_TYPE_APPEND,
                        block_indexes: puller_block_indexes,
                        block_size: puller_block_size,
                    });
                }
                continue;
            };

            // Existing file we've already sent an update for.
            if puller_block_indexes_updated.equal(&local_file.updated)
                && puller_version.equal(&local_file.version)
            {
                // The file state hasn't changed, go to next.
                continue;
            }

            if !puller_version.equal(&local_file.version)
                || !puller_created.equal(&local_file.created)
            {
                // The version has changed or the puller was reconstructed due to failure.
                // Clean up whatever we had for the old file, and advertise the new file.
                updates.push(FileDownloadProgressUpdate {
                    name: name.clone(),
                    version: local_file.version.clone(),
                    update_type: protocol::FILE_DOWNLOAD_PROGRESS_UPDATE_TYPE_FORGET,
                    ..Default::default()
                });
                updates.push(FileDownloadProgressUpdate {
                    name,
                    version: puller_version.clone(),
                    update_type: protocol::FILE_DOWNLOAD_PROGRESS_UPDATE_TYPE_APPEND,
                    block_indexes: puller_block_indexes.clone(),
                    block_size: puller_block_size,
                });
                local_file.block_indexes = puller_block_indexes;
                local_file.updated = puller_block_indexes_updated;
                local_file.version = puller_version;
                local_file.created = puller_created;
                local_file.block_size = puller_block_size;
                continue;
            }

            // Relies on the fact that sharedPullerState.Available() should always
            // append.
            let new_blocks = puller_block_indexes[local_file.block_indexes.len()..].to_vec();

            local_file.block_indexes.extend_from_slice(&new_blocks);
            local_file.updated = puller_block_indexes_updated;

            // If there are new blocks, send the update.
            if !new_blocks.is_empty() {
                updates.push(FileDownloadProgressUpdate {
                    name,
                    version: local_file.version.clone(),
                    update_type: protocol::FILE_DOWNLOAD_PROGRESS_UPDATE_TYPE_APPEND,
                    block_indexes: new_blocks,
                    block_size: puller_block_size,
                });
            }
        }

        // For each file that we are tracking, see if there still is a puller for it
        // if not, the file completed or errored out.
        self.files.retain(|name, info| {
            if seen.contains(name) {
                return true;
            }
            updates.push(FileDownloadProgressUpdate {
                name: name.clone(),
                version: info.version.clone(),
                update_type: protocol::FILE_DOWNLOAD_PROGRESS_UPDATE_TYPE_FORGET,
                ..Default::default()
            });
            false
        });

        updates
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
