//! Conversion of `lib/model`: the model that ties folders, devices, connections and the index exchange together. Skeleton: types and signatures are fixed, many bodies are still todo!() (see NOTES.md).

mod blockpullreorderer;
mod debug;
mod deviceactivity;
mod devicedownloadstate;
mod fileinfobatch;
mod folder;
mod folder_recvenc;
mod folder_recvonly;
mod folder_sendonly;
mod folder_sendrecv;
#[cfg(unix)]
mod folder_sendrecv_unix;
mod folder_summary;
mod folderstate;
mod indexhandler;
mod model;
mod progressemitter;
mod queue;
mod sentdownloadstate;
mod service_map;
mod sharedpullerstate;
mod util;

#[cfg(any(test, feature = "mocks"))]
pub mod mocks;

#[cfg(test)]
mod blockpullreorderer_test;
#[cfg(test)]
mod clusterconfig_order_test;
#[cfg(test)]
mod deviceactivity_test;
#[cfg(test)]
mod devicedownloadstate_test;
#[cfg(test)]
mod fakeconns_test;
#[cfg(test)]
mod fileinfobatch_test;
#[cfg(test)]
mod folder_recvonly_test;
#[cfg(test)]
mod folder_sendrecv_test;
#[cfg(test)]
mod folder_test;
#[cfg(test)]
mod indexhandler_test;
#[cfg(test)]
mod model_test;
#[cfg(test)]
mod progressemitter_test;
#[cfg(test)]
mod queue_test;
#[cfg(test)]
mod requests_test;
#[cfg(test)]
mod service_map_test;
#[cfg(test)]
mod sharedpullerstate_test;
#[cfg(test)]
mod testos_test;
#[cfg(test)]
mod testutils_test;
#[cfg(test)]
mod utils_test;

pub use fileinfobatch::{
    FileInfoBatch, FlushFn, MAX_BATCH_SIZE_BLOCKS, MAX_BATCH_SIZE_FILES, new_file_info_batch,
};
pub use folder_sendrecv::FileError;
pub use folder_summary::{
    FolderSummary, FolderSummaryEventData, FolderSummaryService, new_folder_summary_service,
};
pub use folderstate::{
    FOLDER_CLEAN_WAITING, FOLDER_CLEANING, FOLDER_ERROR, FOLDER_IDLE, FOLDER_SCAN_WAITING,
    FOLDER_SCANNING, FOLDER_STARTING, FOLDER_SYNC_PREPARING, FOLDER_SYNC_WAITING, FOLDER_SYNCING,
    FolderState, RemoteFolderState,
};
pub use model::{
    Availability, ClusterConfigReceivedEventData, ConnectionInfo, ConnectionStats,
    ERR_FOLDER_MISSING, ERR_FOLDER_NOT_RUNNING, ERR_FOLDER_PAUSED, FolderCompletion, Model,
    TreeEntry, new_model,
};
pub use progressemitter::{ProgressEmitter, new_progress_emitter};
pub use sharedpullerstate::PullerProgress;

// Crate-wide names for the sibling modules.
pub(crate) use blockpullreorderer::*;
pub(crate) use deviceactivity::*;
pub(crate) use devicedownloadstate::*;
#[allow(unused_imports)]
pub(crate) use fileinfobatch::*;
pub(crate) use folder::*;
pub(crate) use folder_recvenc::*;
pub(crate) use folder_recvonly::*;
pub(crate) use folder_sendonly::*;
pub(crate) use folder_sendrecv::*;
#[allow(unused_imports)]
pub(crate) use folder_summary::*;
pub(crate) use folderstate::*;
pub(crate) use indexhandler::*;
pub(crate) use model::*;
#[allow(unused_imports)]
pub(crate) use progressemitter::*;
pub(crate) use queue::*;
pub(crate) use sentdownloadstate::*;
pub(crate) use service_map::*;
pub(crate) use sharedpullerstate::*;
pub(crate) use util::*;
