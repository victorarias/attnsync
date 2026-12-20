// Conversion of lib/model/folder_summary.go.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::sync::{Arc, Weak};

use go::chan::{Receiver, Sender};
use go::context::Context;
use go::errors::Error;
use go::time::Time;
use parking_lot::Mutex;
use protocol::DeviceID;

use crate::Model;

pub trait FolderSummaryService: suture::Service {
    fn summary(&self, folder: &str) -> Result<FolderSummary, Error>;
}

/// The folderSummaryService adds summary information events (FolderSummary and
/// FolderCompletion) into the event stream at certain intervals.
pub(crate) struct FolderSummaryServiceImpl {
    pub(crate) me: Weak<FolderSummaryServiceImpl>,
    pub(crate) supervisor: suture::Supervisor,

    pub(crate) cfg: Arc<dyn config::Wrapper>,
    pub(crate) model: Arc<dyn Model>,
    pub(crate) id: DeviceID,
    pub(crate) ev_logger: Arc<dyn events::Logger>,
    pub(crate) immediate: (Sender<String>, Receiver<String>),

    /// For keeping track of folders to recalculate for
    pub(crate) folders_mut: Mutex<HashSet<String>>,
}

pub fn new_folder_summary_service(
    cfg: Arc<dyn config::Wrapper>,
    m: Arc<dyn Model>,
    id: DeviceID,
    ev_logger: Arc<dyn events::Logger>,
) -> Arc<dyn FolderSummaryService> {
    let _ = (cfg, m, id, ev_logger);
    todo!("folder_summary.go:NewFolderSummaryService")
}

impl fmt::Display for FolderSummaryServiceImpl {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "FolderSummaryService@{:p}", self)
    }
}

/// FolderSummary replaces the previously used map[string]interface{}, and needs
/// to keep the structure/naming for api backwards compatibility
#[derive(Clone, Debug, Default, PartialEq, serde::Serialize)]
pub struct FolderSummary {
    #[serde(rename = "errors")]
    pub errors: i64,
    /// deprecated
    #[serde(rename = "pullErrors")]
    pub pull_errors: i64,

    /// deprecated
    #[serde(rename = "invalid")]
    pub invalid: String,

    #[serde(rename = "globalFiles")]
    pub global_files: i64,
    #[serde(rename = "globalDirectories")]
    pub global_directories: i64,
    #[serde(rename = "globalSymlinks")]
    pub global_symlinks: i64,
    #[serde(rename = "globalDeleted")]
    pub global_deleted: i64,
    #[serde(rename = "globalBytes")]
    pub global_bytes: i64,
    #[serde(rename = "globalTotalItems")]
    pub global_total_items: i64,

    #[serde(rename = "localFiles")]
    pub local_files: i64,
    #[serde(rename = "localDirectories")]
    pub local_directories: i64,
    #[serde(rename = "localSymlinks")]
    pub local_symlinks: i64,
    #[serde(rename = "localDeleted")]
    pub local_deleted: i64,
    #[serde(rename = "localBytes")]
    pub local_bytes: i64,
    #[serde(rename = "localTotalItems")]
    pub local_total_items: i64,

    #[serde(rename = "needFiles")]
    pub need_files: i64,
    #[serde(rename = "needDirectories")]
    pub need_directories: i64,
    #[serde(rename = "needSymlinks")]
    pub need_symlinks: i64,
    #[serde(rename = "needDeletes")]
    pub need_deletes: i64,
    #[serde(rename = "needBytes")]
    pub need_bytes: i64,
    #[serde(rename = "needTotalItems")]
    pub need_total_items: i64,

    #[serde(rename = "receiveOnlyChangedFiles")]
    pub receive_only_changed_files: i64,
    #[serde(rename = "receiveOnlyChangedDirectories")]
    pub receive_only_changed_directories: i64,
    #[serde(rename = "receiveOnlyChangedSymlinks")]
    pub receive_only_changed_symlinks: i64,
    #[serde(rename = "receiveOnlyChangedDeletes")]
    pub receive_only_changed_deletes: i64,
    #[serde(rename = "receiveOnlyChangedBytes")]
    pub receive_only_changed_bytes: i64,
    #[serde(rename = "receiveOnlyTotalItems")]
    pub receive_only_total_items: i64,

    #[serde(rename = "inSyncFiles")]
    pub in_sync_files: i64,
    #[serde(rename = "inSyncBytes")]
    pub in_sync_bytes: i64,

    #[serde(rename = "state")]
    pub state: String,
    #[serde(rename = "stateChanged")]
    pub state_changed: Time,
    #[serde(rename = "error")]
    pub error: String,

    /// deprecated
    #[serde(rename = "version")]
    pub version: i64,
    #[serde(rename = "sequence")]
    pub sequence: i64,
    #[serde(rename = "remoteSequence")]
    pub remote_sequence: HashMap<DeviceID, i64>,

    #[serde(rename = "ignorePatterns")]
    pub ignore_patterns: bool,
    #[serde(rename = "watchError")]
    pub watch_error: String,
}

impl FolderSummaryService for FolderSummaryServiceImpl {
    fn summary(&self, folder: &str) -> Result<FolderSummary, Error> {
        let _ = folder;
        todo!("folder_summary.go:folderSummaryService.Summary")
    }
}

impl suture::Service for FolderSummaryServiceImpl {
    fn serve(&self, ctx: Context) -> Result<(), Error> {
        self.supervisor.serve(ctx)
    }

    fn name(&self) -> String {
        self.to_string()
    }

    fn supervisor(&self) -> Option<&suture::Supervisor> {
        Some(&self.supervisor)
    }
}

impl FolderSummaryServiceImpl {
    /// listenForUpdates subscribes to the event bus and makes note of folders that
    /// need their data recalculated.
    pub(crate) fn listen_for_updates(&self, ctx: &Context) -> Result<(), Error> {
        let _ = ctx;
        todo!("folder_summary.go:folderSummaryService.listenForUpdates")
    }

    pub(crate) fn process_update(&self, ev: &events::Event) {
        let _ = ev;
        todo!("folder_summary.go:folderSummaryService.processUpdate")
    }

    /// calculateSummaries periodically recalculates folder summaries and
    /// completion percentage, and sends the results on the event bus.
    pub(crate) fn calculate_summaries(&self, ctx: &Context) -> Result<(), Error> {
        let _ = ctx;
        todo!("folder_summary.go:folderSummaryService.calculateSummaries")
    }

    /// foldersToHandle returns the list of folders needing a summary update, and
    /// clears the list.
    pub(crate) fn folders_to_handle(&self) -> Vec<String> {
        self.folders_mut.lock().drain().collect()
    }

    /// sendSummary send the summary events for a single folder
    pub(crate) fn send_summary(&self, ctx: &Context, folder: &str) {
        let _ = (ctx, folder);
        todo!("folder_summary.go:folderSummaryService.sendSummary")
    }
}

#[derive(Clone, Debug, Default, PartialEq, serde::Serialize)]
pub struct FolderSummaryEventData {
    #[serde(rename = "folder")]
    pub folder: String,
    #[serde(rename = "summary")]
    pub summary: Option<FolderSummary>,
}
