// Conversion of lib/model/progressemitter.go.

use std::collections::HashMap;
use std::fmt;
use std::sync::{Arc, Weak};
use std::time::Duration;

use go::context::Context;
use go::errors::Error;
use go::slog::Logger;
use parking_lot::Mutex;
use protocol::{Connection, DeviceID, FileDownloadProgressUpdate};

use crate::{SentDownloadState, SharedPullerState};

pub struct ProgressEmitter {
    pub(crate) me: Weak<ProgressEmitter>,
    pub(crate) sl: Logger,
    pub(crate) cfg: Arc<dyn config::Wrapper>,
    pub(crate) ev_logger: Arc<dyn events::Logger>,
    pub(crate) mut_: Mutex<ProgressEmitterState>,

    pub(crate) timer: go::time::Timer,
}

/// The fields of `ProgressEmitter` that Go guards with `mut`.
pub(crate) struct ProgressEmitterState {
    /// folder: name: puller
    pub(crate) registry: HashMap<String, HashMap<String, Arc<SharedPullerState>>>,
    pub(crate) interval: Duration,
    pub(crate) min_blocks: i64,
    /// States representing what we've sent to the other peer via DownloadProgress messages.
    pub(crate) sent_download_states: HashMap<DeviceID, SentDownloadState>,
    pub(crate) connections: HashMap<DeviceID, Arc<dyn Connection>>,
    pub(crate) folders_by_conns: HashMap<DeviceID, Vec<String>>,
    pub(crate) disabled: bool,
}

pub(crate) struct ProgressUpdate {
    pub(crate) conn: Arc<dyn Connection>,
    pub(crate) folder: String,
    pub(crate) updates: Vec<FileDownloadProgressUpdate>,
}

impl ProgressUpdate {
    pub(crate) fn send(&self, ctx: &Context) {
        self.conn.download_progress(
            ctx,
            protocol::DownloadProgress {
                folder: self.folder.clone(),
                updates: self.updates.clone(),
            },
        );
    }
}

/// NewProgressEmitter creates a new progress emitter which emits
/// DownloadProgress events every interval.
pub fn new_progress_emitter(
    cfg: Arc<dyn config::Wrapper>,
    ev_logger: Arc<dyn events::Logger>,
    loggers: Option<&Logger>,
) -> Arc<ProgressEmitter> {
    let _ = (cfg, ev_logger, loggers);
    todo!("progressemitter.go:NewProgressEmitter")
}

impl suture::Service for ProgressEmitter {
    /// serve starts the progress emitter which starts emitting DownloadProgress
    /// events as the progress happens.
    fn serve(&self, ctx: Context) -> Result<(), Error> {
        let _ = ctx;
        todo!("progressemitter.go:ProgressEmitter.Serve")
    }

    fn name(&self) -> String {
        self.to_string()
    }
}

impl ProgressEmitter {
    pub(crate) fn send_download_progress_event_locked(&self, st: &mut ProgressEmitterState) {
        let _ = st;
        todo!("progressemitter.go:ProgressEmitter.sendDownloadProgressEventLocked")
    }

    pub(crate) fn compute_progress_updates(
        &self,
        st: &mut ProgressEmitterState,
    ) -> Vec<ProgressUpdate> {
        let _ = st;
        todo!("progressemitter.go:ProgressEmitter.computeProgressUpdates")
    }

    /// Register a puller with the emitter which will start broadcasting pullers
    /// progress.
    pub(crate) fn register(&self, s: &Arc<SharedPullerState>) {
        let _ = s;
        todo!("progressemitter.go:ProgressEmitter.Register")
    }

    /// Deregister a puller which will stop broadcasting pullers state.
    pub(crate) fn deregister(&self, s: &SharedPullerState) {
        let _ = s;
        todo!("progressemitter.go:ProgressEmitter.Deregister")
    }

    /// BytesCompleted returns the number of bytes completed in the given folder.
    pub fn bytes_completed(&self, folder: &str) -> i64 {
        let _ = folder;
        todo!("progressemitter.go:ProgressEmitter.BytesCompleted")
    }

    pub(crate) fn len_registry(&self) -> usize {
        Self::len_registry_locked(&self.mut_.lock())
    }

    pub(crate) fn len_registry_locked(st: &ProgressEmitterState) -> usize {
        st.registry.values().map(|pullers| pullers.len()).sum()
    }

    pub(crate) fn empty_locked(st: &ProgressEmitterState) -> bool {
        st.registry.values().all(|pullers| pullers.is_empty())
    }

    pub(crate) fn temporary_index_subscribe(
        &self,
        conn: &Arc<dyn Connection>,
        folders: Vec<String>,
    ) {
        let mut st = self.mut_.lock();
        st.connections.insert(conn.device_id(), conn.clone());
        st.folders_by_conns.insert(conn.device_id(), folders);
    }

    pub(crate) fn temporary_index_unsubscribe(&self, conn: &Arc<dyn Connection>) {
        let mut st = self.mut_.lock();
        st.connections.remove(&conn.device_id());
        st.folders_by_conns.remove(&conn.device_id());
    }

    pub(crate) fn clear_locked(&self, st: &mut ProgressEmitterState) {
        let _ = st;
        todo!("progressemitter.go:ProgressEmitter.clearLocked")
    }
}

impl config::Committer for ProgressEmitter {
    /// VerifyConfiguration implements the config.Committer interface
    /// CommitConfiguration implements the config.Committer interface
    fn commit_configuration(&self, from: config::Configuration, to: config::Configuration) -> bool {
        let _ = (from, to);
        todo!("progressemitter.go:ProgressEmitter.CommitConfiguration")
    }
}

impl fmt::Display for ProgressEmitter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "ProgressEmitter@{:p}", self)
    }
}
