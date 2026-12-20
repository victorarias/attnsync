// Conversion of lib/model/folderstate.go.

use std::fmt;
use std::sync::Arc;

use go::errors::Error;
use go::slog::Logger;
use go::time::Time;
use parking_lot::Mutex;

/// Go's `folderState`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct FolderState(pub i64);

pub const FOLDER_IDLE: FolderState = FolderState(0);
pub const FOLDER_SCANNING: FolderState = FolderState(1);
pub const FOLDER_SCAN_WAITING: FolderState = FolderState(2);
pub const FOLDER_SYNC_WAITING: FolderState = FolderState(3);
pub const FOLDER_SYNC_PREPARING: FolderState = FolderState(4);
pub const FOLDER_SYNCING: FolderState = FolderState(5);
pub const FOLDER_CLEANING: FolderState = FolderState(6);
pub const FOLDER_CLEAN_WAITING: FolderState = FolderState(7);
pub const FOLDER_ERROR: FolderState = FolderState(8);
pub const FOLDER_STARTING: FolderState = FolderState(9);

impl fmt::Display for FolderState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match *self {
            FOLDER_IDLE => "idle",
            FOLDER_STARTING => "starting",
            FOLDER_SCANNING => "scanning",
            FOLDER_SCAN_WAITING => "scan-waiting",
            FOLDER_SYNC_WAITING => "sync-waiting",
            FOLDER_SYNC_PREPARING => "sync-preparing",
            FOLDER_SYNCING => "syncing",
            FOLDER_CLEANING => "cleaning",
            FOLDER_CLEAN_WAITING => "clean-waiting",
            FOLDER_ERROR => "error",
            _ => "unknown",
        })
    }
}

/// Go's `remoteFolderState`. Public because `FolderCompletion` carries it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct RemoteFolderState(pub i64);

pub(crate) const REMOTE_FOLDER_UNKNOWN: RemoteFolderState = RemoteFolderState(0);
pub(crate) const REMOTE_FOLDER_NOT_SHARING: RemoteFolderState = RemoteFolderState(1);
pub(crate) const REMOTE_FOLDER_PAUSED: RemoteFolderState = RemoteFolderState(2);
pub(crate) const REMOTE_FOLDER_VALID: RemoteFolderState = RemoteFolderState(3);

impl fmt::Display for RemoteFolderState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match *self {
            REMOTE_FOLDER_UNKNOWN => "unknown",
            REMOTE_FOLDER_NOT_SHARING => "notSharing",
            REMOTE_FOLDER_PAUSED => "paused",
            REMOTE_FOLDER_VALID => "valid",
            _ => "unknown",
        })
    }
}

/// Go's `MarshalText`: the state serializes as its string.
impl serde::Serialize for RemoteFolderState {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&self.to_string())
    }
}

/// Go's `stateTracker`, embedded by value in `folder`.
pub(crate) struct StateTracker {
    pub(crate) sl: Logger,
    pub(crate) folder_id: String,
    pub(crate) ev_logger: Arc<dyn events::Logger>,

    pub(crate) mut_: Mutex<StateTrackerState>,
}

/// The fields of `stateTracker` that Go guards with `mut`.
#[derive(Default)]
pub(crate) struct StateTrackerState {
    pub(crate) current: FolderState,
    pub(crate) err: Option<Error>,
    pub(crate) changed: Time,
}

pub(crate) fn new_state_tracker(
    id: &str,
    ev_logger: Arc<dyn events::Logger>,
    loggers: Option<&Logger>,
) -> StateTracker {
    StateTracker {
        sl: slogutil::logger(loggers),
        folder_id: id.to_string(),
        ev_logger,
        mut_: Mutex::new(StateTrackerState::default()),
    }
}

impl StateTracker {
    /// setState sets the new folder state, for states other than FolderError.
    pub(crate) fn set_state(&self, new_state: FolderState) {
        let _ = new_state;
        todo!("folderstate.go:stateTracker.setState")
    }

    /// getState returns the current state, when it was set, and the current error
    pub(crate) fn get_state(&self) -> (FolderState, Time, Option<Error>) {
        let s = self.mut_.lock();
        (s.current, s.changed, s.err.clone())
    }

    /// setError sets the folder state to FolderError with the specified error or
    /// to FolderIdle if the error is nil
    pub(crate) fn set_error(&self, err: Option<Error>) {
        let _ = err;
        todo!("folderstate.go:stateTracker.setError")
    }
}
