// Conversion of lib/model/sharedpullerstate.go.

use std::collections::HashMap;
use std::sync::Arc;

use go::errors::Error;
use go::slog::Logger;
use go::time::Time;
use parking_lot::RwLock;
use protocol::{BlockInfo, FileInfo};

/// A sharedPullerState is kept for each file that is being synced and is kept
/// updated along the way.
pub(crate) struct SharedPullerState {
    pub(crate) sl: Logger,
    // Immutable, does not require locking
    pub(crate) fs: Arc<dyn fs::Filesystem>,
    pub(crate) folder: String,
    pub(crate) temp_name: String,
    pub(crate) real_name: String,
    /// Number of blocks reused from temporary file
    pub(crate) reused: i64,
    pub(crate) ignore_perms: bool,
    /// Whether curFile is set
    pub(crate) has_cur_file: bool,
    /// The file as it exists now in our database
    pub(crate) cur_file: FileInfo,
    /// block hash to index in curFile
    pub(crate) cur_file_blocks: HashMap<Vec<u8>, i64>,
    pub(crate) sparse: bool,
    pub(crate) created: Time,
    pub(crate) fsync: bool,

    /// Mutable, must be locked for access
    pub(crate) mut_: RwLock<SharedPullerStateMut>,
}

/// The fields Go guards with `sharedPullerState.mut`. `file` is here too:
/// Go calls it immutable but finalizeEncrypted changes its size under the
/// lock (see NOTES.md).
pub(crate) struct SharedPullerStateMut {
    /// The new file (desired end state)
    pub(crate) file: FileInfo,
    /// The first error we hit
    pub(crate) err: Option<Error>,
    /// Wraps fd to prevent fd closing at the same time as writing
    pub(crate) writer: Option<Arc<LockedWriterAt>>,
    /// Total number of copy actions for the whole job
    pub(crate) copy_total: i64,
    /// Total number of pull actions for the whole job
    pub(crate) pull_total: i64,
    /// Number of blocks copied from the original file
    pub(crate) copy_origin: i64,
    /// Number of copy actions still pending
    pub(crate) copy_needed: i64,
    /// Number of block pulls still pending
    pub(crate) pull_needed: i64,
    /// Time when any of the counters above were last updated
    pub(crate) updated: Time,
    /// True if the file has been finalClosed.
    pub(crate) closed: bool,
    /// Indexes of the blocks that are available in the temporary file
    pub(crate) available: Vec<i64>,
    /// Time when list of available blocks was last updated
    pub(crate) available_updated: Time,
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn new_shared_puller_state(
    file: FileInfo,
    filesystem: Arc<dyn fs::Filesystem>,
    folder_id: &str,
    temp_name: &str,
    blocks: &[BlockInfo],
    reused: Vec<i64>,
    ignore_perms: bool,
    has_cur_file: bool,
    cur_file: FileInfo,
    sparse: bool,
    fsync: bool,
    loggers: Option<&Logger>,
) -> Arc<SharedPullerState> {
    let _ = (
        file,
        filesystem,
        folder_id,
        temp_name,
        blocks,
        reused,
        ignore_perms,
        has_cur_file,
        cur_file,
        sparse,
        fsync,
        loggers,
    );
    todo!("sharedpullerstate.go:newSharedPullerState")
}

/// A momentary state representing the progress of the puller
#[derive(Clone, Copy, Debug, Default, PartialEq, serde::Serialize)]
pub struct PullerProgress {
    #[serde(rename = "total")]
    pub total: i64,
    #[serde(rename = "reused")]
    pub reused: i64,
    #[serde(rename = "copiedFromOrigin")]
    pub copied_from_origin: i64,
    #[serde(rename = "copiedFromOriginShifted")]
    pub copied_from_origin_shifted: i64,
    #[serde(rename = "copiedFromElsewhere")]
    pub copied_from_elsewhere: i64,
    #[serde(rename = "pulled")]
    pub pulled: i64,
    #[serde(rename = "pulling")]
    pub pulling: i64,
    #[serde(rename = "bytesDone")]
    pub bytes_done: i64,
    #[serde(rename = "bytesTotal")]
    pub bytes_total: i64,
}

/// lockedWriterAt adds a lock to protect from closing the fd at the same time as writing.
/// WriteAt() is goroutine safe by itself, but not against for example Close().
pub(crate) struct LockedWriterAt {
    pub(crate) fd: RwLock<Arc<dyn fs::File>>,
}

impl LockedWriterAt {
    /// WriteAt itself is goroutine safe, thus just needs to acquire a read-lock to
    /// prevent closing concurrently (see SyncClose).
    pub(crate) fn write_at(&self, p: &[u8], off: i64) -> Result<usize, Error> {
        self.fd.read().write_at(p, off)
    }

    /// SyncClose ensures that no more writes are happening before going ahead and
    /// syncing and closing the fd, thus needs to acquire a write-lock.
    pub(crate) fn sync_close(&self, fsync: bool) -> Result<(), Error> {
        let fd = self.fd.write();
        if fsync && let Err(err) = fd.sync() {
            // Sync() is nice if it works but not worth failing the
            // operation over if it fails.
            slogutil::adapter(Some(&slogutil::logger(None)))
                .debugf(format_args!("fsync failed: {}", err));
        }
        fd.close()
    }
}

impl SharedPullerState {
    /// tempFile returns the fd for the temporary file, reusing an open fd
    /// or creating the file as necessary.
    pub(crate) fn temp_file(&self) -> Result<Arc<LockedWriterAt>, Error> {
        todo!("sharedpullerstate.go:sharedPullerState.tempFile")
    }

    pub(crate) fn add_writer_locked(&self, st: &mut SharedPullerStateMut) -> Result<(), Error> {
        let _ = st;
        todo!("sharedpullerstate.go:sharedPullerState.addWriterLocked")
    }

    /// tempFileInWritableDir should only be called from tempFile.
    pub(crate) fn temp_file_in_writable_dir(
        &self,
        st: &mut SharedPullerStateMut,
        _path: &str,
    ) -> Result<(), Error> {
        let _ = st;
        todo!("sharedpullerstate.go:sharedPullerState.tempFileInWritableDir")
    }

    /// fail sets the error on the puller state compose of error, and marks the
    /// sharedPullerState as failed. Is a no-op when called on an already failed state.
    pub(crate) fn fail(&self, err: Option<Error>) {
        let mut st = self.mut_.write();
        Self::fail_locked(&mut st, err);
    }

    pub(crate) fn fail_locked(st: &mut SharedPullerStateMut, err: Option<Error>) {
        if st.err.is_some() || err.is_none() {
            return;
        }
        st.err = err;
    }

    pub(crate) fn failed(&self) -> Option<Error> {
        self.mut_.read().err.clone()
    }

    pub(crate) fn copy_done(&self, block: &BlockInfo) {
        let _ = block;
        todo!("sharedpullerstate.go:sharedPullerState.copyDone")
    }

    pub(crate) fn copied_from_origin(&self) {
        let mut st = self.mut_.write();
        st.copy_origin += 1;
        st.updated = go::time::now();
    }

    pub(crate) fn skipped_sparse_block(&self) {
        // pretend we copied it, historical
        let mut st = self.mut_.write();
        st.copy_origin += 1;
        st.updated = go::time::now();
    }

    pub(crate) fn pull_started(&self) {
        todo!("sharedpullerstate.go:sharedPullerState.pullStarted")
    }

    pub(crate) fn pull_done(&self, block: &BlockInfo) {
        let _ = block;
        todo!("sharedpullerstate.go:sharedPullerState.pullDone")
    }

    /// finalClose atomically closes and returns closed status of a file. A true
    /// first return value means the file was closed and should be finished, with
    /// the error indicating the success or failure of the close. A false first
    /// return value indicates the file is not ready to be closed, or is already
    /// closed and should in either case not be finished off now.
    pub(crate) fn final_close(&self) -> (bool, Option<Error>) {
        todo!("sharedpullerstate.go:sharedPullerState.finalClose")
    }

    pub(crate) fn finalize_encrypted(&self, st: &mut SharedPullerStateMut) -> Result<(), Error> {
        let _ = st;
        todo!("sharedpullerstate.go:sharedPullerState.finalizeEncrypted")
    }

    /// Progress returns the momentarily progress for the puller
    pub(crate) fn progress(&self) -> PullerProgress {
        todo!("sharedpullerstate.go:sharedPullerState.Progress")
    }

    /// Updated returns the time when any of the progress related counters was last updated.
    pub(crate) fn updated(&self) -> Time {
        self.mut_.read().updated
    }

    /// AvailableUpdated returns the time last time list of available blocks was updated
    pub(crate) fn available_updated(&self) -> Time {
        self.mut_.read().available_updated
    }

    /// Available returns blocks available in the current temporary file
    pub(crate) fn available(&self) -> Vec<i64> {
        self.mut_.read().available.clone()
    }
}

/// Go's `writeEncryptionTrailer`; `writer` is Go's `io.WriterAt`.
pub(crate) fn write_encryption_trailer(
    file: &FileInfo,
    writer: &dyn Fn(&[u8], i64) -> Result<usize, Error>,
) -> Result<i64, Error> {
    let _ = (file, writer);
    todo!("sharedpullerstate.go:writeEncryptionTrailer")
}

pub(crate) fn encryption_trailer_size(file: &FileInfo) -> i64 {
    let _ = file;
    todo!("sharedpullerstate.go:encryptionTrailerSize")
}

pub(crate) fn blocks_to_size(
    blocks: i64,
    blocks_in_file: i64,
    block_size: i64,
    file_size: i64,
) -> i64 {
    // The last/only block has somewhere between 1 and blockSize bytes. We do
    // not know whether the smaller block is part of the blocks and use an
    // estimate assuming a random chance that the small block is contained.
    if blocks_in_file == 0 {
        return 0;
    }
    blocks * block_size - (block_size - file_size % block_size) * blocks / blocks_in_file
}
