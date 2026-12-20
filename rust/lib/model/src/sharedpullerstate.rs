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
    // Map the existing blocks by hash to block index in the current file
    let mut blocks_map = HashMap::with_capacity(cur_file.blocks.len());
    for (idx, block) in cur_file.blocks.iter().enumerate() {
        blocks_map.insert(block.hash.clone(), idx as i64);
    }

    let real_name = file.name.clone();
    Arc::new(SharedPullerState {
        sl: slogutil::logger(loggers),
        fs: filesystem,
        folder: folder_id.to_string(),
        temp_name: temp_name.to_string(),
        real_name,
        reused: reused.len() as i64,
        ignore_perms,
        has_cur_file,
        cur_file,
        cur_file_blocks: blocks_map,
        sparse,
        created: go::time::now(),
        fsync,
        mut_: RwLock::new(SharedPullerStateMut {
            file,
            err: None,
            writer: None,
            copy_total: blocks.len() as i64,
            pull_total: 0,
            copy_origin: 0,
            copy_needed: blocks.len() as i64,
            pull_needed: 0,
            updated: go::time::now(),
            closed: false,
            available: reused,
            available_updated: go::time::now(),
        }),
    })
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
        let mut st = self.mut_.write();

        // If we've already hit an error, return early
        if let Some(err) = &st.err {
            return Err(err.clone());
        }

        // If the temp file is already open, return the file descriptor
        if let Some(writer) = &st.writer {
            return Ok(writer.clone());
        }

        if let Err(err) = self.add_writer_locked(&mut st) {
            Self::fail_locked(&mut st, Some(err.clone()));
            return Err(err);
        }

        Ok(st.writer.clone().expect("addWriterLocked sets the writer"))
    }

    pub(crate) fn add_writer_locked(&self, st: &mut SharedPullerStateMut) -> Result<(), Error> {
        crate::in_writable_dir(
            &mut |path| self.temp_file_in_writable_dir(st, path),
            &self.fs,
            &self.temp_name,
            self.ignore_perms,
        )
    }

    /// tempFileInWritableDir should only be called from tempFile.
    pub(crate) fn temp_file_in_writable_dir(
        &self,
        st: &mut SharedPullerStateMut,
        _path: &str,
    ) -> Result<(), Error> {
        // The permissions to use for the temporary file should be those of the
        // final file, except we need user read & write at minimum. The
        // permissions will be set to the final value later, but in the meantime
        // we don't want to have a temporary file with looser permissions than
        // the final outcome.
        let mut mode = fs::FileMode(st.file.permissions | 0o600);
        if self.ignore_perms {
            // When ignorePerms is set we use a very permissive mode and let the
            // system umask filter it.
            mode = fs::FileMode(0o666);
        }

        // Attempt to create the temp file
        // RDWR because of issue #2994.
        let mut flags = fs::OPT_READ_WRITE;
        if self.reused == 0 {
            flags |= fs::OPT_CREATE | fs::OPT_EXCLUSIVE;
        } else if !self.ignore_perms {
            // With sufficiently bad luck when exiting or crashing, we may have
            // had time to chmod the temp file to read only state but not yet
            // moved it to its final name. This leaves us with a read only temp
            // file that we're going to try to reuse. To handle that, we need to
            // make sure we have write permissions on the file before opening it.
            //
            // When ignorePerms is set we trust that the permissions are fine
            // already and make no modification, as we would otherwise override
            // what the umask dictates.

            if let Err(err) = self.fs.chmod(&self.temp_name, mode) {
                return Err(go::errorf!(err; "setting perms on temp file: {}", err));
            }
        }
        let fd = match self.fs.open_file(&self.temp_name, flags, mode) {
            Ok(fd) => fd,
            Err(err) => return Err(go::errorf!(err; "opening temp file: {}", err)),
        };

        // Hide the temporary file
        let _ = self.fs.hide(&self.temp_name);

        // Don't truncate symlink files, as that will mean that the path will
        // contain a bunch of nulls.
        if self.sparse && !st.file.is_symlink() {
            let mut size = st.file.size;
            // Trailer added to encrypted files
            if !st.file.encrypted.is_empty() {
                size += encryption_trailer_size(&st.file);
            }
            // Truncate sets the size of the file. This creates a sparse file or a
            // space reservation, depending on the underlying filesystem.
            if let Err(err) = fd.truncate(size) {
                // The truncate call failed. That can happen in some cases when
                // space reservation isn't possible or over some network
                // filesystems... This generally doesn't matter.

                if self.reused > 0 {
                    // ... but if we are attempting to reuse a file we have a
                    // corner case when the old file is larger than the new one
                    // and we can't just overwrite blocks and let the old data
                    // linger at the end. In this case we attempt a delete of
                    // the file and hope for better luck next time, when we
                    // should come around with s.reused == 0.

                    let _ = fd.close();

                    if let Err(rem_err) = self.fs.remove(&self.temp_name) {
                        slogutil::adapter(Some(&self.sl))
                            .debugln(&[&"failed to remove temporary file:", &rem_err]);
                    }

                    return Err(err);
                }
            }
        }

        // Same fd will be used by all writers
        st.writer = Some(Arc::new(LockedWriterAt {
            fd: RwLock::new(fd),
        }));
        Ok(())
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
        let mut st = self.mut_.write();
        st.copy_needed -= 1;
        st.updated = go::time::now();
        let idx = block.offset / st.file.block_size();
        st.available.push(idx);
        st.available_updated = go::time::now();
        slogutil::adapter(Some(&self.sl)).debugln(&[
            &"sharedPullerState",
            &self.folder,
            &st.file.name,
            &"copyNeeded ->",
            &st.copy_needed,
        ]);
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
        let mut st = self.mut_.write();
        st.copy_total -= 1;
        st.copy_needed -= 1;
        st.pull_total += 1;
        st.pull_needed += 1;
        st.updated = go::time::now();
        slogutil::adapter(Some(&self.sl)).debugln(&[
            &"sharedPullerState",
            &self.folder,
            &st.file.name,
            &"pullNeeded start ->",
            &st.pull_needed,
        ]);
    }

    pub(crate) fn pull_done(&self, block: &BlockInfo) {
        let mut st = self.mut_.write();
        st.pull_needed -= 1;
        st.updated = go::time::now();
        let idx = block.offset / st.file.block_size();
        st.available.push(idx);
        st.available_updated = go::time::now();
        slogutil::adapter(Some(&self.sl)).debugln(&[
            &"sharedPullerState",
            &self.folder,
            &st.file.name,
            &"pullNeeded done ->",
            &st.pull_needed,
        ]);
    }

    /// finalClose atomically closes and returns closed status of a file. A true
    /// first return value means the file was closed and should be finished, with
    /// the error indicating the success or failure of the close. A false first
    /// return value indicates the file is not ready to be closed, or is already
    /// closed and should in either case not be finished off now.
    pub(crate) fn final_close(&self) -> (bool, Option<Error>) {
        let mut st = self.mut_.write();

        if st.closed {
            // Already closed
            return (false, None);
        }

        if st.pull_needed + st.copy_needed != 0 && st.err.is_none() {
            // Not done yet, and not errored
            return (false, None);
        }

        if st.writer.is_none()
            && st.err.is_none()
            // If we didn't even create a temp file up to this point, now is the
            // time to do so. This also truncates the file to the correct size
            // if we're using sparse file. If we already errored there's nothing
            // to do about it here.
            && let Err(err) = self.add_writer_locked(&mut st)
        {
            Self::fail_locked(&mut st, Some(err));
        }

        if let Some(writer) = st.writer.clone() {
            if !st.file.encrypted.is_empty() {
                let res = self.finalize_encrypted(&mut st).err();
                Self::fail_locked(&mut st, res);
            }
            let res = writer.sync_close(self.fsync).err();
            Self::fail_locked(&mut st, res);
            st.writer = None;
        }

        st.closed = true;

        // Unhide the temporary file when we close it, as it's likely to
        // immediately be renamed to the final name. If this is a failed temp
        // file we will also unhide it, but I'm fine with that as we're now
        // leaving it around for potentially quite a while.
        let _ = self.fs.unhide(&self.temp_name);

        (true, st.err.clone())
    }

    /// finalizeEncrypted adds a trailer to the encrypted file containing the
    /// serialized FileInfo and the length of that FileInfo. When initializing a
    /// folder from encrypted data we can extract this FileInfo from the end of
    /// the file and regain the original metadata.
    pub(crate) fn finalize_encrypted(&self, st: &mut SharedPullerStateMut) -> Result<(), Error> {
        let writer = st
            .writer
            .clone()
            .expect("finalizeEncrypted needs the writer");
        let trailer_size = write_encryption_trailer(&st.file, &|p, off| writer.write_at(p, off))?;
        st.file.size += trailer_size;
        st.file.encryption_trailer_size = trailer_size;
        Ok(())
    }

    /// Progress returns the momentarily progress for the puller
    pub(crate) fn progress(&self) -> PullerProgress {
        let st = self.mut_.read();
        let total = self.reused + st.copy_total + st.pull_total;
        let done = total - st.copy_needed - st.pull_needed;
        let file = st.file.blocks.len() as i64;
        PullerProgress {
            total,
            reused: self.reused,
            copied_from_origin: st.copy_origin,
            copied_from_elsewhere: st.copy_total - st.copy_needed - st.copy_origin,
            pulled: st.pull_total - st.pull_needed,
            pulling: st.pull_needed,
            bytes_total: blocks_to_size(total, file, st.file.block_size(), st.file.size),
            bytes_done: blocks_to_size(done, file, st.file.block_size(), st.file.size),
            ..Default::default()
        }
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
    // Here the file is in native format, while encryption happens in
    // wire format (always slashes).
    let mut wire_file = file.clone();
    wire_file.name = osutil::normalized_filename(&wire_file.name);

    let trailer_size = encryption_trailer_size(&wire_file);
    let mut bs = vec![0u8; trailer_size as usize];
    let n = protoutil::marshal_to(&mut bs, &wire_file.to_wire(false))?;
    bs[n..n + 4].copy_from_slice(&(n as u32).to_be_bytes());
    bs.truncate(n + 4);

    writer(&bs, wire_file.size)?;

    Ok(trailer_size)
}

pub(crate) fn encryption_trailer_size(file: &FileInfo) -> i64 {
    prost::Message::encoded_len(&file.to_wire(false)) as i64 + 4 // XXX: Inefficient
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
