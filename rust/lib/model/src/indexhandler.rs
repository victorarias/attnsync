// Conversion of lib/model/indexhandler.go.

use std::collections::HashMap;
use std::convert::Infallible;
use std::fmt;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Weak};
use std::time::Duration;

use go::context::Context;
use go::errors::{self, Error};
use go::slog::Logger;
use parking_lot::{Condvar, Mutex};
use protocol::{Connection, FileInfo};

use crate::{
    ClusterConfigDeviceInfo, DeviceDownloadState, ERR_FOLDER_MISSING, ERR_FOLDER_PAUSED,
    MAX_BATCH_SIZE_FILES, RemoteFolderState, Service, ServiceMap, new_file_info_batch,
};

pub(crate) struct IndexHandler {
    pub(crate) me: Weak<IndexHandler>,
    pub(crate) sl: Logger,
    pub(crate) conn: Arc<dyn Connection>,
    pub(crate) downloads: Arc<DeviceDownloadState>,
    pub(crate) folder: String,
    pub(crate) folder_is_receive_encrypted: bool,
    pub(crate) ev_logger: Arc<dyn events::Logger>,

    // We track the latest / highest sequence number in two ways for two
    // different reasons. Initially they are the same -- the highest seen
    // sequence number reported by the other side (or zero).
    //
    // One is the highest number we've seen when iterating the database,
    // which we track for database iteration purposes. When we loop, we
    // start looking at that number plus one in the next loop. Our index
    // numbering may have holes which this will skip over.
    //
    // The other is the highest sequence we previously sent to the other
    // side, used by them for correctness checks. This one must not skip
    // holes. That is, if we iterate and find a hole, this is not
    // incremented because nothing was sent to the other side.
    /// the highest sequence number we've seen in our FileInfos
    pub(crate) local_prev_sequence: AtomicI64,
    /// the highest sequence number we've sent to the peer
    pub(crate) sent_prev_sequence: AtomicI64,

    /// Go's `cond *sync.Cond`: `cond_mut` is `cond.L` with the fields it guards.
    pub(crate) cond: Condvar,
    pub(crate) cond_mut: Mutex<IndexHandlerCondState>,
    pub(crate) sdb: Arc<dyn db::DB>,

    /// The peer's ClusterConfig entry this handler started from.
    pub(crate) start_info: Arc<ClusterConfigDeviceInfo>,
}

/// The fields of `indexHandler` that Go guards with `cond.L`.
pub(crate) struct IndexHandlerCondState {
    pub(crate) paused: bool,
    pub(crate) runner: Option<Arc<dyn Service>>,
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn new_index_handler(
    conn: Arc<dyn Connection>,
    downloads: Arc<DeviceDownloadState>,
    folder: &config::FolderConfiguration,
    sdb: Arc<dyn db::DB>,
    runner: Option<Arc<dyn Service>>,
    start_info: Arc<ClusterConfigDeviceInfo>,
    ev_logger: Arc<dyn events::Logger>,
    loggers: Option<&Logger>,
) -> Result<Arc<IndexHandler>, Error> {
    let my_index_id = sdb.get_index_id(&folder.id, protocol::LOCAL_DEVICE_ID)?;
    let my_sequence = sdb.get_device_sequence(&folder.id, protocol::LOCAL_DEVICE_ID)?;
    let mut start_sequence = 0;

    // This is the other side's description of what it knows
    // about us. Lets check to see if we can start sending index
    // updates directly or need to send the index from start...

    if start_info.local.index_id == my_index_id {
        // They say they've seen our index ID before, so we can
        // send a delta update only.

        if start_info.local.max_sequence > my_sequence {
            // Safety check. They claim to have more or newer
            // index data than we have - either we have lost
            // index data, or reset the index without resetting
            // the IndexID, or something else weird has
            // happened. We send a full index to reset the
            // situation.
            slogutil::logger(loggers).warn(
                "Peer is delta index compatible, but seems out of sync with reality",
                &[conn.device_id().log_attr(), folder.log_attr()],
            );
            start_sequence = 0;
        } else {
            slogutil::adapter(Some(&slogutil::logger(loggers))).debugf(format_args!(
                "Device {} folder {} is delta index compatible (mlv={})",
                conn.device_id().short(),
                folder.description(),
                start_info.local.max_sequence
            ));
            start_sequence = start_info.local.max_sequence;
        }
    } else if start_info.local.index_id == protocol::IndexID(0) {
        slogutil::adapter(Some(&slogutil::logger(loggers))).debugf(format_args!(
            "Device {} folder {} has no index ID for us",
            conn.device_id().short(),
            folder.description()
        ));
    } else {
        // They say they've seen an index ID from us, but it's
        // not the right one. Either they are confused or we
        // must have reset our database since last talking to
        // them. We'll start with a full index transfer.
        slogutil::logger(loggers).warn(
            "Peer has mismatching index ID for us",
            &[
                conn.device_id().log_attr(),
                folder.log_attr(),
                go::slog::group(
                    "indexid",
                    vec![
                        go::attr!("ours", my_index_id.to_string()),
                        go::attr!("theirs", start_info.local.index_id.to_string()),
                    ],
                ),
            ],
        );
        start_sequence = 0;
    }

    // This is the other side's description of themselves. We
    // check to see that it matches the IndexID we have on file,
    // otherwise we drop our old index data and expect to get a
    // completely new set.

    let their_index_id = sdb
        .get_index_id(&folder.id, conn.device_id())
        .unwrap_or_default();
    if start_info.remote.index_id == protocol::IndexID(0) {
        // They're not announcing an index ID. This means they
        // do not support delta indexes and we should clear any
        // information we have from them before accepting their
        // index, which will presumably be a full index.
        slogutil::adapter(Some(&slogutil::logger(loggers))).debugf(format_args!(
            "Device {} folder {} does not announce an index ID",
            conn.device_id().short(),
            folder.description()
        ));
        sdb.drop_all_files(&folder.id, conn.device_id())?;
    } else if start_info.remote.index_id != their_index_id {
        // The index ID we have on file is not what they're
        // announcing. They must have reset their database and
        // will probably send us a full index. We drop any
        // information we have and remember this new index ID
        // instead.
        slogutil::logger(loggers).info(
            "Peer has a new index ID",
            &[
                conn.device_id().log_attr(),
                folder.log_attr(),
                go::attr!("indexid", start_info.remote.index_id.to_string()),
            ],
        );
        sdb.drop_all_files(&folder.id, conn.device_id())?;
        sdb.set_index_id(&folder.id, conn.device_id(), start_info.remote.index_id)?;
    }

    Ok(Arc::new_cyclic(|me| IndexHandler {
        me: me.clone(),
        sl: slogutil::logger(loggers),
        conn,
        downloads,
        folder: folder.id.clone(),
        folder_is_receive_encrypted: folder.r#type == config::FOLDER_TYPE_RECEIVE_ENCRYPTED,
        local_prev_sequence: AtomicI64::new(start_sequence),
        sent_prev_sequence: AtomicI64::new(start_sequence),
        ev_logger,

        sdb,
        cond: Condvar::new(),
        cond_mut: Mutex::new(IndexHandlerCondState {
            paused: false,
            runner,
        }),
        start_info,
    }))
}

impl IndexHandler {
    /// waitWhilePaused waits for the handler to resume.
    pub(crate) fn wait_while_paused(&self, ctx: &Context) -> Result<(), Error> {
        let mut st = self.cond_mut.lock();

        while st.paused {
            if let Some(err) = ctx.err() {
                return Err(err);
            }
            self.cond.wait(&mut st);
        }

        Ok(())
    }

    /// The self handle (see NOTES.md).
    fn me(&self) -> Arc<IndexHandler> {
        self.me.upgrade().expect("indexHandler used after drop")
    }

    /// Serve's body; Serve itself is the deferred part of Go's Serve.
    fn serve_inner(&self, ctx: &Context) -> Result<(), Error> {
        // We need to send one index, regardless of whether there is something to send or not
        self.wait_while_paused(ctx)?;
        // Go assigns this to Serve's named err, and the `sub, err :=` below
        // reuses that err: once the subscription succeeds, a failed first
        // batch is forgotten.
        let _ = self.send_index_batch(ctx);

        // Subscribe to LocalIndexUpdated (we have new information to send) and
        // DeviceDisconnected (it might be us who disconnected, so we should
        // exit).
        let sub = self.ev_logger.subscribe_context(
            ctx,
            events::LOCAL_INDEX_UPDATED | events::DEVICE_DISCONNECTED,
        )?;
        let mut err = Ok(());
        go::defer!(sub.unsubscribe());

        let ev_chan = sub.c();
        let ticker = go::chan::tick(Duration::from_secs(60));

        while err.is_ok() {
            self.wait_while_paused(ctx)?;

            // While we have sent a sequence at least equal to the one
            // currently in the database, wait for the local index to update. The
            // local index may update for other folders than the one we are
            // sending for.
            let seq = self
                .sdb
                .get_device_sequence(&self.folder, protocol::LOCAL_DEVICE_ID)?;
            if seq <= self.local_prev_sequence.load(Ordering::SeqCst) {
                go::chan::select! {
                    recv(ctx.done()) -> _ => return Err(ctx_err(ctx)),
                    recv(ev_chan) -> _ => {
                        // Consolidate possibly multiple index changes
                        let consolidate = go::time::Timer::new(Duration::from_millis(250));
                        go::chan::select! {
                            recv(ctx.done()) -> _ => {
                                consolidate.stop();
                                return Err(ctx_err(ctx));
                            }
                            recv(consolidate.c()) -> _ => {}
                        }
                    }
                    recv(ticker) -> _ => {}
                }
                continue;
            }

            err = self.send_index_batch(ctx);
        }

        err
    }

    pub(crate) fn resume(&self, runner: Arc<dyn Service>) {
        let mut st = self.cond_mut.lock();
        st.paused = false;
        st.runner = Some(runner);
        self.cond.notify_all();
    }

    pub(crate) fn pause(&self) {
        let mut st = self.cond_mut.lock();
        if st.paused {
            self.ev_logger.log(
                events::FAILURE,
                events::data("index handler got paused while already paused"),
            );
        }
        st.paused = true;
        st.runner = None;
        self.cond.notify_all();
    }

    /// sendIndexBatch sends at least one index update message (also when there
    /// are no updated files) and further messages until the database contains
    /// no more updated files.
    pub(crate) fn send_index_batch(&self, ctx: &Context) -> Result<(), Error> {
        let mut initial = self.local_prev_sequence.load(Ordering::SeqCst) == 0;
        let mut batch = new_file_info_batch(None);
        let mut batch_error: Option<Error> = None;
        let s = self.me();
        let flush_ctx = ctx.clone();
        batch.set_flush_func(Box::new(move |fs: &[FileInfo]| {
            if let Some(err) = flush_ctx.err() {
                return Err(err);
            }

            if fs.is_empty() {
                // can't happen, flush is not called with an empty batch
                panic!("bug: flush called with empty batch (race condition?)");
            }
            if let Some(batch_error) = &batch_error {
                // can't happen, once an error is returned the index sender exits
                panic!("bug: once failed it should stay failed ({})", batch_error);
            }
            slogutil::adapter(Some(&s.sl)).debugf(format_args!(
                "{}: Sending {} files",
                s,
                fs.len()
            ));

            let last_sequence = fs[fs.len() - 1].sequence;
            let res = if initial {
                initial = false;
                s.conn.index(
                    &flush_ctx,
                    protocol::Index {
                        folder: s.folder.clone(),
                        files: fs.to_vec(),
                        last_sequence,
                    },
                )
            } else {
                s.conn.index_update(
                    &flush_ctx,
                    protocol::IndexUpdate {
                        folder: s.folder.clone(),
                        files: fs.to_vec(),
                        prev_sequence: s.sent_prev_sequence.load(Ordering::SeqCst),
                        last_sequence,
                    },
                )
            };
            if let Err(err) = res {
                batch_error = Some(err.clone());
                return Err(err);
            }
            s.sent_prev_sequence.store(last_sequence, Ordering::SeqCst);
            Ok(())
        }));

        let mut f = FileInfo::default();
        let mut previous_was_delete = false;

        let start = self.local_prev_sequence.load(Ordering::SeqCst) + 1;
        let (it, err_fn) = self.sdb.all_local_files_by_sequence(
            &self.folder,
            protocol::LOCAL_DEVICE_ID,
            start,
            MAX_BATCH_SIZE_FILES as i64 + 1,
        );
        let mut iter_err: Option<Error> = None;
        itererr::zip(it, err_fn)(&mut |item| {
            let fi = match item {
                Ok(fi) => fi,
                Err(err) => {
                    iter_err = Some(err);
                    return false;
                }
            };
            // This is to make sure that renames (which is an add followed by a delete) land in the same batch.
            // Even if the batch is full, we allow a last delete to slip in, we do this by making sure that
            // the batch ends with a non-delete, or that the last item in the batch is already a delete
            if batch.full() && (!fi.is_deleted() || previous_was_delete) {
                return false;
            }

            let start = self.local_prev_sequence.load(Ordering::SeqCst) + 1;
            if fi.sequence_no() < start {
                self.log_sequence_anomaly(
                    "database returned sequence lower than requested",
                    &HashMap::from([
                        ("sequence".to_string(), fi.sequence_no().to_string()),
                        ("start".to_string(), start.to_string()),
                    ]),
                );
                iter_err = Some(errors::new("database misbehaved"));
                return false;
            }

            if f.sequence > 0 && fi.sequence_no() <= f.sequence {
                self.log_sequence_anomaly(
                    "database returned non-increasing sequence",
                    &HashMap::from([
                        ("sequence".to_string(), fi.sequence_no().to_string()),
                        ("start".to_string(), start.to_string()),
                        ("previous".to_string(), f.sequence.to_string()),
                    ]),
                );
                iter_err = Some(errors::new("database misbehaved"));
                return false;
            }

            f = fi;
            self.local_prev_sequence.store(f.sequence, Ordering::SeqCst);

            // If this is a folder receiving encrypted files only, we
            // mustn't ever send locally changed file infos. Those aren't
            // encrypted and thus would be a protocol error at the remote.
            if self.folder_is_receive_encrypted && f.is_receive_only_changed() {
                return true;
            }

            f = prepare_file_info_for_index(f.clone());

            previous_was_delete = f.is_deleted();

            batch.append(f.clone());
            true
        });
        if let Some(err) = iter_err {
            return Err(err);
        }
        batch.flush()
    }

    pub(crate) fn receive(
        &self,
        fs: Vec<FileInfo>,
        update: bool,
        op: &str,
        prev_sequence: i64,
        last_sequence: i64,
    ) -> Result<(), Error> {
        let device_id = self.conn.device_id();

        let (paused, runner) = {
            let st = self.cond_mut.lock();
            (st.paused, st.runner.clone())
        };

        if paused {
            slogutil::logger(Some(&self.sl)).warn(
                "Unexpected operation on paused folder",
                &[go::attr!("op", op), go::attr!("folder", &self.folder)],
            );
            return Err(
                go::errorf!(ERR_FOLDER_PAUSED.clone(); "{}: {}", self.folder, *ERR_FOLDER_PAUSED),
            );
        }

        go::defer!(if let Some(runner) = &runner {
            runner.schedule_pull()
        });

        self.downloads
            .update(&self.folder, &make_forget_update(&fs));

        if !update {
            self.sdb.drop_all_files(&self.folder, device_id)?;
        }

        slogutil::adapter(Some(&self.sl)).debugf(format_args!(
            "Received {} files for {} from {}, prevSeq={}, lastSeq={}",
            fs.len(),
            self.folder,
            device_id.short(),
            prev_sequence,
            last_sequence
        ));

        // Verify that the previous sequence number matches what we expected
        let exp = self.sdb.get_device_sequence(&self.folder, device_id)?;
        if prev_sequence > 0 && prev_sequence != exp {
            self.log_sequence_anomaly(
                "index update with unexpected sequence",
                &extra(&[
                    ("prevSeq", prev_sequence),
                    ("lastSeq", last_sequence),
                    ("batch", fs.len() as i64),
                    ("expectedPrev", exp),
                ]),
            );
        }

        for i in 0..fs.len() {
            // Verify index in relation to the claimed sequence boundaries
            if fs[i].sequence < prev_sequence {
                self.log_sequence_anomaly(
                    "file with sequence before prevSequence",
                    &extra(&[
                        ("prevSeq", prev_sequence),
                        ("lastSeq", last_sequence),
                        ("batch", fs.len() as i64),
                        ("seenSeq", fs[i].sequence),
                        ("atIndex", i as i64),
                    ]),
                );
            }
            if last_sequence > 0 && fs[i].sequence > last_sequence {
                self.log_sequence_anomaly(
                    "file with sequence after lastSequence",
                    &extra(&[
                        ("prevSeq", prev_sequence),
                        ("lastSeq", last_sequence),
                        ("batch", fs.len() as i64),
                        ("seenSeq", fs[i].sequence),
                        ("atIndex", i as i64),
                    ]),
                );
            }
            if i > 0 && fs[i].sequence <= fs[i - 1].sequence {
                self.log_sequence_anomaly(
                    "index update with non-increasing sequence",
                    &extra(&[
                        ("prevSeq", prev_sequence),
                        ("lastSeq", last_sequence),
                        ("batch", fs.len() as i64),
                        ("seenSeq", fs[i].sequence),
                        ("atIndex", i as i64),
                        ("precedingSeq", fs[i - 1].sequence),
                    ]),
                );
            }
        }

        // Verify the claimed last sequence number
        if last_sequence > 0 && !fs.is_empty() && last_sequence != fs[fs.len() - 1].sequence {
            self.log_sequence_anomaly(
                "index update with unexpected last sequence",
                &extra(&[
                    ("prevSeq", prev_sequence),
                    ("lastSeq", last_sequence),
                    ("batch", fs.len() as i64),
                    ("seenSeq", fs[fs.len() - 1].sequence),
                ]),
            );
        }

        self.sdb.update(&self.folder, device_id, &fs, &[])?;
        let seq = self.sdb.get_device_sequence(&self.folder, device_id)?;

        // Check that the sequence we get back is what we put in...
        if last_sequence > 0 && !fs.is_empty() && seq != last_sequence {
            self.log_sequence_anomaly(
                "unexpected sequence after update",
                &extra(&[
                    ("prevSeq", prev_sequence),
                    ("lastSeq", last_sequence),
                    ("batch", fs.len() as i64),
                    ("seenSeq", fs[fs.len() - 1].sequence),
                    ("returnedSeq", seq),
                ]),
            );
        }

        self.ev_logger.log(
            events::REMOTE_INDEX_UPDATED,
            events::data(serde_json::json!({
                "device": device_id.to_string(),
                "folder": self.folder,
                "items": fs.len(),
                "sequence": seq,
                "version": seq, // legacy for sequence
            })),
        );

        Ok(())
    }

    /// logSequenceAnomaly reports a sequence anomaly as a Failure event.
    pub(crate) fn log_sequence_anomaly(&self, msg: &str, extra: &HashMap<String, String>) {
        self.ev_logger.log(
            events::FAILURE,
            events::data(contract::FailureData {
                description: msg.to_string(),
                extra: extra.iter().map(|(k, v)| (k.clone(), v.clone())).collect(),
                ..Default::default()
            }),
        );
    }
}

impl suture::Service for IndexHandler {
    /// Serve will run until the context is cancelled or an error occurs.
    fn serve(&self, ctx: Context) -> Result<(), Error> {
        slogutil::adapter(Some(&self.sl)).debugf(format_args!(
            "Starting index handler for {} to {} at {} (localPrevSequence={})",
            self.folder,
            self.conn.device_id().short(),
            self.conn.string(),
            self.local_prev_sequence.load(Ordering::SeqCst)
        ));
        let (stop_tx, stop) = go::chan::bounded::<Infallible>(0);

        // Broadcast the pause cond when the context quits
        let me = self.me.clone();
        let done_ctx = ctx.clone();
        std::thread::Builder::new()
            .name("indexHandler.Serve".into())
            .spawn(move || {
                go::chan::select! {
                    recv(done_ctx.done()) -> _ => {
                        if let Some(s) = me.upgrade() {
                            let _st = s.cond_mut.lock();
                            s.cond.notify_all();
                        }
                    }
                    recv(stop) -> _ => {}
                }
            })
            .expect("spawn indexHandler.Serve");

        let err = svcutil::no_restart_err(self.serve_inner(&ctx).err());
        slogutil::adapter(Some(&self.sl)).debugf(format_args!(
            "Exiting index handler for {} to {} at {}: {}",
            self.folder,
            self.conn.device_id().short(),
            self.conn.string(),
            err
        ));
        drop(stop_tx);
        Err(err)
    }

    fn name(&self) -> String {
        self.to_string()
    }
}

pub(crate) fn prepare_file_info_for_index(mut f: FileInfo) -> FileInfo {
    // If the file is marked LocalReceive (i.e., changed locally on a
    // receive only folder) we do not want it to ever become the
    // globally best version, invalid or not.
    if f.is_receive_only_changed() {
        f.version = protocol::Vector::default();
    }
    // The trailer with the encrypted fileinfo is device local, announce the size without it to remotes.
    f.size -= f.encryption_trailer_size;
    f
}

impl fmt::Display for IndexHandler {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "indexHandler@{:p} for {} to {} at {}",
            self,
            self.folder,
            self.conn.device_id().short(),
            self.conn.string()
        )
    }
}

pub(crate) struct IndexHandlerRegistry {
    pub(crate) sl: Logger,
    pub(crate) ev_logger: Arc<dyn events::Logger>,
    pub(crate) conn: Arc<dyn Connection>,
    pub(crate) sdb: Arc<dyn db::DB>,
    pub(crate) downloads: Arc<DeviceDownloadState>,
    /// Internally synchronized; Go guards it with `mut` too (see NOTES.md).
    pub(crate) index_handlers: Arc<ServiceMap<String, Arc<IndexHandler>>>,
    pub(crate) mut_: Mutex<IndexHandlerRegistryState>,
}

/// The fields of `indexHandlerRegistry` that Go guards with `mut`.
#[derive(Default)]
pub(crate) struct IndexHandlerRegistryState {
    pub(crate) start_infos: HashMap<String, Arc<ClusterConfigDeviceInfo>>,
    pub(crate) folder_states: HashMap<String, IndexHandlerFolderState>,
}

pub(crate) struct IndexHandlerFolderState {
    pub(crate) cfg: config::FolderConfiguration,
    pub(crate) runner: Arc<dyn Service>,
}

pub(crate) fn new_index_handler_registry(
    conn: Arc<dyn Connection>,
    sdb: Arc<dyn db::DB>,
    downloads: Arc<DeviceDownloadState>,
    ev_logger: Arc<dyn events::Logger>,
    loggers: Option<&Logger>,
) -> Arc<IndexHandlerRegistry> {
    Arc::new(IndexHandlerRegistry {
        sl: slogutil::logger(loggers),
        ev_logger: ev_logger.clone(),
        conn,
        sdb,
        downloads,
        index_handlers: crate::new_service_map(ev_logger, Some(&slogutil::logger(loggers))),
        mut_: Mutex::new(IndexHandlerRegistryState::default()),
    })
}

impl fmt::Display for IndexHandlerRegistry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "indexHandlerRegistry/{}", self.conn.device_id().short())
    }
}

impl suture::Service for IndexHandlerRegistry {
    fn serve(&self, ctx: Context) -> Result<(), Error> {
        // Running the index handler registry means running the individual index
        // handler children.
        suture::Service::serve(&*self.index_handlers, ctx)
    }

    fn name(&self) -> String {
        self.to_string()
    }
}

impl IndexHandlerRegistry {
    pub(crate) fn start_locked(
        &self,
        st: &mut IndexHandlerRegistryState,
        folder: &config::FolderConfiguration,
        runner: Arc<dyn Service>,
        start_info: Arc<ClusterConfigDeviceInfo>,
    ) -> Result<(), Error> {
        let _ = self
            .index_handlers
            .remove_and_wait(&folder.id, Duration::ZERO);
        st.start_infos.remove(&folder.id);

        let is = new_index_handler(
            self.conn.clone(),
            self.downloads.clone(),
            folder,
            self.sdb.clone(),
            Some(runner.clone()),
            start_info,
            self.ev_logger.clone(),
            Some(&self.sl),
        )?;
        self.index_handlers.add(folder.id.clone(), is);

        // This new connection might help us get in sync.
        runner.schedule_pull();
        Ok(())
    }

    /// AddIndexInfo starts an index handler for given folder, unless it is paused.
    /// If it is paused, the given startInfo is stored to start the sender once the
    /// folder is resumed.
    /// If an index handler is already running, it will be stopped first.
    pub(crate) fn add_index_info(&self, folder: &str, start_info: Arc<ClusterConfigDeviceInfo>) {
        let mut st = self.mut_.lock();

        if self
            .index_handlers
            .remove_and_wait(&folder.to_string(), Duration::ZERO)
            .is_ok()
        {
            self.debugf(format_args!(
                "Removed index sender for device {} and folder {} due to added pending",
                self.conn.device_id().short(),
                folder
            ));
        }
        let Some(folder_state) = st.folder_states.get(folder) else {
            self.debugf(format_args!(
                "Pending index handler for device {} and folder {}",
                self.conn.device_id().short(),
                folder
            ));
            st.start_infos.insert(folder.to_string(), start_info);
            return;
        };
        let (cfg, runner) = (folder_state.cfg.clone(), folder_state.runner.clone());
        let _ = self.start_locked(&mut st, &cfg, runner, start_info); // XXX error handling...
    }

    fn debugf(&self, args: fmt::Arguments<'_>) {
        slogutil::adapter(Some(&self.sl)).debugf(args);
    }

    /// Remove stops a running index handler or removes one pending to be started.
    /// It is a noop if the folder isn't known.
    pub(crate) fn remove(&self, folder: &str) {
        let mut st = self.mut_.lock();

        self.debugf(format_args!(
            "Removing index handler for device {} and folder {}",
            self.conn.device_id().short(),
            folder
        ));
        let _ = self
            .index_handlers
            .remove_and_wait(&folder.to_string(), Duration::ZERO);
        st.start_infos.remove(folder);
        self.debugf(format_args!(
            "Removed index handler for device {} and folder {}",
            self.conn.device_id().short(),
            folder
        ));
    }

    /// FolderRemoved stops a running index handler, keeping its start info so it
    /// can be restarted if the folder comes back.
    pub(crate) fn folder_removed(&self, folder: &str) {
        let mut st = self.mut_.lock();

        st.folder_states.remove(folder);
        if let Some(is) = self.index_handlers.get(&folder.to_string()) {
            st.start_infos
                .insert(folder.to_string(), is.start_info.clone());
            let _ = self
                .index_handlers
                .remove_and_wait(&folder.to_string(), Duration::ZERO);
            self.debugf(format_args!(
                "Removed index handler for device {} and folder {}, keeping its start info",
                self.conn.device_id().short(),
                folder
            ));
        }
    }

    /// RemoveAllExcept stops all running index handlers and removes those pending to be started,
    /// except mentioned ones.
    /// It is a noop if the folder isn't known.
    pub(crate) fn remove_all_except(&self, except: &HashMap<String, RemoteFolderState>) {
        let mut st = self.mut_.lock();

        let _ = self.index_handlers.each(|folder, _is| {
            if !except.contains_key(folder) {
                let _ = self.index_handlers.remove_and_wait(folder, Duration::ZERO);
                self.debugf(format_args!(
                    "Removed index handler for device {} and folder {} (removeAllExcept)",
                    self.conn.device_id().short(),
                    folder
                ));
            }
            Ok(())
        });
        st.start_infos.retain(|folder, _| {
            if except.contains_key(folder) {
                return true;
            }
            self.debugf(format_args!(
                "Removed pending index handler for device {} and folder {} (removeAllExcept)",
                self.conn.device_id().short(),
                folder
            ));
            false
        });
    }

    /// RegisterFolderState must be called whenever something about the folder
    /// changes. The exception being if the folder is removed entirely, then call
    /// Remove. The id and cfg arguments are carried over to the folder state.
    pub(crate) fn register_folder_state(
        &self,
        folder: &config::FolderConfiguration,
        runner: Option<Arc<dyn Service>>,
    ) {
        if !folder.shared_with(self.conn.device_id()) {
            self.folder_removed(&folder.id);
            return;
        }

        let mut st = self.mut_.lock();
        if folder.paused {
            self.folder_paused_locked(&mut st, &folder.id);
        } else {
            let runner = runner.expect("RegisterFolderState: running folder without a runner");
            self.folder_running_locked(&mut st, folder, runner);
        }
    }

    /// folderPausedLocked stops a running index handler.
    /// It is a noop if the folder isn't known or has not been started yet.
    pub(crate) fn folder_paused_locked(&self, st: &mut IndexHandlerRegistryState, folder: &str) {
        self.debugf(format_args!(
            "Pausing index handler for device {} and folder {}",
            self.conn.device_id().short(),
            folder
        ));
        st.folder_states.remove(folder);
        if let Some(is) = self.index_handlers.get(&folder.to_string()) {
            is.pause();
            self.debugf(format_args!(
                "Paused index handler for device {} and folder {}",
                self.conn.device_id().short(),
                folder
            ));
        } else {
            self.debugf(format_args!(
                "No index handler for device {} and folder {} to pause",
                self.conn.device_id().short(),
                folder
            ));
        }
    }

    /// folderRunningLocked resumes an already running index handler or starts it, if it
    /// was added while paused.
    /// It is a noop if the folder isn't known.
    pub(crate) fn folder_running_locked(
        &self,
        st: &mut IndexHandlerRegistryState,
        folder: &config::FolderConfiguration,
        runner: Arc<dyn Service>,
    ) {
        st.folder_states.insert(
            folder.id.clone(),
            IndexHandlerFolderState {
                cfg: folder.clone(),
                runner: runner.clone(),
            },
        );

        let is = self.index_handlers.get(&folder.id);
        if let Some(info) = st.start_infos.get(&folder.id).cloned() {
            if is.is_some() {
                let _ = self
                    .index_handlers
                    .remove_and_wait(&folder.id, Duration::ZERO);
                self.debugf(format_args!(
                    "Removed index handler for device {} and folder {} in resume",
                    self.conn.device_id().short(),
                    folder.id
                ));
            }
            let _ = self.start_locked(st, folder, runner, info); // XXX error handling...
            st.start_infos.remove(&folder.id);
            self.debugf(format_args!(
                "Started index handler for device {} and folder {} in resume",
                self.conn.device_id().short(),
                folder.id
            ));
        } else if let Some(is) = is {
            self.debugf(format_args!(
                "Resuming index handler for device {} and folder {:?}",
                self.conn.device_id().short(),
                folder
            ));
            is.resume(runner);
        } else {
            self.debugf(format_args!(
                "Not resuming index handler for device {} and folder {} as none is paused and there is no start info",
                self.conn.device_id().short(),
                folder.id
            ));
        }
    }

    pub(crate) fn receive_index(
        &self,
        folder: &str,
        fs: Vec<FileInfo>,
        update: bool,
        op: &str,
        prev_sequence: i64,
        last_sequence: i64,
    ) -> Result<(), Error> {
        let _st = self.mut_.lock();
        let Some(is) = self.index_handlers.get(&folder.to_string()) else {
            slogutil::logger(Some(&self.sl)).warn(
                "Unexpected operation on nonexistent or paused folder",
                &[go::attr!("op", op), go::attr!("folder", folder)],
            );
            return Err(
                go::errorf!(ERR_FOLDER_MISSING.clone(); "{}: {}", folder, *ERR_FOLDER_MISSING),
            );
        };
        is.receive(fs, update, op, prev_sequence, last_sequence)
    }
}

/// makeForgetUpdate takes an index update and constructs a download progress update
/// causing to forget any progress for files which we've just been sent.
pub(crate) fn make_forget_update(files: &[FileInfo]) -> Vec<protocol::FileDownloadProgressUpdate> {
    let mut updates = Vec::with_capacity(files.len());
    for file in files {
        if file.is_symlink() || file.is_directory() || file.is_deleted() {
            continue;
        }
        updates.push(protocol::FileDownloadProgressUpdate {
            name: file.name.clone(),
            version: file.version.clone(),
            update_type: protocol::FILE_DOWNLOAD_PROGRESS_UPDATE_TYPE_FORGET,
            ..Default::default()
        });
    }
    updates
}

/// Go's `ctx.Err()` after `<-ctx.Done()`: never nil once the context is done.
fn ctx_err(ctx: &Context) -> Error {
    ctx.err().unwrap_or_else(|| go::context::CANCELED.clone())
}

/// The `map[string]any` of integers Go hands logSequenceAnomaly, already
/// formatted with `fmt.Sprint`.
fn extra(kvs: &[(&str, i64)]) -> HashMap<String, String> {
    kvs.iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect()
}
