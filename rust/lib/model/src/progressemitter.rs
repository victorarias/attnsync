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

use go::time::Time;

use crate::{PullerProgress, SentDownloadState, SharedPullerState};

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
    let t = Arc::new_cyclic(|me| ProgressEmitter {
        me: me.clone(),
        sl: slogutil::logger(loggers),
        cfg: cfg.clone(),
        ev_logger,
        mut_: Mutex::new(ProgressEmitterState {
            registry: HashMap::new(),
            interval: Duration::ZERO,
            min_blocks: 0,
            sent_download_states: HashMap::new(),
            connections: HashMap::new(),
            folders_by_conns: HashMap::new(),
            disabled: false,
        }),
        timer: go::time::Timer::new(Duration::from_millis(1)),
    });

    config::Committer::commit_configuration(&*t, config::Configuration::default(), cfg.raw_copy());

    t
}

impl suture::Service for ProgressEmitter {
    /// serve starts the progress emitter which starts emitting DownloadProgress
    /// events as the progress happens.
    fn serve(&self, ctx: Context) -> Result<(), Error> {
        let me: Arc<dyn config::Committer> = self.me();
        self.cfg.subscribe(me.clone());
        go::defer!(self.cfg.unsubscribe(&me));

        let mut last_update = Time::default();
        let mut last_count = 0;
        loop {
            go::chan::select! {
                recv(ctx.done()) -> _ => {
                    slogutil::logger(Some(&self.sl)).debug("Progress emitter: stopping", &[]);
                    return Ok(());
                }
                recv(self.timer.c()) -> _ => {
                    let progress_updates = {
                        let mut st = self.mut_.lock();

                        let mut new_last_updated = last_update;
                        let new_count = Self::len_registry_locked(&st);
                        let mut progress_updates = Vec::new();
                        for pullers in st.registry.values() {
                            for puller in pullers.values() {
                                let updated = puller.updated();
                                if updated.after(&new_last_updated) {
                                    new_last_updated = updated;
                                }
                            }
                        }

                        if !new_last_updated.equal(&last_update) || new_count != last_count {
                            last_update = new_last_updated;
                            last_count = new_count;
                            self.send_download_progress_event_locked(&mut st);
                            progress_updates = self.compute_progress_updates(&mut st);
                        }

                        if new_count != 0 {
                            self.timer.reset(st.interval);
                        }
                        progress_updates
                    };

                    // Do the sending outside of the lock.
                    // If these send block, the whole process of reporting progress to others stops, but that's probably fine.
                    // It's better to stop this component from working under back-pressure than causing other components that
                    // rely on this component to be waiting for locks.
                    //
                    // This might leave remote peers in some funky state where we are unable the fact that we no longer have
                    // something, but there is not much we can do here.
                    for update in &progress_updates {
                        update.send(&ctx);
                    }
                }
            }
        }
    }

    fn name(&self) -> String {
        self.to_string()
    }
}

impl ProgressEmitter {
    /// The self handle (see NOTES.md).
    fn me(&self) -> Arc<ProgressEmitter> {
        self.me.upgrade().expect("ProgressEmitter used after drop")
    }

    pub(crate) fn send_download_progress_event_locked(&self, st: &mut ProgressEmitterState) {
        let mut output: HashMap<String, HashMap<String, PullerProgress>> = HashMap::new();
        for (folder, pullers) in &st.registry {
            if pullers.is_empty() {
                continue;
            }
            let entry = output.entry(folder.clone()).or_default();
            for (name, puller) in pullers {
                entry.insert(name.clone(), puller.progress());
            }
        }
        slogutil::adapter(Some(&self.sl))
            .debugf(format_args!("progress emitter: emitting {:?}", output));
        self.ev_logger
            .log(events::DOWNLOAD_PROGRESS, events::data(output));
    }

    pub(crate) fn compute_progress_updates(
        &self,
        st: &mut ProgressEmitterState,
    ) -> Vec<ProgressUpdate> {
        let mut progress_updates = Vec::new();
        for (id, conn) in &st.connections {
            for folder in st.folders_by_conns.get(id).into_iter().flatten() {
                let Some(pullers) = st.registry.get(folder) else {
                    // There's never been any puller registered for this folder yet
                    continue;
                };

                let state = st.sent_download_states.entry(*id).or_default();

                let mut active_pullers = Vec::with_capacity(pullers.len());
                for puller in pullers.values() {
                    let skip = {
                        let ps = puller.mut_.read();
                        puller.folder != *folder
                            || ps.file.is_symlink()
                            || ps.file.is_directory()
                            || ps.file.blocks.len() as i64 <= st.min_blocks
                    };
                    if skip {
                        continue;
                    }
                    active_pullers.push(puller.clone());
                }

                // For every new puller that hasn't yet been seen, it will send all the blocks the puller has available
                // For every existing puller, it will check for new blocks, and send update for the new blocks only
                // For every puller that we've seen before but is no longer there, we will send a forget message
                let updates = state.update(folder, &active_pullers);

                if !updates.is_empty() {
                    progress_updates.push(ProgressUpdate {
                        conn: conn.clone(),
                        folder: folder.clone(),
                        updates,
                    });
                }
            }
        }

        // Clean up sentDownloadStates for devices which we are no longer connected to.
        st.sent_download_states
            .retain(|id, _| st.connections.contains_key(id));

        // If a folder was unshared from some device, tell it that all temp files
        // are now gone.
        for (id, state) in st.sent_download_states.iter_mut() {
            // For each of the folders that the state is aware of,
            // try to match it with a shared folder we've discovered above,
            for folder in state.folders() {
                if st
                    .folders_by_conns
                    .get(id)
                    .is_some_and(|folders| folders.contains(&folder))
                {
                    continue;
                }

                // If we fail to find that folder, we tell the state to forget about it
                // and return us a list of updates which would clean up the state
                // on the remote end.
                state.cleanup(&folder);
                // updates := state.cleanup(folder)
                // if len(updates) > 0 {
                // XXX: Don't send this now, as the only way we've unshared a folder
                // is by breaking the connection and reconnecting, hence sending
                // forget messages for some random folder currently makes no sense.
                // deviceConns[id].DownloadProgress(folder, updates, 0, nil)
                // }
            }
        }

        progress_updates
    }

    /// Register a puller with the emitter which will start broadcasting pullers
    /// progress.
    pub(crate) fn register(&self, s: &Arc<SharedPullerState>) {
        let mut st = self.mut_.lock();
        if st.disabled {
            return;
        }
        let name = s.mut_.read().file.name.clone();
        slogutil::adapter(Some(&self.sl)).debugln(&[
            &"progress emitter: registering",
            &s.folder,
            &name,
        ]);
        if Self::empty_locked(&st) {
            self.timer.reset(st.interval);
        }
        st.registry
            .entry(s.folder.clone())
            .or_default()
            .insert(name, s.clone());
    }

    /// Deregister a puller which will stop broadcasting pullers state.
    pub(crate) fn deregister(&self, s: &SharedPullerState) {
        let mut st = self.mut_.lock();

        if st.disabled {
            return;
        }

        let name = s.mut_.read().file.name.clone();
        slogutil::adapter(Some(&self.sl)).debugln(&[
            &"progress emitter: deregistering",
            &s.folder,
            &name,
        ]);
        if let Some(pullers) = st.registry.get_mut(&s.folder) {
            pullers.remove(&name);
        }
    }

    /// BytesCompleted returns the number of bytes completed in the given folder.
    pub fn bytes_completed(&self, folder: &str) -> i64 {
        let st = self.mut_.lock();

        let mut bytes = 0;
        for s in st
            .registry
            .get(folder)
            .into_iter()
            .flat_map(|pullers| pullers.values())
        {
            bytes += s.progress().bytes_done;
        }
        slogutil::adapter(Some(&self.sl)).debugf(format_args!(
            "progress emitter: bytes completed for {}: {}",
            folder, bytes
        ));
        bytes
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
        for (id, state) in st.sent_download_states.iter_mut() {
            let Some(conn) = st.connections.get(id) else {
                continue;
            };
            for folder in state.folders() {
                let updates = state.cleanup(&folder);
                if !updates.is_empty() {
                    conn.download_progress(
                        &go::context::background(),
                        protocol::DownloadProgress { folder, updates },
                    );
                }
            }
        }
        st.registry = HashMap::new();
        st.sent_download_states = HashMap::new();
        st.connections = HashMap::new();
        st.folders_by_conns = HashMap::new();
    }
}

impl config::Committer for ProgressEmitter {
    /// VerifyConfiguration implements the config.Committer interface
    /// CommitConfiguration implements the config.Committer interface
    fn commit_configuration(&self, _: config::Configuration, to: config::Configuration) -> bool {
        let mut st = self.mut_.lock();

        let new_interval = Duration::from_secs(to.options.progress_update_interval_s.max(0) as u64);
        if new_interval > Duration::ZERO {
            if st.disabled {
                st.disabled = false;
                slogutil::logger(Some(&self.sl)).debug("Progress emitter: enabled", &[]);
            }
            if st.interval != new_interval {
                st.interval = new_interval;
                slogutil::adapter(Some(&self.sl)).debugln(&[
                    &"Progress emitter: updated interval",
                    &go::time::format_duration(st.interval),
                ]);
            }
        } else if !st.disabled {
            self.clear_locked(&mut st);
            st.disabled = true;
            slogutil::logger(Some(&self.sl)).debug("Progress emitter: disabled", &[]);
        }
        st.min_blocks = to.options.temp_index_min_blocks;
        if st.interval < Duration::from_secs(1) {
            // can't happen when we're not disabled, but better safe than sorry.
            st.interval = Duration::from_secs(1);
        }

        true
    }
}

impl fmt::Display for ProgressEmitter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "ProgressEmitter@{:p}", self)
    }
}
