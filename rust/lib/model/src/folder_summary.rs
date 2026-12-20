// Conversion of lib/model/folder_summary.go.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use go::chan::{Receiver, Sender};
use go::context::Context;
use go::errors::{self, Error};
use go::time::Time;
use parking_lot::Mutex;
use protocol::DeviceID;

use crate::{Model, PullerProgress};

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
    let service = Arc::new_cyclic(|me| FolderSummaryServiceImpl {
        me: me.clone(),
        supervisor: suture::new(
            "folderSummaryService",
            svcutil::spec_with_debug_logger(None),
        ),
        cfg,
        model: m,
        id,
        ev_logger,
        immediate: go::chan::bounded(0),
        folders_mut: Mutex::new(HashSet::new()),
    });

    let me = service.me.clone();
    service.supervisor.add(svcutil::as_service(
        move |ctx| match me.upgrade() {
            Some(service) => service.listen_for_updates(&ctx),
            None => Err(suture::ERR_DO_NOT_RESTART.clone()),
        },
        &format!("{}/listenForUpdates", service),
    ));
    let me = service.me.clone();
    service.supervisor.add(svcutil::as_service(
        move |ctx| match me.upgrade() {
            Some(service) => service.calculate_summaries(&ctx),
            None => Err(suture::ERR_DO_NOT_RESTART.clone()),
        },
        &format!("{}/calculateSummaries", service),
    ));

    service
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
        let mut res = FolderSummary::default();

        let mut local = db::Counts::default();
        let mut global = db::Counts::default();
        let mut need = db::Counts::default();
        let mut ro = db::Counts::default();
        let mut our_seq = 0;
        let mut remote_seq = HashMap::new();
        let errs = self.model.folder_errors(folder);
        if errs.is_ok() {
            global = self.model.global_size(folder).unwrap_or_default();
            local = self
                .model
                .local_size(folder, protocol::LOCAL_DEVICE_ID)
                .unwrap_or_default();
            need = self
                .model
                .need_size(folder, protocol::LOCAL_DEVICE_ID)
                .unwrap_or_default();
            ro = self.model.receive_only_size(folder).unwrap_or_default();
            our_seq = self
                .model
                .sequence(folder, protocol::LOCAL_DEVICE_ID)
                .unwrap_or_default();
            remote_seq = self.model.remote_sequences(folder).unwrap_or_default();
        }
        // For API backwards compatibility (SyncTrayzor needs it) an empty folder
        // summary is returned for not running folders, an error might actually be
        // more appropriate
        let errs = match errs {
            Ok(errs) => errs,
            Err(err)
                if !errors::is(&err, &crate::ERR_FOLDER_PAUSED)
                    && !errors::is(&err, &crate::ERR_FOLDER_NOT_RUNNING) =>
            {
                return Err(err);
            }
            Err(_) => Vec::new(),
        };

        res.errors = errs.len() as i64;
        res.pull_errors = errs.len() as i64; // deprecated

        res.invalid = String::new(); // Deprecated, retains external API for now

        res.global_files = global.files;
        res.global_directories = global.directories;
        res.global_symlinks = global.symlinks;
        res.global_deleted = global.deleted;
        res.global_bytes = global.bytes;
        res.global_total_items = global.total_items();

        res.local_files = local.files;
        res.local_directories = local.directories;
        res.local_symlinks = local.symlinks;
        res.local_deleted = local.deleted;
        res.local_bytes = local.bytes;
        res.local_total_items = local.total_items();

        let fcfg = self.cfg.folder(folder);

        if fcfg.as_ref().is_some_and(|fcfg| fcfg.ignore_delete) {
            need.deleted = 0;
        }

        need.bytes -= self.model.folder_progress_bytes_completed(folder);
        // This may happen if we are in progress of pulling files that were
        // deleted globally after the pull started.
        if need.bytes < 0 {
            need.bytes = 0;
        }
        res.need_files = need.files;
        res.need_directories = need.directories;
        res.need_symlinks = need.symlinks;
        res.need_deletes = need.deleted;
        res.need_bytes = need.bytes;
        res.need_total_items = need.total_items();

        if fcfg.as_ref().is_some_and(|fcfg| {
            fcfg.r#type == config::FOLDER_TYPE_RECEIVE_ONLY
                || fcfg.r#type == config::FOLDER_TYPE_RECEIVE_ENCRYPTED
        }) {
            // Add statistics for things that have changed locally in a receive
            // only or receive encrypted folder.
            res.receive_only_changed_files = ro.files;
            res.receive_only_changed_directories = ro.directories;
            res.receive_only_changed_symlinks = ro.symlinks;
            res.receive_only_changed_deletes = ro.deleted;
            res.receive_only_changed_bytes = ro.bytes;
            res.receive_only_total_items = ro.total_items();
        }

        res.in_sync_files = global.files - need.files;
        res.in_sync_bytes = global.bytes - need.bytes;

        let (state, state_changed, err) = self.model.state(folder);
        res.state = state;
        res.state_changed = state_changed;
        if let Some(err) = err {
            res.error = err.to_string();
        }

        res.version = our_seq; // legacy
        res.sequence = our_seq;
        res.remote_sequence = remote_seq;

        let (ignore_patterns, _, _) = self.model.current_ignores(folder);
        res.ignore_patterns = false;
        for line in &ignore_patterns {
            if !line.is_empty() && !line.starts_with("//") {
                res.ignore_patterns = true;
                break;
            }
        }

        if let Some(err) = self.model.watch_error(folder) {
            res.watch_error = err.to_string();
        }

        Ok(res)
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
        let sub = self.ev_logger.subscribe_context(
            ctx,
            events::LOCAL_INDEX_UPDATED
                | events::REMOTE_INDEX_UPDATED
                | events::STATE_CHANGED
                | events::REMOTE_DOWNLOAD_PROGRESS
                | events::DEVICE_CONNECTED
                | events::CLUSTER_CONFIG_RECEIVED
                | events::FOLDER_WATCH_STATE_CHANGED
                | events::DOWNLOAD_PROGRESS,
        )?;
        go::defer!(sub.unsubscribe());

        loop {
            // This loop needs to be fast so we don't miss too many events.

            go::chan::select! {
                recv(sub.c()) -> ev => match ev {
                    Ok(ev) => self.process_update(&ev),
                    Err(_) => {
                        let _ = ctx.done().recv();
                        return Err(ctx_err(ctx));
                    }
                },
                recv(ctx.done()) -> _ => return Err(ctx_err(ctx)),
            }
        }
    }

    pub(crate) fn process_update(&self, ev: &events::Event) {
        let folder: String;

        if ev.r#type == events::DEVICE_CONNECTED || ev.r#type == events::CLUSTER_CONFIG_RECEIVED {
            // When a device connects we schedule a refresh of all
            // folders shared with that device.

            let device_id = if ev.r#type == events::DEVICE_CONNECTED {
                protocol::device_id_from_string(&device_connected_id(ev)).unwrap_or_default()
            } else {
                ev.data_as::<crate::ClusterConfigReceivedEventData>()
                    .expect("ClusterConfigReceived event without ClusterConfigReceivedEventData")
                    .device
            };

            let mut folders = self.folders_mut.lock();
            for folder in self.cfg.folders().into_values() {
                if folder.devices.iter().any(|dev| dev.device_id == device_id) {
                    folders.insert(folder.id);
                }
            }

            return;
        } else if ev.r#type == events::DOWNLOAD_PROGRESS {
            let data = ev
                .data_as::<HashMap<String, HashMap<String, PullerProgress>>>()
                .expect("DownloadProgress event without progress data");
            let mut folders = self.folders_mut.lock();
            for folder in data.keys() {
                folders.insert(folder.clone());
            }
            return;
        } else if ev.r#type == events::STATE_CHANGED {
            let data = event_map(ev);
            if data["to"].as_str() != Some("idle") {
                return;
            }
            let from = data["from"].as_str();
            if from != Some("syncing") && from != Some("sync-preparing") {
                return;
            }

            // The folder changed to idle from syncing. We should do an
            // immediate refresh to update the GUI. The send to
            // c.immediate must be nonblocking so that we can continue
            // handling events.

            folder = map_folder(data);
            if self.immediate.0.try_send(folder.clone()).is_ok() {
                self.folders_mut.lock().remove(&folder);
                return;
            }
            // Refresh whenever we do the next summary.
        } else {
            // The other events all have a "folder" attribute that they
            // affect. Whenever the local or remote index is updated for a
            // given folder we make a note of it.
            // This folder needs to be refreshed whenever we do the next
            // refresh.

            folder = map_folder(event_map(ev));
        }

        self.folders_mut.lock().insert(folder);
    }

    /// calculateSummaries periodically recalculates folder summaries and
    /// completion percentage, and sends the results on the event bus.
    pub(crate) fn calculate_summaries(&self, ctx: &Context) -> Result<(), Error> {
        const PUMP_INTERVAL: Duration = Duration::from_secs(2);
        let pump = go::time::Timer::new(PUMP_INTERVAL);

        loop {
            go::chan::select! {
                recv(pump.c()) -> _ => {
                    let t0 = Instant::now();
                    for folder in self.folders_to_handle() {
                        if ctx.err().is_some() {
                            return Err(ctx_err(ctx));
                        }
                        self.send_summary(ctx, &folder);
                    }

                    // We don't want to spend all our time calculating summaries. Lets
                    // set an arbitrary limit at not spending more than about 30% of
                    // our time here...
                    let wait = 2 * t0.elapsed() + PUMP_INTERVAL;
                    pump.reset(wait);
                }
                recv(self.immediate.1) -> folder => {
                    if let Ok(folder) = folder {
                        self.send_summary(ctx, &folder);
                    }
                }
                recv(ctx.done()) -> _ => return Err(ctx_err(ctx)),
            }
        }
    }

    /// foldersToHandle returns the list of folders needing a summary update, and
    /// clears the list.
    pub(crate) fn folders_to_handle(&self) -> Vec<String> {
        self.folders_mut.lock().drain().collect()
    }

    /// sendSummary send the summary events for a single folder
    pub(crate) fn send_summary(&self, ctx: &Context, folder: &str) {
        // The folder summary contains how many bytes, files etc
        // are in the folder and how in sync we are.
        let Ok(data) = FolderSummaryService::summary(self, folder) else {
            return;
        };
        self.ev_logger.log(
            events::FOLDER_SUMMARY,
            events::data(FolderSummaryEventData {
                folder: folder.to_string(),
                summary: Some(data),
            }),
        );

        let devices = self
            .cfg
            .folders()
            .remove(folder)
            .map(|fcfg| fcfg.devices)
            .unwrap_or_default();
        for dev_cfg in devices {
            if ctx.err().is_some() {
                return;
            }

            if dev_cfg.device_id.equals(&self.id) {
                // We already know about ourselves.
                continue;
            }

            // Get completion percentage of this folder for the
            // remote device.
            let comp = match self.model.completion(dev_cfg.device_id, folder) {
                Ok(comp) => comp,
                Err(err) => {
                    slogutil::adapter(Some(&slogutil::logger(None))).debugf(format_args!(
                        "Error getting completion for folder {}, device {}: {}",
                        folder, dev_cfg.device_id, err
                    ));
                    continue;
                }
            };
            let mut ev: serde_json::Map<String, serde_json::Value> =
                comp.map().into_iter().collect();
            ev.insert("folder".to_string(), folder.into());
            ev.insert("device".to_string(), dev_cfg.device_id.to_string().into());
            self.ev_logger.log(
                events::FOLDER_COMPLETION,
                events::data(serde_json::Value::Object(ev)),
            );
        }
    }
}

/// Go's `ctx.Err()` after `<-ctx.Done()`: never nil once the context is done.
fn ctx_err(ctx: &Context) -> Error {
    ctx.err().unwrap_or_else(|| go::context::CANCELED.clone())
}

/// Go's `ev.Data.(map[string]any)`: such payloads are `serde_json::Value` objects.
fn event_map(ev: &events::Event) -> &serde_json::Map<String, serde_json::Value> {
    ev.data_as::<serde_json::Value>()
        .and_then(|v| v.as_object())
        .unwrap_or_else(|| panic!("{} event data is not a map[string]any", ev.r#type))
}

/// Go's `data["folder"].(string)`.
fn map_folder(data: &serde_json::Map<String, serde_json::Value>) -> String {
    data.get("folder")
        .and_then(|v| v.as_str())
        .expect("event data has no folder string")
        .to_string()
}

/// Go's `ev.Data.(map[string]string)["id"]` for a DeviceConnected event.
fn device_connected_id(ev: &events::Event) -> String {
    let data = ev
        .data_as::<HashMap<String, String>>()
        .expect("DeviceConnected event data is not a map[string]string");
    data.get("id").cloned().unwrap_or_default()
}

#[derive(Clone, Debug, Default, PartialEq, serde::Serialize)]
pub struct FolderSummaryEventData {
    #[serde(rename = "folder")]
    pub folder: String,
    #[serde(rename = "summary")]
    pub summary: Option<FolderSummary>,
}
