// Conversion of lib/model/folder_recvonly.go.

use std::sync::{Arc, Weak};

use go::chan::Sender;
use go::context::Context;
use go::errors::Error;
use protocol::FileInfo;
use semaphore::Semaphore;
use versioner::Versioner;

use crate::{Folder, ModelImpl, SendReceiveFolder, Service, new_send_receive_folder_concrete};

/// receiveOnlyFolder is a folder that does not propagate local changes outward.
/// It does this by the following general mechanism (not all of which is
/// implemented in this file):
///
/// - Local changes are scanned and versioned as usual, but get the
///   FlagLocalReceiveOnly bit set.
///
/// - When changes are sent to the cluster this bit gets converted to the
///   Invalid bit (like all other local flags, currently) and also the Version
///   gets set to the empty version. The reason for clearing the Version is to
///   ensure that other devices will not consider themselves out of date due to
///   our change.
///
/// - The database layer accounts sizes per flag bit, so we can know how many
///   files have been changed locally. We use this to trigger a "Revert" option
///   on the folder in the GUI.
///
/// - If the "Revert" option is triggered, we go through all locally changed
///   files and remove the flags and versions, as well as removing any files
///   that are not supposed to exist. Then we trigger a pull to download the
///   files that need to be downloaded, if any.
pub(crate) struct ReceiveOnlyFolder {
    pub(crate) me: Weak<ReceiveOnlyFolder>,
    /// Embedded `*sendReceiveFolder`.
    pub(crate) send_receive_folder: Arc<SendReceiveFolder>,
}

/// Go's `newReceiveOnlyFolder`, registered in `FOLDER_FACTORIES` (Go's `init`).
pub(crate) fn new_receive_only_folder(
    model: &ModelImpl,
    ignores: Arc<ignore::Matcher>,
    cfg: config::FolderConfiguration,
    ver: Option<Arc<dyn Versioner>>,
    ev_logger: Arc<dyn events::Logger>,
    io_limiter: Arc<Semaphore>,
) -> Arc<dyn Service> {
    let sr = new_send_receive_folder_concrete(model, ignores, cfg, ver, ev_logger, io_limiter);
    // gets propagated to the scanner, and set on locally changed files
    sr.folder.set_local_flags(protocol::FLAG_LOCAL_RECEIVE_ONLY);
    Arc::new_cyclic(|me| ReceiveOnlyFolder {
        me: me.clone(),
        send_receive_folder: sr,
    })
}

impl ReceiveOnlyFolder {
    pub(crate) fn me(&self) -> Arc<ReceiveOnlyFolder> {
        self.me.upgrade().expect("folder used after drop")
    }

    /// Go's `revert` (the work behind `Revert`).
    pub(crate) fn revert(&self, ctx: &Context) -> Result<(), Error> {
        let sr = &self.send_receive_folder;
        let f = &sr.folder;
        f.sl.info_context(ctx, "Reverting folder", &[]);

        f.set_state(crate::FOLDER_SCANNING);

        let (scan_chan, scan_rx) = go::chan::bounded::<String>(0);
        {
            let sr = sr.clone();
            let ctx = ctx.clone();
            std::thread::Builder::new()
                .name(format!("pullScannerRoutine {}", f.folder_id()))
                .spawn(move || sr.pull_scanner_routine(&ctx, scan_rx))
                .expect("spawning pullScannerRoutine");
        }
        // Go's deferred close(scanChan) is the drop of scan_chan and of the
        // queue's clone when this function returns.

        let mut del_queue = DeleteQueue {
            handler: &**sr, // for the deleteItemOnDisk and deleteDirOnDisk methods
            ignores: f.ignores.clone(),
            dirs: Vec::new(),
            scan_chan: scan_chan.clone(),
        };

        let ff = f.clone();
        let mut batch = crate::new_file_info_batch(Some(Box::new(move |files: &[FileInfo]| {
            let _ = ff.update_locals_from_scanning(files);
            Ok(())
        })));

        let mut ret: Result<(), Error> = Ok(());
        let (seq, err_fn) =
            f.db.all_local_files(f.folder_id(), protocol::LOCAL_DEVICE_ID);
        itererr::zip(seq, err_fn)(&mut |item: Result<FileInfo, Error>| {
            let mut fi = match item {
                Err(err) => {
                    ret = Err(err);
                    return false;
                }
                Ok(fi) => fi,
            };
            if !fi.is_receive_only_changed() {
                // We're only interested in files that have changed locally in
                // receive only mode.
                return true;
            }

            fi.local_flags &= !protocol::FLAG_LOCAL_RECEIVE_ONLY;

            let cfg = &f.folder_configuration;
            match f.db.get_global_file(f.folder_id(), &fi.name) {
                Err(err) => {
                    ret = Err(err);
                    return false;
                }
                Ok(None) => {
                    let msg = "Unexpectedly missing global file that we have locally";
                    slogutil::adapter(Some(&f.sl))
                        .debugf(format_args!("{} revert: {}: {}", f, msg, fi.name));
                    f.state_tracker
                        .ev_logger
                        .log(events::FAILURE, events::data(msg.to_string()));
                    return true;
                }
                Ok(Some(gf)) if gf.is_receive_only_changed() => {
                    // The global file is our own. A revert then means to delete it.
                    // We'll delete files directly, directories get queued and
                    // handled below.
                    if fi.deleted {
                        fi.version = protocol::Vector::default(); // if this file ever resurfaces anywhere we want our delete to be strictly older
                    } else {
                        slogutil::adapter(Some(&f.sl))
                            .debugf(format_args!("Revert: deleting {}: <nil>\n", fi.name));
                        let (handled, err) = del_queue.handle(&fi);
                        if err.is_some() {
                            return true;
                        }
                        if !handled {
                            return true;
                        }
                        fi.set_deleted(f.short_id);
                        fi.version = protocol::Vector::default(); // if this file ever resurfaces anywhere we want our delete to be strictly older
                    }
                }
                Ok(Some(gf))
                    if gf.is_equivalent_optional(
                        &fi,
                        protocol::FileInfoComparison {
                            mod_time_window: f.mod_time_window,
                            ignore_flags: protocol::FLAG_LOCAL_RECEIVE_ONLY,
                            ignore_ownership: !cfg.sync_ownership,
                            ignore_xattrs: !cfg.sync_xattrs,
                            ..Default::default()
                        },
                    ) =>
                {
                    // What we have locally is equivalent to the global file.
                    fi = gf;
                }
                Ok(Some(_)) => {
                    // Revert means to throw away our local changes. We reset the
                    // version to the empty vector, which is strictly older than any
                    // other existing version. It is not in conflict with anything,
                    // either, so we will not create a conflict copy of our local
                    // changes.
                    fi.version = protocol::Vector::default();
                }
            }

            batch.append(fi);
            let _ = batch.flush_if_full();
            true
        });
        ret?;
        batch.flush()?;

        // Handle any queued directories
        let (deleted, err) = del_queue.flush();
        if let Some(err) = err {
            f.sl.warn_context(
                ctx,
                "Failed to revert directories",
                &[slogutil::error(&err)],
            );
        }
        let now = go::time::now();
        for dir in deleted {
            batch.append(FileInfo {
                name: dir,
                r#type: protocol::FILE_INFO_TYPE_DIRECTORY,
                modified_s: now.unix(),
                modified_by: f.short_id,
                deleted: true,
                version: protocol::Vector::default(),
                ..Default::default()
            });
        }
        let _ = batch.flush();

        // We will likely have changed our local index, but that won't trigger a
        // pull by itself. Make sure we schedule one so that we start
        // downloading files.
        f.schedule_pull();

        Ok(())
    }
}

impl Service for ReceiveOnlyFolder {
    fn folder(&self) -> &Folder {
        &self.send_receive_folder.folder
    }

    fn bring_to_front(&self, filename: &str) {
        Service::bring_to_front(&*self.send_receive_folder, filename)
    }

    fn jobs(&self, page: i64, perpage: i64) -> (Vec<String>, Vec<String>, i64) {
        Service::jobs(&*self.send_receive_folder, page, perpage)
    }

    fn revert(&self) {
        let f = self.me();
        let _ = self
            .folder()
            .do_in_sync(Box::new(move |ctx: &Context| f.revert(ctx)));
    }
}

impl suture::Service for ReceiveOnlyFolder {
    fn serve(&self, ctx: Context) -> Result<(), Error> {
        self.folder().serve(&ctx)
    }

    fn name(&self) -> String {
        self.folder().to_string()
    }
}

/// Go's `deleteQueue.handler` interface: the deleteItemOnDisk and
/// deleteDirOnDisk methods of the send-receive folder.
pub(crate) trait DeleteQueueHandler: Send + Sync {
    fn delete_item_on_disk(&self, item: &FileInfo, scan_chan: &Sender<String>)
    -> Result<(), Error>;
    fn delete_dir_on_disk(&self, dir: &str, scan_chan: &Sender<String>) -> Result<(), Error>;
}

/// deleteQueue handles deletes by delegating to a handler and queuing
/// directories for last.
pub(crate) struct DeleteQueue<'a> {
    pub(crate) handler: &'a dyn DeleteQueueHandler,
    pub(crate) ignores: Arc<ignore::Matcher>,
    pub(crate) dirs: Vec<String>,
    pub(crate) scan_chan: Sender<String>,
}

impl DeleteQueue<'_> {
    pub(crate) fn handle(&mut self, fi: &FileInfo) -> (bool, Option<Error>) {
        // Things that are ignored but not marked deletable are not processed.
        let ign = self.ignores.match_(&fi.name);
        if ign.is_ignored() && !ign.is_deletable() {
            return (false, None);
        }

        // Directories are queued for later processing.
        if fi.is_directory() {
            self.dirs.push(fi.name.clone());
            return (false, None);
        }

        // Kill it.
        let err = self.handler.delete_item_on_disk(fi, &self.scan_chan).err();
        (true, err)
    }

    pub(crate) fn flush(&mut self) -> (Vec<String>, Option<Error>) {
        // Process directories from the leaves inward.
        self.dirs.sort_by(|a, b| b.cmp(a));

        let mut first_error: Option<Error> = None;
        let mut deleted = Vec::new();

        for dir in &self.dirs {
            match self.handler.delete_dir_on_disk(dir, &self.scan_chan) {
                Ok(()) => deleted.push(dir.clone()),
                Err(err) => {
                    if first_error.is_none() {
                        first_error = Some(err);
                    }
                }
            }
        }

        (deleted, first_error)
    }
}
