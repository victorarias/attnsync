// Conversion of lib/model/folder_recvenc.go.

use std::sync::{Arc, Weak};

use go::context::Context;
use go::errors::Error;
use protocol::FileInfo;
use semaphore::Semaphore;
use versioner::Versioner;

use crate::{Folder, ModelImpl, SendReceiveFolder, Service, new_send_receive_folder_concrete};

pub(crate) struct ReceiveEncryptedFolder {
    pub(crate) me: Weak<ReceiveEncryptedFolder>,
    /// Embedded `*sendReceiveFolder`.
    pub(crate) send_receive_folder: Arc<SendReceiveFolder>,
}

/// Go's `newReceiveEncryptedFolder`, registered in `FOLDER_FACTORIES` (Go's `init`).
pub(crate) fn new_receive_encrypted_folder(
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
    Arc::new_cyclic(|me| ReceiveEncryptedFolder {
        me: me.clone(),
        send_receive_folder: sr,
    })
}

impl ReceiveEncryptedFolder {
    pub(crate) fn me(&self) -> Arc<ReceiveEncryptedFolder> {
        self.me.upgrade().expect("folder used after drop")
    }

    /// Go's `revert` (the work behind `Revert`).
    pub(crate) fn revert(&self, ctx: &Context) -> Result<(), Error> {
        let sr = &self.send_receive_folder;
        let f = &sr.folder;
        f.sl.info_context(ctx, "Reverting unexpected items", &[]);

        f.set_state(crate::FOLDER_SCANNING);

        let ff = f.clone();
        let mut batch = crate::new_file_info_batch(Some(Box::new(move |fs: &[FileInfo]| {
            let _ = ff.update_locals_from_scanning(fs);
            Ok(())
        })));

        let mut dirs: Vec<String> = Vec::new();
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
            if let Err(err) = batch.flush_if_full() {
                ret = Err(err);
                return false;
            }

            if !fi.is_receive_only_changed() || fi.is_deleted() {
                return true;
            }

            if fi.is_directory() {
                dirs.push(fi.name.clone());
                return true;
            }

            let mtimefs = f.mtimefs.clone();
            if let Err(err) = sr.in_writable_dir(&mut |p: &str| mtimefs.remove(p), &fi.name)
                && !fs::is_not_exist(&err)
            {
                f.new_scan_error(
                    &fi.name,
                    &go::errorf!(err; "deleting unexpected item: {}", err),
                );
            }

            fi.set_deleted(f.short_id);
            // Set version to zero, such that we pull the global version in case
            // this is a valid filename that was erroneously changed locally.
            // Should already be zero from scanning, but lets be safe.
            fi.version = protocol::Vector::default();
            // Purposely not removing FlagLocalReceiveOnly as the deleted
            // item should still not be sent in index updates. However being
            // deleted, it will not show up as an unexpected file in the UI
            // anymore.
            batch.append(fi);
            true
        });
        ret?;

        self.revert_handle_dirs(ctx, &dirs);

        batch.flush()?;

        // We might need to pull items if the local changes were on valid, global files.
        f.schedule_pull();

        Ok(())
    }

    pub(crate) fn revert_handle_dirs(&self, ctx: &Context, dirs: &[String]) {
        if dirs.is_empty() {
            return;
        }

        let sr = &self.send_receive_folder;
        let (scan_chan, scan_rx) = go::chan::bounded::<String>(0);
        {
            let sr = sr.clone();
            let ctx = ctx.clone();
            std::thread::Builder::new()
                .name(format!("pullScannerRoutine {}", sr.folder.folder_id()))
                .spawn(move || sr.pull_scanner_routine(&ctx, scan_rx))
                .expect("spawning pullScannerRoutine");
        }
        // Go's deferred close(scanChan) is the drop of scan_chan at return.

        let mut dirs = dirs.to_vec();
        dirs.sort_by(|a, b| b.cmp(a));
        for dir in dirs {
            if let Err(err) = sr.delete_dir_on_disk(&dir, &scan_chan) {
                sr.folder
                    .new_scan_error(&dir, &go::errorf!(err; "deleting unexpected dir: {}", err));
            }
            let _ = scan_chan.send(dir);
        }
    }
}

impl Service for ReceiveEncryptedFolder {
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

impl suture::Service for ReceiveEncryptedFolder {
    fn serve(&self, ctx: Context) -> Result<(), Error> {
        self.folder().serve(&ctx)
    }

    fn name(&self) -> String {
        self.folder().to_string()
    }
}
