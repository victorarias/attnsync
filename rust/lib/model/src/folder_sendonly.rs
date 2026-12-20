// Conversion of lib/model/folder_sendonly.go.

use std::sync::{Arc, Weak};

use go::context::Context;
use go::errors::Error;
use semaphore::Semaphore;
use versioner::Versioner;

use protocol::FileInfo;

use crate::{FileError, Folder, ModelImpl, Puller, Service, new_file_info_batch};

pub(crate) struct SendOnlyFolder {
    pub(crate) me: Weak<SendOnlyFolder>,
    /// Embedded `*folder`.
    pub(crate) folder: Arc<Folder>,
}

/// Go's `newSendOnlyFolder`, registered in `FOLDER_FACTORIES` (Go's `init`).
pub(crate) fn new_send_only_folder(
    model: &ModelImpl,
    ignores: Arc<ignore::Matcher>,
    cfg: config::FolderConfiguration,
    _ver: Option<Arc<dyn Versioner>>,
    ev_logger: Arc<dyn events::Logger>,
    io_limiter: Arc<Semaphore>,
) -> Arc<dyn Service> {
    let f = Arc::new_cyclic(|me| SendOnlyFolder {
        me: me.clone(),
        folder: crate::new_folder(model, ignores, cfg, ev_logger, io_limiter, None),
    });
    let puller: Weak<dyn Puller> = Arc::downgrade(&f) as Weak<SendOnlyFolder>;
    let _ = f.folder.puller.set(puller);
    f
}

impl SendOnlyFolder {
    pub(crate) fn me(&self) -> Arc<SendOnlyFolder> {
        self.me.upgrade().expect("folder used after drop")
    }

    pub(crate) fn pull_errors(&self) -> Vec<FileError> {
        Vec::new()
    }

    /// Go's `override` (the work behind `Override`).
    pub(crate) fn r#override(&self, ctx: &Context) -> Result<(), Error> {
        let f = &self.folder;
        f.sl.info_context(ctx, "Overriding global state ", &[]);

        f.set_state(crate::FOLDER_SCANNING);

        let ff = f.clone();
        let mut batch = new_file_info_batch(Some(Box::new(move |files: &[FileInfo]| {
            let _ = ff.update_locals_from_scanning(files);
            Ok(())
        })));

        let mut ret: Result<(), Error> = Ok(());
        let (seq, err_fn) = f.db.all_needed_global_files(
            f.folder_id(),
            protocol::LOCAL_DEVICE_ID,
            config::PULL_ORDER_ALPHABETIC,
            0,
            0,
        );
        itererr::zip(seq, err_fn)(&mut |item: Result<FileInfo, Error>| {
            let mut need = match item {
                Err(err) => {
                    ret = Err(err);
                    return false;
                }
                Ok(need) => need,
            };
            if let Err(err) = batch.flush_if_full() {
                ret = Err(err);
                return false;
            }

            let have =
                match f
                    .db
                    .get_device_file(f.folder_id(), protocol::LOCAL_DEVICE_ID, &need.name)
                {
                    Err(err) => {
                        ret = Err(err);
                        return false;
                    }
                    Ok(have) => have,
                };

            // Don't override files that are in a bad state (ignored,
            // unsupported, must rescan, ...).
            if have.as_ref().is_some_and(|h| h.is_invalid()) {
                return true;
            }

            match have {
                Some(mut have) if have.name == need.name => {
                    // We have the file, replace with our version
                    have.version = std::mem::take(&mut have.version)
                        .merge(&need.version)
                        .update(f.short_id);
                    need = have;
                }
                _ => {
                    // We are missing the file
                    need.set_deleted(f.short_id);
                }
            }
            need.sequence = 0;
            batch.append(need);
            true
        });
        ret?;
        batch.flush()
    }
}

impl Puller for SendOnlyFolder {
    /// pull checks need for files that only differ by metadata (no changes on disk)
    fn pull(&self, ctx: &Context) -> (bool, Option<Error>) {
        let _ = ctx;
        let f = &self.folder;
        let ff = f.clone();
        let mut batch = new_file_info_batch(Some(Box::new(move |files: &[FileInfo]| {
            let _ = ff.update_locals_from_pulling(files);
            Ok(())
        })));

        let mut ret: Option<Error> = None;
        let (seq, err_fn) = f.db.all_needed_global_files(
            f.folder_id(),
            protocol::LOCAL_DEVICE_ID,
            config::PULL_ORDER_ALPHABETIC,
            0,
            0,
        );
        itererr::zip(seq, err_fn)(&mut |item: Result<FileInfo, Error>| {
            let mut file = match item {
                Err(err) => {
                    ret = Some(err);
                    return false;
                }
                Ok(file) => file,
            };
            if let Err(err) = batch.flush_if_full() {
                ret = Some(err);
                return false;
            }

            if f.ignores.match_(file.file_name()).is_ignored() {
                file.set_ignored();
                slogutil::adapter(Some(&f.sl)).debugln(&[
                    &*self.folder,
                    &"Handling ignored file",
                    &file,
                ]);
                batch.append(file);
                return true;
            }

            let cur_file = match f.db.get_device_file(
                f.folder_id(),
                protocol::LOCAL_DEVICE_ID,
                file.file_name(),
            ) {
                Err(err) => {
                    ret = Some(err);
                    return false;
                }
                Ok(None) => {
                    if file.is_invalid() || file.is_deleted() {
                        // Accept the file for accounting purposes
                        batch.append(file);
                    }
                    return true;
                }
                Ok(Some(cur_file)) => cur_file,
            };

            let cfg = &f.folder_configuration;
            if !file.is_equivalent_optional(
                &cur_file,
                protocol::FileInfoComparison {
                    mod_time_window: f.mod_time_window,
                    ignore_perms: cfg.ignore_perms,
                    ignore_ownership: !cfg.sync_ownership,
                    ignore_xattrs: !cfg.sync_xattrs,
                    ..Default::default()
                },
            ) {
                return true;
            }

            slogutil::adapter(Some(&f.sl)).debugln(&[
                &*self.folder,
                &"Merging versions of identical file",
                &file,
            ]);
            batch.append(file);
            true
        });
        if let Some(err) = ret {
            return (false, Some(err));
        }

        let _ = batch.flush();

        (true, None)
    }
}

impl Service for SendOnlyFolder {
    fn folder(&self) -> &Folder {
        &self.folder
    }

    fn r#override(&self) {
        let f = self.me();
        let _ = self
            .folder
            .do_in_sync(Box::new(move |ctx: &Context| f.r#override(ctx)));
    }
}

impl suture::Service for SendOnlyFolder {
    fn serve(&self, ctx: Context) -> Result<(), Error> {
        self.folder.serve(&ctx)
    }

    fn name(&self) -> String {
        self.folder.to_string()
    }
}
