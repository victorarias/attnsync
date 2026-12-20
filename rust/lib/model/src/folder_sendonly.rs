// Conversion of lib/model/folder_sendonly.go.

use std::sync::{Arc, Weak};

use go::context::Context;
use go::errors::Error;
use semaphore::Semaphore;
use versioner::Versioner;

use crate::{FileError, Folder, ModelImpl, Puller, Service};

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
    let _ = (model, ignores, cfg, ev_logger, io_limiter);
    todo!("folder_sendonly.go:newSendOnlyFolder")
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
        let _ = ctx;
        todo!("folder_sendonly.go:sendOnlyFolder.override")
    }
}

impl Puller for SendOnlyFolder {
    /// pull checks need for files that only differ by metadata (no changes on disk)
    fn pull(&self, ctx: &Context) -> (bool, Option<Error>) {
        let _ = ctx;
        todo!("folder_sendonly.go:sendOnlyFolder.pull")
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
