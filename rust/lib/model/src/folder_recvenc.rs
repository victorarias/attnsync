// Conversion of lib/model/folder_recvenc.go.

use std::sync::{Arc, Weak};

use go::context::Context;
use go::errors::Error;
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
        let _ = ctx;
        todo!("folder_recvenc.go:receiveEncryptedFolder.revert")
    }

    pub(crate) fn revert_handle_dirs(&self, ctx: &Context, dirs: &[String]) {
        let _ = (ctx, dirs);
        todo!("folder_recvenc.go:receiveEncryptedFolder.revertHandleDirs")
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
