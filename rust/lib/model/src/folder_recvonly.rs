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
        let _ = ctx;
        todo!("folder_recvonly.go:receiveOnlyFolder.revert")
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
        let _ = fi;
        todo!("folder_recvonly.go:deleteQueue.handle")
    }

    pub(crate) fn flush(&mut self) -> (Vec<String>, Option<Error>) {
        todo!("folder_recvonly.go:deleteQueue.flush")
    }
}
