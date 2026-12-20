// Conversion of lib/model/folder_sendrecv_unix.go.

use go::errors::Error;
use protocol::FileInfo;

use crate::SendReceiveFolder;

impl SendReceiveFolder {
    pub(crate) fn sync_ownership(&self, file: &FileInfo, path: &str) -> Result<(), Error> {
        let _ = (file, path);
        todo!("folder_sendrecv_unix.go:sendReceiveFolder.syncOwnership")
    }
}
