// Conversion of lib/fs/basicfs_fileinfo_unix.go.

use std::fs::Metadata;
use std::os::unix::fs::MetadataExt;

use crate::basicfs::BasicFileInfo;
use crate::filesystem::FileMode;
use crate::os::OsFileInfo;

impl BasicFileInfo {
    pub(crate) fn mode(&self) -> FileMode {
        self.0.mode()
    }

    pub(crate) fn owner(&self) -> i64 {
        match self.0.sys().downcast_ref::<Metadata>() {
            Some(st) => i64::from(st.uid()),
            None => -1,
        }
    }

    pub(crate) fn group(&self) -> i64 {
        match self.0.sys().downcast_ref::<Metadata>() {
            Some(st) => i64::from(st.gid()),
            None => -1,
        }
    }

    /// fileStat converts e to os.FileInfo that is suitable
    /// to be passed to os.SameFile. Non-trivial on Windows.
    pub(crate) fn os_file_info(&self) -> &OsFileInfo {
        &self.0
    }
}
