// Conversion of lib/fs/basicfs_lstat_regular.go.

use go::errors::Error;

use crate::basicfs::BasicFilesystem;
use crate::os::{self, OsFileInfo};

impl BasicFilesystem {
    pub(crate) fn underlying_lstat(&self, name: &str) -> Result<OsFileInfo, Error> {
        os::lstat(name)
    }
}
