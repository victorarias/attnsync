// Conversion of lib/fs/basicfs_lstat_broken.go.

use std::time::Duration;

use go::errors::{Errno, Error, PathError};

use crate::basicfs::BasicFilesystem;
use crate::os::{self, OsFileInfo};

impl BasicFilesystem {
    /// Lstat is like os.Lstat, except lobotomized for Android. See
    /// https://forum.syncthing.net/t/2395
    pub(crate) fn underlying_lstat(&self, name: &str) -> Result<OsFileInfo, Error> {
        let mut res = os::lstat(name);
        for i in 0..10 {
            // We have to draw the line somewhere
            if i > 0 {
                res = os::lstat(name);
            }
            if let Err(err) = &res
                && let Some(pe) = err.downcast_ref::<PathError>()
                && pe.err == Error::from_value(Errno(libc::EINTR))
            {
                std::thread::sleep(Duration::from_millis(i + 1));
                continue;
            }
            return res;
        }
        res
    }
}
