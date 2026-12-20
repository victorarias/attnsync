// Conversion of lib/osutil/atomic.go.

use std::sync::{Arc, LazyLock};

use fs::{File, FileMode, Filesystem};
use go::errors::{self, Error};
use go::filepath;

use crate::tempfile::temp_file;

pub static ERR_CLOSED: LazyLock<Error> = LazyLock::new(|| errors::new("write to closed writer"));
pub const TEMP_PREFIX: &str = ".syncthing.tmp.";

/// An AtomicWriter is an *os.File that writes to a temporary file in the same
/// directory as the final path. On successful Close the file is renamed to
/// its final path. Any error on Write or during Close is accumulated and
/// returned on Close, so a lazy user can ignore errors until Close.
pub struct AtomicWriter {
    path: String,
    next: Arc<dyn File>,
    fs: Arc<dyn Filesystem>,
    err: Option<Error>,
}

/// CreateAtomic is like os.Create, except a temporary file name is used
/// instead of the given name. The file is created with secure (0600)
/// permissions.
pub fn create_atomic(path: &str) -> Result<AtomicWriter, Error> {
    let fs = fs::new_filesystem(&fs::FILESYSTEM_TYPE_BASIC, &filepath::dir(path), &[]);
    create_atomic_filesystem(fs, filepath::base(path))
}

/// CreateAtomicFilesystem is like os.Create, except a temporary file name is used
/// instead of the given name. The file is created with secure (0600)
/// permissions.
pub fn create_atomic_filesystem(
    filesystem: Arc<dyn Filesystem>,
    path: &str,
) -> Result<AtomicWriter, Error> {
    // The security of this depends on the tempfile having secure
    // permissions, 0600, from the beginning. This is what os.CreateTemp
    // does. We have a test that verifies that this is the case, should this
    // ever change in the standard library in the future.
    let fd = temp_file(&*filesystem, &filepath::dir(path), TEMP_PREFIX)?;

    Ok(AtomicWriter {
        path: path.to_string(),
        next: fd,
        fs: filesystem,
        err: None,
    })
}

impl AtomicWriter {
    /// Write is like io.Writer, but is a no-op on an already failed AtomicWriter.
    pub fn write(&mut self, bs: &[u8]) -> Result<usize, Error> {
        if let Some(err) = &self.err {
            return Err(err.clone());
        }
        match self.next.write(bs) {
            Ok(n) => Ok(n),
            Err(err) => {
                self.err = Some(err.clone());
                let _ = self.next.close();
                Err(err)
            }
        }
    }

    /// Close closes the temporary file and renames it to the final path. It is
    /// invalid to call Write() or Close() after Close().
    pub fn close(&mut self) -> Result<(), Error> {
        if let Some(err) = &self.err {
            return Err(err.clone());
        }

        // Try to not leave temp file around, but ignore error.
        let (cleanup_fs, temp_name) = (self.fs.clone(), self.next.name());
        go::defer!(let _ = cleanup_fs.remove(&temp_name));

        match self.close_() {
            Ok(()) => {
                // Set w.err to return appropriately for any future operations.
                self.err = Some(ERR_CLOSED.clone());
                Ok(())
            }
            Err(err) => {
                self.err = Some(err.clone());
                Err(err)
            }
        }
    }

    fn close_(&self) -> Result<(), Error> {
        // sync() isn't supported everywhere, our best effort will suffice.
        let _ = self.next.sync();

        self.next.close()?;

        let info = match self.fs.lstat(&self.path) {
            Ok(info) => Some(info),
            Err(info_err) if fs::is_not_exist(&info_err) => None,
            Err(info_err) => return Err(info_err),
        };
        let mut res = self.fs.rename(&self.next.name(), &self.path);
        if build::IS_WINDOWS && res.as_ref().is_err_and(fs::is_permission) {
            // On Windows, we might not be allowed to rename over the file
            // because it's read-only. Get us some write permissions and try
            // again.
            let _ = self.fs.chmod(&self.path, FileMode(0o644));
            res = self.fs.rename(&self.next.name(), &self.path);
        }
        res?;
        if let Some(info) = info {
            // Restore chmod setting for final file to what it was
            if let Err(err) = self.fs.chmod(&self.path, info.mode()) {
                // Only fail if permissions differ, since some filesystems are expected to not allow chmod (e.g. error
                // `operation not permitted`).
                match self.fs.lstat(&self.path) {
                    Ok(after) if after.mode() == info.mode() => {}
                    _ => return Err(err),
                }
            }
        }

        // fsync the directory too
        if let Ok(fd) = self.fs.open(&filepath::dir(&self.next.name())) {
            let _ = fd.sync();
            let _ = fd.close();
        }

        Ok(())
    }
}

impl std::io::Write for AtomicWriter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        Ok(AtomicWriter::write(self, buf)?)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}
