//! The engine's only way to reach a disk (D8). The real implementation and the
//! simulation's in-memory one both implement [`Disk`].
//!
//! Durability follows POSIX: a file's content and its executable bit and time
//! become durable with [`DiskFile::sync`], and the names in a folder with
//! [`Disk::sync_dir`] on that folder. After a power loss everything else may
//! be gone. A path that crosses a symlink is never followed: every call fails
//! on it.
//!
//! The child that owns `disk/` fixes the final form of this trait.

use std::ffi::OsString;
use std::future::Future;
use std::io;
use std::path::{Path, PathBuf};
use std::time::SystemTime;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FileType {
    File,
    Dir,
    Symlink,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Meta {
    pub file_type: FileType,
    pub len: u64,
    pub exec: bool,
    pub mtime: SystemTime,
    pub inode: u64,
    pub device: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DirEntry {
    /// The name as spelled on disk.
    pub name: OsString,
    pub file_type: FileType,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WatchEvent {
    /// Paths that changed, in no promised order.
    Changed(Vec<PathBuf>),
    /// Events were lost: scan the whole root.
    Overflow,
}

pub trait Disk: Clone + Send + Sync + 'static {
    type File: DiskFile;
    type Watch: Watch;

    fn lstat(&self, path: &Path) -> impl Future<Output = io::Result<Meta>> + Send;

    /// The entries of a folder, spelled as on disk, in no promised order.
    fn read_dir(&self, path: &Path) -> impl Future<Output = io::Result<Vec<DirEntry>>> + Send;

    fn read_link(&self, path: &Path) -> impl Future<Output = io::Result<PathBuf>> + Send;

    /// Opens a regular file to read.
    fn open(&self, path: &Path) -> impl Future<Output = io::Result<Self::File>> + Send;

    /// Opens a regular file to read and write in place.
    fn open_rw(&self, path: &Path) -> impl Future<Output = io::Result<Self::File>> + Send;

    /// Creates an empty regular file, failing if the name exists.
    fn create_new(&self, path: &Path) -> impl Future<Output = io::Result<Self::File>> + Send;

    /// Exchanges the two names in one step (`RENAME_EXCHANGE`, `RENAME_SWAP`).
    /// Both must exist on one filesystem.
    fn swap(&self, a: &Path, b: &Path) -> impl Future<Output = io::Result<()>> + Send;

    /// Renames, failing if `to` exists or is on another filesystem.
    fn rename_noreplace(
        &self,
        from: &Path,
        to: &Path,
    ) -> impl Future<Output = io::Result<()>> + Send;

    fn make_dir(&self, path: &Path) -> impl Future<Output = io::Result<()>> + Send;

    fn remove_empty_dir(&self, path: &Path) -> impl Future<Output = io::Result<()>> + Send;

    /// Removes a file or a symlink.
    fn remove_file(&self, path: &Path) -> impl Future<Output = io::Result<()>> + Send;

    fn set_exec(&self, path: &Path, exec: bool) -> impl Future<Output = io::Result<()>> + Send;

    fn set_mtime(
        &self,
        path: &Path,
        mtime: SystemTime,
    ) -> impl Future<Output = io::Result<()>> + Send;

    fn make_symlink(
        &self,
        target: &Path,
        path: &Path,
    ) -> impl Future<Output = io::Result<()>> + Send;

    /// Bytes free on the filesystem that holds `path`.
    fn free_space(&self, path: &Path) -> impl Future<Output = io::Result<u64>> + Send;

    /// Makes the names in a folder durable.
    fn sync_dir(&self, path: &Path) -> impl Future<Output = io::Result<()>> + Send;

    /// Reports changes under `root`.
    fn watch(&self, root: &Path) -> impl Future<Output = io::Result<Self::Watch>> + Send;
}

pub trait DiskFile: Send + 'static {
    /// Up to `len` bytes from `offset`; fewer only at the end of the file.
    fn read_at(
        &mut self,
        offset: u64,
        len: usize,
    ) -> impl Future<Output = io::Result<Vec<u8>>> + Send;

    fn write_at(&mut self, offset: u64, data: &[u8])
    -> impl Future<Output = io::Result<()>> + Send;

    fn set_len(&mut self, len: u64) -> impl Future<Output = io::Result<()>> + Send;

    /// Makes the content and metadata durable.
    fn sync(&mut self) -> impl Future<Output = io::Result<()>> + Send;

    fn meta(&mut self) -> impl Future<Output = io::Result<Meta>> + Send;
}

pub trait Watch: Send + Sync + 'static {
    /// Waits for the next changes.
    fn next(&self) -> impl Future<Output = io::Result<WatchEvent>> + Send;

    /// Whether a change has happened that [`Watch::next`] has not returned yet.
    /// The engine reads it before it says it is in sync.
    fn pending(&self) -> bool;
}
