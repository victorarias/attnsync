//! The engine's only way to reach a disk (D8). The real implementation
//! ([`RealDisk`]) and the simulation's in-memory one (`MemDisk` in
//! `attnsync-sim`) both implement [`Disk`].
//!
//! Durability follows POSIX: a file's content and its executable bit and time
//! become durable with [`DiskFile::sync`], and the names in a folder with
//! [`Disk::sync_dir`] on that folder. After a power loss everything else may
//! be gone.
//!
//! A path that crosses a symlink is never followed: every call fails with
//! [`is_symlink_error`] (`ELOOP`) (except [`Disk::resolve_root`], which
//! canonicalizes a folder root once at start).
//!
//! Cancellation semantics: dropping (cancelling) the future of a mutating
//! [`Disk`] or [`DiskFile`] call does **not** roll it back — an in-flight
//! operation on the disk pool or kernel may or may not have taken effect.
//! Callers must cancel cooperatively and reconcile state from disk/intents on
//! recovery.

mod entry;
mod folder;
mod ignore;
mod real;
mod recover;
mod scan;
mod settle;
mod stage;
mod swap;
mod trash;

use std::ffi::OsString;
use std::fmt;
use std::future::Future;
use std::io;
use std::path::{Path, PathBuf};
use std::time::SystemTime;

pub use folder::{
    ACCEPTED_KEEP_LAST, FolderConfig, FolderError, FolderStatus, LocalFolder, OtherFolder,
    RESCAN_EVERY, ScanCurrent, Unnoticed, open_table,
};
pub use ignore::{IgnoreList, IgnoreRule};
pub use real::{RealDisk, RealFile, RealWatch};
pub use recover::{RecoveryReport, recover_intents, settle_pending};
pub use scan::{
    FollowDir, NameError, NameErrorKind, RACY_WINDOW, ScanError, ScanOptions, ScanReport,
    check_folder_health, scan_full, scan_scoped,
};
pub use stage::{StageAllocator, StageWriter, StagedContent, StagedFile, check_free_space};
pub use swap::{
    ApplyMeta, CrashPoint, NewFile, SwapContext, SwapError, SwapHook, SwapOutcome, WriteItem,
    apply_conflict_copy, apply_create, apply_create_dir, apply_delete, apply_delete_dir,
    apply_rename_case, apply_replace, apply_writes,
};
pub use trash::{
    DEFAULT_TRASH_MAX_AGE, TrashConfig, fallback_trash_dir, move_to_trash, prune_folder_trash,
    prune_trash,
};

/// Returns the standardized `ELOOP` error used by [`Disk`] implementations
/// when a path traverses or lands on a symlink.
pub fn symlink_error() -> io::Error {
    io::Error::from(rustix::io::Errno::LOOP)
}

/// Returns `true` when `err` indicates a [`Disk`] call refused to follow or
/// traverse a symlink (`ELOOP`).
pub fn is_symlink_error(err: &io::Error) -> bool {
    err.raw_os_error() == Some(rustix::io::Errno::LOOP.raw_os_error())
}

#[derive(Debug)]
struct SwapUnsupported;

impl fmt::Display for SwapUnsupported {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("filesystem does not support atomic rename exchange/swap")
    }
}

impl std::error::Error for SwapUnsupported {}

/// Returns the distinct error used when the hosting filesystem does not support
/// atomic rename exchange (`RENAME_EXCHANGE` / `RENAME_SWAP`).
pub fn swap_unsupported_error() -> io::Error {
    io::Error::new(io::ErrorKind::Unsupported, SwapUnsupported)
}

/// Returns `true` when `err` indicates the filesystem does not support
/// [`Disk::swap`], distinct from caller errors (`InvalidInput`) and other I/O
/// failures.
pub fn is_swap_unsupported(err: &io::Error) -> bool {
    err.get_ref().is_some_and(|e| e.is::<SwapUnsupported>())
}

#[derive(Debug)]
struct SpecialFile;

impl fmt::Display for SpecialFile {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("unsupported special file type (FIFO, socket, or device)")
    }
}

impl std::error::Error for SpecialFile {}

/// Returns the distinct error used when a [`Disk`] call encounters a special
/// file (FIFO, socket, device) that attnsync does not sync.
pub fn special_file_error() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, SpecialFile)
}

/// Returns `true` when `err` indicates a [`Disk`] call encountered an
/// unsupported special file (FIFO, socket, device).
pub fn is_special_file_error(err: &io::Error) -> bool {
    err.get_ref().is_some_and(|e| e.is::<SpecialFile>())
}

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
    /// Whether the owner write bit (`0o200`) is set. Used to lift and restore
    /// read-only parent directories and read-only temp files.
    pub owner_writable: bool,
    /// The permission bits (`0o777`). They stay on this machine: only `exec`
    /// is compared or sent.
    pub mode: u32,
    pub mtime: SystemTime,
    /// Inode metadata change time (`st_ctime`). Restoring `mtime` via
    /// `utimensat` still advances `ctime`, letting the scanner detect
    /// mtime-preserving overwrites without a separate echo table.
    pub ctime: SystemTime,
    pub inode: u64,
    pub device: u64,
}

/// Free and total bytes on the filesystem holding a path, for the 1% free-space
/// check.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Space {
    pub available: u64,
    pub total: u64,
}

/// How the filesystem hosting a folder compares entry names.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FsBehavior {
    /// Whether `Foo` and `foo` are distinct entries (true on ext4/btrfs, false
    /// on default APFS).
    pub case_sensitive: bool,
    /// Whether NFC and NFD spellings of the same name are distinct entries
    /// (true on ext4/btrfs, false on APFS).
    pub normalization_sensitive: bool,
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
    ///
    /// Contract: a directory path in `Changed` means the engine **must**
    /// rescan that directory's subtree recursively. On Linux `inotify`, a newly
    /// created or moved-in directory may be watched only after children were
    /// already written inside it, so individual child events are not promised.
    Changed(Vec<PathBuf>),
    /// Events were lost (or a watcher error occurred): scan the whole root.
    Overflow,
}

pub trait Disk: Clone + Send + Sync + 'static {
    type File: DiskFile;
    type Watch: Watch;

    /// Canonicalizes a folder, trash, or data root once at startup, allowing
    /// the root itself (or its OS prefix, such as `/var` -> `/private/var` on
    /// macOS) to traverse a symlink, and verifies it is a directory.
    ///
    /// All later calls operate on paths under a resolved root and never follow
    /// any symlink.
    fn resolve_root(&self, path: &Path) -> impl Future<Output = io::Result<PathBuf>> + Send;

    /// Probes the case and Unicode-normalization sensitivity of the filesystem
    /// hosting `dir`. `dir` must be an existing writable directory (typically
    /// `<folder>/.attn`).
    fn fs_behavior(&self, dir: &Path) -> impl Future<Output = io::Result<FsBehavior>> + Send;

    fn lstat(&self, path: &Path) -> impl Future<Output = io::Result<Meta>> + Send;

    /// The exact spelling of `path`'s final component as stored on disk, without
    /// following symlinks. When hard links share an inode in the same folder,
    /// an exact byte match for `path`'s final component is preferred.
    fn exact_name(&self, path: &Path) -> impl Future<Output = io::Result<OsString>> + Send;

    /// The entries of a folder, spelled as on disk, in no promised order.
    fn read_dir(&self, path: &Path) -> impl Future<Output = io::Result<Vec<DirEntry>>> + Send;

    fn read_link(&self, path: &Path) -> impl Future<Output = io::Result<PathBuf>> + Send;

    /// Opens a regular file to read, without following symlinks or blocking on
    /// FIFOs.
    fn open(&self, path: &Path) -> impl Future<Output = io::Result<Self::File>> + Send;

    /// Opens the file as [`Disk::open`] does, looks at it, reads as [`DiskFile::read_at`] does,
    /// and looks at it again. In this order, a change that both looks hide was none to the
    /// bytes. [`RealDisk`] does it all in one job of its pool.
    fn read_part(
        &self,
        path: &Path,
        offset: u64,
        len: usize,
    ) -> impl Future<Output = io::Result<Part>> + Send {
        read_part_in_steps(self, path, offset, len)
    }

    /// Opens a regular file to read and write in place, without following
    /// symlinks or blocking on FIFOs.
    fn open_rw(&self, path: &Path) -> impl Future<Output = io::Result<Self::File>> + Send;

    /// Creates an empty regular file with the permissions any program's new file
    /// gets (`0o666` less the umask), failing if the name exists or crosses a
    /// symlink.
    ///
    /// Dropping the returned future does not roll back creation if it already
    /// reached the filesystem.
    fn create_new(&self, path: &Path) -> impl Future<Output = io::Result<Self::File>> + Send;

    /// Exchanges the two names in one step (`RENAME_EXCHANGE`, `RENAME_SWAP`).
    /// Both must exist on one filesystem. Neither endpoint nor any parent is
    /// followed if it is a symlink. Returns [`swap_unsupported_error`] if the
    /// filesystem does not support atomic exchange.
    ///
    /// Dropping the returned future does not roll back the swap if it already
    /// reached the filesystem.
    fn swap(&self, a: &Path, b: &Path) -> impl Future<Output = io::Result<()>> + Send;

    /// Renames, failing if `to` exists or is on another filesystem
    /// (`RENAME_NOREPLACE`, `RENAME_EXCL`).
    ///
    /// Dropping the returned future does not roll back the rename if it already
    /// reached the filesystem.
    fn rename_noreplace(
        &self,
        from: &Path,
        to: &Path,
    ) -> impl Future<Output = io::Result<()>> + Send;

    /// Renames an entry within the same parent directory when `from` and `to`
    /// differ only in case and/or Unicode normalization form.
    ///
    /// Fails with `InvalidInput` if `from` and `to` do not share a parent or
    /// are not equivalent under case/NFC folding. Verifies `from` matches the
    /// exact spelling on disk before renaming. On case-sensitive filesystems
    /// fails with `AlreadyExists` if `to` already exists (including as a hard
    /// link).
    fn rename_case(&self, from: &Path, to: &Path) -> impl Future<Output = io::Result<()>> + Send;

    /// Creates a folder with the permissions any program's new folder gets
    /// (`0o777` less the umask).
    fn make_dir(&self, path: &Path) -> impl Future<Output = io::Result<()>> + Send;

    fn remove_empty_dir(&self, path: &Path) -> impl Future<Output = io::Result<()>> + Send;

    /// Removes a file or a symlink.
    fn remove_file(&self, path: &Path) -> impl Future<Output = io::Result<()>> + Send;

    /// Sets the permission bits (`0o777`) of a regular file or folder. Never
    /// follows symlinks.
    fn set_mode(&self, path: &Path, mode: u32) -> impl Future<Output = io::Result<()>> + Send;

    /// Sets or clears the owner write bit (`0o200`) on a regular file or
    /// directory without following symlinks.
    fn set_writable(
        &self,
        path: &Path,
        writable: bool,
    ) -> impl Future<Output = io::Result<()>> + Send;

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

    /// Available and total bytes on the filesystem that holds `path`.
    fn free_space(&self, path: &Path) -> impl Future<Output = io::Result<Space>> + Send;

    /// Makes the names in a folder durable.
    fn sync_dir(&self, path: &Path) -> impl Future<Output = io::Result<()>> + Send;

    /// Reports changes under `root`. If only a part of it can be watched, the
    /// watch is [`Watch::degraded`] from the start.
    fn watch(&self, root: &Path) -> impl Future<Output = io::Result<Self::Watch>> + Send;

    /// Returns the SQLite storage backend matching this disk (`Native` on
    /// [`RealDisk`], `Vfs` on `MemDisk` in simulation).
    fn db_backend(&self) -> attnsync_store::DbBackend;
}

/// Bytes of a file, and what it was before they were read and after.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Part {
    pub before: Meta,
    pub bytes: Vec<u8>,
    pub after: Meta,
}

/// [`Disk::read_part`], one call after the other, so that others can write in between. The
/// simulation runs this one.
pub async fn read_part_in_steps<D: Disk>(
    disk: &D,
    path: &Path,
    offset: u64,
    len: usize,
) -> io::Result<Part> {
    let mut file = disk.open(path).await?;
    let before = file.meta().await?;
    let bytes = file.read_at(offset, len).await?;
    let after = file.meta().await?;
    Ok(Part {
        before,
        bytes,
        after,
    })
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
    /// Reports what changes directly in `dir` from now on. A new watch follows
    /// only the root and `.attn`, because no watcher can be trusted to add the
    /// folders below in time: what is written into a new folder before the
    /// watcher gets there is reported by nobody. So whoever wants to know what
    /// a folder holds follows it first and reads it then, again whenever the
    /// folder itself is reported.
    ///
    /// A folder that is gone is no error: its own folder reports that. Any
    /// other failure shows in [`Watch::degraded`]. Where the system follows
    /// whole trees (macOS), this does nothing.
    fn follow(&self, dir: &Path) -> impl Future<Output = ()> + Send;

    /// Waits for the next changes.
    fn next(&self) -> impl Future<Output = io::Result<WatchEvent>> + Send;

    /// Whether a change has already arrived in this watch's queue that
    /// [`Watch::next`] has not returned yet. Call [`Watch::barrier`] before
    /// trusting `pending() == false` for an "in sync" claim, so events still
    /// in the OS kernel queue are flushed first.
    fn pending(&self) -> bool;

    /// Flushes ordered OS watch streams up to this point by writing and
    /// removing a barrier cookie inside `<root>/.attn/` and awaiting its
    /// arrival. Returns once every earlier filesystem change under the root
    /// has entered this watch's queue (or caused `Overflow`).
    ///
    /// Contract:
    /// - `<root>/.attn` must already exist as a directory before [`Disk::watch`]
    ///   starts (otherwise the OS watcher may add a watch on `.attn` too late
    ///   for the cookie event to arrive). `barrier()` never writes a cookie into
    ///   `<root>` itself, where it could be scanned and synced.
    /// - Returns an error immediately if [`Watch::degraded`] is set; callers
    ///   treat a barrier error as [`WatchEvent::Overflow`].
    /// - May never return if the watched root was replaced or the OS stream
    ///   died silently. Callers must bound `barrier()` with a `Clock` deadline
    ///   set well past measured barrier latency (on ai-sandbox btrfs, 30
    ///   barriers measured p50=0.3 ms, p95=53.9 ms, max=60.0 ms; a 5 s
    ///   tripwire is > 80× max) and treat deadline expiry as
    ///   [`WatchEvent::Overflow`] followed by a full rescan.
    fn barrier(&self) -> impl Future<Output = io::Result<()>> + Send;

    /// Non-`None` when the watcher encountered an OS error (such as Linux's
    /// `max_user_watches` limit) and may no longer cover every subdirectory.
    /// Such errors also enqueue [`WatchEvent::Overflow`].
    fn degraded(&self) -> Option<String>;
}
