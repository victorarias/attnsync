use std::collections::{BTreeMap, BTreeSet};
use std::ffi::{OsStr, OsString};
use std::io;
use std::os::unix::ffi::OsStrExt;
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::thread::JoinHandle;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use notify::event::{AccessKind, AccessMode};
use notify::{EventKind, RecommendedWatcher, RecursiveMode, Watcher as _};
use rustix::buffer::spare_capacity;
use rustix::fd::OwnedFd;
use rustix::fs::{
    AtFlags, CWD, Dir, FileType as NixFileType, Mode, OFlags, RenameFlags, Stat, Timespec,
    Timestamps, chmodat, fstat, fstatvfs, fsync, ftruncate, mkdirat, openat, readlinkat, renameat,
    renameat_with, statat, symlinkat, unlinkat, utimensat,
};
use rustix::io as nix_io;
use tokio::sync::{Notify, Semaphore, oneshot};

use crate::{
    DirEntry, Disk, DiskFile, FileType, FsBehavior, Meta, Part, Space, Watch, WatchEvent,
    special_file_error, swap_unsupported_error, symlink_error,
};

/// Maximum bytes read per disk-pool job.
/// Receipt (2026-12-28, ai-sandbox btrfs, 512 MiB): a `pread` of 1 MiB takes 0.12 ms in the
/// middle and 0.28 ms at p95 if the file is in memory, 0.22 and 3.7 ms if it is not. So
/// hashing a large file yields soon to a cancellation and to other folders. With 128 KiB it
/// is 0.02 ms, but there are 8 times as many jobs, and handing one over costs more than that.
pub(crate) const READ_CHUNK: usize = 1 << 20;

/// Fixed worker threads in the bounded disk-I/O pool.
/// Receipt (2026-12-21, ai-sandbox btrfs): 64 KiB `fsync` p50 = 7.7 ms
/// (p95 = 61.7 ms, max = 107.3 ms). 2 workers let fast reads/stats proceed
/// while an `fsync` blocks the other worker, while staying well under the Go
/// engine's 30-thread budget (`sync-engine-measurement.md` on `s-6pzyr1`, D6).
const POOL_WORKERS: usize = 2;

/// Maximum pending + running disk-pool jobs, enforced asynchronously via a
/// `Semaphore` so submitting work never blocks a Tokio worker thread.
/// It is a tripwire, and does not bound the memory: a job makes room for its bytes when it
/// runs, and whoever asked waits for them before asking for more. So there is one answer of
/// up to [`READ_CHUNK`] for each folder, whose scan reads one file at a time, and smaller ones
/// for pieces: one for each connection that serves, and one for each file that is copied here.
const POOL_QUEUE_CAP: usize = 256;

/// Maximum distinct queued watcher paths before collapsing to
/// [`WatchEvent::Overflow`].
/// Receipt: paths are deduplicated in a `BTreeSet` (a 500 MB write in 64 KiB
/// chunks is 1 entry); 1,024 distinct paths is 2× Go's 512-file collapse
/// threshold (`syncthing-invariants.md:1117`) and matches `MemDisk`'s default.
const WATCH_QUEUE_CAP: usize = 1_024;

const BARRIER_PREFIX: &str = ".attnsync-watch-barrier-";

static PROBE_SEQ: AtomicU64 = AtomicU64::new(1);
static BARRIER_SEQ: AtomicU64 = AtomicU64::new(1);

type Job = Box<dyn FnOnce() + Send + 'static>;

struct Pool {
    tx: Option<mpsc::SyncSender<Job>>,
    permits: Arc<Semaphore>,
    workers: Vec<JoinHandle<()>>,
}

impl Pool {
    #[expect(
        clippy::disallowed_methods,
        reason = "bounded disk-I/O worker pool behind the Disk trait (F10)"
    )]
    fn new(workers: usize) -> Self {
        let (tx, rx) = mpsc::sync_channel::<Job>(POOL_QUEUE_CAP);
        let rx = Arc::new(Mutex::new(rx));
        let mut handles = Vec::with_capacity(workers);
        for i in 0..workers {
            let rx = rx.clone();
            let handle = std::thread::Builder::new()
                .name(format!("attnsync-disk-{i}"))
                .spawn(move || {
                    loop {
                        let job = {
                            let guard = rx.lock().expect("disk pool lock");
                            guard.recv()
                        };
                        match job {
                            Ok(f) => f(),
                            Err(_) => break,
                        }
                    }
                })
                .expect("spawn disk worker thread");
            handles.push(handle);
        }
        Self {
            tx: Some(tx),
            permits: Arc::new(Semaphore::new(POOL_QUEUE_CAP)),
            workers: handles,
        }
    }

    async fn run<T, F>(&self, f: F) -> io::Result<T>
    where
        T: Send + 'static,
        F: FnOnce() -> io::Result<T> + Send + 'static,
    {
        let permit = self
            .permits
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| io::Error::other("disk pool closed"))?;
        let (reply_tx, reply_rx) = oneshot::channel();
        let job: Job = Box::new(move || {
            let _permit = permit;
            let _ = reply_tx.send(catch_unwind(AssertUnwindSafe(f)));
        });
        let tx = self.tx.as_ref().expect("pool alive while referenced");
        // Capacity is guaranteed by `permit`, so `try_send` never blocks the
        // calling Tokio worker thread.
        tx.try_send(job)
            .map_err(|_| io::Error::other("disk pool closed"))?;
        match reply_rx.await {
            Ok(Ok(done)) => done,
            // Who waits for the work panics in place of the worker.
            Ok(Err(panic)) => resume_unwind(panic),
            Err(_) => Err(io::Error::other("disk worker exited")),
        }
    }
}

impl Drop for Pool {
    fn drop(&mut self) {
        self.tx.take();
        // If the last `Arc<Pool>` drops from inside a pool worker thread
        // (for instance when a cancelled `watch()` job finishes and drops its
        // `RealWatch` on the worker), joining our own thread would fail with
        // EDEADLK and panic. Detach self; the worker loop exits immediately
        // once `tx` is closed.
        let me = std::thread::current().id();
        for w in self.workers.drain(..) {
            if w.thread().id() != me {
                let _ = w.join();
            }
        }
    }
}

/// The real OS disk implementation backed by `rustix` syscalls and a bounded
/// worker pool.
#[derive(Clone)]
pub struct RealDisk {
    pool: Arc<Pool>,
}

impl Default for RealDisk {
    fn default() -> Self {
        Self::new()
    }
}

impl RealDisk {
    pub fn new() -> Self {
        Self {
            pool: Arc::new(Pool::new(POOL_WORKERS)),
        }
    }
}

fn map_errno(err: nix_io::Errno) -> io::Error {
    io::Error::from(err)
}

fn sync_fd(fd: &OwnedFd) -> io::Result<()> {
    #[cfg(target_os = "macos")]
    {
        match rustix::fs::fcntl_fullfsync(fd) {
            Ok(()) => Ok(()),
            // Non-APFS volumes (e.g. SMB/NFS/exFAT) may not support F_FULLFSYNC.
            Err(nix_io::Errno::NOTSUP | nix_io::Errno::INVAL) => fsync(fd).map_err(map_errno),
            Err(e) => Err(map_errno(e)),
        }
    }
    #[cfg(not(target_os = "macos"))]
    {
        fsync(fd).map_err(map_errno)
    }
}

fn validate_abs_path(path: &Path) -> io::Result<Vec<OsString>> {
    if !path.is_absolute() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("RealDisk requires an absolute path: {}", path.display()),
        ));
    }
    let mut parts = Vec::new();
    for c in path.components() {
        match c {
            Component::RootDir | Component::CurDir => {}
            Component::Normal(s) => parts.push(s.to_os_string()),
            Component::ParentDir | Component::Prefix(_) => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("RealDisk rejects '..' or prefix: {}", path.display()),
                ));
            }
        }
    }
    Ok(parts)
}

/// Opens a directory by absolute path without following any symlink component.
#[cfg(target_os = "linux")]
fn open_dir_nofollow(parts: &[OsString], readable: bool) -> io::Result<OwnedFd> {
    let flags_walk = OFlags::PATH | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
    let flags_leaf = if readable {
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC
    } else {
        flags_walk
    };
    if parts.is_empty() {
        return openat(CWD, "/", flags_leaf, Mode::empty()).map_err(map_errno);
    }
    let mut dir = openat(CWD, "/", flags_walk, Mode::empty()).map_err(map_errno)?;
    for (i, comp) in parts.iter().enumerate() {
        let is_last = i + 1 == parts.len();
        let flags = if is_last { flags_leaf } else { flags_walk };
        match openat(&dir, comp.as_os_str(), flags, Mode::empty()) {
            Ok(next) => dir = next,
            Err(nix_io::Errno::NOTDIR) => {
                if let Ok(st) = statat(&dir, comp.as_os_str(), AtFlags::SYMLINK_NOFOLLOW)
                    && NixFileType::from_raw_mode(st.st_mode) == NixFileType::Symlink
                {
                    return Err(symlink_error());
                }
                return Err(io::Error::from(nix_io::Errno::NOTDIR));
            }
            Err(e) => return Err(map_errno(e)),
        }
    }
    Ok(dir)
}

/// Opens a directory by absolute path without following any symlink component.
#[cfg(target_os = "macos")]
fn open_dir_nofollow(parts: &[OsString], _readable: bool) -> io::Result<OwnedFd> {
    let mut path = PathBuf::from("/");
    for p in parts {
        path.push(p);
    }
    let flags = if parts.is_empty() {
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC
    } else {
        OFlags::RDONLY
            | OFlags::DIRECTORY
            | OFlags::NOFOLLOW_ANY
            | OFlags::NONBLOCK
            | OFlags::CLOEXEC
    };
    openat(CWD, &path, flags, Mode::empty()).map_err(map_errno)
}

/// Opens a readable handle to an already-pinned directory fd without re-walking
/// the path from `/`.
#[cfg(target_os = "linux")]
fn open_readable_from_dirfd(dir: &OwnedFd) -> io::Result<OwnedFd> {
    openat(
        dir,
        ".",
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC,
        Mode::empty(),
    )
    .map_err(map_errno)
}

/// Opens the parent directory of `path` (without following any symlink) and
/// returns `(parent_fd, last_component)`.
fn open_parent(path: &Path) -> io::Result<(OwnedFd, OsString)> {
    let parts = validate_abs_path(path)?;
    let (name, parent_parts) = parts.split_last().ok_or_else(|| {
        io::Error::new(io::ErrorKind::InvalidInput, "filesystem root has no parent")
    })?;
    let parent_fd = open_dir_nofollow(parent_parts, false)?;
    Ok((parent_fd, name.clone()))
}

fn stat_to_meta(st: &Stat) -> io::Result<Meta> {
    let file_type = match NixFileType::from_raw_mode(st.st_mode) {
        NixFileType::RegularFile => FileType::File,
        NixFileType::Directory => FileType::Dir,
        NixFileType::Symlink => FileType::Symlink,
        _ => return Err(special_file_error()),
    };
    #[allow(
        clippy::unnecessary_cast,
        reason = "st_mode is u16 on macOS and u32 on Linux"
    )]
    let mode_bits = (st.st_mode as u32) & 0o7777;
    let exec = file_type == FileType::File && (mode_bits & 0o100) != 0;
    let owner_writable = (mode_bits & 0o200) != 0;
    #[allow(
        clippy::unnecessary_cast,
        reason = "st_mtime_nsec is u64 on linux_raw and i64 on macOS"
    )]
    let mtime = timespec_to_system_time(st.st_mtime, st.st_mtime_nsec as i64);
    #[allow(
        clippy::unnecessary_cast,
        reason = "st_ctime_nsec is u64 on linux_raw and i64 on macOS"
    )]
    let ctime = timespec_to_system_time(st.st_ctime, st.st_ctime_nsec as i64);
    #[allow(
        clippy::unnecessary_cast,
        reason = "st_dev is i32 on macOS and u64 on Linux"
    )]
    let device = st.st_dev as u64;
    Ok(Meta {
        file_type,
        len: u64::try_from(st.st_size).unwrap_or(0),
        exec,
        owner_writable,
        mode: mode_bits & 0o777,
        mtime,
        ctime,
        inode: st.st_ino,
        device,
    })
}

fn timespec_to_system_time(sec: i64, nsec: i64) -> SystemTime {
    let nsec = u32::try_from(nsec.clamp(0, 999_999_999)).unwrap_or(0);
    if sec >= 0 {
        UNIX_EPOCH + Duration::new(sec as u64, nsec)
    } else if nsec == 0 {
        UNIX_EPOCH - Duration::new(sec.unsigned_abs(), 0)
    } else {
        // Negative Unix timestamp: sec is floor (e.g. -1, nsec 500_000_000 is -0.5s).
        let back_secs = sec.unsigned_abs().saturating_sub(1);
        let back_nanos = 1_000_000_000 - nsec;
        UNIX_EPOCH - Duration::new(back_secs, back_nanos)
    }
}

fn system_time_to_timespec(t: SystemTime) -> Timespec {
    match t.duration_since(UNIX_EPOCH) {
        Ok(d) => Timespec {
            tv_sec: i64::try_from(d.as_secs()).unwrap_or(i64::MAX),
            tv_nsec: i64::from(d.subsec_nanos()),
        },
        Err(e) => {
            let d = e.duration();
            if d.subsec_nanos() == 0 {
                Timespec {
                    tv_sec: -(i64::try_from(d.as_secs()).unwrap_or(i64::MAX)),
                    tv_nsec: 0,
                }
            } else {
                Timespec {
                    tv_sec: -(i64::try_from(d.as_secs()).unwrap_or(i64::MAX)) - 1,
                    tv_nsec: i64::from(1_000_000_000 - d.subsec_nanos()),
                }
            }
        }
    }
}

#[cfg(target_os = "linux")]
fn chmod_nofollow(
    path: &Path,
    compute: impl FnOnce(NixFileType, u32) -> io::Result<u32>,
) -> io::Result<()> {
    use std::os::fd::AsRawFd;

    let (parent, name) = open_parent(path)?;
    let target_fd = openat(
        &parent,
        name.as_os_str(),
        OFlags::PATH | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty(),
    )
    .map_err(map_errno)?;
    let st = fstat(&target_fd).map_err(map_errno)?;
    let ft = NixFileType::from_raw_mode(st.st_mode);
    if ft == NixFileType::Symlink {
        return Err(symlink_error());
    }
    let new_mode = compute(ft, st.st_mode & 0o7777)?;
    let proc_path = format!("/proc/self/fd/{}", target_fd.as_raw_fd());
    chmodat(
        CWD,
        proc_path.as_str(),
        Mode::from_raw_mode(new_mode),
        AtFlags::empty(),
    )
    .map_err(map_errno)
}

#[cfg(target_os = "macos")]
fn chmod_nofollow(
    path: &Path,
    compute: impl FnOnce(NixFileType, u32) -> io::Result<u32>,
) -> io::Result<()> {
    let (parent, name) = open_parent(path)?;
    // Prefer opening with O_NOFOLLOW + fchmod so file->dir races are impossible
    // for readable entries; fall back to chmodat(AT_SYMLINK_NOFOLLOW) only when
    // EACCES prevents opening (e.g. a 0o000 temp file being lifted).
    match openat(
        &parent,
        name.as_os_str(),
        OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC,
        Mode::empty(),
    ) {
        Ok(fd) => {
            let st = fstat(&fd).map_err(map_errno)?;
            let ft = NixFileType::from_raw_mode(st.st_mode);
            if ft == NixFileType::Symlink {
                return Err(symlink_error());
            }
            let new_mode = compute(ft, u32::from(st.st_mode) & 0o7777)?;
            rustix::fs::fchmod(&fd, Mode::from_raw_mode(new_mode as u16)).map_err(map_errno)
        }
        Err(nix_io::Errno::ACCESS) => {
            let st =
                statat(&parent, name.as_os_str(), AtFlags::SYMLINK_NOFOLLOW).map_err(map_errno)?;
            let ft = NixFileType::from_raw_mode(st.st_mode);
            if ft == NixFileType::Symlink {
                return Err(symlink_error());
            }
            let new_mode = compute(ft, u32::from(st.st_mode) & 0o7777)?;
            chmodat(
                &parent,
                name.as_os_str(),
                Mode::from_raw_mode(new_mode as u16),
                AtFlags::SYMLINK_NOFOLLOW,
            )
            .map_err(map_errno)
        }
        Err(e) => Err(map_errno(e)),
    }
}

fn nfc_fold(s: &OsStr) -> Option<String> {
    Some(attnsync_kernel::fold_key(s.to_str()?))
}

/// Scans `dir_fd` (opened `O_RDONLY | O_DIRECTORY`) to find the on-disk
/// spelling of the entry matching `(st.st_dev, st.st_ino)`. Prefers an exact
/// byte match for `name` over a case/normalization-folded sibling (for hard
/// links sharing an inode in the same directory).
fn scan_exact_name(dir_fd: &OwnedFd, name: &OsStr, st: &Stat) -> io::Result<OsString> {
    let want_fold = nfc_fold(name);
    let mut folded_match: Option<OsString> = None;
    let mut dir = Dir::read_from(dir_fd).map_err(map_errno)?;
    while let Some(entry) = dir.read() {
        let entry = entry.map_err(map_errno)?;
        let raw = entry.file_name().to_bytes();
        if raw == b"." || raw == b".." {
            continue;
        }
        let os_entry = OsStr::from_bytes(raw);
        let is_exact = os_entry == name;
        let is_folded = !is_exact && want_fold.is_some() && nfc_fold(os_entry) == want_fold;
        if !is_exact && !is_folded {
            continue;
        }
        let est = match statat(dir_fd, entry.file_name(), AtFlags::SYMLINK_NOFOLLOW) {
            Ok(s) => s,
            Err(nix_io::Errno::NOENT) => continue,
            Err(e) => return Err(map_errno(e)),
        };
        if est.st_dev == st.st_dev && est.st_ino == st.st_ino {
            if is_exact {
                return Ok(os_entry.to_os_string());
            }
            if folded_match.is_none() {
                folded_match = Some(os_entry.to_os_string());
            }
        }
    }
    folded_match.ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::NotFound,
            format!("entry vanished while checking exact name: {:?}", name),
        )
    })
}

/// Resolves the exact on-disk spelling of `name` inside the already-pinned
/// `parent` directory fd.
fn exact_name_in_parent(parent: &OwnedFd, name: &OsStr, st: &Stat) -> io::Result<OsString> {
    #[cfg(target_os = "macos")]
    {
        let is_dir = NixFileType::from_raw_mode(st.st_mode) == NixFileType::Directory;
        // O(1) exact on-disk spelling via F_GETPATH on macOS when the vnode
        // cannot have multiple hard links pointing to different names.
        if (is_dir || st.st_nlink <= 1)
            && let Ok(fd) = openat(
                parent,
                name,
                OFlags::SYMLINK | OFlags::NONBLOCK | OFlags::CLOEXEC,
                Mode::empty(),
            )
            && let Ok(cpath) = rustix::fs::getpath(&fd)
            && let Some(file_name) = Path::new(OsStr::from_bytes(cpath.as_bytes())).file_name()
        {
            return Ok(file_name.to_os_string());
        }
        // Fallback (hard-linked files or 0o000 entries): `parent` is already
        // opened O_RDONLY | O_DIRECTORY on macOS.
        scan_exact_name(parent, name, st)
    }

    #[cfg(target_os = "linux")]
    {
        let readable_parent = open_readable_from_dirfd(parent)?;
        scan_exact_name(&readable_parent, name, st)
    }
}

fn dir_contains_exact(parent: &OwnedFd, target: &OsStr) -> io::Result<bool> {
    #[cfg(target_os = "linux")]
    let readable = open_readable_from_dirfd(parent)?;
    #[cfg(target_os = "linux")]
    let mut dir = Dir::read_from(&readable).map_err(map_errno)?;
    #[cfg(target_os = "macos")]
    let mut dir = Dir::read_from(parent).map_err(map_errno)?;

    let target_bytes = target.as_bytes();
    while let Some(entry) = dir.read() {
        let entry = entry.map_err(map_errno)?;
        if entry.file_name().to_bytes() == target_bytes {
            return Ok(true);
        }
    }
    Ok(false)
}

fn open_regular_sync(path: &Path, writable: bool, create_new: bool) -> io::Result<OwnedFd> {
    let (parent, name) = open_parent(path)?;
    let mut flags = OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC;
    let mode = if create_new {
        flags |= OFlags::RDWR | OFlags::CREATE | OFlags::EXCL;
        Mode::from_raw_mode(0o666)
    } else if writable {
        flags |= OFlags::RDWR;
        Mode::empty()
    } else {
        flags |= OFlags::RDONLY;
        Mode::empty()
    };
    let fd = openat(&parent, name.as_os_str(), flags, mode).map_err(map_errno)?;
    let st = fstat(&fd).map_err(map_errno)?;
    match NixFileType::from_raw_mode(st.st_mode) {
        NixFileType::RegularFile => Ok(fd),
        NixFileType::Directory => Err(io::Error::new(io::ErrorKind::IsADirectory, "is a folder")),
        NixFileType::Symlink => Err(symlink_error()),
        _ => Err(special_file_error()),
    }
}

fn meta_sync(fd: &OwnedFd) -> io::Result<Meta> {
    stat_to_meta(&fstat(fd).map_err(map_errno)?)
}

/// Up to `len` bytes from `offset`, fewer only at the end of the file.
fn read_sync(fd: &OwnedFd, offset: u64, len: usize) -> io::Result<Vec<u8>> {
    let mut buf = Vec::with_capacity(len);
    while buf.len() < len {
        let at = offset + buf.len() as u64;
        match nix_io::pread(fd, spare_capacity(&mut buf), at) {
            Ok(0) => break,
            Ok(_) | Err(nix_io::Errno::INTR) => {}
            Err(e) => return Err(map_errno(e)),
        }
    }
    buf.truncate(len);
    Ok(buf)
}

struct ProbeCleanup<'a> {
    dir_fd: &'a OwnedFd,
    name: &'a str,
}

impl Drop for ProbeCleanup<'_> {
    fn drop(&mut self) {
        let _ = unlinkat(self.dir_fd, self.name, AtFlags::empty());
    }
}

impl Disk for RealDisk {
    type File = RealFile;
    type Watch = RealWatch;

    fn db_backend(&self) -> attnsync_store::DbBackend {
        attnsync_store::DbBackend::Native
    }

    async fn resolve_root(&self, path: &Path) -> io::Result<PathBuf> {
        let path = path.to_path_buf();
        self.pool
            .run(move || {
                #[expect(
                    clippy::disallowed_methods,
                    reason = "resolve_root canonicalizes a folder/trash/data root once at startup"
                )]
                let canon = std::fs::canonicalize(&path)?;
                let st = statat(CWD, &canon, AtFlags::SYMLINK_NOFOLLOW).map_err(map_errno)?;
                if NixFileType::from_raw_mode(st.st_mode) != NixFileType::Directory {
                    return Err(io::Error::new(
                        io::ErrorKind::NotADirectory,
                        format!("{} is not a folder", canon.display()),
                    ));
                }
                Ok(canon)
            })
            .await
    }

    async fn fs_behavior(&self, dir: &Path) -> io::Result<FsBehavior> {
        let dir = dir.to_path_buf();
        self.pool
            .run(move || {
                let parts = validate_abs_path(&dir)?;
                let dir_fd = open_dir_nofollow(&parts, false)?;
                let pid = std::process::id();

                let mut created = None;
                for _ in 0..64 {
                    let seq = PROBE_SEQ.fetch_add(1, Ordering::Relaxed);
                    // Lowercase 'a' + NFD 'e' + combining acute (U+0301).
                    let probe_nfd = format!(".attnsync-probe-{pid}-{seq}-a-e\u{0301}");
                    match openat(
                        &dir_fd,
                        probe_nfd.as_str(),
                        OFlags::RDWR
                            | OFlags::CREATE
                            | OFlags::EXCL
                            | OFlags::NOFOLLOW
                            | OFlags::NONBLOCK
                            | OFlags::CLOEXEC,
                        Mode::from_raw_mode(0o600),
                    ) {
                        Ok(fd) => {
                            created = Some((seq, probe_nfd, fd));
                            break;
                        }
                        Err(nix_io::Errno::EXIST) => continue,
                        Err(e) => return Err(map_errno(e)),
                    }
                }
                let (seq, probe_nfd, fd) = created.ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::AlreadyExists,
                        "exhausted probe filenames in fs_behavior",
                    )
                })?;
                let _cleanup = ProbeCleanup {
                    dir_fd: &dir_fd,
                    name: &probe_nfd,
                };
                let base_st = fstat(&fd).map_err(map_errno)?;
                drop(fd);

                let probe_case = format!(".attnsync-probe-{pid}-{seq}-A-e\u{0301}");
                let probe_nfc = format!(".attnsync-probe-{pid}-{seq}-a-\u{00e9}");

                let case_sensitive =
                    match statat(&dir_fd, probe_case.as_str(), AtFlags::SYMLINK_NOFOLLOW) {
                        Ok(st) => !(st.st_dev == base_st.st_dev && st.st_ino == base_st.st_ino),
                        Err(nix_io::Errno::NOENT) => true,
                        Err(e) => return Err(map_errno(e)),
                    };
                let normalization_sensitive =
                    match statat(&dir_fd, probe_nfc.as_str(), AtFlags::SYMLINK_NOFOLLOW) {
                        Ok(st) => !(st.st_dev == base_st.st_dev && st.st_ino == base_st.st_ino),
                        Err(nix_io::Errno::NOENT) => true,
                        Err(e) => return Err(map_errno(e)),
                    };
                Ok(FsBehavior {
                    case_sensitive,
                    normalization_sensitive,
                })
            })
            .await
    }

    async fn lstat(&self, path: &Path) -> io::Result<Meta> {
        let path = path.to_path_buf();
        self.pool
            .run(move || {
                let parts = validate_abs_path(&path)?;
                match parts.split_last() {
                    None => {
                        let fd = open_dir_nofollow(&[], false)?;
                        let st = fstat(&fd).map_err(map_errno)?;
                        stat_to_meta(&st)
                    }
                    Some((name, parent_parts)) => {
                        let parent = open_dir_nofollow(parent_parts, false)?;
                        let st = statat(&parent, name.as_os_str(), AtFlags::SYMLINK_NOFOLLOW)
                            .map_err(map_errno)?;
                        stat_to_meta(&st)
                    }
                }
            })
            .await
    }

    async fn exact_name(&self, path: &Path) -> io::Result<OsString> {
        let path = path.to_path_buf();
        self.pool
            .run(move || {
                let (parent, name) = open_parent(&path)?;
                let st = statat(&parent, name.as_os_str(), AtFlags::SYMLINK_NOFOLLOW)
                    .map_err(map_errno)?;
                exact_name_in_parent(&parent, name.as_os_str(), &st)
            })
            .await
    }

    async fn read_dir(&self, path: &Path) -> io::Result<Vec<DirEntry>> {
        let path = path.to_path_buf();
        self.pool
            .run(move || {
                let parts = validate_abs_path(&path)?;
                let dir_fd = open_dir_nofollow(&parts, true)?;
                let mut dir = Dir::read_from(&dir_fd).map_err(map_errno)?;
                let mut out = Vec::new();
                while let Some(entry) = dir.read() {
                    let entry = entry.map_err(map_errno)?;
                    let raw = entry.file_name().to_bytes();
                    if raw == b"." || raw == b".." {
                        continue;
                    }
                    let file_type = match entry.file_type() {
                        NixFileType::RegularFile => FileType::File,
                        NixFileType::Directory => FileType::Dir,
                        NixFileType::Symlink => FileType::Symlink,
                        NixFileType::Unknown => {
                            match statat(&dir_fd, entry.file_name(), AtFlags::SYMLINK_NOFOLLOW) {
                                Ok(st) => match NixFileType::from_raw_mode(st.st_mode) {
                                    NixFileType::RegularFile => FileType::File,
                                    NixFileType::Directory => FileType::Dir,
                                    NixFileType::Symlink => FileType::Symlink,
                                    _ => continue,
                                },
                                Err(nix_io::Errno::NOENT) => continue,
                                Err(e) => return Err(map_errno(e)),
                            }
                        }
                        // Skip special files (FIFO, socket, block/char device).
                        _ => continue,
                    };
                    out.push(DirEntry {
                        name: OsStr::from_bytes(raw).to_os_string(),
                        file_type,
                    });
                }
                Ok(out)
            })
            .await
    }

    async fn read_link(&self, path: &Path) -> io::Result<PathBuf> {
        let path = path.to_path_buf();
        self.pool
            .run(move || {
                let (parent, name) = open_parent(&path)?;
                let target =
                    readlinkat(&parent, name.as_os_str(), Vec::new()).map_err(map_errno)?;
                Ok(PathBuf::from(OsStr::from_bytes(target.as_bytes())))
            })
            .await
    }

    async fn open(&self, path: &Path) -> io::Result<RealFile> {
        let path = path.to_path_buf();
        let fd = self
            .pool
            .run(move || open_regular_sync(&path, false, false))
            .await?;
        Ok(RealFile {
            pool: self.pool.clone(),
            fd: Arc::new(fd),
        })
    }

    /// Serving a file reads it in pieces of 128 KiB. As four jobs for each, the sender of 1 GiB
    /// made 190,000 voluntary switches (2026-12-28).
    async fn read_part(&self, path: &Path, offset: u64, len: usize) -> io::Result<Part> {
        let path = path.to_path_buf();
        self.pool
            .run(move || {
                let fd = open_regular_sync(&path, false, false)?;
                let before = meta_sync(&fd)?;
                let bytes = read_sync(&fd, offset, len)?;
                let after = meta_sync(&fd)?;
                Ok(Part {
                    before,
                    bytes,
                    after,
                })
            })
            .await
    }

    async fn open_rw(&self, path: &Path) -> io::Result<RealFile> {
        let path = path.to_path_buf();
        let fd = self
            .pool
            .run(move || open_regular_sync(&path, true, false))
            .await?;
        Ok(RealFile {
            pool: self.pool.clone(),
            fd: Arc::new(fd),
        })
    }

    async fn create_new(&self, path: &Path) -> io::Result<RealFile> {
        let path = path.to_path_buf();
        let fd = self
            .pool
            .run(move || open_regular_sync(&path, true, true))
            .await?;
        Ok(RealFile {
            pool: self.pool.clone(),
            fd: Arc::new(fd),
        })
    }

    async fn swap(&self, a: &Path, b: &Path) -> io::Result<()> {
        let (a, b) = (a.to_path_buf(), b.to_path_buf());
        self.pool
            .run(move || {
                let parts_a = validate_abs_path(&a)?;
                let parts_b = validate_abs_path(&b)?;
                let (na, parent_a_parts) = parts_a.split_last().ok_or_else(|| {
                    io::Error::new(io::ErrorKind::InvalidInput, "cannot swap filesystem root")
                })?;
                let (nb, parent_b_parts) = parts_b.split_last().ok_or_else(|| {
                    io::Error::new(io::ErrorKind::InvalidInput, "cannot swap filesystem root")
                })?;
                // Exact byte-slice ancestor check before calling the kernel.
                // Do not fold case here: on case-sensitive filesystems (ext4,
                // btrfs), `/r/Foo` and `/r/foo/x` are unrelated entries and
                // must succeed.
                if parts_a.starts_with(&parts_b) || parts_b.starts_with(&parts_a) {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "cannot swap a path with itself or its own folder",
                    ));
                }
                let pa = open_dir_nofollow(parent_a_parts, false)?;
                let pb = open_dir_nofollow(parent_b_parts, false)?;
                match renameat_with(
                    &pa,
                    na.as_os_str(),
                    &pb,
                    nb.as_os_str(),
                    RenameFlags::EXCHANGE,
                ) {
                    Ok(()) => Ok(()),
                    Err(nix_io::Errno::NOTSUP | nix_io::Errno::NOSYS) => {
                        Err(swap_unsupported_error())
                    }
                    Err(nix_io::Errno::INVAL) => {
                        // On case-/normalization-insensitive filesystems (APFS),
                        // swapping `/r/Foo` with `/r/foo/x` returns EINVAL
                        // because `/r/Foo` and `/r/foo` are the same directory
                        // inode. Distinguish that caller bug from an unsupported
                        // filesystem by checking whether the shorter path is
                        // actually the same inode as the matching prefix of the
                        // longer path.
                        let is_folded_ancestor = {
                            let (short, long) = if parts_a.len() <= parts_b.len() {
                                (&parts_a, &parts_b)
                            } else {
                                (&parts_b, &parts_a)
                            };
                            let fold = |ps: &[OsString]| -> Option<Vec<String>> {
                                ps.iter().map(|s| nfc_fold(s)).collect()
                            };
                            match (fold(short), fold(&long[..short.len()])) {
                                (Some(fs), Some(fl)) if fs == fl => {
                                    let stat_parts = |ps: &[OsString]| -> io::Result<Stat> {
                                        let (leaf, dir_parts) = ps.split_last().expect("non-empty");
                                        let d = open_dir_nofollow(dir_parts, false)?;
                                        statat(&d, leaf.as_os_str(), AtFlags::SYMLINK_NOFOLLOW)
                                            .map_err(map_errno)
                                    };
                                    match (stat_parts(short), stat_parts(&long[..short.len()])) {
                                        (Ok(s1), Ok(s2)) => {
                                            s1.st_dev == s2.st_dev && s1.st_ino == s2.st_ino
                                        }
                                        _ => false,
                                    }
                                }
                                _ => false,
                            }
                        };
                        if is_folded_ancestor {
                            Err(io::Error::new(
                                io::ErrorKind::InvalidInput,
                                "cannot swap a path with itself or its own folder",
                            ))
                        } else {
                            Err(swap_unsupported_error())
                        }
                    }
                    Err(e) => Err(map_errno(e)),
                }
            })
            .await
    }

    async fn rename_noreplace(&self, from: &Path, to: &Path) -> io::Result<()> {
        let (from, to) = (from.to_path_buf(), to.to_path_buf());
        self.pool
            .run(move || {
                let (pf, nf) = open_parent(&from)?;
                let (pt, nt) = open_parent(&to)?;
                renameat_with(
                    &pf,
                    nf.as_os_str(),
                    &pt,
                    nt.as_os_str(),
                    RenameFlags::NOREPLACE,
                )
                .map_err(map_errno)
            })
            .await
    }

    async fn rename_case(&self, from: &Path, to: &Path) -> io::Result<()> {
        let (from, to) = (from.to_path_buf(), to.to_path_buf());
        self.pool
            .run(move || {
                let from_parts = validate_abs_path(&from)?;
                let to_parts = validate_abs_path(&to)?;
                let (nf, parent_from) = from_parts.split_last().ok_or_else(|| {
                    io::Error::new(io::ErrorKind::InvalidInput, "filesystem root has no parent")
                })?;
                let (nt, parent_to) = to_parts.split_last().ok_or_else(|| {
                    io::Error::new(io::ErrorKind::InvalidInput, "filesystem root has no parent")
                })?;
                if parent_from != parent_to {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "rename_case requires the same parent directory",
                    ));
                }
                if nf == nt {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "rename_case requires distinct spellings",
                    ));
                }
                let fold_from = nfc_fold(nf);
                if fold_from.is_none() || fold_from != nfc_fold(nt) {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "rename_case names must differ only in case or Unicode normalization",
                    ));
                }

                let parent = open_dir_nofollow(parent_from, false)?;
                let st_from = statat(&parent, nf.as_os_str(), AtFlags::SYMLINK_NOFOLLOW)
                    .map_err(map_errno)?;

                // Verify `from` matches the exact on-disk spelling BEFORE
                // attempting any rename (prevents wrong-spelling renames on
                // half-insensitive filesystems like Case-Sensitive APFS).
                let exact = exact_name_in_parent(&parent, nf.as_os_str(), &st_from)?;
                if exact != *nf {
                    return Err(io::Error::new(
                        io::ErrorKind::NotFound,
                        format!(
                            "exact spelling mismatch: expected {:?}, found {:?}",
                            nf, exact
                        ),
                    ));
                }

                // On case/norm-sensitive filesystems (or when `to` is free),
                // NOREPLACE succeeds directly and fails on distinct collisions.
                match renameat_with(
                    &parent,
                    nf.as_os_str(),
                    &parent,
                    nt.as_os_str(),
                    RenameFlags::NOREPLACE,
                ) {
                    Ok(()) => return Ok(()),
                    Err(nix_io::Errno::EXIST) => {}
                    Err(e) => return Err(map_errno(e)),
                }

                // NOREPLACE returned EEXIST. This is a legitimate case/norm
                // in-place rename ONLY if `to` resolves to the exact same inode
                // AND `to` is not a separate directory entry (hard link).
                let st_to = statat(&parent, nt.as_os_str(), AtFlags::SYMLINK_NOFOLLOW)
                    .map_err(map_errno)?;
                if st_from.st_dev != st_to.st_dev || st_from.st_ino != st_to.st_ino {
                    return Err(io::Error::new(
                        io::ErrorKind::AlreadyExists,
                        format!("{} already exists as a distinct entry", to.display()),
                    ));
                }
                if st_from.st_nlink > 1 && dir_contains_exact(&parent, nt.as_os_str())? {
                    return Err(io::Error::new(
                        io::ErrorKind::AlreadyExists,
                        format!("{} already exists as a hard link", to.display()),
                    ));
                }
                renameat(&parent, nf.as_os_str(), &parent, nt.as_os_str()).map_err(map_errno)
            })
            .await
    }

    async fn make_dir(&self, path: &Path) -> io::Result<()> {
        let path = path.to_path_buf();
        self.pool
            .run(move || {
                let (parent, name) = open_parent(&path)?;
                mkdirat(&parent, name.as_os_str(), Mode::from_raw_mode(0o777)).map_err(map_errno)
            })
            .await
    }

    async fn remove_empty_dir(&self, path: &Path) -> io::Result<()> {
        let path = path.to_path_buf();
        self.pool
            .run(move || {
                let (parent, name) = open_parent(&path)?;
                unlinkat(&parent, name.as_os_str(), AtFlags::REMOVEDIR).map_err(map_errno)
            })
            .await
    }

    async fn remove_file(&self, path: &Path) -> io::Result<()> {
        let path = path.to_path_buf();
        self.pool
            .run(move || {
                let (parent, name) = open_parent(&path)?;
                unlinkat(&parent, name.as_os_str(), AtFlags::empty()).map_err(map_errno)
            })
            .await
    }

    async fn set_mode(&self, path: &Path, mode: u32) -> io::Result<()> {
        let path = path.to_path_buf();
        self.pool
            .run(move || {
                chmod_nofollow(&path, |ft, cur| match ft {
                    NixFileType::RegularFile | NixFileType::Directory => {
                        Ok((cur & !0o777) | (mode & 0o777))
                    }
                    _ => Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "set_mode applies only to regular files and directories",
                    )),
                })
            })
            .await
    }

    async fn set_writable(&self, path: &Path, writable: bool) -> io::Result<()> {
        let path = path.to_path_buf();
        self.pool
            .run(move || {
                chmod_nofollow(&path, |ft, cur| match (ft, writable) {
                    (NixFileType::RegularFile, true) => Ok(cur | 0o600),
                    (NixFileType::Directory, true) => Ok(cur | 0o200),
                    (NixFileType::RegularFile | NixFileType::Directory, false) => Ok(cur & !0o200),
                    _ => Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "set_writable applies only to regular files and directories",
                    )),
                })
            })
            .await
    }

    async fn set_mtime(&self, path: &Path, mtime: SystemTime) -> io::Result<()> {
        let path = path.to_path_buf();
        self.pool
            .run(move || {
                let (parent, name) = open_parent(&path)?;
                let ts = system_time_to_timespec(mtime);
                let times = Timestamps {
                    last_access: ts,
                    last_modification: ts,
                };
                utimensat(&parent, name.as_os_str(), &times, AtFlags::SYMLINK_NOFOLLOW)
                    .map_err(map_errno)
            })
            .await
    }

    async fn make_symlink(&self, target: &Path, path: &Path) -> io::Result<()> {
        let (target, path) = (target.to_path_buf(), path.to_path_buf());
        self.pool
            .run(move || {
                let (parent, name) = open_parent(&path)?;
                symlinkat(target.as_os_str(), &parent, name.as_os_str()).map_err(map_errno)
            })
            .await
    }

    async fn free_space(&self, path: &Path) -> io::Result<Space> {
        let path = path.to_path_buf();
        self.pool
            .run(move || {
                let parts = validate_abs_path(&path)?;
                // Open directory directly if `path` is a directory, else open its parent.
                let fd = match open_dir_nofollow(&parts, true) {
                    Ok(fd) => fd,
                    Err(e) if e.kind() == io::ErrorKind::NotADirectory && !parts.is_empty() => {
                        open_dir_nofollow(&parts[..parts.len() - 1], true)?
                    }
                    Err(e) => return Err(e),
                };
                let st = fstatvfs(&fd).map_err(map_errno)?;
                let unit = if st.f_frsize > 0 {
                    st.f_frsize
                } else {
                    st.f_bsize
                };
                Ok(Space {
                    available: st.f_bavail.saturating_mul(unit),
                    total: st.f_blocks.saturating_mul(unit),
                })
            })
            .await
    }

    async fn sync_dir(&self, path: &Path) -> io::Result<()> {
        let path = path.to_path_buf();
        self.pool
            .run(move || {
                let parts = validate_abs_path(&path)?;
                let dir_fd = open_dir_nofollow(&parts, true)?;
                sync_fd(&dir_fd)
            })
            .await
    }

    async fn watch(&self, root: &Path) -> io::Result<RealWatch> {
        let root = root.to_path_buf();
        let pool = self.pool.clone();
        let root_for_watch = root.clone();
        self.pool
            .run(move || {
                // Verify root is a real directory without following symlinks.
                let parts = validate_abs_path(&root)?;
                let _ = open_dir_nofollow(&parts, true)?;

                let shared = Arc::new(WatchShared {
                    queue: Mutex::new(WatchQueue::default()),
                    notify: Notify::new(),
                });
                let cb_shared = shared.clone();
                let cfg = notify::Config::default().with_follow_symlinks(false);
                let mut watcher = RecommendedWatcher::new(
                    move |res: notify::Result<notify::Event>| {
                        let mut q = cb_shared.queue.lock().expect("watch queue lock");
                        match res {
                            Ok(event) => {
                                // Keep Linux IN_CLOSE_WRITE (catches mmap writes) while
                                // skipping read-only access events.
                                if let EventKind::Access(kind) = event.kind
                                    && !matches!(kind, AccessKind::Close(AccessMode::Write))
                                {
                                    return;
                                }
                                if event.need_rescan() || event.paths.is_empty() {
                                    q.paths.clear();
                                    q.overflow = true;
                                    q.wake_barriers();
                                } else {
                                    for p in event.paths {
                                        if let Some(name) = p.file_name().and_then(|n| n.to_str())
                                            && name.starts_with(BARRIER_PREFIX)
                                        {
                                            if let Some(tx) = q.barriers.remove(name) {
                                                let _ = tx.send(());
                                            }
                                            continue;
                                        }
                                        if !q.overflow {
                                            q.paths.insert(p);
                                            if q.paths.len() > WATCH_QUEUE_CAP {
                                                q.paths.clear();
                                                q.overflow = true;
                                                q.wake_barriers();
                                            }
                                        }
                                    }
                                }
                            }
                            Err(e) => {
                                // Map watcher errors (e.g. max_user_watches) to
                                // Overflow and keep a degraded state the engine
                                // can observe and act on.
                                q.degraded = Some(e.to_string());
                                q.paths.clear();
                                q.overflow = true;
                                q.wake_barriers();
                            }
                        }
                        cb_shared.notify.notify_one();
                    },
                    cfg,
                )
                .map_err(|e| io::Error::other(e.to_string()))?;

                follow_dir(&shared, &mut watcher, &root);
                if FOLLOWS_ONE_FOLDER {
                    follow_dir(&shared, &mut watcher, &root.join(".attn"));
                }

                Ok(RealWatch {
                    root: root_for_watch,
                    pool,
                    shared,
                    watcher: Arc::new(Mutex::new(watcher)),
                })
            })
            .await
    }
}

pub struct RealFile {
    pool: Arc<Pool>,
    fd: Arc<OwnedFd>,
}

impl DiskFile for RealFile {
    async fn read_at(&mut self, offset: u64, len: usize) -> io::Result<Vec<u8>> {
        if len == 0 {
            return Ok(Vec::new());
        }
        let mut out = Vec::new();
        let mut cur_offset = offset;
        let mut remaining = len;
        while remaining > 0 {
            let want = remaining.min(READ_CHUNK);
            let fd = self.fd.clone();
            let chunk = self
                .pool
                .run(move || read_sync(&fd, cur_offset, want))
                .await?;
            let got = chunk.len();
            if out.is_empty() {
                out = chunk;
            } else {
                out.extend_from_slice(&chunk);
            }
            if got < want {
                break;
            }
            cur_offset += got as u64;
            remaining -= got;
        }
        Ok(out)
    }

    async fn write_at(&mut self, offset: u64, data: &[u8]) -> io::Result<()> {
        if data.is_empty() {
            return Ok(());
        }
        let fd = self.fd.clone();
        let bytes = data.to_vec();
        self.pool
            .run(move || {
                let mut written = 0;
                while written < bytes.len() {
                    match nix_io::pwrite(&*fd, &bytes[written..], offset + written as u64) {
                        Ok(0) => {
                            return Err(io::Error::new(
                                io::ErrorKind::WriteZero,
                                "pwrite returned 0 bytes",
                            ));
                        }
                        Ok(n) => written += n,
                        Err(nix_io::Errno::INTR) => continue,
                        Err(e) => return Err(map_errno(e)),
                    }
                }
                Ok(())
            })
            .await
    }

    async fn set_len(&mut self, len: u64) -> io::Result<()> {
        let fd = self.fd.clone();
        self.pool
            .run(move || ftruncate(&*fd, len).map_err(map_errno))
            .await
    }

    async fn sync(&mut self) -> io::Result<()> {
        let fd = self.fd.clone();
        self.pool.run(move || sync_fd(&fd)).await
    }

    async fn meta(&mut self) -> io::Result<Meta> {
        let fd = self.fd.clone();
        self.pool.run(move || meta_sync(&fd)).await
    }
}

/// inotify watches one folder, FSEvents a whole tree. notify can add the folders
/// below by itself, but it does so after it reported them, and leaves out the
/// rest of a tree when one folder in it vanishes meanwhile.
const FOLLOWS_ONE_FOLDER: bool = cfg!(target_os = "linux");

fn follow_dir(shared: &WatchShared, watcher: &mut RecommendedWatcher, dir: &Path) {
    let mode = if FOLLOWS_ONE_FOLDER {
        RecursiveMode::NonRecursive
    } else {
        RecursiveMode::Recursive
    };
    let Err(e) = watcher.watch(dir, mode) else {
        return;
    };
    let harmless = match &e.kind {
        notify::ErrorKind::PathNotFound => true,
        // Nobody can read a folder without permission either.
        notify::ErrorKind::Io(e) => matches!(
            e.kind(),
            io::ErrorKind::NotFound
                | io::ErrorKind::NotADirectory
                | io::ErrorKind::PermissionDenied
        ),
        _ => false,
    };
    if !harmless {
        shared.queue.lock().expect("watch queue lock").degraded = Some(e.to_string());
    }
}

struct WatchShared {
    queue: Mutex<WatchQueue>,
    notify: Notify,
}

#[derive(Default)]
struct WatchQueue {
    paths: BTreeSet<PathBuf>,
    overflow: bool,
    degraded: Option<String>,
    barriers: BTreeMap<String, oneshot::Sender<()>>,
}

impl WatchQueue {
    fn wake_barriers(&mut self) {
        for (_, tx) in std::mem::take(&mut self.barriers) {
            let _ = tx.send(());
        }
    }
}

pub struct RealWatch {
    root: PathBuf,
    pool: Arc<Pool>,
    shared: Arc<WatchShared>,
    watcher: Arc<Mutex<RecommendedWatcher>>,
}

struct BarrierCleanup {
    shared: Arc<WatchShared>,
    name: String,
}

impl Drop for BarrierCleanup {
    fn drop(&mut self) {
        self.shared
            .queue
            .lock()
            .expect("watch queue lock")
            .barriers
            .remove(&self.name);
    }
}

impl Watch for RealWatch {
    async fn follow(&self, dir: &Path) {
        if !FOLLOWS_ONE_FOLDER {
            return;
        }
        let (shared, watcher) = (self.shared.clone(), self.watcher.clone());
        let dir = dir.to_path_buf();
        let followed = self.pool.run(move || {
            let mut watcher = watcher.lock().expect("watcher lock");
            follow_dir(&shared, &mut watcher, &dir);
            Ok(())
        });
        let _ = followed.await;
    }

    async fn next(&self) -> io::Result<WatchEvent> {
        loop {
            let notified = self.shared.notify.notified();
            tokio::pin!(notified);
            {
                let mut q = self.shared.queue.lock().expect("watch queue lock");
                if q.overflow {
                    q.overflow = false;
                    q.paths.clear();
                    return Ok(WatchEvent::Overflow);
                }
                if !q.paths.is_empty() {
                    let paths = std::mem::take(&mut q.paths).into_iter().collect();
                    return Ok(WatchEvent::Changed(paths));
                }
                notified.as_mut().enable();
            }
            notified.await;
        }
    }

    fn pending(&self) -> bool {
        let q = self.shared.queue.lock().expect("watch queue lock");
        q.overflow || !q.paths.is_empty()
    }

    async fn barrier(&self) -> io::Result<()> {
        let seq = BARRIER_SEQ.fetch_add(1, Ordering::Relaxed);
        let name = format!("{BARRIER_PREFIX}{}-{seq}", std::process::id());
        let (tx, rx) = oneshot::channel();
        {
            let mut q = self.shared.queue.lock().expect("watch queue lock");
            if let Some(reason) = &q.degraded {
                return Err(io::Error::other(format!("watch degraded: {reason}")));
            }
            if q.overflow {
                return Ok(());
            }
            q.barriers.insert(name.clone(), tx);
        }
        let _cleanup = BarrierCleanup {
            shared: self.shared.clone(),
            name: name.clone(),
        };

        let root = self.root.clone();
        let cookie_name = name.clone();
        self.pool
            .run(move || {
                // `<root>/.attn` must exist before `watch()` starts; never
                // write a barrier cookie into `<root>` where it could be
                // scanned and synced.
                let attn_dir = root.join(".attn");
                let attn_parts = validate_abs_path(&attn_dir)?;
                let target_dir = open_dir_nofollow(&attn_parts, false)?;
                let fd = openat(
                    &target_dir,
                    cookie_name.as_str(),
                    OFlags::RDWR
                        | OFlags::CREATE
                        | OFlags::EXCL
                        | OFlags::NOFOLLOW
                        | OFlags::NONBLOCK
                        | OFlags::CLOEXEC,
                    Mode::from_raw_mode(0o600),
                )
                .map_err(map_errno)?;
                drop(fd);
                unlinkat(&target_dir, cookie_name.as_str(), AtFlags::empty()).map_err(map_errno)
            })
            .await?;

        let _ = rx.await;
        if let Some(reason) = self.degraded() {
            return Err(io::Error::other(format!("watch degraded: {reason}")));
        }
        Ok(())
    }

    fn degraded(&self) -> Option<String> {
        self.shared
            .queue
            .lock()
            .expect("watch queue lock")
            .degraded
            .clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_panic_on_the_pool_comes_to_whoever_waits() {
        let pool = Arc::new(Pool::new(1));
        let fails = pool.clone();
        #[expect(clippy::disallowed_methods, reason = "to see the panic of a task")]
        let task = tokio::spawn(async move {
            let job = || -> io::Result<()> { panic!("a fault of ours") };
            fails.run(job).await
        });
        let panic = task.await.expect_err("it panics").into_panic();
        assert_eq!(panic.downcast_ref(), Some(&"a fault of ours"));
        // The only worker goes on.
        assert_eq!(pool.run(|| Ok(7)).await.expect("an answer"), 7);
    }

    #[test]
    fn pool_drop_on_worker_thread_does_not_deadlock_or_panic() {
        let pool = Arc::new(Pool::new(2));
        let pool_in_job = pool.clone();
        let (done_tx, done_rx) = mpsc::channel::<()>();
        let (go_tx, go_rx) = mpsc::channel::<()>();
        let tx = pool.tx.as_ref().unwrap().clone();
        tx.try_send(Box::new(move || {
            let _ = go_rx.recv();
            drop(pool_in_job);
            let _ = done_tx.send(());
        }))
        .unwrap();
        drop(tx);
        drop(pool);
        go_tx.send(()).unwrap();
        done_rx.recv().unwrap();
    }
}
