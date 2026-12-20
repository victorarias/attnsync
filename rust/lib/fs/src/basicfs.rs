// Conversion of lib/fs/basicfs.go.

use std::any::Any;
use std::fmt;
use std::io::{Read, Seek, SeekFrom, Write};
use std::os::unix::fs::FileExt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock, RwLock, Weak};
use std::time::Duration;

use go::chan::Receiver;
use go::context::Context;
use go::errors::{self, Error, ErrorValue};
use go::filepath;
use go::time::Time;
use protocol::{PlatformData, Xattr};

use crate::filesystem::{
    Event, File, FileInfo, FileMode, Filesystem, MODE_SYMLINK, MODE_TYPE, Matcher, OPT_CREATE,
    OPT_FOLLOW, OPT_READ_ONLY, OPT_READ_WRITE, OPT_TRUNCATE, Usage, XattrFilter, canonicalize,
};
use crate::os::{self, OsFileInfo, path_error};
use crate::platform_common::{GroupCache, UserCache, new_value_cache};
use crate::types::FilesystemType;
use crate::util::expand_tilde;
use crate::walkfs::WalkFunc;

pub const FILESYSTEM_TYPE_BASIC: FilesystemType =
    FilesystemType(std::borrow::Cow::Borrowed("basic"));

pub(crate) static ERR_INVALID_FILENAME_EMPTY: LazyLock<Error> =
    LazyLock::new(|| errors::new("name is invalid, must not be empty"));
pub(crate) static ERR_INVALID_FILENAME_WINDOWS_SPACE_PERIOD: LazyLock<Error> =
    LazyLock::new(|| errors::new("name is invalid, must not end in space or period on Windows"));
pub(crate) static ERR_INVALID_FILENAME_WINDOWS_RESERVED_NAME: LazyLock<Error> =
    LazyLock::new(|| errors::new("name is invalid, contains Windows reserved name"));
pub(crate) static ERR_INVALID_FILENAME_WINDOWS_RESERVED_CHAR: LazyLock<Error> =
    LazyLock::new(|| errors::new("name is invalid, contains Windows reserved character"));

#[derive(Clone, Copy, Debug, Default)]
pub struct OptionJunctionsAsDirs;

impl crate::Option for OptionJunctionsAsDirs {
    fn apply(&self, fs: Arc<dyn Filesystem>) -> Arc<dyn Filesystem> {
        let any: &dyn Any = &*fs;
        match any.downcast_ref::<BasicFilesystem>() {
            None => {
                slogutil::logger(None).warn(
                    "WithJunctionsAsDirs must only be used with FilesystemTypeBasic",
                    &[],
                );
            }
            Some(basic) => basic.junctions_as_dirs.store(true, Ordering::Relaxed),
        }
        fs
    }
}

impl fmt::Display for OptionJunctionsAsDirs {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("junctionsAsDirs")
    }
}

/// The BasicFilesystem implements all aspects by delegating to package os.
/// All paths are relative to the root and cannot (should not) escape the root directory.
pub struct BasicFilesystem {
    pub(crate) root: String,
    // Only read on Windows.
    #[allow(dead_code)]
    junctions_as_dirs: AtomicBool,
    options: Vec<Arc<dyn crate::Option>>,
    pub(crate) user_cache: UserCache,
    pub(crate) group_cache: GroupCache,

    // A handle to this filesystem for the watch goroutine (Go's method
    // value on `*BasicFilesystem`).
    pub(crate) self_: Weak<BasicFilesystem>,
}

pub(crate) fn new_basic_filesystem(
    root: &str,
    opts: &[Arc<dyn crate::Option>],
) -> Arc<BasicFilesystem> {
    crate::basicfs_watch::prepare_watch();
    let mut root = root.to_string();
    if root.is_empty() {
        root = ".".to_string(); // Otherwise "" becomes "/" below
    }

    // The reason it's done like this:
    // C:          ->  C:\            ->  C:\        (issue that this is trying to fix)
    // C:\somedir  ->  C:\somedir\    ->  C:\somedir
    // C:\somedir\ ->  C:\somedir\    ->  C:\somedir
    // This way in the tests, we get away without OS specific separators
    // in the test configs.
    root = filepath::clean(&filepath::dir(&format!("{root}/")));

    // Attempt tilde expansion; leave unchanged in case of error
    if let Ok(path) = expand_tilde(&root) {
        root = path;
    }

    // Attempt absolutification; leave unchanged in case of error
    if !filepath::is_abs(&root) {
        // Abs() looks like a fairly expensive syscall on Windows, while
        // IsAbs() is a whole bunch of string mangling. I think IsAbs() may be
        // somewhat faster in the general case, hence the outer if...
        if let Ok(path) = filepath::abs(&root) {
            root = path;
        }
    }

    // Attempt to enable long filename support on Windows. We may still not
    // have an absolute path here if the previous steps failed.
    if build::IS_WINDOWS {
        root = long_filename_support(&root);
    }

    let fs = Arc::new_cyclic(|w| BasicFilesystem {
        root,
        junctions_as_dirs: AtomicBool::new(false),
        options: opts.to_vec(),
        user_cache: new_value_cache(Duration::from_secs(3600), |uid: &String| os::lookup_id(uid)),
        group_cache: new_value_cache(Duration::from_secs(3600), |gid: &String| {
            os::lookup_group_id(gid)
        }),
        self_: w.clone(),
    });
    for opt in opts {
        opt.apply(fs.clone());
    }
    fs
}

impl BasicFilesystem {
    /// rooted expands the relative path to the full path that is then used with os
    /// package. If the relative path somehow causes the final path to escape the root
    /// directory, this returns an error, to prevent accessing files that are not in the
    /// shared directory.
    pub(crate) fn rooted(&self, rel: &str) -> Result<String, Error> {
        rooted(rel, &self.root)
    }

    fn unrooted(&self, path: &str) -> String {
        crate::basicfs_unix::rel(path, &self.root)
    }

    pub(crate) fn new_err_watch_event_outside_root(
        &self,
        abs_path: &str,
        roots: &[String],
    ) -> WatchEventOutsideRootError {
        WatchEventOutsideRootError {
            msg: format!(
                "Watching for changes encountered an event outside of the filesystem root: f.root=={}, roots=={}, path=={}. This should never happen, please report this message to forum.syncthing.net.",
                self.root,
                format_args!("[{}]", roots.join(" ")),
                abs_path
            ),
        }
    }
}

pub(crate) fn rooted(rel: &str, root: &str) -> Result<String, Error> {
    // The root must not be empty.
    if root.is_empty() {
        return Err(ERR_INVALID_FILENAME_EMPTY.clone());
    }

    // Takes care that rel does not try to escape
    let rel = canonicalize(rel)?;

    Ok(filepath::join(&[root, rel.as_str()]))
}

impl Filesystem for BasicFilesystem {
    fn chmod(&self, name: &str, mode: FileMode) -> Result<(), Error> {
        let name = self.rooted(name)?;
        os::chmod(&name, mode)
    }

    fn chtimes(&self, name: &str, atime: Time, mtime: Time) -> Result<(), Error> {
        let name = self.rooted(name)?;
        os::chtimes(&name, atime, mtime)
    }

    fn mkdir(&self, name: &str, perm: FileMode) -> Result<(), Error> {
        let name = self.rooted(name)?;
        os::mkdir(&name, perm)
    }

    /// MkdirAll creates a directory named path, along with any necessary parents,
    /// and returns nil, or else returns an error.
    /// The permission bits perm are used for all directories that MkdirAll creates.
    /// If path is already a directory, MkdirAll does nothing and returns nil.
    fn mkdir_all(&self, path: &str, perm: FileMode) -> Result<(), Error> {
        let path = self.rooted(path)?;

        os::mkdir_all(&path, perm)
    }

    fn lstat(&self, name: &str) -> Result<Arc<dyn FileInfo>, Error> {
        let name = self.rooted(name)?;
        let fi = self.underlying_lstat(&name)?;
        Ok(Arc::new(BasicFileInfo(fi)))
    }

    fn remove_all(&self, name: &str) -> Result<(), Error> {
        let name = self.rooted(name)?;
        os::remove_all(&name)
    }

    fn rename(&self, oldpath: &str, newpath: &str) -> Result<(), Error> {
        let oldpath = self.rooted(oldpath)?;
        let newpath = self.rooted(newpath)?;
        os::rename(&oldpath, &newpath)
    }

    fn stat(&self, name: &str) -> Result<Arc<dyn FileInfo>, Error> {
        let name = self.rooted(name)?;
        let fi = os::stat(&name)?;
        Ok(Arc::new(BasicFileInfo(fi)))
    }

    fn dir_names(&self, name: &str) -> Result<Vec<String>, Error> {
        let name = self.rooted(name)?;
        let fd = os::open_file(&name, OPT_READ_ONLY, FileMode(0o777))?;

        os::readdirnames(&name, fd)
    }

    /// Open opens the file for reading, while not following symlinks
    fn open(&self, name: &str) -> Result<Arc<dyn File>, Error> {
        self.open_file(name, OPT_READ_ONLY, FileMode(0))
    }

    /// OpenFile is the generalised file open call, using the flags to determine
    /// the open semantics. We always add O_NOFOLLOW, disallowing opening files
    /// by following symlinks, unless OptFollow is set.
    fn open_file(&self, name: &str, flags: i64, mode: FileMode) -> Result<Arc<dyn File>, Error> {
        let rooted_name = self.rooted(name)?;
        let mut flags = flags;
        if flags & OPT_FOLLOW != 0 {
            flags &= !OPT_FOLLOW; // unset the synthetic OptFollow bit
        } else {
            flags |= crate::basicfs_unix::OPT_NO_FOLLOW;
        }
        let fd = os::open_file(&rooted_name, flags, mode)?;
        Ok(Arc::new(BasicFile {
            file: RwLock::new(Some(fd)),
            path: rooted_name,
            append: flags & libc::O_APPEND as i64 != 0,
            name: name.to_string(),
        }))
    }

    /// Create opens a file for writing, creating it as required. The Create will
    /// fail if the destination is a symlink.
    fn create(&self, name: &str) -> Result<Arc<dyn File>, Error> {
        self.open_file(
            name,
            OPT_READ_WRITE | OPT_CREATE | OPT_TRUNCATE,
            FileMode(0o666),
        )
    }

    fn walk(&self, _: &str, _: &mut WalkFunc<'_>) -> Result<(), Error> {
        // implemented in WalkFilesystem
        Err(errors::new("not implemented"))
    }

    fn glob(&self, pattern: &str) -> Result<Vec<String>, Error> {
        let pattern = self.rooted(pattern)?;
        let files = filepath::glob(&pattern)?;
        Ok(files.iter().map(|f| self.unrooted(f)).collect())
    }

    fn usage(&self, name: &str) -> Result<Usage, Error> {
        let name = self.rooted(name)?;
        let u = disk_usage(&name)?;
        Ok(Usage {
            free: u.free,
            total: u.total,
        })
    }

    fn type_(&self) -> FilesystemType {
        FILESYSTEM_TYPE_BASIC
    }

    fn uri(&self) -> String {
        self.root
            .strip_prefix("\\\\?\\")
            .unwrap_or(&self.root)
            .to_string()
    }

    fn options(&self) -> Vec<Arc<dyn crate::Option>> {
        self.options.clone()
    }

    fn same_file(&self, fi1: &dyn FileInfo, fi2: &dyn FileInfo) -> bool {
        // Like os.SameFile, we always return false unless fi1 and fi2 were created
        // by this package's Stat/Lstat method.
        let any1: &dyn Any = fi1;
        let any2: &dyn Any = fi2;
        let (Some(f1), Some(f2)) = (
            any1.downcast_ref::<BasicFileInfo>(),
            any2.downcast_ref::<BasicFileInfo>(),
        ) else {
            return false;
        };

        os::same_file(f1.os_file_info(), f2.os_file_info())
    }

    // basicfs_unix.go

    fn create_symlink(&self, target: &str, name: &str) -> Result<(), Error> {
        BasicFilesystem::create_symlink(self, target, name)
    }
    fn read_symlink(&self, name: &str) -> Result<String, Error> {
        BasicFilesystem::read_symlink(self, name)
    }
    fn unhide(&self, name: &str) -> Result<(), Error> {
        BasicFilesystem::unhide(self, name)
    }
    fn hide(&self, name: &str) -> Result<(), Error> {
        BasicFilesystem::hide(self, name)
    }
    fn roots(&self) -> Result<Vec<String>, Error> {
        BasicFilesystem::roots(self)
    }
    fn lchown(&self, name: &str, uid: &str, gid: &str) -> Result<(), Error> {
        BasicFilesystem::lchown(self, name, uid, gid)
    }
    fn remove(&self, name: &str) -> Result<(), Error> {
        BasicFilesystem::remove(self, name)
    }

    // basicfs_platformdata_unix.go

    fn platform_data(
        &self,
        name: &str,
        scan_ownership: bool,
        scan_xattrs: bool,
        xattr_filter: &dyn XattrFilter,
    ) -> Result<PlatformData, Error> {
        BasicFilesystem::platform_data(self, name, scan_ownership, scan_xattrs, xattr_filter)
    }

    // basicfs_xattr_unix.go

    fn get_xattr(&self, path: &str, xattr_filter: &dyn XattrFilter) -> Result<Vec<Xattr>, Error> {
        BasicFilesystem::get_xattr(self, path, xattr_filter)
    }
    fn set_xattr(
        &self,
        path: &str,
        xattrs: &[Xattr],
        xattr_filter: &dyn XattrFilter,
    ) -> Result<(), Error> {
        BasicFilesystem::set_xattr(self, path, xattrs, xattr_filter)
    }

    // basicfs_watch.go

    fn watch(
        &self,
        name: &str,
        ignore: Arc<dyn Matcher>,
        ctx: &Context,
        ignore_perms: bool,
    ) -> Result<(Receiver<Event>, Receiver<Error>), Error> {
        BasicFilesystem::watch(self, name, ignore, ctx, ignore_perms)
    }

    fn underlying(&self) -> Option<Arc<dyn Filesystem>> {
        None
    }
}

/// gopsutil's `disk.Usage`, the fields in use: statfs(2) blocks times the
/// block size.
struct DiskUsage {
    free: u64,
    total: u64,
}

fn disk_usage(path: &str) -> Result<DiskUsage, Error> {
    let c = os::cstr(path)?;
    let mut st: libc::statfs = unsafe { std::mem::zeroed() };
    // SAFETY: c is a valid C string and st a valid out parameter.
    if unsafe { libc::statfs(c.as_ptr(), &mut st) } != 0 {
        return Err(Error::from(std::io::Error::last_os_error()));
    }
    let bsize = st.f_bsize as u64;
    Ok(DiskUsage {
        total: st.f_blocks as u64 * bsize,
        free: st.f_bavail as u64 * bsize,
    })
}

/// basicFile implements the fs.File interface on top of an os.File
pub(crate) struct BasicFile {
    // Go's *os.File: None once closed. The read lock is held for every
    // operation, so a concurrent Close waits for them.
    pub(crate) file: RwLock<Option<std::fs::File>>,
    // The os.File's name (rooted), used in its errors.
    path: String,
    // Opened with O_APPEND (Go refuses WriteAt on such files).
    append: bool,

    name: String,
}

/// Go's `f.wrapErr(op, err)`.
fn wrap_err(op: &str, path: &str, e: std::io::Error) -> Error {
    path_error(op, path, e)
}

impl BasicFile {
    /// Runs f on the open file, or fails as Go does on a closed one.
    fn with<T>(
        &self,
        op: &str,
        f: impl FnOnce(&std::fs::File) -> Result<T, Error>,
    ) -> Result<T, Error> {
        let guard = self.file.read().unwrap_or_else(|e| e.into_inner());
        match &*guard {
            Some(file) => f(file),
            None => Err(path_error(op, &self.path, errors::ERR_CLOSED.clone())),
        }
    }
}

impl File for BasicFile {
    fn name(&self) -> String {
        self.name.clone()
    }

    fn stat(&self) -> Result<Arc<dyn FileInfo>, Error> {
        self.with("stat", |file| {
            let md = file
                .metadata()
                .map_err(|e| wrap_err("stat", &self.path, e))?;
            Ok(Arc::new(BasicFileInfo(OsFileInfo::new(&self.path, md))) as Arc<dyn FileInfo>)
        })
    }

    fn close(&self) -> Result<(), Error> {
        use std::os::fd::IntoRawFd;
        let mut guard = self.file.write().unwrap_or_else(|e| e.into_inner());
        let Some(file) = guard.take() else {
            return Err(path_error("close", &self.path, errors::ERR_CLOSED.clone()));
        };
        let fd = file.into_raw_fd();
        // SAFETY: fd was owned by the File we just took apart.
        if unsafe { libc::close(fd) } != 0 {
            return Err(wrap_err(
                "close",
                &self.path,
                std::io::Error::last_os_error(),
            ));
        }
        Ok(())
    }

    fn read(&self, p: &mut [u8]) -> Result<usize, Error> {
        self.with("read", |mut file| {
            loop {
                match file.read(p) {
                    Ok(0) if !p.is_empty() => return Err(errors::EOF.clone()),
                    Ok(n) => return Ok(n),
                    Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                    Err(e) => return Err(wrap_err("read", &self.path, e)),
                }
            }
        })
    }

    fn read_at(&self, p: &mut [u8], off: i64) -> Result<usize, Error> {
        if off < 0 {
            return Err(path_error(
                "readat",
                &self.path,
                errors::new("negative offset"),
            ));
        }
        self.with("read", |file| {
            let mut n = 0;
            let mut off = off as u64;
            while n < p.len() {
                match file.read_at(&mut p[n..], off) {
                    Ok(0) => return Err(errors::EOF.clone()),
                    Ok(m) => {
                        n += m;
                        off += m as u64;
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                    Err(e) => return Err(wrap_err("read", &self.path, e)),
                }
            }
            Ok(n)
        })
    }

    fn seek(&self, pos: SeekFrom) -> Result<i64, Error> {
        self.with("seek", |mut file| {
            file.seek(pos)
                .map(|n| n as i64)
                .map_err(|e| wrap_err("seek", &self.path, e))
        })
    }

    fn write(&self, p: &[u8]) -> Result<usize, Error> {
        self.with("write", |mut file| {
            let mut n = 0;
            while n < p.len() {
                match file.write(&p[n..]) {
                    Ok(0) => return Err(errors::ERR_SHORT_WRITE.clone()),
                    Ok(m) => n += m,
                    Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                    Err(e) => return Err(wrap_err("write", &self.path, e)),
                }
            }
            Ok(n)
        })
    }

    fn write_at(&self, p: &[u8], off: i64) -> Result<usize, Error> {
        if self.append {
            return Err(errors::new(
                "os: invalid use of WriteAt on file opened with O_APPEND",
            ));
        }
        if off < 0 {
            return Err(path_error(
                "writeat",
                &self.path,
                errors::new("negative offset"),
            ));
        }
        self.with("write", |file| {
            let mut n = 0;
            let mut off = off as u64;
            while n < p.len() {
                match file.write_at(&p[n..], off) {
                    Ok(0) => return Err(errors::ERR_SHORT_WRITE.clone()),
                    Ok(m) => {
                        n += m;
                        off += m as u64;
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                    Err(e) => return Err(wrap_err("write", &self.path, e)),
                }
            }
            Ok(n)
        })
    }

    fn truncate(&self, size: i64) -> Result<(), Error> {
        self.with("truncate", |file| {
            file.set_len(size as u64)
                .map_err(|e| wrap_err("truncate", &self.path, e))
        })
    }

    fn sync(&self) -> Result<(), Error> {
        self.with("sync", |file| {
            file.sync_all().map_err(|e| wrap_err("sync", &self.path, e))
        })
    }
}

/// basicFileInfo implements the fs.FileInfo interface on top of an os.FileInfo.
#[derive(Debug, Clone)]
pub(crate) struct BasicFileInfo(pub(crate) OsFileInfo);

impl FileInfo for BasicFileInfo {
    fn is_symlink(&self) -> bool {
        // Must use basicFileInfo.Mode() because it may apply magic.
        self.mode() & MODE_SYMLINK != FileMode(0)
    }

    fn is_regular(&self) -> bool {
        // Must use basicFileInfo.Mode() because it may apply magic.
        self.mode() & MODE_TYPE == FileMode(0)
    }

    fn name(&self) -> &str {
        &self.0.name
    }
    fn size(&self) -> i64 {
        self.0.size()
    }
    fn mod_time(&self) -> Time {
        self.0.mod_time()
    }
    fn is_dir(&self) -> bool {
        self.0.is_dir()
    }
    fn sys(&self) -> Option<&dyn Any> {
        Some(self.0.sys())
    }

    // basicfs_fileinfo_unix.go

    fn mode(&self) -> FileMode {
        BasicFileInfo::mode(self)
    }
    fn owner(&self) -> i64 {
        BasicFileInfo::owner(self)
    }
    fn group(&self) -> i64 {
        BasicFileInfo::group(self)
    }
}

/// longFilenameSupport adds the necessary prefix to the path to enable long
/// filename support on windows if necessary.
/// This does NOT check the current system, i.e. will also take effect on unix paths.
pub(crate) fn long_filename_support(path: &str) -> String {
    if filepath::is_abs(path) && !path.starts_with("\\\\") {
        return format!("\\\\?\\{path}");
    }
    path.to_string()
}

#[derive(Clone, Debug)]
pub struct WatchEventOutsideRootError {
    msg: String,
}

impl fmt::Display for WatchEventOutsideRootError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.msg)
    }
}

impl ErrorValue for WatchEventOutsideRootError {}
