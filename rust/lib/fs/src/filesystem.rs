// Conversion of lib/fs/filesystem.go.

use std::any::Any;
use std::fmt;
use std::io::SeekFrom;
use std::ops::{BitAnd, BitAndAssign, BitOr, BitOrAssign, Not};
use std::sync::{Arc, LazyLock};

use go::chan::Receiver;
use go::context::Context;
use go::errors::{self, Error};
use go::time::Time;
use ignoreresult::R;
use protocol::{PlatformData, Xattr};

use crate::casefs::OptionDetectCaseConflicts;
use crate::errorfs::ErrorFilesystem;
use crate::logfs::new_log_filesystem;
use crate::mtimefs::OptionMtime;
use crate::types::{FILESYSTEM_FACTORIES, FilesystemType};
use crate::util::is_parent;
use crate::walkfs::{WalkFunc, new_walk_filesystem};

pub trait XattrFilter: Send + Sync {
    fn permit(&self, name: &str) -> bool;
    fn get_max_single_entry_size(&self) -> i64;
    fn get_max_total_size(&self) -> i64;
}

/// The Filesystem interface abstracts access to the file system.
///
/// `lchown` takes uid/gid as strings; numeric on POSIX, SID on Windows, like
/// in os/user package. `watch`: if setup fails, returns an error, and if
/// afterwards a fatal (!) error occurs, sends that error on the channel.
/// Afterwards this watch can be considered stopped.
pub trait Filesystem: Any + Send + Sync {
    fn chmod(&self, name: &str, mode: FileMode) -> Result<(), Error>;
    fn lchown(&self, name: &str, uid: &str, gid: &str) -> Result<(), Error>;
    fn chtimes(&self, name: &str, atime: Time, mtime: Time) -> Result<(), Error>;
    fn create(&self, name: &str) -> Result<Arc<dyn File>, Error>;
    fn create_symlink(&self, target: &str, name: &str) -> Result<(), Error>;
    fn dir_names(&self, name: &str) -> Result<Vec<String>, Error>;
    fn lstat(&self, name: &str) -> Result<Arc<dyn FileInfo>, Error>;
    fn mkdir(&self, name: &str, perm: FileMode) -> Result<(), Error>;
    fn mkdir_all(&self, name: &str, perm: FileMode) -> Result<(), Error>;
    fn open(&self, name: &str) -> Result<Arc<dyn File>, Error>;
    fn open_file(&self, name: &str, flags: i64, mode: FileMode) -> Result<Arc<dyn File>, Error>;
    fn read_symlink(&self, name: &str) -> Result<String, Error>;
    fn remove(&self, name: &str) -> Result<(), Error>;
    fn remove_all(&self, name: &str) -> Result<(), Error>;
    fn rename(&self, oldname: &str, newname: &str) -> Result<(), Error>;
    fn stat(&self, name: &str) -> Result<Arc<dyn FileInfo>, Error>;
    fn walk(&self, name: &str, walk_fn: &mut WalkFunc<'_>) -> Result<(), Error>;
    /// Unlike Go, where the channels are never closed, both channels
    /// disconnect when the watch ends: after its one error was received, or
    /// once `ctx` is done. A receive error means "stopped", never an event.
    fn watch(
        &self,
        path: &str,
        ignore: Arc<dyn Matcher>,
        ctx: &Context,
        ignore_perms: bool,
    ) -> Result<(Receiver<Event>, Receiver<Error>), Error>;
    fn hide(&self, name: &str) -> Result<(), Error>;
    fn unhide(&self, name: &str) -> Result<(), Error>;
    fn glob(&self, pattern: &str) -> Result<Vec<String>, Error>;
    fn roots(&self) -> Result<Vec<String>, Error>;
    fn usage(&self, name: &str) -> Result<Usage, Error>;
    fn type_(&self) -> FilesystemType;
    fn uri(&self) -> String;
    fn options(&self) -> Vec<Arc<dyn crate::Option>>;
    fn same_file(&self, fi1: &dyn FileInfo, fi2: &dyn FileInfo) -> bool;
    fn platform_data(
        &self,
        name: &str,
        with_ownership: bool,
        with_xattrs: bool,
        xattr_filter: &dyn XattrFilter,
    ) -> Result<PlatformData, Error>;
    fn get_xattr(&self, name: &str, xattr_filter: &dyn XattrFilter) -> Result<Vec<Xattr>, Error>;
    fn set_xattr(
        &self,
        path: &str,
        xattrs: &[Xattr],
        xattr_filter: &dyn XattrFilter,
    ) -> Result<(), Error>;

    /// Go's unexported `wrappingFilesystem` interface: the filesystem this one
    /// wraps, used for unwrapping things. `None` for a filesystem that wraps
    /// nothing (Go: does not implement the interface, or returns false).
    #[doc(hidden)]
    fn underlying(&self) -> Option<Arc<dyn Filesystem>> {
        None
    }
}

/// The File interface abstracts access to a regular file, being a somewhat
/// smaller interface than os.File
///
/// Go's `io.Closer`, `io.Reader`, `io.ReaderAt`, `io.Seeker`, `io.Writer`
/// and `io.WriterAt` are the methods `close` to `write_at`. A read at the
/// end of the file is `Err(EOF)`, as in Go.
pub trait File: Any + Send + Sync {
    fn close(&self) -> Result<(), Error>;
    fn read(&self, p: &mut [u8]) -> Result<usize, Error>;
    fn read_at(&self, p: &mut [u8], off: i64) -> Result<usize, Error>;
    fn seek(&self, pos: SeekFrom) -> Result<i64, Error>;
    fn write(&self, p: &[u8]) -> Result<usize, Error>;
    fn write_at(&self, p: &[u8], off: i64) -> Result<usize, Error>;
    fn name(&self) -> String;
    fn truncate(&self, size: i64) -> Result<(), Error>;
    fn stat(&self) -> Result<Arc<dyn FileInfo>, Error>;
    fn sync(&self) -> Result<(), Error>;

    /// Go's `interface{ unwrap() File }`, used by copyRange to unwrap to the
    /// real file.
    #[doc(hidden)]
    fn unwrap(&self) -> Option<Arc<dyn File>> {
        None
    }
}

impl fmt::Debug for dyn File {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "File({:?})", self.name())
    }
}

/// Go's `io.Reader` view of a [File]: `EOF` becomes `Ok(0)`.
impl std::io::Read for &dyn File {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        match File::read(*self, buf) {
            Ok(n) => Ok(n),
            Err(e) if e == *errors::EOF => Ok(0),
            Err(e) => Err(e.into()),
        }
    }
}

/// Go's `io.Writer` view of a [File].
impl std::io::Write for &dyn File {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        File::write(*self, buf).map_err(Into::into)
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Go's `io.Seeker` view of a [File].
impl std::io::Seek for &dyn File {
    fn seek(&mut self, pos: SeekFrom) -> std::io::Result<u64> {
        File::seek(*self, pos).map(|n| n as u64).map_err(Into::into)
    }
}

/// The FileInfo interface is almost the same as os.FileInfo, but with the
/// Sys method removed (as we don't want to expose whatever is underlying)
/// and with a couple of convenience methods added.
pub trait FileInfo: Any + Send + Sync + fmt::Debug {
    // Standard things present in os.FileInfo
    fn name(&self) -> &str;
    fn mode(&self) -> FileMode;
    fn size(&self) -> i64;
    fn mod_time(&self) -> Time;
    fn is_dir(&self) -> bool;
    fn sys(&self) -> Option<&dyn Any>;
    // Extensions
    fn is_regular(&self) -> bool;
    fn is_symlink(&self) -> bool;
    fn owner(&self) -> i64;
    fn group(&self) -> i64;
}

/// FileMode is similar to os.FileMode
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct FileMode(pub u32);

// The bits of Go's os.FileMode.
pub(crate) const OS_MODE_DIR: u32 = 1 << 31;
pub(crate) const OS_MODE_SYMLINK: u32 = 1 << 27;
pub(crate) const OS_MODE_DEVICE: u32 = 1 << 26;
pub(crate) const OS_MODE_NAMED_PIPE: u32 = 1 << 25;
pub(crate) const OS_MODE_SOCKET: u32 = 1 << 24;
pub(crate) const OS_MODE_SETUID: u32 = 1 << 23;
pub(crate) const OS_MODE_SETGID: u32 = 1 << 22;
pub(crate) const OS_MODE_CHAR_DEVICE: u32 = 1 << 21;
pub(crate) const OS_MODE_STICKY: u32 = 1 << 20;
pub(crate) const OS_MODE_IRREGULAR: u32 = 1 << 19;
pub(crate) const OS_MODE_TYPE: u32 = OS_MODE_DIR
    | OS_MODE_SYMLINK
    | OS_MODE_NAMED_PIPE
    | OS_MODE_SOCKET
    | OS_MODE_DEVICE
    | OS_MODE_CHAR_DEVICE
    | OS_MODE_IRREGULAR;
pub(crate) const OS_MODE_PERM: u32 = 0o777;

impl FileMode {
    /// Go's `FileMode.IsDir`.
    pub fn is_dir(self) -> bool {
        self.0 & OS_MODE_DIR != 0
    }
    /// Go's `FileMode.IsRegular`.
    pub fn is_regular(self) -> bool {
        self.0 & OS_MODE_TYPE == 0
    }
    /// Go's `FileMode.Perm`.
    pub fn perm(self) -> FileMode {
        FileMode(self.0 & OS_MODE_PERM)
    }
}

/// Go's `os.FileMode(fm).String()`.
impl fmt::Display for FileMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        const STR: &[u8] = b"dalTLDpSugct?";
        let m = self.0;
        let mut buf = String::with_capacity(32);
        for (i, c) in STR.iter().enumerate() {
            if m & (1 << (32 - 1 - i)) != 0 {
                buf.push(*c as char);
            }
        }
        if buf.is_empty() {
            buf.push('-');
        }
        const RWX: &[u8] = b"rwxrwxrwx";
        for (i, c) in RWX.iter().enumerate() {
            if m & (1 << (9 - 1 - i)) != 0 {
                buf.push(*c as char);
            } else {
                buf.push('-');
            }
        }
        f.write_str(&buf)
    }
}

impl BitAnd for FileMode {
    type Output = FileMode;
    fn bitand(self, rhs: FileMode) -> FileMode {
        FileMode(self.0 & rhs.0)
    }
}

impl BitOr for FileMode {
    type Output = FileMode;
    fn bitor(self, rhs: FileMode) -> FileMode {
        FileMode(self.0 | rhs.0)
    }
}

impl BitAndAssign for FileMode {
    fn bitand_assign(&mut self, rhs: FileMode) {
        self.0 &= rhs.0;
    }
}

impl BitOrAssign for FileMode {
    fn bitor_assign(&mut self, rhs: FileMode) {
        self.0 |= rhs.0;
    }
}

impl Not for FileMode {
    type Output = FileMode;
    fn not(self) -> FileMode {
        FileMode(!self.0)
    }
}

/// Usage represents filesystem space usage
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Usage {
    pub free: u64,
    pub total: u64,
}

impl fmt::Display for Usage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{{{} {}}}", self.free, self.total)
    }
}

/// Go's `Match(name string) ignoreresult.R` is `match_` (`match` is a keyword).
pub trait Matcher: Send + Sync {
    fn match_(&self, name: &str) -> R;
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub struct Event {
    pub name: String,
    pub type_: EventType,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct EventType(pub i64);

pub const NON_REMOVE: EventType = EventType(1);
pub const REMOVE: EventType = EventType(2);
pub const MIXED: EventType = EventType(3); // Should probably not be necessary to be used in filesystem interface implementation

impl EventType {
    /// Merge returns Mixed, except if evType and other are the same and not Mixed.
    pub fn merge(self, other: EventType) -> EventType {
        EventType(self.0 | other.0)
    }
}

impl fmt::Display for EventType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match *self {
            NON_REMOVE => f.write_str("non-remove"),
            REMOVE => f.write_str("remove"),
            MIXED => f.write_str("mixed"),
            _ => panic!("bug: Unknown event type"),
        }
    }
}

pub static ERR_WATCH_NOT_SUPPORTED: LazyLock<Error> =
    LazyLock::new(|| errors::new("watching is not supported"));
pub static ERR_XATTRS_NOT_SUPPORTED: LazyLock<Error> =
    LazyLock::new(|| errors::new("extended attributes are not supported on this platform"));

// Equivalents from os package.

pub const MODE_PERM: FileMode = FileMode(OS_MODE_PERM);
pub const MODE_SETGID: FileMode = FileMode(OS_MODE_SETGID);
pub const MODE_SETUID: FileMode = FileMode(OS_MODE_SETUID);
pub const MODE_STICKY: FileMode = FileMode(OS_MODE_STICKY);
pub const MODE_SYMLINK: FileMode = FileMode(OS_MODE_SYMLINK);
pub const MODE_TYPE: FileMode = FileMode(OS_MODE_TYPE);
pub const PATH_SEPARATOR: char = '/';
pub const OPT_APPEND: i64 = libc::O_APPEND as i64;
pub const OPT_CREATE: i64 = libc::O_CREAT as i64;
pub const OPT_EXCLUSIVE: i64 = libc::O_EXCL as i64;
pub const OPT_READ_ONLY: i64 = libc::O_RDONLY as i64;
pub const OPT_READ_WRITE: i64 = libc::O_RDWR as i64;
pub const OPT_SYNC: i64 = libc::O_SYNC as i64;
pub const OPT_TRUNCATE: i64 = libc::O_TRUNC as i64;
pub const OPT_WRITE_ONLY: i64 = libc::O_WRONLY as i64;
pub const OPT_FOLLOW: i64 = 1 << (64 - 2);

// Go's init check that OptFollow doesn't clash with any other flag.
const _: () = {
    let flags = OPT_APPEND
        | OPT_CREATE
        | OPT_EXCLUSIVE
        | OPT_READ_ONLY
        | OPT_READ_WRITE
        | OPT_SYNC
        | OPT_TRUNCATE
        | OPT_WRITE_ONLY;
    assert!(flags & OPT_FOLLOW == 0, "bug: flag clash");
};

/// SkipDir is used as a return value from WalkFuncs to indicate that
/// the directory named in the call is to be skipped. It is not returned
/// as an error by any function.
pub use go::filepath::SKIP_DIR;

pub fn is_exist(err: &Error) -> bool {
    errors::is(err, &ERR_EXIST)
}

/// ErrExist is the equivalent of os.ErrExist
pub use go::errors::ERR_EXIST;

/// IsNotExist is the equivalent of os.IsNotExist
pub fn is_not_exist(err: &Error) -> bool {
    errors::is(err, &ERR_NOT_EXIST)
}

/// ErrNotExist is the equivalent of os.ErrNotExist
pub use go::errors::ERR_NOT_EXIST;

/// IsPermission is the equivalent of os.IsPermission
pub fn is_permission(err: &Error) -> bool {
    errors::is(err, &errors::ERR_PERMISSION)
}

/// IsPathSeparator is the equivalent of os.IsPathSeparator
pub use go::filepath::is_path_separator;

/// Go's `NewFilesystem(fsType, uri, opts...)`.
pub fn new_filesystem(
    fs_type: &FilesystemType,
    uri: &str,
    opts: &[Arc<dyn crate::Option>],
) -> Arc<dyn Filesystem> {
    let mut case_opt: Option<Arc<dyn crate::Option>> = None;
    let mut mtime_opt: Option<Arc<dyn crate::Option>> = None;
    let mut rest: Vec<Arc<dyn crate::Option>> = Vec::with_capacity(opts.len());
    for opt in opts {
        if case_opt.is_some() && mtime_opt.is_some() {
            break;
        }
        let any: &dyn Any = &**opt;
        if any.is::<OptionDetectCaseConflicts>() {
            case_opt = Some(opt.clone());
        } else if any.is::<OptionMtime>() {
            mtime_opt = Some(opt.clone());
        } else {
            rest.push(opt.clone());
        }
    }
    let opts = rest;

    // Construct file system using the registered factory function
    let fs_factory = FILESYSTEM_FACTORIES
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(fs_type)
        .cloned();
    let res = match fs_factory {
        Some(fs_factory) => fs_factory(uri, &opts),
        None => Err(errors::new(format!(
            "File system type '{fs_type}' not recognized"
        ))),
    };

    let mut fs: Arc<dyn Filesystem> = match res {
        Ok(fs) => fs,
        Err(err) => Arc::new(ErrorFilesystem {
            fs_type: fs_type.clone(),
            uri: uri.to_string(),
            err,
        }),
    };

    // mtime handling should happen inside walking, as filesystem calls while
    // walking should be mtime-resolved too
    if let Some(mtime_opt) = &mtime_opt {
        fs = mtime_opt.apply(fs);
    }

    let mut layers_above_walk_filesystem = 0;
    if case_opt.is_some() {
        // DirNames calls made to check the case of a name will also be
        // attributed to the calling function.
        layers_above_walk_filesystem += 1;
    }
    let l = slogutil::adapter(Some(&slogutil::logger(None)));
    if l.should_debug("walkfs") {
        // A walkFilesystem is not a layer to skip, it embeds the underlying
        // filesystem, passing calls directly trough. Except for calls made
        // during walking, however those are truly originating in the walk
        // filesystem.
        fs = new_walk_filesystem(Arc::new(new_log_filesystem(
            fs,
            layers_above_walk_filesystem,
        )));
    } else if l.should_debug("fs") {
        fs = Arc::new(new_log_filesystem(
            new_walk_filesystem(fs),
            layers_above_walk_filesystem,
        ));
    } else {
        fs = new_walk_filesystem(fs);
    }

    // Case handling is at the outermost layer to resolve all input names.
    // Reason being is that the only names/paths that are potentially "wrong"
    // come from outside the fs package. Any paths that result from filesystem
    // operations itself already have the correct case. Thus there's e.g. no
    // point to check the case on all the stating the walk filesystem does, it
    // just adds overhead.
    if let Some(case_opt) = &case_opt {
        fs = case_opt.apply(fs);
    }

    fs
}

// fs cannot import config or versioner, so we hard code .stfolder
// (config.DefaultMarkerName) and .stversions (versioner.DefaultPath)
const INTERNALS: &[&str] = &[".stfolder", ".stignore", ".stversions"];

/// IsInternal returns true if the file, as a path relative to the folder
/// root, represents an internal file that should always be ignored. The file
/// path must be clean (i.e., in canonical shortest form).
pub fn is_internal(file: &str) -> bool {
    for internal in INTERNALS {
        if file == *internal {
            return true;
        }
        if is_parent(file, internal) {
            return true;
        }
    }
    false
}

pub(crate) static ERR_PATH_INVALID: LazyLock<Error> =
    LazyLock::new(|| errors::new("path is invalid"));
pub(crate) static ERR_PATH_TRAVERSING_UPWARDS: LazyLock<Error> =
    LazyLock::new(|| errors::new("relative path traversing upwards (starting with ..)"));

/// Canonicalize checks that the file path is valid and returns it in the "canonical" form:
/// - /foo/bar -> foo/bar
/// - / -> "."
pub fn canonicalize(file: &str) -> Result<String, Error> {
    const PATH_SEP: &str = "/";

    if file.starts_with("//") {
        // The relative path may pretend to be an absolute path within
        // the root, but the double path separator on Windows implies
        // something else and is out of spec.
        return Err(ERR_PATH_INVALID.clone());
    }

    // The relative path should be clean from internal dotdots and similar
    // funkiness.
    let file = go::filepath::clean(file);

    // It is not acceptable to attempt to traverse upwards.
    if file == ".." {
        return Err(ERR_PATH_TRAVERSING_UPWARDS.clone());
    }
    if file.starts_with("../") {
        return Err(ERR_PATH_TRAVERSING_UPWARDS.clone());
    }

    if file.starts_with(PATH_SEP) {
        if file == PATH_SEP {
            return Ok(".".to_string());
        }
        return Ok(file[1..].to_string());
    }

    Ok(file)
}

/// unwrapFilesystem removes "wrapping" filesystems to expose the filesystem of the requested wrapper type T, if it exists.
pub(crate) fn unwrap_filesystem<T: Filesystem>(fs: &Arc<dyn Filesystem>) -> Option<Arc<T>> {
    let mut fs = fs.clone();
    loop {
        let any: Arc<dyn Any + Send + Sync> = fs.clone();
        if let Ok(unwrapped) = any.downcast::<T>() {
            return Some(unwrapped);
        }
        fs = fs.underlying()?;
    }
}

/// WriteFile writes data to the named file, creating it if necessary.
/// If the file does not exist, WriteFile creates it with permissions perm (before umask);
/// otherwise WriteFile truncates it before writing, without changing permissions.
/// Since Writefile requires multiple system calls to complete, a failure mid-operation
/// can leave the file in a partially written state.
pub fn write_file(
    fs: &dyn Filesystem,
    name: &str,
    data: &[u8],
    perm: FileMode,
) -> Result<(), Error> {
    let f = fs.open_file(name, OPT_WRITE_ONLY | OPT_CREATE | OPT_TRUNCATE, perm)?;
    let res = f.write(data).map(|_| ());
    let res1 = f.close();
    res.and(res1)
}
