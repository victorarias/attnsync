// Conversion of lib/fs/mtimefs.go.

use std::any::Any;
use std::fmt;
use std::io::SeekFrom;
use std::sync::{Arc, RwLock, Weak};

use go::chan::Receiver;
use go::context::Context;
use go::errors::Error;
use go::time::Time;
use protocol::{PlatformData, Xattr};

use crate::filesystem::{
    Event, File, FileInfo, FileMode, Filesystem, Matcher, Usage, XattrFilter, unwrap_filesystem,
};
use crate::folding::unicode_lowercase_normalized;
use crate::types::FilesystemType;
use crate::walkfs::WalkFunc;

/// The database is where we store the virtual mtimes
///
/// Go's unexported `database` interface, public here so other crates can
/// implement it.
pub trait Database: Send + Sync {
    fn get_mtime(&self, folder: &str, name: &str) -> (Time, Time);
    fn put_mtime(
        &self,
        folder: &str,
        name: &str,
        ondisk: Time,
        virtual_: Time,
    ) -> Result<(), Error>;
    fn delete_mtime(&self, folder: &str, name: &str) -> Result<(), Error>;
}

pub(crate) type ChtimesFn = Box<dyn Fn(&str, Time, Time) -> Result<(), Error> + Send + Sync>;

pub(crate) struct MtimeFS {
    filesystem: Arc<dyn Filesystem>,

    // for mocking it out in the tests
    pub(crate) chtimes: RwLock<ChtimesFn>,
    db: Arc<dyn Database>,
    folder_id: String,
    case_insensitive: bool,

    // A handle to this filesystem, for the files it opens (Go's `fs *mtimeFS`).
    self_: Weak<MtimeFS>,
}

/// Go's `func(*mtimeFS)`.
#[derive(Clone)]
pub struct MtimeFSOption(Arc<dyn Fn(&mut MtimeFS) + Send + Sync>);

pub fn with_case_insensitivity(v: bool) -> MtimeFSOption {
    MtimeFSOption(Arc::new(move |f: &mut MtimeFS| {
        f.case_insensitive = v;
    }))
}

pub(crate) struct OptionMtime {
    db: Arc<dyn Database>,
    folder_id: String,
    options: Vec<MtimeFSOption>,
}

/// NewMtimeOption makes any filesystem provide nanosecond mtime precision,
/// regardless of what shenanigans the underlying filesystem gets up to.
pub fn new_mtime_option(
    db: Arc<dyn Database>,
    folder_id: &str,
    options: &[MtimeFSOption],
) -> Arc<dyn crate::Option> {
    Arc::new(OptionMtime {
        db,
        folder_id: folder_id.to_string(),
        options: options.to_vec(),
    })
}

impl crate::Option for OptionMtime {
    fn apply(&self, fs: Arc<dyn Filesystem>) -> Arc<dyn Filesystem> {
        self.apply_(fs).into_arc()
    }
}

impl OptionMtime {
    pub(crate) fn apply_(&self, fs: Arc<dyn Filesystem>) -> MtimeFS {
        let chtimes_fs = fs.clone();
        let mut f = MtimeFS {
            filesystem: fs,
            chtimes: RwLock::new(Box::new(move |name, atime, mtime| {
                chtimes_fs.chtimes(name, atime, mtime)
            })),
            db: self.db.clone(),
            folder_id: self.folder_id.clone(),
            case_insensitive: false,
            self_: Weak::new(),
        };
        for opt in &self.options {
            (opt.0)(&mut f);
        }
        f
    }
}

impl fmt::Display for OptionMtime {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("mtime")
    }
}

impl MtimeFS {
    fn wrap_file(&self, fd: Arc<dyn File>) -> Arc<dyn File> {
        Arc::new(MtimeFile {
            file: fd,
            fs: self.handle(),
        })
    }

    /// The `*mtimeFS` a file keeps. Every MtimeFS a caller can reach is in an
    /// `Arc` made by [into_arc](MtimeFS::into_arc).
    fn handle(&self) -> Arc<MtimeFS> {
        self.self_.upgrade().expect("mtimeFS outside its Arc")
    }

    pub(crate) fn into_arc(self) -> Arc<MtimeFS> {
        Arc::new_cyclic(|w| MtimeFS {
            self_: w.clone(),
            ..self
        })
    }

    fn save(&self, name: &str, ondisk: Time, virtual_: Time) {
        let name = if self.case_insensitive {
            unicode_lowercase_normalized(name)
        } else {
            name.to_string()
        };

        if ondisk.equal(&virtual_) {
            // If the virtual time and the real on disk time are equal we don't
            // need to store anything.
            let _ = self.db.delete_mtime(&self.folder_id, &name);
            return;
        }

        let _ = self.db.put_mtime(&self.folder_id, &name, ondisk, virtual_);
    }

    fn load(&self, name: &str) -> (Time, Time) {
        let name = if self.case_insensitive {
            unicode_lowercase_normalized(name)
        } else {
            name.to_string()
        };

        self.db.get_mtime(&self.folder_id, &name)
    }
}

impl Filesystem for MtimeFS {
    fn chtimes(&self, name: &str, atime: Time, mtime: Time) -> Result<(), Error> {
        // Do a normal Chtimes call, don't care if it succeeds or not.
        let _ = (self.chtimes.read().unwrap_or_else(|e| e.into_inner()))(name, atime, mtime);

        // Stat the file to see what happened. Here we *do* return an error,
        // because it might be "does not exist" or similar.
        let info = self.filesystem.lstat(name)?;

        self.save(name, info.mod_time(), mtime);
        Ok(())
    }

    fn stat(&self, name: &str) -> Result<Arc<dyn FileInfo>, Error> {
        let mut info = self.filesystem.stat(name)?;

        let (ondisk, virtual_) = self.load(name);
        if ondisk.equal(&info.mod_time()) {
            info = Arc::new(MtimeFileInfo {
                file_info: info,
                mtime: virtual_,
            });
        }

        Ok(info)
    }

    fn lstat(&self, name: &str) -> Result<Arc<dyn FileInfo>, Error> {
        let mut info = self.filesystem.lstat(name)?;

        let (ondisk, virtual_) = self.load(name);
        if ondisk.equal(&info.mod_time()) {
            info = Arc::new(MtimeFileInfo {
                file_info: info,
                mtime: virtual_,
            });
        }

        Ok(info)
    }

    fn create(&self, name: &str) -> Result<Arc<dyn File>, Error> {
        let fd = self.filesystem.create(name)?;
        Ok(self.wrap_file(fd))
    }

    fn open(&self, name: &str) -> Result<Arc<dyn File>, Error> {
        let fd = self.filesystem.open(name)?;
        Ok(self.wrap_file(fd))
    }

    fn open_file(&self, name: &str, flags: i64, mode: FileMode) -> Result<Arc<dyn File>, Error> {
        let fd = self.filesystem.open_file(name, flags, mode)?;
        Ok(self.wrap_file(fd))
    }

    fn underlying(&self) -> Option<Arc<dyn Filesystem>> {
        Some(self.filesystem.clone())
    }

    fn chmod(&self, name: &str, mode: FileMode) -> Result<(), Error> {
        self.filesystem.chmod(name, mode)
    }

    fn lchown(&self, name: &str, uid: &str, gid: &str) -> Result<(), Error> {
        self.filesystem.lchown(name, uid, gid)
    }

    fn create_symlink(&self, target: &str, name: &str) -> Result<(), Error> {
        self.filesystem.create_symlink(target, name)
    }

    fn dir_names(&self, name: &str) -> Result<Vec<String>, Error> {
        self.filesystem.dir_names(name)
    }

    fn mkdir(&self, name: &str, perm: FileMode) -> Result<(), Error> {
        self.filesystem.mkdir(name, perm)
    }

    fn mkdir_all(&self, name: &str, perm: FileMode) -> Result<(), Error> {
        self.filesystem.mkdir_all(name, perm)
    }

    fn read_symlink(&self, name: &str) -> Result<String, Error> {
        self.filesystem.read_symlink(name)
    }

    fn remove(&self, name: &str) -> Result<(), Error> {
        self.filesystem.remove(name)
    }

    fn remove_all(&self, name: &str) -> Result<(), Error> {
        self.filesystem.remove_all(name)
    }

    fn rename(&self, oldname: &str, newname: &str) -> Result<(), Error> {
        self.filesystem.rename(oldname, newname)
    }

    fn walk(&self, name: &str, walk_fn: &mut WalkFunc<'_>) -> Result<(), Error> {
        self.filesystem.walk(name, walk_fn)
    }

    fn watch(
        &self,
        path: &str,
        ignore: Arc<dyn Matcher>,
        ctx: &Context,
        ignore_perms: bool,
    ) -> Result<(Receiver<Event>, Receiver<Error>), Error> {
        self.filesystem.watch(path, ignore, ctx, ignore_perms)
    }

    fn hide(&self, name: &str) -> Result<(), Error> {
        self.filesystem.hide(name)
    }

    fn unhide(&self, name: &str) -> Result<(), Error> {
        self.filesystem.unhide(name)
    }

    fn glob(&self, pattern: &str) -> Result<Vec<String>, Error> {
        self.filesystem.glob(pattern)
    }

    fn roots(&self) -> Result<Vec<String>, Error> {
        self.filesystem.roots()
    }

    fn usage(&self, name: &str) -> Result<Usage, Error> {
        self.filesystem.usage(name)
    }

    fn type_(&self) -> FilesystemType {
        self.filesystem.type_()
    }

    fn uri(&self) -> String {
        self.filesystem.uri()
    }

    fn options(&self) -> Vec<Arc<dyn crate::Option>> {
        self.filesystem.options()
    }

    fn same_file(&self, fi1: &dyn FileInfo, fi2: &dyn FileInfo) -> bool {
        self.filesystem.same_file(fi1, fi2)
    }

    fn platform_data(
        &self,
        name: &str,
        with_ownership: bool,
        with_xattrs: bool,
        xattr_filter: &dyn XattrFilter,
    ) -> Result<PlatformData, Error> {
        self.filesystem
            .platform_data(name, with_ownership, with_xattrs, xattr_filter)
    }

    fn get_xattr(&self, name: &str, xattr_filter: &dyn XattrFilter) -> Result<Vec<Xattr>, Error> {
        self.filesystem.get_xattr(name, xattr_filter)
    }

    fn set_xattr(
        &self,
        path: &str,
        xattrs: &[Xattr],
        xattr_filter: &dyn XattrFilter,
    ) -> Result<(), Error> {
        self.filesystem.set_xattr(path, xattrs, xattr_filter)
    }
}

// The mtimeFileInfo is an os.FileInfo that lies about the ModTime().

#[derive(Debug)]
struct MtimeFileInfo {
    file_info: Arc<dyn FileInfo>,

    mtime: Time,
}

impl FileInfo for MtimeFileInfo {
    fn mod_time(&self) -> Time {
        self.mtime
    }

    fn name(&self) -> &str {
        self.file_info.name()
    }
    fn mode(&self) -> FileMode {
        self.file_info.mode()
    }
    fn size(&self) -> i64 {
        self.file_info.size()
    }
    fn is_dir(&self) -> bool {
        self.file_info.is_dir()
    }
    fn sys(&self) -> Option<&dyn Any> {
        self.file_info.sys()
    }
    fn is_regular(&self) -> bool {
        self.file_info.is_regular()
    }
    fn is_symlink(&self) -> bool {
        self.file_info.is_symlink()
    }
    fn owner(&self) -> i64 {
        self.file_info.owner()
    }
    fn group(&self) -> i64 {
        self.file_info.group()
    }
}

struct MtimeFile {
    file: Arc<dyn File>,

    fs: Arc<MtimeFS>,
}

impl File for MtimeFile {
    fn stat(&self) -> Result<Arc<dyn FileInfo>, Error> {
        let mut info = self.file.stat()?;

        let (ondisk, virtual_) = self.fs.load(&self.name());
        if ondisk.equal(&info.mod_time()) {
            info = Arc::new(MtimeFileInfo {
                file_info: info,
                mtime: virtual_,
            });
        }

        Ok(info)
    }

    // Used by copyRange to unwrap to the real file and access SyscallConn
    fn unwrap(&self) -> Option<Arc<dyn File>> {
        Some(self.file.clone())
    }

    fn close(&self) -> Result<(), Error> {
        self.file.close()
    }
    fn read(&self, p: &mut [u8]) -> Result<usize, Error> {
        self.file.read(p)
    }
    fn read_at(&self, p: &mut [u8], off: i64) -> Result<usize, Error> {
        self.file.read_at(p, off)
    }
    fn seek(&self, pos: SeekFrom) -> Result<i64, Error> {
        self.file.seek(pos)
    }
    fn write(&self, p: &[u8]) -> Result<usize, Error> {
        self.file.write(p)
    }
    fn write_at(&self, p: &[u8], off: i64) -> Result<usize, Error> {
        self.file.write_at(p, off)
    }
    fn name(&self) -> String {
        self.file.name()
    }
    fn truncate(&self, size: i64) -> Result<(), Error> {
        self.file.truncate(size)
    }
    fn sync(&self) -> Result<(), Error> {
        self.file.sync()
    }
}

pub fn get_mtime_mapping(fs: &Arc<dyn Filesystem>, file: &str) -> (Time, Time) {
    match unwrap_filesystem::<MtimeFS>(fs) {
        Some(mtime_fs) => mtime_fs.load(file),
        None => (Time::default(), Time::default()),
    }
}
