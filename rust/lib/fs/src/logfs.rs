// Conversion of lib/fs/logfs.go.

use std::panic::Location;
use std::sync::Arc;

use go::chan::Receiver;
use go::context::Context;
use go::errors::Error;
use go::time::Time;
use protocol::{PlatformData, Xattr};

use crate::filesystem::{Event, File, FileInfo, FileMode, Filesystem, Matcher, Usage, XattrFilter};
use crate::logger::logger;
use crate::types::FilesystemType;
use crate::walkfs::WalkFunc;

pub(crate) struct LogFilesystem {
    filesystem: Arc<dyn Filesystem>,

    // Number of filesystem layers on top of logFilesystem to skip when looking
    // for the true caller of the filesystem
    #[allow(dead_code)]
    layers: i64,
}

pub(crate) fn new_log_filesystem(fs: Arc<dyn Filesystem>, layers: i64) -> LogFilesystem {
    LogFilesystem {
        filesystem: fs,
        layers,
    }
}

impl LogFilesystem {
    /// Go's `runtime.Caller(fs.layers + 1)`: here the caller's location as
    /// `#[track_caller]` sees it (see NOTES.md).
    #[track_caller]
    fn get_caller(&self) -> String {
        let loc = Location::caller();
        format!("{}:{}", go::filepath::base(loc.file()), loc.line())
    }
}

/// Go's `%v` of an error value: `<nil>` when there is none.
fn fmt_err<T>(res: &Result<T, Error>) -> String {
    match res {
        Ok(_) => "<nil>".to_string(),
        Err(e) => e.to_string(),
    }
}

/// Go's `%v` of a result value that is nil on error.
fn fmt_ok<T>(res: &Result<T, Error>, f: impl Fn(&T) -> String) -> String {
    match res {
        Ok(v) => f(v),
        Err(_) => "<nil>".to_string(),
    }
}

fn fmt_file(res: &Result<Arc<dyn File>, Error>) -> String {
    fmt_ok(res, |f| format!("{{{}}}", f.name()))
}

impl Filesystem for LogFilesystem {
    #[track_caller]
    fn chmod(&self, name: &str, mode: FileMode) -> Result<(), Error> {
        let res = self.filesystem.chmod(name, mode);
        slogutil::adapter(Some(&logger(self))).debugln(&[
            &self.get_caller(),
            &self.filesystem.type_(),
            &self.filesystem.uri(),
            &"Chmod",
            &name,
            &mode,
            &fmt_err(&res),
        ]);
        res
    }

    #[track_caller]
    fn chtimes(&self, name: &str, atime: Time, mtime: Time) -> Result<(), Error> {
        let res = self.filesystem.chtimes(name, atime, mtime);
        slogutil::adapter(Some(&logger(self))).debugln(&[
            &self.get_caller(),
            &self.filesystem.type_(),
            &self.filesystem.uri(),
            &"Chtimes",
            &name,
            &atime,
            &mtime,
            &fmt_err(&res),
        ]);
        res
    }

    #[track_caller]
    fn create(&self, name: &str) -> Result<Arc<dyn File>, Error> {
        let res = self.filesystem.create(name);
        slogutil::adapter(Some(&logger(self))).debugln(&[
            &self.get_caller(),
            &self.filesystem.type_(),
            &self.filesystem.uri(),
            &"Create",
            &name,
            &fmt_file(&res),
            &fmt_err(&res),
        ]);
        res
    }

    #[track_caller]
    fn create_symlink(&self, target: &str, name: &str) -> Result<(), Error> {
        let res = self.filesystem.create_symlink(target, name);
        slogutil::adapter(Some(&logger(self))).debugln(&[
            &self.get_caller(),
            &self.filesystem.type_(),
            &self.filesystem.uri(),
            &"CreateSymlink",
            &target,
            &name,
            &fmt_err(&res),
        ]);
        res
    }

    #[track_caller]
    fn dir_names(&self, name: &str) -> Result<Vec<String>, Error> {
        let res = self.filesystem.dir_names(name);
        slogutil::adapter(Some(&logger(self))).debugln(&[
            &self.get_caller(),
            &self.filesystem.type_(),
            &self.filesystem.uri(),
            &"DirNames",
            &name,
            &fmt_ok(&res, |v| format!("{v:?}")),
            &fmt_err(&res),
        ]);
        res
    }

    #[track_caller]
    fn lstat(&self, name: &str) -> Result<Arc<dyn FileInfo>, Error> {
        let res = self.filesystem.lstat(name);
        slogutil::adapter(Some(&logger(self))).debugln(&[
            &self.get_caller(),
            &self.filesystem.type_(),
            &self.filesystem.uri(),
            &"Lstat",
            &name,
            &fmt_ok(&res, |v| format!("{v:?}")),
            &fmt_err(&res),
        ]);
        res
    }

    #[track_caller]
    fn mkdir(&self, name: &str, perm: FileMode) -> Result<(), Error> {
        let res = self.filesystem.mkdir(name, perm);
        slogutil::adapter(Some(&logger(self))).debugln(&[
            &self.get_caller(),
            &self.filesystem.type_(),
            &self.filesystem.uri(),
            &"Mkdir",
            &name,
            &perm,
            &fmt_err(&res),
        ]);
        res
    }

    #[track_caller]
    fn mkdir_all(&self, name: &str, perm: FileMode) -> Result<(), Error> {
        let res = self.filesystem.mkdir_all(name, perm);
        slogutil::adapter(Some(&logger(self))).debugln(&[
            &self.get_caller(),
            &self.filesystem.type_(),
            &self.filesystem.uri(),
            &"MkdirAll",
            &name,
            &perm,
            &fmt_err(&res),
        ]);
        res
    }

    #[track_caller]
    fn open(&self, name: &str) -> Result<Arc<dyn File>, Error> {
        let res = self.filesystem.open(name);
        slogutil::adapter(Some(&logger(self))).debugln(&[
            &self.get_caller(),
            &self.filesystem.type_(),
            &self.filesystem.uri(),
            &"Open",
            &name,
            &fmt_file(&res),
            &fmt_err(&res),
        ]);
        res
    }

    #[track_caller]
    fn open_file(&self, name: &str, flags: i64, mode: FileMode) -> Result<Arc<dyn File>, Error> {
        let res = self.filesystem.open_file(name, flags, mode);
        slogutil::adapter(Some(&logger(self))).debugln(&[
            &self.get_caller(),
            &self.filesystem.type_(),
            &self.filesystem.uri(),
            &"OpenFile",
            &name,
            &flags,
            &mode,
            &fmt_file(&res),
            &fmt_err(&res),
        ]);
        res
    }

    #[track_caller]
    fn read_symlink(&self, name: &str) -> Result<String, Error> {
        let res = self.filesystem.read_symlink(name);
        slogutil::adapter(Some(&logger(self))).debugln(&[
            &self.get_caller(),
            &self.filesystem.type_(),
            &self.filesystem.uri(),
            &"ReadSymlink",
            &name,
            &fmt_ok(&res, |v| v.clone()),
            &fmt_err(&res),
        ]);
        res
    }

    #[track_caller]
    fn remove(&self, name: &str) -> Result<(), Error> {
        let res = self.filesystem.remove(name);
        slogutil::adapter(Some(&logger(self))).debugln(&[
            &self.get_caller(),
            &self.filesystem.type_(),
            &self.filesystem.uri(),
            &"Remove",
            &name,
            &fmt_err(&res),
        ]);
        res
    }

    #[track_caller]
    fn remove_all(&self, name: &str) -> Result<(), Error> {
        let res = self.filesystem.remove_all(name);
        slogutil::adapter(Some(&logger(self))).debugln(&[
            &self.get_caller(),
            &self.filesystem.type_(),
            &self.filesystem.uri(),
            &"RemoveAll",
            &name,
            &fmt_err(&res),
        ]);
        res
    }

    #[track_caller]
    fn rename(&self, oldname: &str, newname: &str) -> Result<(), Error> {
        let res = self.filesystem.rename(oldname, newname);
        slogutil::adapter(Some(&logger(self))).debugln(&[
            &self.get_caller(),
            &self.filesystem.type_(),
            &self.filesystem.uri(),
            &"Rename",
            &oldname,
            &newname,
            &fmt_err(&res),
        ]);
        res
    }

    #[track_caller]
    fn stat(&self, name: &str) -> Result<Arc<dyn FileInfo>, Error> {
        let res = self.filesystem.stat(name);
        slogutil::adapter(Some(&logger(self))).debugln(&[
            &self.get_caller(),
            &self.filesystem.type_(),
            &self.filesystem.uri(),
            &"Stat",
            &name,
            &fmt_ok(&res, |v| format!("{v:?}")),
            &fmt_err(&res),
        ]);
        res
    }

    #[track_caller]
    fn walk(&self, name: &str, walk_fn: &mut WalkFunc<'_>) -> Result<(), Error> {
        let res = self.filesystem.walk(name, walk_fn);
        slogutil::adapter(Some(&logger(self))).debugln(&[
            &self.get_caller(),
            &self.filesystem.type_(),
            &self.filesystem.uri(),
            &"Walk",
            &name,
            &"walkFn",
            &fmt_err(&res),
        ]);
        res
    }

    #[track_caller]
    fn watch(
        &self,
        path: &str,
        ignore: Arc<dyn Matcher>,
        ctx: &Context,
        ignore_perms: bool,
    ) -> Result<(Receiver<Event>, Receiver<Error>), Error> {
        let res = self.filesystem.watch(path, ignore, ctx, ignore_perms);
        slogutil::adapter(Some(&logger(self))).debugln(&[
            &self.get_caller(),
            &self.filesystem.type_(),
            &self.filesystem.uri(),
            &"Watch",
            &path,
            &"ignore",
            &ignore_perms,
            &fmt_err(&res),
        ]);
        res
    }

    #[track_caller]
    fn hide(&self, name: &str) -> Result<(), Error> {
        let res = self.filesystem.hide(name);
        slogutil::adapter(Some(&logger(self))).debugln(&[
            &self.get_caller(),
            &self.filesystem.type_(),
            &self.filesystem.uri(),
            &"Hide",
            &name,
            &fmt_err(&res),
        ]);
        res
    }

    #[track_caller]
    fn unhide(&self, name: &str) -> Result<(), Error> {
        let res = self.filesystem.unhide(name);
        slogutil::adapter(Some(&logger(self))).debugln(&[
            &self.get_caller(),
            &self.filesystem.type_(),
            &self.filesystem.uri(),
            &"Unhide",
            &name,
            &fmt_err(&res),
        ]);
        res
    }

    #[track_caller]
    fn glob(&self, pattern: &str) -> Result<Vec<String>, Error> {
        let res = self.filesystem.glob(pattern);
        slogutil::adapter(Some(&logger(self))).debugln(&[
            &self.get_caller(),
            &self.filesystem.type_(),
            &self.filesystem.uri(),
            &"Glob",
            &pattern,
            &fmt_ok(&res, |v| format!("{v:?}")),
            &fmt_err(&res),
        ]);
        res
    }

    #[track_caller]
    fn roots(&self) -> Result<Vec<String>, Error> {
        let res = self.filesystem.roots();
        slogutil::adapter(Some(&logger(self))).debugln(&[
            &self.get_caller(),
            &self.filesystem.type_(),
            &self.filesystem.uri(),
            &"Roots",
            &fmt_ok(&res, |v| format!("{v:?}")),
            &fmt_err(&res),
        ]);
        res
    }

    #[track_caller]
    fn usage(&self, name: &str) -> Result<Usage, Error> {
        let res = self.filesystem.usage(name);
        slogutil::adapter(Some(&logger(self))).debugln(&[
            &self.get_caller(),
            &self.filesystem.type_(),
            &self.filesystem.uri(),
            &"Usage",
            &name,
            &fmt_ok(&res, |v| v.to_string()),
            &fmt_err(&res),
        ]);
        res
    }

    fn underlying(&self) -> Option<Arc<dyn Filesystem>> {
        Some(self.filesystem.clone())
    }

    fn lchown(&self, name: &str, uid: &str, gid: &str) -> Result<(), Error> {
        self.filesystem.lchown(name, uid, gid)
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
