// Conversion of lib/model/utils_test.go.
//
// TestOSWindowsRemove, TestOSWindowsRemoveAll and
// TestInWritableDirWindowsRename only run on Windows (they skip elsewhere)
// and are not converted (see NOTES.md).

use std::sync::Arc;

use go::chan::Receiver;
use go::context::Context;
use go::errors::{self, Error};
use go::slog::{self, Attr, Handler, Level, Record};
use go::time::Time;
use parking_lot::Mutex;
use protocol::{PlatformData, Xattr};

use crate::in_writable_dir;

#[test]
fn test_in_writeable_dir() {
    let fs = fs::new_filesystem(&fs::FILESYSTEM_TYPE_FAKE, &rand::string(32), &[]);

    let _ = fs.mkdir("testdata", fs::FileMode(0o700));
    let _ = fs.mkdir("testdata/rw", fs::FileMode(0o700));
    let _ = fs.mkdir("testdata/ro", fs::FileMode(0o500));

    let fs2 = fs.clone();
    let mut create = move |name: &str| -> Result<(), Error> {
        let fd = fs2.create(name)?;
        let _ = fd.close();
        Ok(())
    };
    let fs3 = fs.clone();
    let mut remove = move |name: &str| fs3.remove(name);

    // These should succeed

    let err = in_writable_dir(&mut create, &fs, "testdata/file", false);
    assert!(err.is_ok(), "testdata/file: {:?}", err);
    let err = in_writable_dir(&mut create, &fs, "testdata/rw/foo", false);
    assert!(err.is_ok(), "testdata/rw/foo: {:?}", err);
    let err = in_writable_dir(&mut remove, &fs, "testdata/rw/foo", false);
    assert!(err.is_ok(), "testdata/rw/foo: {:?}", err);

    let err = in_writable_dir(&mut create, &fs, "testdata/ro/foo", false);
    assert!(err.is_ok(), "testdata/ro/foo: {:?}", err);
    let err = in_writable_dir(&mut remove, &fs, "testdata/ro/foo", false);
    assert!(err.is_ok(), "testdata/ro/foo: {:?}", err);

    // These should not

    let err = in_writable_dir(&mut create, &fs, "testdata/nonexistent/foo", false);
    assert!(err.is_err(), "testdata/nonexistent/foo returned nil error");
    let err = in_writable_dir(&mut create, &fs, "testdata/file/foo", false);
    assert!(err.is_err(), "testdata/file/foo returned nil error");
}

/// Go's `restoreDeniedFilesystem`: embeds a filesystem and fails the
/// second Chmod. Its `fs::Filesystem` impl delegates every method to
/// `filesystem` except `chmod`.
pub(crate) struct RestoreDeniedFilesystem {
    pub(crate) filesystem: Arc<dyn fs::Filesystem>,
    pub(crate) chmods: Mutex<i64>,
}

impl fs::Filesystem for RestoreDeniedFilesystem {
    fn chmod(&self, path: &str, mode: fs::FileMode) -> Result<(), Error> {
        let mut chmods = self.chmods.lock();
        *chmods += 1;
        if *chmods == 2 {
            return Err(errors::new("restore denied"));
        }
        self.filesystem.chmod(path, mode)
    }

    fn lchown(&self, name: &str, uid: &str, gid: &str) -> Result<(), Error> {
        self.filesystem.lchown(name, uid, gid)
    }
    fn chtimes(&self, name: &str, atime: Time, mtime: Time) -> Result<(), Error> {
        self.filesystem.chtimes(name, atime, mtime)
    }
    fn create(&self, name: &str) -> Result<Arc<dyn fs::File>, Error> {
        self.filesystem.create(name)
    }
    fn create_symlink(&self, target: &str, name: &str) -> Result<(), Error> {
        self.filesystem.create_symlink(target, name)
    }
    fn dir_names(&self, name: &str) -> Result<Vec<String>, Error> {
        self.filesystem.dir_names(name)
    }
    fn lstat(&self, name: &str) -> Result<Arc<dyn fs::FileInfo>, Error> {
        self.filesystem.lstat(name)
    }
    fn mkdir(&self, name: &str, perm: fs::FileMode) -> Result<(), Error> {
        self.filesystem.mkdir(name, perm)
    }
    fn mkdir_all(&self, name: &str, perm: fs::FileMode) -> Result<(), Error> {
        self.filesystem.mkdir_all(name, perm)
    }
    fn open(&self, name: &str) -> Result<Arc<dyn fs::File>, Error> {
        self.filesystem.open(name)
    }
    fn open_file(
        &self,
        name: &str,
        flags: i64,
        mode: fs::FileMode,
    ) -> Result<Arc<dyn fs::File>, Error> {
        self.filesystem.open_file(name, flags, mode)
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
    fn stat(&self, name: &str) -> Result<Arc<dyn fs::FileInfo>, Error> {
        self.filesystem.stat(name)
    }
    fn walk(&self, name: &str, walk_fn: &mut fs::WalkFunc<'_>) -> Result<(), Error> {
        self.filesystem.walk(name, walk_fn)
    }
    fn watch(
        &self,
        path: &str,
        ignore: Arc<dyn fs::Matcher>,
        ctx: &Context,
        ignore_perms: bool,
    ) -> Result<(Receiver<fs::Event>, Receiver<Error>), Error> {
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
    fn usage(&self, name: &str) -> Result<fs::Usage, Error> {
        self.filesystem.usage(name)
    }
    fn type_(&self) -> fs::FilesystemType {
        self.filesystem.type_()
    }
    fn uri(&self) -> String {
        self.filesystem.uri()
    }
    fn options(&self) -> Vec<Arc<dyn fs::Option>> {
        self.filesystem.options()
    }
    fn same_file(&self, fi1: &dyn fs::FileInfo, fi2: &dyn fs::FileInfo) -> bool {
        self.filesystem.same_file(fi1, fi2)
    }
    fn platform_data(
        &self,
        name: &str,
        with_ownership: bool,
        with_xattrs: bool,
        xattr_filter: &dyn fs::XattrFilter,
    ) -> Result<PlatformData, Error> {
        self.filesystem
            .platform_data(name, with_ownership, with_xattrs, xattr_filter)
    }
    fn get_xattr(
        &self,
        name: &str,
        xattr_filter: &dyn fs::XattrFilter,
    ) -> Result<Vec<Xattr>, Error> {
        self.filesystem.get_xattr(name, xattr_filter)
    }
    fn set_xattr(
        &self,
        path: &str,
        xattrs: &[Xattr],
        xattr_filter: &dyn fs::XattrFilter,
    ) -> Result<(), Error> {
        self.filesystem.set_xattr(path, xattrs, xattr_filter)
    }
}

/// Stands in for Go's `slog.NewJSONHandler(&logs, nil)`, which `go::slog`
/// does not have: writes each record (Info and up) as a line of its
/// message and attributes into a shared buffer.
struct BufferHandler {
    logs: Arc<Mutex<String>>,
    attrs: Vec<Attr>,
}

impl Handler for BufferHandler {
    fn enabled(&self, _: &Context, level: Level) -> bool {
        level >= Level::INFO
    }
    fn handle(&self, _: &Context, record: Record) -> Result<(), Error> {
        let mut line = record.message.clone();
        for a in &self.attrs {
            line.push_str(&format!(" {a}"));
        }
        record.attrs(|a| {
            line.push_str(&format!(" {a}"));
            true
        });
        line.push('\n');
        self.logs.lock().push_str(&line);
        Ok(())
    }
    fn with_attrs(&self, attrs: Vec<Attr>) -> Arc<dyn Handler> {
        let mut all = self.attrs.clone();
        all.extend(attrs);
        Arc::new(BufferHandler {
            logs: self.logs.clone(),
            attrs: all,
        })
    }
    fn with_group(&self, _: &str) -> Arc<dyn Handler> {
        Arc::new(BufferHandler {
            logs: self.logs.clone(),
            attrs: self.attrs.clone(),
        })
    }
}

#[test]
fn test_writable_directory_restore_reports_through_its_filesystem_logger() {
    let logs = Arc::new(Mutex::new(String::new()));
    let logger = slog::Logger::new(Arc::new(BufferHandler {
        logs: logs.clone(),
        attrs: Vec::new(),
    }));
    let temp = tempfile::tempdir().expect("create temp dir");
    let filesystem = fs::new_filesystem(
        &fs::FILESYSTEM_TYPE_BASIC,
        temp.path().to_str().expect("temp dir path is UTF-8"),
        &[Arc::new(fs::OptionLogger { logger })],
    );
    if let Err(err) = filesystem.mkdir("locked", fs::FileMode(0o500)) {
        panic!("{}", err);
    }
    let failing: Arc<dyn fs::Filesystem> = Arc::new(RestoreDeniedFilesystem {
        filesystem,
        chmods: Mutex::new(0),
    });
    if let Err(err) = in_writable_dir(&mut |_: &str| Ok(()), &failing, "locked/file", false) {
        panic!("{}", err);
    }
    let logs = logs.lock().clone();
    assert!(
        logs.contains("restore denied"),
        "restore failure missing from embedder log: {logs}"
    );
}
