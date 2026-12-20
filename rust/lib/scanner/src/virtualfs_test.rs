// Conversion of lib/scanner/virtualfs_test.go.

use std::io::SeekFrom;
use std::sync::{Arc, LazyLock, Mutex};

use fs::{
    Event, File, FileInfo, FileMode, Filesystem, FilesystemType, Matcher, Usage, WalkFunc,
    XattrFilter,
};
use go::chan::Receiver;
use go::context::Context;
use go::errors::{self, Error};
use go::time::Time;
use protocol::{PlatformData, Xattr};

/// Go embeds `fs.Filesystem` in these types; the methods they do not
/// override go to the embedded filesystem.
trait Embeds {
    fn embedded(&self) -> &dyn Filesystem;
}

macro_rules! embedded_methods {
    () => {
        fn chmod(&self, name: &str, mode: FileMode) -> Result<(), Error> {
            self.embedded().chmod(name, mode)
        }
        fn lchown(&self, name: &str, uid: &str, gid: &str) -> Result<(), Error> {
            self.embedded().lchown(name, uid, gid)
        }
        fn chtimes(&self, name: &str, atime: Time, mtime: Time) -> Result<(), Error> {
            self.embedded().chtimes(name, atime, mtime)
        }
        fn create(&self, name: &str) -> Result<Arc<dyn File>, Error> {
            self.embedded().create(name)
        }
        fn create_symlink(&self, target: &str, name: &str) -> Result<(), Error> {
            self.embedded().create_symlink(target, name)
        }
        fn mkdir(&self, name: &str, perm: FileMode) -> Result<(), Error> {
            self.embedded().mkdir(name, perm)
        }
        fn mkdir_all(&self, name: &str, perm: FileMode) -> Result<(), Error> {
            self.embedded().mkdir_all(name, perm)
        }
        fn open_file(
            &self,
            name: &str,
            flags: i64,
            mode: FileMode,
        ) -> Result<Arc<dyn File>, Error> {
            self.embedded().open_file(name, flags, mode)
        }
        fn read_symlink(&self, name: &str) -> Result<String, Error> {
            self.embedded().read_symlink(name)
        }
        fn remove(&self, name: &str) -> Result<(), Error> {
            self.embedded().remove(name)
        }
        fn remove_all(&self, name: &str) -> Result<(), Error> {
            self.embedded().remove_all(name)
        }
        fn rename(&self, oldname: &str, newname: &str) -> Result<(), Error> {
            self.embedded().rename(oldname, newname)
        }
        fn walk(&self, name: &str, walk_fn: &mut WalkFunc<'_>) -> Result<(), Error> {
            self.embedded().walk(name, walk_fn)
        }
        fn watch(
            &self,
            path: &str,
            ignore: Arc<dyn Matcher>,
            ctx: &Context,
            ignore_perms: bool,
        ) -> Result<(Receiver<Event>, Receiver<Error>), Error> {
            self.embedded().watch(path, ignore, ctx, ignore_perms)
        }
        fn hide(&self, name: &str) -> Result<(), Error> {
            self.embedded().hide(name)
        }
        fn unhide(&self, name: &str) -> Result<(), Error> {
            self.embedded().unhide(name)
        }
        fn glob(&self, pattern: &str) -> Result<Vec<String>, Error> {
            self.embedded().glob(pattern)
        }
        fn roots(&self) -> Result<Vec<String>, Error> {
            self.embedded().roots()
        }
        fn usage(&self, name: &str) -> Result<Usage, Error> {
            self.embedded().usage(name)
        }
        fn type_(&self) -> FilesystemType {
            self.embedded().type_()
        }
        fn uri(&self) -> String {
            self.embedded().uri()
        }
        fn same_file(&self, fi1: &dyn FileInfo, fi2: &dyn FileInfo) -> bool {
            self.embedded().same_file(fi1, fi2)
        }
        fn get_xattr(
            &self,
            name: &str,
            xattr_filter: &dyn XattrFilter,
        ) -> Result<Vec<Xattr>, Error> {
            self.embedded().get_xattr(name, xattr_filter)
        }
        fn set_xattr(
            &self,
            path: &str,
            xattrs: &[Xattr],
            xattr_filter: &dyn XattrFilter,
        ) -> Result<(), Error> {
            self.embedded().set_xattr(path, xattrs, xattr_filter)
        }
    };
}

pub(crate) struct InfiniteFS {
    pub(crate) filesystem: Arc<dyn Filesystem>,
    pub(crate) width: i64,    // number of files and directories per level
    pub(crate) depth: usize,  // number of tree levels to simulate
    pub(crate) filesize: i64, // size of each file in bytes
}

static ERR_NOT_SUPP: LazyLock<Error> = LazyLock::new(|| errors::new("not supported"));

impl Embeds for InfiniteFS {
    fn embedded(&self) -> &dyn Filesystem {
        &*self.filesystem
    }
}

impl Filesystem for InfiniteFS {
    embedded_methods!();

    fn lstat(&self, name: &str) -> Result<Arc<dyn FileInfo>, Error> {
        Ok(Arc::new(FakeInfo {
            name: name.to_string(),
            size: self.filesize,
        }))
    }

    fn stat(&self, name: &str) -> Result<Arc<dyn FileInfo>, Error> {
        Ok(Arc::new(FakeInfo {
            name: name.to_string(),
            size: self.filesize,
        }))
    }

    fn dir_names(&self, name: &str) -> Result<Vec<String>, Error> {
        // Returns a list of fake files and directories. Names are such that
        // files appear before directories - this makes it so the scanner will
        // actually see a few files without having to reach the max depth.
        let mut names = Vec::new();
        for j in 0..self.width {
            names.push(format!("aa-file-{j}"));
        }
        if fs::path_components(name).len() < self.depth {
            for j in 0..self.width {
                names.push(format!("zz-dir-{j}"));
            }
        }
        Ok(names)
    }

    fn open(&self, name: &str) -> Result<Arc<dyn File>, Error> {
        Ok(Arc::new(FakeFile::new(name, self.filesize)))
    }

    fn options(&self) -> Vec<Arc<dyn fs::Option>> {
        self.embedded().options()
    }

    fn platform_data(
        &self,
        _: &str,
        _: bool,
        _: bool,
        _: &dyn XattrFilter,
    ) -> Result<PlatformData, Error> {
        Ok(PlatformData::default())
    }
}

pub(crate) struct SingleFileFS {
    pub(crate) name: String,
    pub(crate) filesize: i64,
}

impl Embeds for SingleFileFS {
    fn embedded(&self) -> &dyn Filesystem {
        // Go embeds a nil fs.Filesystem.
        panic!("nil fs.Filesystem")
    }
}

impl Filesystem for SingleFileFS {
    embedded_methods!();

    fn lstat(&self, name: &str) -> Result<Arc<dyn FileInfo>, Error> {
        match name {
            "." => Ok(Arc::new(FakeInfo {
                name: ".".to_string(),
                size: 0,
            })),
            _ if name == self.name => Ok(Arc::new(FakeInfo {
                name: self.name.clone(),
                size: self.filesize,
            })),
            _ => Err(errors::new("no such file")),
        }
    }

    fn stat(&self, name: &str) -> Result<Arc<dyn FileInfo>, Error> {
        match name {
            "." => Ok(Arc::new(FakeInfo {
                name: ".".to_string(),
                size: 0,
            })),
            _ if name == self.name => Ok(Arc::new(FakeInfo {
                name: self.name.clone(),
                size: self.filesize,
            })),
            _ => Err(errors::new("no such file")),
        }
    }

    fn dir_names(&self, name: &str) -> Result<Vec<String>, Error> {
        if name != "." {
            return Err(errors::new("no such file"));
        }
        Ok(vec![self.name.clone()])
    }

    fn open(&self, name: &str) -> Result<Arc<dyn File>, Error> {
        if name != self.name {
            return Err(errors::new("no such file"));
        }
        Ok(Arc::new(FakeFile::new(&self.name, self.filesize)))
    }

    fn options(&self) -> Vec<Arc<dyn fs::Option>> {
        Vec::new()
    }

    fn platform_data(
        &self,
        _: &str,
        _: bool,
        _: bool,
        _: &dyn XattrFilter,
    ) -> Result<PlatformData, Error> {
        Ok(PlatformData::default())
    }
}

#[derive(Debug)]
struct FakeInfo {
    name: String,
    size: i64,
}

impl FileInfo for FakeInfo {
    fn name(&self) -> &str {
        &self.name
    }
    fn mode(&self) -> FileMode {
        FileMode(0o755)
    }
    fn size(&self) -> i64 {
        self.size
    }
    fn mod_time(&self) -> Time {
        go::time::unix(1234567890, 0)
    }
    fn is_dir(&self) -> bool {
        go::filepath::base(&self.name).contains("dir") || self.name == "."
    }
    fn is_regular(&self) -> bool {
        !self.is_dir()
    }
    fn is_symlink(&self) -> bool {
        false
    }
    fn owner(&self) -> i64 {
        0
    }
    fn group(&self) -> i64 {
        0
    }
    fn sys(&self) -> Option<&dyn std::any::Any> {
        None
    }
}

struct FakeFile {
    name: String,
    size: i64,
    read_offset: Mutex<i64>,
}

impl FakeFile {
    fn new(name: &str, size: i64) -> FakeFile {
        FakeFile {
            name: name.to_string(),
            size,
            read_offset: Mutex::new(0),
        }
    }
}

impl File for FakeFile {
    fn name(&self) -> String {
        self.name.clone()
    }

    fn read(&self, bs: &mut [u8]) -> Result<usize, Error> {
        let mut read_offset = self.read_offset.lock().unwrap();
        let remaining = self.size - *read_offset;
        if remaining == 0 {
            return Err(errors::EOF.clone());
        }
        if remaining < bs.len() as i64 {
            *read_offset = self.size;
            return Ok(remaining as usize);
        }
        *read_offset += bs.len() as i64;
        Ok(bs.len())
    }

    fn stat(&self) -> Result<Arc<dyn FileInfo>, Error> {
        Ok(Arc::new(FakeInfo {
            name: self.name.clone(),
            size: self.size,
        }))
    }

    fn write(&self, _: &[u8]) -> Result<usize, Error> {
        Err(ERR_NOT_SUPP.clone())
    }
    fn write_at(&self, _: &[u8], _: i64) -> Result<usize, Error> {
        Err(ERR_NOT_SUPP.clone())
    }
    fn close(&self) -> Result<(), Error> {
        Ok(())
    }
    fn truncate(&self, _: i64) -> Result<(), Error> {
        Err(ERR_NOT_SUPP.clone())
    }
    fn read_at(&self, _: &mut [u8], _: i64) -> Result<usize, Error> {
        Err(ERR_NOT_SUPP.clone())
    }
    fn seek(&self, _: SeekFrom) -> Result<i64, Error> {
        Err(ERR_NOT_SUPP.clone())
    }
    fn sync(&self) -> Result<(), Error> {
        Ok(())
    }
}
