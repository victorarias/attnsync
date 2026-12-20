// Conversion of lib/fs/walkfs.go.
//
// Copyright 2009 The Go Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

// This part copied directly from golang.org/src/path/filepath/path.go (Go
// 1.6) and lightly modified to be methods on BasicFilesystem.

// In our Walk() all paths given to a WalkFunc() are relative to the
// filesystem root.

use std::any::Any;
use std::sync::{Arc, LazyLock};

use go::chan::Receiver;
use go::context::Context;
use go::errors::{self, Error};
use go::filepath;
use go::time::Time;
use protocol::{PlatformData, Xattr};

use crate::basicfs::OptionJunctionsAsDirs;
use crate::filesystem::{
    Event, File, FileInfo, FileMode, Filesystem, Matcher, SKIP_DIR, Usage, XattrFilter,
    canonicalize,
};
use crate::logger::logger;
use crate::types::FilesystemType;

pub static ERR_INFINITE_RECURSION: LazyLock<Error> =
    LazyLock::new(|| errors::new("infinite filesystem recursion detected"));

struct AncestorDirList {
    list: Vec<Arc<dyn FileInfo>>,
    fs: Arc<dyn Filesystem>,
}

impl AncestorDirList {
    fn push(&mut self, info: Arc<dyn FileInfo>) {
        slogutil::adapter(Some(&slogutil::logger(None)))
            .debugf(format_args!("ancestorDirList: Push '{}'", info.name()));
        self.list.push(info);
    }

    fn pop(&mut self) -> Arc<dyn FileInfo> {
        let info = self.list.pop().expect("pop from empty ancestorDirList");
        slogutil::adapter(Some(&slogutil::logger(None)))
            .debugf(format_args!("ancestorDirList: Pop '{}'", info.name()));
        info
    }

    fn contains(&self, info: &dyn FileInfo) -> bool {
        slogutil::adapter(Some(&slogutil::logger(None)))
            .debugf(format_args!("ancestorDirList: Contains '{}'", info.name()));
        for ancestor in &self.list {
            if self.fs.same_file(info, &**ancestor) {
                return true;
            }
        }
        false
    }
}

/// WalkFunc is the type of the function called for each file or directory
/// visited by Walk. The path argument contains the argument to Walk as a
/// prefix; that is, if Walk is called with "dir", which is a directory
/// containing the file "a", the walk function will be called with argument
/// "dir/a". The info argument is the FileInfo for the named path.
///
/// If there was a problem walking to the file or directory named by path, the
/// incoming error will describe the problem and the function can decide how
/// to handle that error (and Walk will not descend into that directory). If
/// an error is returned, processing stops. The sole exception is when the function
/// returns the special value SkipDir. If the function returns SkipDir when invoked
/// on a directory, Walk skips the directory's contents entirely.
/// If the function returns SkipDir when invoked on a non-directory file,
/// Walk skips the remaining files in the containing directory.
pub type WalkFunc<'a> =
    dyn FnMut(&str, Option<Arc<dyn FileInfo>>, Option<Error>) -> Result<(), Error> + 'a;

pub(crate) struct WalkFilesystem {
    filesystem: Arc<dyn Filesystem>,

    check_infinite_recursion: bool,
}

/// Go's `NewWalkFilesystem(next)`.
pub fn new_walk_filesystem(next: Arc<dyn Filesystem>) -> Arc<dyn Filesystem> {
    let mut check_infinite_recursion = false;
    for opt in next.options() {
        let any: &dyn Any = &*opt;
        if any.is::<OptionJunctionsAsDirs>() {
            check_infinite_recursion = true;
            break;
        }
    }
    Arc::new(WalkFilesystem {
        filesystem: next,
        check_infinite_recursion,
    })
}

impl WalkFilesystem {
    /// walk recursively descends path, calling walkFn.
    fn walk_(
        &self,
        path: &str,
        info: Arc<dyn FileInfo>,
        walk_fn: &mut WalkFunc<'_>,
        ancestors: &mut Option<AncestorDirList>,
    ) -> Result<(), Error> {
        slogutil::adapter(Some(&logger(self))).debugf(format_args!("walk: path={path}"));
        let path = canonicalize(path)?;

        if let Err(err) = walk_fn(&path, Some(info.clone()), None) {
            if info.is_dir() && errors::is(&err, &SKIP_DIR) {
                return Ok(());
            }
            return Err(err);
        }

        if !info.is_dir() && path != "." {
            return Ok(());
        }

        let mut pushed = false;
        if self.check_infinite_recursion {
            let ancestors = ancestors
                .as_mut()
                .expect("ancestors set with checkInfiniteRecursion");
            if !ancestors.contains(&*info) {
                ancestors.push(info.clone());
                pushed = true;
            } else {
                return walk_fn(&path, Some(info), Some(ERR_INFINITE_RECURSION.clone()));
            }
        }
        // Go's `defer ancestors.Pop()`.
        let res = self.walk_children(&path, info, walk_fn, ancestors);
        if pushed && let Some(ancestors) = ancestors.as_mut() {
            ancestors.pop();
        }
        res
    }

    fn walk_children(
        &self,
        path: &str,
        info: Arc<dyn FileInfo>,
        walk_fn: &mut WalkFunc<'_>,
        ancestors: &mut Option<AncestorDirList>,
    ) -> Result<(), Error> {
        let names = match self.filesystem.dir_names(path) {
            Ok(names) => names,
            Err(err) => return walk_fn(path, Some(info), Some(err)),
        };

        for name in names {
            let filename = filepath::join(&[path, name.as_str()]);
            match self.filesystem.lstat(&filename) {
                Err(err) => {
                    if let Err(err) = walk_fn(&filename, None, Some(err))
                        && !errors::is(&err, &SKIP_DIR)
                    {
                        return Err(err);
                    }
                }
                Ok(file_info) => {
                    if let Err(err) = self.walk_(&filename, file_info.clone(), walk_fn, ancestors)
                        && (!file_info.is_dir() || !errors::is(&err, &SKIP_DIR))
                    {
                        return Err(err);
                    }
                }
            }
        }
        Ok(())
    }
}

impl Filesystem for WalkFilesystem {
    /// Walk walks the file tree rooted at root, calling walkFn for each file or
    /// directory in the tree, including root. All errors that arise visiting files
    /// and directories are filtered by walkFn. The files are walked in lexical
    /// order, which makes the output deterministic but means that for very
    /// large directories Walk can be inefficient.
    /// Walk does not follow symbolic links.
    fn walk(&self, root: &str, walk_fn: &mut WalkFunc<'_>) -> Result<(), Error> {
        let info = match self.filesystem.lstat(root) {
            Ok(info) => info,
            Err(err) => return walk_fn(root, None, Some(err)),
        };
        let mut ancestors = None;
        if self.check_infinite_recursion {
            ancestors = Some(AncestorDirList {
                list: Vec::new(),
                fs: self.filesystem.clone(),
            });
        }
        self.walk_(root, info, walk_fn, &mut ancestors)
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

    fn chtimes(&self, name: &str, atime: Time, mtime: Time) -> Result<(), Error> {
        self.filesystem.chtimes(name, atime, mtime)
    }

    fn create(&self, name: &str) -> Result<Arc<dyn File>, Error> {
        self.filesystem.create(name)
    }

    fn create_symlink(&self, target: &str, name: &str) -> Result<(), Error> {
        self.filesystem.create_symlink(target, name)
    }

    fn dir_names(&self, name: &str) -> Result<Vec<String>, Error> {
        self.filesystem.dir_names(name)
    }

    fn lstat(&self, name: &str) -> Result<Arc<dyn FileInfo>, Error> {
        self.filesystem.lstat(name)
    }

    fn mkdir(&self, name: &str, perm: FileMode) -> Result<(), Error> {
        self.filesystem.mkdir(name, perm)
    }

    fn mkdir_all(&self, name: &str, perm: FileMode) -> Result<(), Error> {
        self.filesystem.mkdir_all(name, perm)
    }

    fn open(&self, name: &str) -> Result<Arc<dyn File>, Error> {
        self.filesystem.open(name)
    }

    fn open_file(&self, name: &str, flags: i64, mode: FileMode) -> Result<Arc<dyn File>, Error> {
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

    fn stat(&self, name: &str) -> Result<Arc<dyn FileInfo>, Error> {
        self.filesystem.stat(name)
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
