// Conversion of lib/osutil/traversessymlink.go.

use std::fmt;

use fs::Filesystem;
use go::errors::{Error, ErrorValue};
use go::filepath;

/// TraversesSymlinkError is an error indicating symlink traversal
#[derive(Debug)]
pub struct TraversesSymlinkError {
    path: String,
}

impl fmt::Display for TraversesSymlinkError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "traverses symlink: {}", self.path)
    }
}

impl ErrorValue for TraversesSymlinkError {}

/// NotADirectoryError is an error indicating an expected path is not a directory
#[derive(Debug)]
pub struct NotADirectoryError {
    path: String,
}

impl fmt::Display for NotADirectoryError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "not a directory: {}", self.path)
    }
}

impl ErrorValue for NotADirectoryError {}

/// TraversesSymlink returns an error if any path component of name (including name
/// itself) traverses a symlink.
pub fn traverses_symlink(filesystem: &dyn Filesystem, name: &str) -> Result<(), Error> {
    let name = fs::canonicalize(name)?;

    if name == "." {
        // The result of calling TraversesSymlink(filesystem, filepath.Dir("foo"))
        return Ok(());
    }

    let mut path = String::new();
    for part in fs::path_components(&name) {
        path = filepath::join(&[path.as_str(), part]);
        let info = match filesystem.lstat(&path) {
            Ok(info) => info,
            Err(err) if fs::is_not_exist(&err) => return Ok(()),
            Err(err) => return Err(err),
        };
        if info.is_symlink() {
            return Err(Error::from_value(TraversesSymlinkError { path }));
        }
        if !info.is_dir() {
            return Err(Error::from_value(NotADirectoryError { path }));
        }
    }
    Ok(())
}
