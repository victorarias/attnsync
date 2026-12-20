// Conversion of lib/fs/basicfs_unix.go.

use go::errors::Error;
use go::filepath;

use crate::basicfs::{BasicFilesystem, WatchEventOutsideRootError, rooted};
use crate::filesystem::PATH_SEPARATOR;
use crate::os;

pub(crate) const OPT_NO_FOLLOW: i64 = libc::O_NOFOLLOW as i64;

impl BasicFilesystem {
    pub(crate) fn create_symlink(&self, target: &str, name: &str) -> Result<(), Error> {
        let name = self.rooted(name)?;
        os::symlink(target, &name)
    }

    pub(crate) fn read_symlink(&self, name: &str) -> Result<String, Error> {
        let name = self.rooted(name)?;
        os::readlink(&name)
    }

    /// Unhide is a noop on unix, as unhiding files requires renaming them.
    /// We still check that the relative path does not try to escape the root
    pub(crate) fn unhide(&self, name: &str) -> Result<(), Error> {
        self.rooted(name)?;
        Ok(())
    }

    /// Hide is a noop on unix, as hiding files requires renaming them.
    /// We still check that the relative path does not try to escape the root
    pub(crate) fn hide(&self, name: &str) -> Result<(), Error> {
        self.rooted(name)?;
        Ok(())
    }

    pub(crate) fn roots(&self) -> Result<Vec<String>, Error> {
        Ok(vec!["/".to_string()])
    }

    pub(crate) fn lchown(&self, name: &str, uid: &str, gid: &str) -> Result<(), Error> {
        let name = self.rooted(name)?;
        let nuid = go::strconv::atoi(uid)?;
        let ngid = go::strconv::atoi(gid)?;
        os::lchown(&name, nuid, ngid)
    }

    pub(crate) fn remove(&self, name: &str) -> Result<(), Error> {
        let name = self.rooted(name)?;
        os::remove(&name)
    }

    /// unrootedChecked returns the path relative to the folder root (same as
    /// unrooted) or an error if the given path is not a subpath and handles the
    /// special case when the given path is the folder root without a trailing
    /// pathseparator.
    pub(crate) fn unrooted_checked(
        &self,
        abs_path: &str,
        roots: &[String],
    ) -> Result<String, WatchEventOutsideRootError> {
        for root in roots {
            // Make sure the root ends with precisely one path separator, to
            // ease prefix comparisons.
            let root = format!("{}{PATH_SEPARATOR}", root.trim_end_matches(PATH_SEPARATOR));

            if format!("{abs_path}{PATH_SEPARATOR}") == root {
                return Ok(".".to_string());
            }
            if abs_path.starts_with(&root) {
                return Ok(rel(abs_path, &root));
            }
        }
        Err(self.new_err_watch_event_outside_root(abs_path, roots))
    }

    /// watchPaths adjust the folder root for use with the notify backend and the
    /// corresponding absolute path to be passed to notify to watch name.
    pub(crate) fn watch_paths(&self, name: &str) -> Result<(String, Vec<String>), Error> {
        let root = eval_symlinks(&self.root)?;

        let abs_name = rooted(name, &root)?;

        Ok((filepath::join(&[abs_name.as_str(), "..."]), vec![root]))
    }
}

pub(crate) fn rel(path: &str, prefix: &str) -> String {
    let path = path.strip_prefix(prefix).unwrap_or(path);
    path.strip_prefix(PATH_SEPARATOR)
        .unwrap_or(path)
        .to_string()
}

pub(crate) fn eval_symlinks(p: &str) -> Result<String, Error> {
    filepath::eval_symlinks(p)
}
