// Conversion of lib/osutil/osutil.go.

use std::sync::Mutex;

use fs::{CopyRangeMethod, FileMode, Filesystem};
use go::errors::Error;
use go::filepath;

use crate::traversessymlink::{NotADirectoryError, TraversesSymlinkError, traverses_symlink};

// Try to keep this entire operation atomic-like. We shouldn't be doing this
// often enough that there is any contention on this lock.
static RENAME_LOCK: Mutex<()> = Mutex::new(());

/// RenameOrCopy renames a file, leaving source file intact in case of failure.
/// Tries hard to succeed on various systems by temporarily tweaking directory
/// permissions and removing the destination file when necessary.
pub fn rename_or_copy(
    method: CopyRangeMethod,
    src: &dyn Filesystem,
    dst: &dyn Filesystem,
    from: &str,
    to: &str,
) -> Result<(), Error> {
    let _lock = RENAME_LOCK.lock().unwrap_or_else(|e| e.into_inner());

    with_prepared_target(dst, from, to, || {
        // Optimisation 1
        if src.type_() == dst.type_() && src.uri() == dst.uri() {
            return src.rename(from, to);
        }

        // "Optimisation" 2
        // Try to find a common prefix between the two filesystems, use that as the base for the new one
        // and try a rename.
        if src.type_() == dst.type_() {
            let (src_uri, dst_uri) = (src.uri(), dst.uri());
            let common_prefix = fs::common_prefix(&src_uri, &dst_uri);
            if !common_prefix.is_empty() {
                let common_fs = fs::new_filesystem(&src.type_(), &common_prefix, &[]);
                let renamed = common_fs.rename(
                    &filepath::join(&[
                        src_uri
                            .strip_prefix(common_prefix.as_str())
                            .unwrap_or(&src_uri),
                        from,
                    ]),
                    &filepath::join(&[
                        dst_uri
                            .strip_prefix(common_prefix.as_str())
                            .unwrap_or(&dst_uri),
                        to,
                    ]),
                );
                if renamed.is_ok() {
                    return Ok(());
                }
            }
        }

        // Everything is sad, do a copy and delete.
        let exists = match dst.stat(to) {
            Ok(_) => true,
            Err(err) => !fs::is_not_exist(&err),
        };
        if exists {
            dst.remove(to)?;
        }

        if let Err(err) = copy_file_contents(method, src, dst, from, to) {
            let _ = dst.remove(to);
            return Err(err);
        }

        with_prepared_target(src, from, from, || src.remove(from))
    })
}

/// Copy copies the file content from source to destination.
/// Tries hard to succeed on various systems by temporarily tweaking directory
/// permissions and removing the destination file when necessary.
pub fn copy(
    method: CopyRangeMethod,
    src: &dyn Filesystem,
    dst: &dyn Filesystem,
    from: &str,
    to: &str,
) -> Result<(), Error> {
    with_prepared_target(dst, from, to, || {
        copy_file_contents(method, src, dst, from, to)
    })
}

/// Tries hard to succeed on various systems by temporarily tweaking directory
/// permissions and removing the destination file when necessary.
fn with_prepared_target(
    filesystem: &dyn Filesystem,
    from: &str,
    to: &str,
    f: impl FnOnce() -> Result<(), Error>,
) -> Result<(), Error> {
    // Make sure the destination directory is writeable
    let to_dir = filepath::dir(to);
    let mut restore = None;
    if let Ok(info) = filesystem.stat(&to_dir)
        && info.is_dir()
        && info.mode().0 & 0o200 == 0
    {
        let _ = filesystem.chmod(&to_dir, FileMode(0o755));
        restore = Some(info.mode());
    }
    go::defer!(if let Some(mode) = restore {
        let _ = filesystem.chmod(&to_dir, mode);
    });

    // On Windows, make sure the destination file is writeable (or we can't delete it)
    if build::IS_WINDOWS {
        let _ = filesystem.chmod(to, FileMode(0o666));
        if !go::strings::equal_fold(from, to)
            && let Err(err) = filesystem.remove(to)
            && !fs::is_not_exist(&err)
        {
            return Err(err);
        }
    }
    f()
}

/// copyFileContents copies the contents of the file named src to the file named
/// by dst. The file will be created if it does not already exist. If the
/// destination file exists, all its contents will be replaced by the contents
/// of the source file.
fn copy_file_contents(
    method: CopyRangeMethod,
    src_fs: &dyn Filesystem,
    dst_fs: &dyn Filesystem,
    src: &str,
    dst: &str,
) -> Result<(), Error> {
    let input = src_fs.open(src)?;
    go::defer!(let _ = input.close());
    let out = dst_fs.create(dst)?;
    let res = (|| {
        let in_fi = input.stat()?;
        fs::copy_range(method, &*input, &*out, 0, 0, in_fi.size())
    })();
    let cerr = out.close();
    res?;
    cerr
}

pub fn is_deleted(ffs: &dyn Filesystem, name: &str) -> bool {
    if let Err(err) = ffs.lstat(name)
        && (fs::is_not_exist(&err) || fs::is_err_case_conflict(&err))
    {
        return true;
    }
    if let Err(err) = traverses_symlink(ffs, &filepath::dir(name))
        && (err.downcast_ref::<NotADirectoryError>().is_some()
            || err.downcast_ref::<TraversesSymlinkError>().is_some())
    {
        return true;
    }
    false
}

pub fn dir_size(location: &str) -> i64 {
    let Ok(entries) = std::fs::read_dir(location) else {
        return 0;
    };

    let mut size: i64 = 0;
    for entry in entries {
        let Ok(fi) = entry.and_then(|e| e.metadata()) else {
            continue;
        };
        size += fi.len() as i64;
    }

    size
}
