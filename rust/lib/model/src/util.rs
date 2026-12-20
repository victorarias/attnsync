// Conversion of lib/model/util.go.

use std::sync::Arc;

use go::errors::{self, Error};

/// inWritableDir calls fn(path), while making sure that the directory
/// containing `path` is writable for the duration of the call.
pub(crate) fn in_writable_dir(
    fn_: &mut dyn FnMut(&str) -> Result<(), Error>,
    target_fs: &Arc<dyn fs::Filesystem>,
    path: &str,
    ignore_perms: bool,
) -> Result<(), Error> {
    let dir = go::filepath::dir(path);
    let info = target_fs.stat(&dir)?;
    if !info.is_dir() {
        return Err(errors::new(format!("Not a directory: {path}")));
    }

    let perm_bits = fs::MODE_PERM | fs::MODE_SETUID | fs::MODE_SETGID | fs::MODE_STICKY;
    let mut parent_err: Option<Error> = None;
    let mode = info.mode() & perm_bits;
    // Restores the directory's permissions on the way out (Go's defer).
    let mut _restore = None;
    if mode.0 & 0o200 == 0 {
        // A non-writeable directory (for this user; we assume that's the
        // relevant part). Temporarily change the mode so we can delete the
        // file or directory inside it.
        match target_fs.chmod(&dir, mode | fs::FileMode(0o700)) {
            Err(e) => {
                slogutil::adapter(Some(&fs::logger(&**target_fs))).debugf(format_args!(
                    "Failed to make parent directory writable: {e}"
                ));
                parent_err = Some(e);
            }
            Ok(()) => {
                // Chmod succeeded, we should change the permissions back on the way
                // out. If we fail we log the error as we have irrevocably messed up
                // at this point. :( (The operation we were called to wrap has
                // succeeded or failed on its own so returning an error to the
                // caller is inappropriate.)
                let target_fs = target_fs.clone();
                let dir = dir.clone();
                _restore = Some(go::macros::DeferGuard::new(move || {
                    if let Err(err) = target_fs.chmod(&dir, mode)
                        && !fs::is_not_exist(&err)
                    {
                        let l = fs::logger(&*target_fs);
                        let msg =
                            "Failed to restore directory permissions after gaining write access";
                        if ignore_perms {
                            l.debug(msg, &[slogutil::error(&err)]);
                        } else {
                            l.warn(msg, &[slogutil::error(&err)]);
                        }
                    }
                }));
            }
        }
    }

    let mut res = fn_(path);
    if let Err(err) = &res
        && fs::is_permission(err)
        && parent_err.is_some()
    {
        res =
            Err(go::errorf!(err; "error after failing to make parent directory writable: {}", err));
    }
    res
}
