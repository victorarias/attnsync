// Conversion of lib/fs/basicfs_watch_errors_linux.go.

use go::errors::{Errno, Error, PathError};

pub(crate) fn reached_max_user_watches(err: &Error) -> bool {
    if let Some(path_err) = err.downcast_ref::<PathError>()
        && let Some(errno) = path_err.err.downcast_ref::<Errno>()
    {
        return errno.0 == 24 || errno.0 == 28;
    }
    false
}
