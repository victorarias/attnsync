// Conversion of lib/fs/basicfs_watch_errors_others.go.

use go::errors::Error;

pub(crate) fn reached_max_user_watches(_: &Error) -> bool {
    false
}
