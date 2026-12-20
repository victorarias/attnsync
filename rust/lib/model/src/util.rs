// Conversion of lib/model/util.go.

use std::sync::Arc;

use go::errors::Error;

/// inWritableDir calls fn(path), while making sure that the directory
/// containing `path` is writable for the duration of the call.
pub(crate) fn in_writable_dir(
    fn_: &mut dyn FnMut(&str) -> Result<(), Error>,
    target_fs: &Arc<dyn fs::Filesystem>,
    path: &str,
    ignore_perms: bool,
) -> Result<(), Error> {
    let _ = (fn_, target_fs, path, ignore_perms);
    todo!("util.go:inWritableDir")
}
