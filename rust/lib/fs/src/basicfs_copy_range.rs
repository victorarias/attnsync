// Conversion of lib/fs/basicfs_copy_range.go.

use std::any::Any;
use std::os::fd::{AsRawFd, RawFd};
use std::sync::Arc;

use go::errors::{self, Errno, Error};

use crate::basicfs::BasicFile;
use crate::filesystem::File;
use crate::filesystem_copy_range::CopyRangeImplementation;

pub(crate) type CopyRangeImplementationBasicFile =
    fn(&BasicFile, &BasicFile, i64, i64, i64) -> Result<(), Error>;

#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
pub(crate) fn copy_range_implementation_for_basic_file(
    imp: CopyRangeImplementationBasicFile,
) -> CopyRangeImplementation {
    Arc::new(
        move |src: &dyn File, dst: &dyn File, src_offset, dst_offset, size| {
            let src_inner = unwrap(src);
            let dst_inner = unwrap(dst);
            let src: &dyn File = src_inner.as_deref().unwrap_or(src);
            let dst: &dyn File = dst_inner.as_deref().unwrap_or(dst);
            // Then see if it's basic files
            let src_any: &dyn Any = src;
            let dst_any: &dyn Any = dst;
            let (Some(src_file), Some(dst_file)) = (
                src_any.downcast_ref::<BasicFile>(),
                dst_any.downcast_ref::<BasicFile>(),
            ) else {
                return Err(Error::from_value(Errno(libc::ENOTSUP)));
            };
            imp(src_file, dst_file, src_offset, dst_offset, size)
        },
    )
}

/// Go's `withFileDescriptors`: runs fn with both raw descriptors, failing as
/// `SyscallConn` does on a closed file.
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
pub(crate) fn with_file_descriptors(
    first: &BasicFile,
    second: &BasicFile,
    f: impl FnOnce(RawFd, RawFd) -> (i64, Option<Errno>),
) -> (i64, Option<Error>) {
    let fg = first.file.read().unwrap_or_else(|e| e.into_inner());
    let sg = second.file.read().unwrap_or_else(|e| e.into_inner());
    let (Some(ff), Some(sf)) = (&*fg, &*sg) else {
        return (0, Some(errors::ERR_CLOSED.clone()));
    };
    let (n, err) = f(ff.as_raw_fd(), sf.as_raw_fd());
    (n, err.map(Error::from_value))
}

/// Go's `unwrap(f File) File`: the innermost file of the wrappers, or
/// `None` when f wraps nothing (Go returns f itself).
pub(crate) fn unwrap(f: &dyn File) -> Option<Arc<dyn File>> {
    let mut f = f.unwrap()?;
    while let Some(next) = f.unwrap() {
        f = next;
    }
    Some(f)
}
