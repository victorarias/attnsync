// Conversion of lib/fs/basicfs_copy_range_copyfilerange.go.

use go::errors::{self, Errno, Error};

use crate::basicfs::BasicFile;
use crate::basicfs_copy_range::with_file_descriptors;

pub(crate) fn copy_range_copy_file_range(
    src: &BasicFile,
    dst: &BasicFile,
    mut src_offset: i64,
    mut dst_offset: i64,
    mut size: i64,
) -> Result<(), Error> {
    while size > 0 {
        // From MAN page:
        //
        // If off_in is not NULL, then off_in must point to a buffer that
        // specifies the starting offset where bytes from fd_in will be read.
        // 	The file offset of fd_in is not changed, but off_in is adjusted
        // appropriately.
        //
        // Also, even if explicitly not stated, the same is true for dstOffset
        let (n, err) = with_file_descriptors(src, dst, |src_fd, dst_fd| {
            let mut off_in = src_offset as libc::loff_t;
            let mut off_out = dst_offset as libc::loff_t;
            // SAFETY: valid descriptors and offset pointers for the call.
            let r = unsafe {
                libc::copy_file_range(src_fd, &mut off_in, dst_fd, &mut off_out, size as usize, 0)
            };
            src_offset = off_in;
            dst_offset = off_out;
            if r < 0 {
                return (r as i64, Some(last_errno()));
            }
            (r as i64, None)
        });
        if n == 0 && err.is_none() {
            return Err(errors::ERR_UNEXPECTED_EOF.clone());
        }
        if let Some(err) = err
            && err != Error::from_value(Errno(libc::EAGAIN))
        {
            return Err(err);
        }
        // Handle case where err == EAGAIN and n == -1 (it's not clear if that can happen)
        if n > 0 {
            size -= n;
        }
    }
    Ok(())
}

pub(crate) fn last_errno() -> Errno {
    Errno(std::io::Error::last_os_error().raw_os_error().unwrap_or(0))
}
