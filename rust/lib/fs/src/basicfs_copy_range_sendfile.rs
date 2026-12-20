// Conversion of lib/fs/basicfs_copy_range_sendfile.go.

use std::io::SeekFrom;

use go::errors::{self, Errno, Error};

use crate::basicfs::BasicFile;
use crate::basicfs_copy_range::with_file_descriptors;
use crate::basicfs_copy_range_copyfilerange::last_errno;
use crate::filesystem::File;

pub(crate) fn copy_range_send_file(
    src: &BasicFile,
    dst: &BasicFile,
    mut src_offset: i64,
    dst_offset: i64,
    mut size: i64,
) -> Result<(), Error> {
    // Check that the destination file has sufficient space
    let fi = dst.stat()?;
    if fi.size() < dst_offset + size {
        dst.truncate(dst_offset + size)?;
    }

    // Record old dst offset.
    let old_dst_offset = dst.seek(SeekFrom::Current(0))?;
    go::defer!(let _ = dst.seek(SeekFrom::Start(old_dst_offset as u64)));

    // Seek to the offset we expect to write
    if old_dst_offset != dst_offset {
        let n = dst.seek(SeekFrom::Start(dst_offset as u64))?;
        if n != dst_offset {
            return Err(errors::ERR_UNEXPECTED_EOF.clone());
        }
    }

    while size > 0 {
        // From the MAN page:
        //
        // If offset is not NULL, then it points to a variable holding the file offset from which sendfile() will start
        // reading data from in_fd. When sendfile() returns, this variable will be set to the offset of the byte
        // following the last byte that was read. If offset is not NULL, then sendfile() does not modify the current
        // file offset of in_fd; otherwise the current file offset is adjusted to reflect the number of bytes read from
        // in_fd.
        let (n, mut err) = with_file_descriptors(dst, src, |dst_fd, src_fd| {
            let mut off = src_offset as libc::off_t;
            // SAFETY: valid descriptors and offset pointer for the call.
            let r = unsafe { libc::sendfile(dst_fd, src_fd, &mut off, size as usize) };
            src_offset = off;
            if r < 0 {
                return (r as i64, Some(last_errno()));
            }
            (r as i64, None)
        });
        if n == 0 && err.is_none() {
            err = Some(errors::ERR_UNEXPECTED_EOF.clone());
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

    dst.seek(SeekFrom::Start(old_dst_offset as u64))?;
    Ok(())
}
