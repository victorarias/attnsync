// Conversion of lib/fs/basicfs_copy_range_ioctl.go.

use go::errors::{self, Error};

use crate::basicfs::BasicFile;
use crate::basicfs_copy_range::with_file_descriptors;
use crate::basicfs_copy_range_copyfilerange::last_errno;
use crate::filesystem::File;

// linux/fs.h: FICLONE = _IOW(0x94, 9, int), FICLONERANGE = _IOW(0x94, 13, struct file_clone_range).
const FICLONE: libc::c_ulong = 0x40049409;
const FICLONERANGE: libc::c_ulong = 0x4020940d;

/// golang.org/x/sys/unix's `FileCloneRange` (struct file_clone_range).
#[repr(C)]
struct FileCloneRange {
    src_fd: i64,
    src_offset: u64,
    src_length: u64,
    dest_offset: u64,
}

pub(crate) fn copy_range_ioctl(
    src: &BasicFile,
    dst: &BasicFile,
    src_offset: i64,
    dst_offset: i64,
    mut size: i64,
) -> Result<(), Error> {
    let fi = src.stat()?;

    if src_offset + size > fi.size() {
        return Err(errors::ERR_UNEXPECTED_EOF.clone());
    }

    // https://www.man7.org/linux/man-pages/man2/ioctl_ficlonerange.2.html
    // If src_length is zero, the ioctl reflinks to the end of the source file.
    if src_offset + size == fi.size() {
        size = 0;
    }

    if src_offset == 0 && dst_offset == 0 && size == 0 {
        // Optimization for whole file copies.
        let (_, err) = with_file_descriptors(src, dst, |src_fd, dst_fd| {
            // SAFETY: FICLONE takes the source descriptor as its argument.
            if unsafe { libc::ioctl(dst_fd, FICLONE as _, src_fd) } < 0 {
                return (0, Some(last_errno()));
            }
            (0, None)
        });
        return err.map_or(Ok(()), Err);
    }

    let (_, err) = with_file_descriptors(src, dst, |src_fd, dst_fd| {
        let params = FileCloneRange {
            src_fd: i64::from(src_fd),
            src_offset: src_offset as u64,
            src_length: size as u64,
            dest_offset: dst_offset as u64,
        };
        // SAFETY: FICLONERANGE reads a struct file_clone_range.
        if unsafe { libc::ioctl(dst_fd, FICLONERANGE as _, &params) } < 0 {
            return (0, Some(last_errno()));
        }
        (0, None)
    });
    err.map_or(Ok(()), Err)
}
