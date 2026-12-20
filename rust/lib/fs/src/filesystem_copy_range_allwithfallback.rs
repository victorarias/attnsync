// Conversion of lib/fs/filesystem_copy_range_allwithfallback.go.

use go::errors::Error;

use crate::copyrangemethod::{
    COPY_RANGE_METHOD_COPY_FILE_RANGE, COPY_RANGE_METHOD_DUPLICATE_EXTENTS,
    COPY_RANGE_METHOD_IOCTL, COPY_RANGE_METHOD_SEND_FILE, COPY_RANGE_METHOD_STANDARD,
};
use crate::filesystem::File;
use crate::filesystem_copy_range::copy_range;

pub(crate) fn copy_range_all_with_fallback(
    src: &dyn File,
    dst: &dyn File,
    src_offset: i64,
    dst_offset: i64,
    size: i64,
) -> Result<(), Error> {
    let mut err = None;
    for method in [
        COPY_RANGE_METHOD_IOCTL,
        COPY_RANGE_METHOD_COPY_FILE_RANGE,
        COPY_RANGE_METHOD_SEND_FILE,
        COPY_RANGE_METHOD_DUPLICATE_EXTENTS,
        COPY_RANGE_METHOD_STANDARD,
    ] {
        match copy_range(method, src, dst, src_offset, dst_offset, size) {
            Ok(()) => return Ok(()),
            Err(e) => err = Some(e),
        }
    }
    Err(err.expect("at least one method ran"))
}
