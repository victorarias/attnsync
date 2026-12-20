// Conversion of lib/fs/copyrangemethod.go.

use std::fmt;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct CopyRangeMethod(pub i32);

pub const COPY_RANGE_METHOD_STANDARD: CopyRangeMethod = CopyRangeMethod(0);
pub const COPY_RANGE_METHOD_IOCTL: CopyRangeMethod = CopyRangeMethod(1);
pub const COPY_RANGE_METHOD_COPY_FILE_RANGE: CopyRangeMethod = CopyRangeMethod(2);
pub const COPY_RANGE_METHOD_SEND_FILE: CopyRangeMethod = CopyRangeMethod(3);
pub const COPY_RANGE_METHOD_DUPLICATE_EXTENTS: CopyRangeMethod = CopyRangeMethod(4);
pub const COPY_RANGE_METHOD_ALL_WITH_FALLBACK: CopyRangeMethod = CopyRangeMethod(5);

impl fmt::Display for CopyRangeMethod {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match *self {
            COPY_RANGE_METHOD_STANDARD => "standard",
            COPY_RANGE_METHOD_IOCTL => "ioctl",
            COPY_RANGE_METHOD_COPY_FILE_RANGE => "copy_file_range",
            COPY_RANGE_METHOD_SEND_FILE => "sendfile",
            COPY_RANGE_METHOD_DUPLICATE_EXTENTS => "duplicate_extents",
            COPY_RANGE_METHOD_ALL_WITH_FALLBACK => "all",
            _ => "unknown",
        })
    }
}
