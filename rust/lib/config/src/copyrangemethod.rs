// Conversion of lib/config/copyrangemethod.go.

use std::fmt;

use go::errors::Error;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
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

impl CopyRangeMethod {
    pub fn to_fs(&self) -> fs::CopyRangeMethod {
        match *self {
            COPY_RANGE_METHOD_STANDARD => fs::COPY_RANGE_METHOD_STANDARD,
            COPY_RANGE_METHOD_IOCTL => fs::COPY_RANGE_METHOD_IOCTL,
            COPY_RANGE_METHOD_COPY_FILE_RANGE => fs::COPY_RANGE_METHOD_COPY_FILE_RANGE,
            COPY_RANGE_METHOD_SEND_FILE => fs::COPY_RANGE_METHOD_SEND_FILE,
            COPY_RANGE_METHOD_DUPLICATE_EXTENTS => fs::COPY_RANGE_METHOD_DUPLICATE_EXTENTS,
            COPY_RANGE_METHOD_ALL_WITH_FALLBACK => fs::COPY_RANGE_METHOD_ALL_WITH_FALLBACK,
            _ => fs::COPY_RANGE_METHOD_STANDARD,
        }
    }

    pub fn marshal_text(&self) -> Result<Vec<u8>, Error> {
        Ok(self.to_string().into_bytes())
    }

    pub fn unmarshal_text(&mut self, bs: &[u8]) -> Result<(), Error> {
        *self = match bs {
            b"standard" => COPY_RANGE_METHOD_STANDARD,
            b"ioctl" => COPY_RANGE_METHOD_IOCTL,
            b"copy_file_range" => COPY_RANGE_METHOD_COPY_FILE_RANGE,
            b"sendfile" => COPY_RANGE_METHOD_SEND_FILE,
            b"duplicate_extents" => COPY_RANGE_METHOD_DUPLICATE_EXTENTS,
            b"all" => COPY_RANGE_METHOD_ALL_WITH_FALLBACK,
            _ => COPY_RANGE_METHOD_STANDARD,
        };
        Ok(())
    }
}

impl structutil::ParseDefault for CopyRangeMethod {
    fn parse_default(&mut self, str: &str) -> Result<(), Error> {
        self.unmarshal_text(str.as_bytes())
    }
}

structutil::field_default_by_parse_default!(CopyRangeMethod);

crate::encoding::text_marshaler!(CopyRangeMethod, COPY_RANGE_METHOD_STANDARD);
