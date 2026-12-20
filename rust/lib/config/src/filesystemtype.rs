// Conversion of lib/config/filesystemtype.go.

use std::borrow::Cow;
use std::fmt;

use go::errors::Error;

/// Go's `type FilesystemType string`. The constants borrow their text.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub struct FilesystemType(pub Cow<'static, str>);

pub const FILESYSTEM_TYPE_BASIC: FilesystemType = FilesystemType(Cow::Borrowed("basic"));
pub const FILESYSTEM_TYPE_FAKE: FilesystemType = FilesystemType(Cow::Borrowed("fake"));

impl FilesystemType {
    pub fn to_fs(&self) -> fs::FilesystemType {
        if self.0.is_empty() {
            // legacy compat, zero value means basic
            return fs::FILESYSTEM_TYPE_BASIC;
        }
        fs::FilesystemType(self.0.clone())
    }

    pub fn marshal_text(&self) -> Result<Vec<u8>, Error> {
        Ok(self.to_string().into_bytes())
    }

    pub fn unmarshal_text(&mut self, bs: &[u8]) -> Result<(), Error> {
        if bs.is_empty() {
            // legacy compat, zero value means basic
            *self = FILESYSTEM_TYPE_BASIC;
            return Ok(());
        }
        *self = FilesystemType(Cow::Owned(String::from_utf8_lossy(bs).into_owned()));
        Ok(())
    }
}

impl fmt::Display for FilesystemType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.0.is_empty() {
            // legacy compat, zero value means basic
            return f.write_str(&FILESYSTEM_TYPE_BASIC.0);
        }
        f.write_str(&self.0)
    }
}

impl structutil::ParseDefault for FilesystemType {
    fn parse_default(&mut self, str: &str) -> Result<(), Error> {
        self.unmarshal_text(str.as_bytes())
    }
}

structutil::field_default_by_parse_default!(FilesystemType);

crate::encoding::text_marshaler!(FilesystemType, FilesystemType::default());

/// Go's conversion `FilesystemType(fsType)` from the fs package's type.
impl From<fs::FilesystemType> for FilesystemType {
    fn from(t: fs::FilesystemType) -> FilesystemType {
        FilesystemType(t.0)
    }
}
