// Conversion of lib/fs/types.go.

use std::any::Any;
use std::borrow::Cow;
use std::collections::HashMap;
use std::fmt;
use std::sync::{Arc, LazyLock, Mutex};

use go::errors::Error;

use crate::basicfs::{FILESYSTEM_TYPE_BASIC, new_basic_filesystem};
use crate::fakefs::{FILESYSTEM_TYPE_FAKE, new_fake_filesystem};
use crate::filesystem::Filesystem;

/// Go's `type FilesystemType string`. The constants borrow their text.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct FilesystemType(pub Cow<'static, str>);

impl FilesystemType {
    /// Go's conversion `FilesystemType(s)`.
    pub fn new(s: impl Into<String>) -> FilesystemType {
        FilesystemType(Cow::Owned(s.into()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for FilesystemType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Option modifies a filesystem at creation. An option might be specific
/// to a filesystem-type.
///
/// String is used to detect options with the same effect, i.e. must be different
/// for options with different effects. Meaning if an option has parameters, a
/// representation of those must be part of the returned string.
///
/// Go's `String()` is `Display`; `apply` is unexported in Go.
pub trait Option: Any + fmt::Display + Send + Sync {
    #[doc(hidden)]
    fn apply(&self, fs: Arc<dyn Filesystem>) -> Arc<dyn Filesystem>;
}

/// Factory function type for constructing a custom file system. It takes the URI
/// and options as its parameters.
pub type FilesystemFactory =
    Arc<dyn Fn(&str, &[Arc<dyn Option>]) -> Result<Arc<dyn Filesystem>, Error> + Send + Sync>;

// For each registered file system type, a function to construct a file system.
// Go registers basic and fake from init functions in their files.
pub(crate) static FILESYSTEM_FACTORIES: LazyLock<
    Mutex<HashMap<FilesystemType, FilesystemFactory>>,
> = LazyLock::new(|| {
    let mut m: HashMap<FilesystemType, FilesystemFactory> = HashMap::new();
    let basic: FilesystemFactory = Arc::new(|root: &str, opts: &[Arc<dyn Option>]| {
        Ok(new_basic_filesystem(root, opts) as Arc<dyn Filesystem>)
    });
    m.insert(FILESYSTEM_TYPE_BASIC, basic);
    let fake: FilesystemFactory = Arc::new(|root: &str, opts: &[Arc<dyn Option>]| {
        Ok(new_fake_filesystem(root, opts) as Arc<dyn Filesystem>)
    });
    m.insert(FILESYSTEM_TYPE_FAKE, fake);
    Mutex::new(m)
});

/// Register a function to be called when a filesystem is to be constructed with
/// the specified fsType. The function will receive the URI for the file system as well
/// as all options.
pub fn register_filesystem_type(fs_type: FilesystemType, f: FilesystemFactory) {
    FILESYSTEM_FACTORIES
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert(fs_type, f);
}
