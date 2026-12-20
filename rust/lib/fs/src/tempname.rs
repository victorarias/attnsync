// Conversion of lib/fs/tempname.go.

use go::filepath;
use sha2::{Digest, Sha256};

pub const WINDOWS_TEMP_PREFIX: &str = "~syncthing~";
pub const UNIX_TEMP_PREFIX: &str = ".syncthing.";

fn temp_prefix() -> &'static str {
    if build::IS_WINDOWS {
        WINDOWS_TEMP_PREFIX
    } else {
        UNIX_TEMP_PREFIX
    }
}

// Real filesystems usually handle 255 bytes. encfs has varying and
// confusing file name limits. We take a safe way out and switch to hashing
// quite early.
const MAX_FILENAME_LENGTH: usize = 160 - UNIX_TEMP_PREFIX.len() - ".tmp".len();

/// IsTemporary is true if the file name has the temporary prefix. Regardless
/// of the normally used prefix, the standard Windows and Unix temp prefixes
/// are always recognized as temp files.
pub fn is_temporary(name: &str) -> bool {
    let name = filepath::base(name);
    name.starts_with(WINDOWS_TEMP_PREFIX) || name.starts_with(UNIX_TEMP_PREFIX)
}

pub fn temp_name_with_prefix(name: &str, prefix: &str) -> String {
    let tdir = filepath::dir(name);
    let tbase = filepath::base(name);
    let tname = if tbase.len() > MAX_FILENAME_LENGTH {
        let sum = Sha256::digest(tbase.as_bytes());
        let hex: String = sum.iter().map(|b| format!("{b:02x}")).collect();
        format!("{prefix}{hex}.tmp")
    } else {
        format!("{prefix}{tbase}.tmp")
    };
    filepath::join(&[tdir.as_str(), tname.as_str()])
}

pub fn temp_name(name: &str) -> String {
    temp_name_with_prefix(name, temp_prefix())
}
