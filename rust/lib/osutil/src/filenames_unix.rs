// Conversion of lib/osutil/filenames_unix.go.

use unicode_normalization::UnicodeNormalization;

pub fn normalized_filename(s: &str) -> String {
    s.nfc().collect()
}

pub fn native_filename(s: &str) -> String {
    s.to_string()
}
