// Conversion of lib/osutil/filenames_darwin.go.

use unicode_normalization::UnicodeNormalization;

pub fn normalized_filename(s: &str) -> String {
    s.nfc().collect()
}

pub fn native_filename(s: &str) -> String {
    s.nfd().collect()
}
