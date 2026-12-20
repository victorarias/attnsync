// Conversion of lib/fs/folding.go.

use go::strings::{to_lower_rune, to_upper_rune};
use unicode_normalization::UnicodeNormalization;

/// UnicodeLowercaseNormalized returns the Unicode lower case variant of s,
/// having also normalized it to normalization form C.
pub fn unicode_lowercase_normalized(s: &str) -> String {
    let (is_ascii, is_lower) = is_ascii(s);
    if is_ascii {
        if is_lower {
            return s.to_string();
        }
        return to_lower_ascii(s);
    }

    to_lower_unicode(s)
}

fn is_ascii(s: &str) -> (bool, bool) {
    let mut is_lower = true;
    for &b in s.as_bytes() {
        if b > 0x7f {
            return (false, is_lower);
        }
        if b.is_ascii_uppercase() {
            is_lower = false;
        }
    }
    (true, is_lower)
}

fn to_lower_ascii(s: &str) -> String {
    let mut b = String::with_capacity(s.len());
    let mut pos = 0;
    for (i, &c) in s.as_bytes().iter().enumerate() {
        if !c.is_ascii_uppercase() {
            continue;
        }
        if pos < i {
            b.push_str(&s[pos..i]);
        }
        pos = i + 1;
        b.push((c + b'a' - b'A') as char);
    }
    if pos != s.len() {
        b.push_str(&s[pos..]);
    }
    b
}

fn to_lower_unicode(s: &str) -> String {
    let Some(i) = first_case_change(s) else {
        return s.nfc().collect();
    };

    let mut rs = String::with_capacity(4 - 1 + s.len());
    rs.push_str(&s[..i]);

    for r in s[i..].chars() {
        if r <= '\u{ff}' && r != 'µ' {
            rs.push(to_lower_rune(r));
        } else {
            rs.push(to_lower_rune(to_upper_rune(r)));
        }
    }
    rs.nfc().collect()
}

/// Byte index of the first rune r s.t. lower(upper(r)) != r (Go's -1 is `None`).
fn first_case_change(s: &str) -> Option<usize> {
    for (i, r) in s.char_indices() {
        if r <= '\u{7f}' {
            if !r.is_ascii_uppercase() {
                continue;
            }
            return Some(i);
        }
        if to_lower_rune(to_upper_rune(r)) != r {
            return Some(i);
        }
    }
    None
}
