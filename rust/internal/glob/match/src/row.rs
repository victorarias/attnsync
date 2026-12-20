use std::fmt;

use strings::utf8::char_indices;

use crate::{Matcher, Matchers};

#[derive(Clone, Debug, Default, PartialEq)]
pub struct Row {
    pub matchers: Matchers,
    pub runes_length: i64,
    pub segments: Vec<usize>,
}

/// As in Go, the one segment is the length in runes, though segments are
/// byte lengths.
pub fn new_row(len: i64, m: Vec<Matcher>) -> Row {
    Row {
        matchers: Matchers(m),
        runes_length: len,
        segments: vec![len as usize],
    }
}

#[allow(clippy::len_without_is_empty)]
impl Row {
    fn match_all(&self, s: &[u8]) -> bool {
        let mut idx = 0;
        for m in self.matchers.iter() {
            let length = m.len();

            let mut rune_count = 0;
            let mut byte_idx = 0;
            for (_, r) in char_indices(&s[idx..]) {
                rune_count += 1;
                byte_idx += r.len_utf8();
                if rune_count == length {
                    break;
                }
            }

            if rune_count < length || !m.is_match(&s[idx..idx + byte_idx]) {
                return false;
            }

            idx += byte_idx;
        }

        true
    }

    fn len_ok(&self, s: &[u8]) -> bool {
        let mut i = 0;
        for _ in char_indices(s) {
            i += 1;
            if i > self.runes_length {
                return false;
            }
        }
        self.runes_length == i
    }

    pub fn is_match(&self, s: &[u8]) -> bool {
        self.len_ok(s) && self.match_all(s)
    }

    pub fn len(&self) -> i64 {
        self.runes_length
    }

    pub fn index(&self, s: &[u8]) -> Option<(usize, Vec<usize>)> {
        for (i, _) in char_indices(s) {
            if ((s.len() - i) as i64) < self.runes_length {
                break;
            }
            if self.match_all(&s[i..]) {
                return Some((i, self.segments.clone()));
            }
        }
        None
    }
}

impl fmt::Display for Row {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "<row_{}:[{}]>", self.runes_length, self.matchers)
    }
}
