use std::fmt;

use strings::utf8::char_indices;

use crate::r#match::LEN_NO;
use crate::segments::{acquire_segments, segments0};

#[derive(Clone, Debug, Default, PartialEq)]
pub struct Any {
    pub separators: Vec<char>,
}

pub fn new_any(s: Vec<char>) -> Any {
    Any { separators: s }
}

#[allow(clippy::len_without_is_empty)]
impl Any {
    pub fn is_match(&self, s: &[u8]) -> bool {
        strings::index_any_runes(s, &self.separators).is_none()
    }

    pub fn index(&self, mut s: &[u8]) -> Option<(usize, Vec<usize>)> {
        let found = strings::index_any_runes(s, &self.separators);
        match found {
            None => {}
            Some(0) => return Some((0, segments0())),
            Some(found) => s = &s[..found],
        }

        let mut segments = acquire_segments(s.len());
        for (i, _) in char_indices(s) {
            segments.push(i);
        }
        segments.push(s.len());

        Some((0, segments))
    }

    pub fn len(&self) -> i64 {
        LEN_NO
    }
}

impl fmt::Display for Any {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "<any:![{}]>", String::from_iter(&self.separators))
    }
}
