use std::fmt;

use strings::utf8::char_indices;

use crate::r#match::LEN_NO;
use crate::segments::acquire_segments;

#[derive(Clone, Debug, Default, PartialEq)]
pub struct Super {}

pub fn new_super() -> Super {
    Super {}
}

#[allow(clippy::len_without_is_empty)]
impl Super {
    pub fn is_match(&self, _s: &[u8]) -> bool {
        true
    }

    pub fn len(&self) -> i64 {
        LEN_NO
    }

    pub fn index(&self, s: &[u8]) -> Option<(usize, Vec<usize>)> {
        let mut segments = acquire_segments(s.len() + 1);
        for (i, _) in char_indices(s) {
            segments.push(i);
        }
        segments.push(s.len());

        Some((0, segments))
    }
}

impl fmt::Display for Super {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("<super>")
    }
}
