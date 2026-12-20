use std::fmt;

use strings::utf8::{char_indices, decode_rune};

use crate::r#match::LEN_ONE;
use crate::segments::segments_by_rune_length;

#[derive(Clone, Debug, Default, PartialEq)]
pub struct Range {
    pub lo: char,
    pub hi: char,
    pub not: bool,
}

pub fn new_range(lo: char, hi: char, not: bool) -> Range {
    Range { lo, hi, not }
}

#[allow(clippy::len_without_is_empty)]
impl Range {
    pub fn len(&self) -> i64 {
        LEN_ONE
    }

    pub fn is_match(&self, s: &[u8]) -> bool {
        let (r, w) = decode_rune(s);
        if s.len() > w {
            return false;
        }

        let in_range = r >= self.lo && r <= self.hi;

        in_range == !self.not
    }

    pub fn index(&self, s: &[u8]) -> Option<(usize, Vec<usize>)> {
        for (i, r) in char_indices(s) {
            if self.not != (r >= self.lo && r <= self.hi) {
                return Some((i, segments_by_rune_length(r.len_utf8())));
            }
        }

        None
    }
}

impl fmt::Display for Range {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let not = if self.not { "!" } else { "" };
        write!(f, "<range:{}[{},{}]>", not, self.lo, self.hi)
    }
}
