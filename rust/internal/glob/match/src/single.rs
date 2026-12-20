use std::fmt;

use strings::utf8::{char_indices, decode_rune};

use crate::r#match::LEN_ONE;
use crate::segments::segments_by_rune_length;

/// single represents ?
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Single {
    pub separators: Vec<char>,
}

pub fn new_single(s: Vec<char>) -> Single {
    Single { separators: s }
}

#[allow(clippy::len_without_is_empty)]
impl Single {
    pub fn is_match(&self, s: &[u8]) -> bool {
        let (r, w) = decode_rune(s);
        if s.len() > w {
            return false;
        }

        runes::index_rune(&self.separators, r).is_none()
    }

    pub fn len(&self) -> i64 {
        LEN_ONE
    }

    pub fn index(&self, s: &[u8]) -> Option<(usize, Vec<usize>)> {
        for (i, r) in char_indices(s) {
            if runes::index_rune(&self.separators, r).is_none() {
                return Some((i, segments_by_rune_length(r.len_utf8())));
            }
        }

        None
    }
}

impl fmt::Display for Single {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "<single:![{}]>", String::from_iter(&self.separators))
    }
}
