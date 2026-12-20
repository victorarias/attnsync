use std::fmt;

use strings::utf8::char_indices;

use crate::r#match::LEN_NO;
use crate::segments::acquire_segments;

#[derive(Clone, Debug, Default, PartialEq)]
pub struct Min {
    pub limit: i64,
}

pub fn new_min(l: i64) -> Min {
    Min { limit: l }
}

#[allow(clippy::len_without_is_empty)]
impl Min {
    pub fn is_match(&self, s: &[u8]) -> bool {
        let mut l = 0;
        for _ in char_indices(s) {
            l += 1;
            if l >= self.limit {
                return true;
            }
        }

        false
    }

    pub fn index(&self, s: &[u8]) -> Option<(usize, Vec<usize>)> {
        let mut count = 0;

        let c = s.len() as i64 - self.limit + 1;
        if c <= 0 {
            return None;
        }

        let mut segments = acquire_segments(c as usize);
        for (i, r) in char_indices(s) {
            count += 1;
            if count >= self.limit {
                segments.push(i + r.len_utf8());
            }
        }

        if segments.is_empty() {
            return None;
        }

        Some((0, segments))
    }

    pub fn len(&self) -> i64 {
        LEN_NO
    }
}

impl fmt::Display for Min {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "<min:{}>", self.limit)
    }
}
