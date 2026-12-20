use std::fmt;

use strings::utf8::char_indices;

use crate::r#match::LEN_NO;
use crate::segments::acquire_segments;

#[derive(Clone, Debug, Default, PartialEq)]
pub struct Max {
    pub limit: i64,
}

pub fn new_max(l: i64) -> Max {
    Max { limit: l }
}

#[allow(clippy::len_without_is_empty)]
impl Max {
    pub fn is_match(&self, s: &[u8]) -> bool {
        let mut l = 0;
        for _ in char_indices(s) {
            l += 1;
            if l > self.limit {
                return false;
            }
        }

        true
    }

    pub fn index(&self, s: &[u8]) -> Option<(usize, Vec<usize>)> {
        let mut segments = acquire_segments((self.limit + 1) as usize);
        segments.push(0);
        let mut count = 0;
        for (i, r) in char_indices(s) {
            count += 1;
            if count > self.limit {
                break;
            }
            segments.push(i + r.len_utf8());
        }

        Some((0, segments))
    }

    pub fn len(&self) -> i64 {
        LEN_NO
    }
}

impl fmt::Display for Max {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "<max:{}>", self.limit)
    }
}
