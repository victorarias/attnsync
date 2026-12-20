use std::fmt;

use memchr::memmem;
use strings::utf8::char_indices;

use crate::r#match::LEN_NO;
use crate::segments::acquire_segments;

#[derive(Clone, Debug, Default, PartialEq)]
pub struct Prefix {
    pub prefix: String,
}

pub fn new_prefix(p: &str) -> Prefix {
    Prefix {
        prefix: p.to_string(),
    }
}

#[allow(clippy::len_without_is_empty)]
impl Prefix {
    pub fn index(&self, s: &[u8]) -> Option<(usize, Vec<usize>)> {
        let idx = memmem::find(s, self.prefix.as_bytes())?;

        let length = self.prefix.len();
        let sub: &[u8] = if s.len() > idx + length {
            &s[idx + length..]
        } else {
            &[]
        };

        let mut segments = acquire_segments(sub.len() + 1);
        segments.push(length);
        for (i, r) in char_indices(sub) {
            segments.push(length + i + r.len_utf8());
        }

        Some((idx, segments))
    }

    pub fn len(&self) -> i64 {
        LEN_NO
    }

    pub fn is_match(&self, s: &[u8]) -> bool {
        s.starts_with(self.prefix.as_bytes())
    }
}

impl fmt::Display for Prefix {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "<prefix:{}>", self.prefix)
    }
}
