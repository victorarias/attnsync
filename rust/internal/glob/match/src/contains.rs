use std::fmt;

use memchr::memmem;
use strings::utf8::char_indices;

use crate::r#match::LEN_NO;
use crate::segments::acquire_segments;

#[derive(Clone, Debug, Default, PartialEq)]
pub struct Contains {
    pub needle: String,
    pub not: bool,
}

pub fn new_contains(needle: &str, not: bool) -> Contains {
    Contains {
        needle: needle.to_string(),
        not,
    }
}

#[allow(clippy::len_without_is_empty)]
impl Contains {
    pub fn is_match(&self, s: &[u8]) -> bool {
        memmem::find(s, self.needle.as_bytes()).is_some() != self.not
    }

    pub fn index(&self, mut s: &[u8]) -> Option<(usize, Vec<usize>)> {
        let mut offset = 0;

        let idx = memmem::find(s, self.needle.as_bytes());

        if !self.not {
            let idx = idx?;

            offset = idx + self.needle.len();
            if s.len() <= offset {
                return Some((0, vec![offset]));
            }
            s = &s[offset..];
        } else if let Some(idx) = idx {
            s = &s[..idx];
        }

        let mut segments = acquire_segments(s.len() + 1);
        for (i, _) in char_indices(s) {
            segments.push(offset + i);
        }

        segments.push(offset + s.len());
        Some((0, segments))
    }

    pub fn len(&self) -> i64 {
        LEN_NO
    }
}

impl fmt::Display for Contains {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let not = if self.not { "!" } else { "" };
        write!(f, "<contains:{}[{}]>", not, self.needle)
    }
}
