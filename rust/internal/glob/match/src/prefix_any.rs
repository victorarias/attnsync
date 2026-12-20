use std::fmt;

use memchr::memmem;
use strings as sutil;
use strings::utf8::char_indices;

use crate::r#match::LEN_NO;
use crate::segments::acquire_segments;

#[derive(Clone, Debug, Default, PartialEq)]
pub struct PrefixAny {
    pub prefix: String,
    pub separators: Vec<char>,
}

pub fn new_prefix_any(s: &str, sep: Vec<char>) -> PrefixAny {
    PrefixAny {
        prefix: s.to_string(),
        separators: sep,
    }
}

#[allow(clippy::len_without_is_empty)]
impl PrefixAny {
    pub fn index(&self, s: &[u8]) -> Option<(usize, Vec<usize>)> {
        let idx = memmem::find(s, self.prefix.as_bytes())?;

        let n = self.prefix.len();
        let mut sub = &s[idx + n..];
        if let Some(i) = sutil::index_any_runes(sub, &self.separators) {
            sub = &sub[..i];
        }

        let mut seg = acquire_segments(sub.len() + 1);
        seg.push(n);
        for (i, r) in char_indices(sub) {
            seg.push(n + i + r.len_utf8());
        }

        Some((idx, seg))
    }

    pub fn len(&self) -> i64 {
        LEN_NO
    }

    pub fn is_match(&self, s: &[u8]) -> bool {
        if !s.starts_with(self.prefix.as_bytes()) {
            return false;
        }
        sutil::index_any_runes(&s[self.prefix.len()..], &self.separators).is_none()
    }
}

impl fmt::Display for PrefixAny {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "<prefix_any:{}![{}]>",
            self.prefix,
            String::from_iter(&self.separators)
        )
    }
}
