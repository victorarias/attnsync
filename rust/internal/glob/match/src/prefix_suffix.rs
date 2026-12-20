use std::fmt;

use memchr::memmem;

use crate::r#match::{LEN_NO, reverse_segments};
use crate::segments::acquire_segments;

#[derive(Clone, Debug, Default, PartialEq)]
pub struct PrefixSuffix {
    pub prefix: String,
    pub suffix: String,
}

pub fn new_prefix_suffix(p: &str, s: &str) -> PrefixSuffix {
    PrefixSuffix {
        prefix: p.to_string(),
        suffix: s.to_string(),
    }
}

#[allow(clippy::len_without_is_empty)]
impl PrefixSuffix {
    pub fn index(&self, s: &[u8]) -> Option<(usize, Vec<usize>)> {
        let prefix_idx = memmem::find(s, self.prefix.as_bytes())?;

        let suffix_len = self.suffix.len();
        if suffix_len == 0 {
            return Some((prefix_idx, vec![s.len() - prefix_idx]));
        }

        if s.len() - prefix_idx == 0 {
            return None;
        }

        let mut segments = acquire_segments(s.len() - prefix_idx);
        let mut sub = &s[prefix_idx..];
        while let Some(suffix_idx) = memmem::rfind(sub, self.suffix.as_bytes()) {
            segments.push(suffix_idx + suffix_len);
            sub = &sub[..suffix_idx];
        }

        if segments.is_empty() {
            return None;
        }

        reverse_segments(&mut segments);

        Some((prefix_idx, segments))
    }

    pub fn len(&self) -> i64 {
        LEN_NO
    }

    pub fn is_match(&self, s: &[u8]) -> bool {
        s.starts_with(self.prefix.as_bytes()) && s.ends_with(self.suffix.as_bytes())
    }
}

impl fmt::Display for PrefixSuffix {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "<prefix_suffix:[{},{}]>", self.prefix, self.suffix)
    }
}
