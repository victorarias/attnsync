use std::fmt;

use memchr::memmem;
use strings as sutil;

use crate::r#match::LEN_NO;

#[derive(Clone, Debug, Default, PartialEq)]
pub struct SuffixAny {
    pub suffix: String,
    pub separators: Vec<char>,
}

pub fn new_suffix_any(s: &str, sep: Vec<char>) -> SuffixAny {
    SuffixAny {
        suffix: s.to_string(),
        separators: sep,
    }
}

#[allow(clippy::len_without_is_empty)]
impl SuffixAny {
    pub fn index(&self, s: &[u8]) -> Option<(usize, Vec<usize>)> {
        let idx = memmem::find(s, self.suffix.as_bytes())?;

        let i = sutil::last_index_any_runes(&s[..idx], &self.separators).map_or(0, |i| i + 1);

        Some((i, vec![idx + self.suffix.len() - i]))
    }

    pub fn len(&self) -> i64 {
        LEN_NO
    }

    pub fn is_match(&self, s: &[u8]) -> bool {
        if !s.ends_with(self.suffix.as_bytes()) {
            return false;
        }
        sutil::index_any_runes(&s[..s.len() - self.suffix.len()], &self.separators).is_none()
    }
}

impl fmt::Display for SuffixAny {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "<suffix_any:![{}]{}>",
            String::from_iter(&self.separators),
            self.suffix
        )
    }
}
