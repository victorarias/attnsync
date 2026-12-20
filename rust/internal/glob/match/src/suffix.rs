use std::fmt;

use memchr::memmem;

use crate::r#match::LEN_NO;

#[derive(Clone, Debug, Default, PartialEq)]
pub struct Suffix {
    pub suffix: String,
}

pub fn new_suffix(s: &str) -> Suffix {
    Suffix {
        suffix: s.to_string(),
    }
}

#[allow(clippy::len_without_is_empty)]
impl Suffix {
    pub fn len(&self) -> i64 {
        LEN_NO
    }

    pub fn is_match(&self, s: &[u8]) -> bool {
        s.ends_with(self.suffix.as_bytes())
    }

    pub fn index(&self, s: &[u8]) -> Option<(usize, Vec<usize>)> {
        let idx = memmem::find(s, self.suffix.as_bytes())?;

        Some((0, vec![idx + self.suffix.len()]))
    }
}

impl fmt::Display for Suffix {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "<suffix:{}>", self.suffix)
    }
}
