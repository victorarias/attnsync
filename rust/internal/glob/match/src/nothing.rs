use std::fmt;

use crate::r#match::LEN_ZERO;
use crate::segments::segments0;

#[derive(Clone, Debug, Default, PartialEq)]
pub struct Nothing {}

pub fn new_nothing() -> Nothing {
    Nothing {}
}

#[allow(clippy::len_without_is_empty)]
impl Nothing {
    pub fn is_match(&self, s: &[u8]) -> bool {
        s.is_empty()
    }

    pub fn index(&self, _s: &[u8]) -> Option<(usize, Vec<usize>)> {
        Some((0, segments0()))
    }

    pub fn len(&self) -> i64 {
        LEN_ZERO
    }
}

impl fmt::Display for Nothing {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("<nothing>")
    }
}
