use std::fmt;

use memchr::memmem;

/// raw represents raw string to match
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Text {
    pub str: String,
    pub runes_length: i64,
    pub bytes_length: i64,
    pub segments: Vec<usize>,
}

pub fn new_text(s: &str) -> Text {
    Text {
        str: s.to_string(),
        runes_length: s.chars().count() as i64,
        bytes_length: s.len() as i64,
        segments: vec![s.len()],
    }
}

#[allow(clippy::len_without_is_empty)]
impl Text {
    pub fn is_match(&self, s: &[u8]) -> bool {
        self.str.as_bytes() == s
    }

    pub fn len(&self) -> i64 {
        self.runes_length
    }

    pub fn index(&self, s: &[u8]) -> Option<(usize, Vec<usize>)> {
        let index = memmem::find(s, self.str.as_bytes())?;

        Some((index, self.segments.clone()))
    }
}

impl fmt::Display for Text {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "<text:`{}`>", self.str)
    }
}
