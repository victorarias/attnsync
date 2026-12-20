use std::fmt;

use strings::utf8::{char_indices, decode_rune};

use crate::r#match::LEN_ONE;
use crate::segments::segments_by_rune_length;

#[derive(Clone, Debug, Default, PartialEq)]
pub struct List {
    pub list: Vec<char>,
    pub not: bool,
}

pub fn new_list(list: Vec<char>, not: bool) -> List {
    List { list, not }
}

#[allow(clippy::len_without_is_empty)]
impl List {
    pub fn is_match(&self, s: &[u8]) -> bool {
        let (r, w) = decode_rune(s);
        if s.len() > w {
            return false;
        }

        let in_list = runes::index_rune(&self.list, r).is_some();
        in_list == !self.not
    }

    pub fn len(&self) -> i64 {
        LEN_ONE
    }

    pub fn index(&self, s: &[u8]) -> Option<(usize, Vec<usize>)> {
        for (i, r) in char_indices(s) {
            if self.not == runes::index_rune(&self.list, r).is_none() {
                return Some((i, segments_by_rune_length(r.len_utf8())));
            }
        }

        None
    }
}

impl fmt::Display for List {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let not = if self.not { "!" } else { "" };

        write!(f, "<list:{}[{}]>", not, String::from_iter(&self.list))
    }
}
