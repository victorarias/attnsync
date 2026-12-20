use std::fmt;

use strings::utf8::decode_rune;

use crate::Matcher;

#[derive(Clone, Debug, PartialEq)]
pub struct BTree {
    pub value: Box<Matcher>,
    pub left: Option<Box<Matcher>>,
    pub right: Option<Box<Matcher>>,
    pub value_length_runes: i64,
    pub left_length_runes: i64,
    pub right_length_runes: i64,
    pub length_runes: i64,
}

pub fn new_btree(value: Matcher, left: Option<Matcher>, right: Option<Matcher>) -> BTree {
    let mut tree = BTree {
        value_length_runes: value.len(),
        left_length_runes: 0,
        right_length_runes: 0,
        length_runes: 0,
        value: Box::new(value),
        left: left.map(Box::new),
        right: right.map(Box::new),
    };

    let mut len_ok = true;
    if tree.value_length_runes == -1 {
        len_ok = false;
    }

    if let Some(left) = &tree.left {
        tree.left_length_runes = left.len();
        if tree.left_length_runes == -1 {
            len_ok = false;
        }
    }

    if let Some(right) = &tree.right {
        tree.right_length_runes = right.len();
        if tree.right_length_runes == -1 {
            len_ok = false;
        }
    }

    if len_ok {
        tree.length_runes =
            tree.left_length_runes + tree.value_length_runes + tree.right_length_runes;
    } else {
        tree.length_runes = -1;
    }

    tree
}

#[allow(clippy::len_without_is_empty)]
impl BTree {
    pub fn len(&self) -> i64 {
        self.length_runes
    }

    // todo? Go leaves an unfinished implementation commented out here.
    pub fn index(&self, _s: &[u8]) -> Option<(usize, Vec<usize>)> {
        None
    }

    pub fn is_match(&self, s: &[u8]) -> bool {
        let input_len = s.len();
        // try to cut unnecessary parts
        // by knowledge of length of right and left part
        let (mut offset, limit) = self.offset_limit(input_len as i64);

        while offset < limit {
            // offset < limit <= input_len, so both are offsets into s.
            let (start, end) = (offset as usize, limit as usize);

            // search for matching part in substring
            let Some((index, segments)) = self.value.index(&s[start..end]) else {
                return false;
            };

            let l = &s[..start + index];
            let left = match &self.left {
                Some(left) => left.is_match(l),
                None => l.is_empty(),
            };

            if left {
                for &length in segments.iter().rev() {
                    // if there is no string for the right branch
                    let r: &[u8] = if input_len <= start + index + length {
                        &[]
                    } else {
                        &s[start + index + length..]
                    };

                    let right = match &self.right {
                        Some(right) => right.is_match(r),
                        None => r.is_empty(),
                    };

                    if right {
                        return true;
                    }
                }
            }

            let (_, step) = decode_rune(&s[start + index..]);
            offset += (index + step) as i64;
        }

        false
    }

    /// Go's ints: limit is negative when the right part is longer than the
    /// input.
    fn offset_limit(&self, input_len: i64) -> (i64, i64) {
        // self.Length, self.RLen and self.LLen are values meaning the length of runes for each part
        // here we manipulating byte length for better optimizations
        // but these checks still works, cause minLen of 1-rune string is 1 byte.
        if self.length_runes != -1 && self.length_runes > input_len {
            return (0, 0);
        }
        let mut offset = 0;
        if self.left_length_runes >= 0 {
            offset = self.left_length_runes;
        }
        let limit = if self.right_length_runes >= 0 {
            input_len - self.right_length_runes
        } else {
            input_len
        };
        (offset, limit)
    }
}

impl fmt::Display for BTree {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        const N: &str = "<nil>";
        let l = match &self.left {
            None => N.to_string(),
            Some(left) => left.to_string(),
        };
        let r = match &self.right {
            None => N.to_string(),
            Some(right) => right.to_string(),
        };

        write!(f, "<btree:[{}<-{}->{}]>", l, self.value, r)
    }
}
