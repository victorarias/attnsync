use std::fmt;

use crate::segments::acquire_segments;
use crate::{Matcher, Matchers};

#[derive(Clone, Debug, Default, PartialEq)]
pub struct EveryOf {
    pub matchers: Matchers,
}

pub fn new_every_of(m: Vec<Matcher>) -> EveryOf {
    EveryOf {
        matchers: Matchers(m),
    }
}

#[allow(clippy::len_without_is_empty)]
impl EveryOf {
    pub fn add(&mut self, m: Matcher) {
        self.matchers.push(m);
    }

    pub fn len(&self) -> i64 {
        let mut l = 0;
        for m in self.matchers.iter() {
            let ml = m.len();
            if l > 0 {
                l += ml;
            } else {
                return -1;
            }
        }

        l
    }

    pub fn index(&self, s: &[u8]) -> Option<(usize, Vec<usize>)> {
        let mut index = 0;
        let mut offset = 0;

        // make `in` with cap as len(s),
        // cause it is the maximum size of output segments values
        let mut next = acquire_segments(s.len());
        let mut current = acquire_segments(s.len());

        let mut sub = s;
        for (i, m) in self.matchers.iter().enumerate() {
            let (idx, seg) = m.index(sub)?;

            if i == 0 {
                // we use copy here instead of `current = seg`
                // cause seg is a slice from reusable buffer `in`
                // and it could be overwritten in next iteration
                current.extend_from_slice(&seg);
            } else {
                // clear the next
                next.clear();

                // Go: ex+delta == n, with delta := index - (idx + offset),
                // which can be negative.
                for &ex in &current {
                    for &n in &seg {
                        if ex + index == n + idx + offset {
                            next.push(n);
                        }
                    }
                }

                if next.is_empty() {
                    return None;
                }

                current.clear();
                current.extend_from_slice(&next);
            }

            index = idx + offset;
            sub = &s[index..];
            offset += idx;
        }

        Some((index, current))
    }

    pub fn is_match(&self, s: &[u8]) -> bool {
        for m in self.matchers.iter() {
            if !m.is_match(s) {
                return false;
            }
        }

        true
    }
}

impl fmt::Display for EveryOf {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "<every_of:[{}]>", self.matchers)
    }
}
