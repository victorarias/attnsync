use std::fmt;

use crate::r#match::append_merge;
use crate::segments::acquire_segments;
use crate::{Matcher, Matchers};

#[derive(Clone, Debug, Default, PartialEq)]
pub struct AnyOf {
    pub matchers: Matchers,
}

pub fn new_any_of(m: Vec<Matcher>) -> AnyOf {
    AnyOf {
        matchers: Matchers(m),
    }
}

#[allow(clippy::len_without_is_empty)]
impl AnyOf {
    pub fn add(&mut self, m: Matcher) {
        self.matchers.push(m);
    }

    pub fn is_match(&self, s: &[u8]) -> bool {
        for m in self.matchers.iter() {
            if m.is_match(s) {
                return true;
            }
        }

        false
    }

    pub fn index(&self, s: &[u8]) -> Option<(usize, Vec<usize>)> {
        let mut index: Option<usize> = None;

        let mut segments = acquire_segments(s.len());
        for m in self.matchers.iter() {
            let Some((idx, seg)) = m.index(s) else {
                continue;
            };

            match index {
                Some(current) if idx > current => continue,

                // here idx == index
                Some(current) if idx == current => segments = append_merge(segments, &seg),

                _ => {
                    index = Some(idx);
                    segments.clear();
                    segments.extend_from_slice(&seg);
                }
            }
        }

        index.map(|index| (index, segments))
    }

    pub fn len(&self) -> i64 {
        let mut l = -1;
        for m in self.matchers.iter() {
            let ml = m.len();
            if l == -1 {
                l = ml;
                continue;
            } else if ml == -1 || l != ml {
                return -1;
            }
        }

        l
    }
}

impl fmt::Display for AnyOf {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "<any_of:[{}]>", self.matchers)
    }
}
