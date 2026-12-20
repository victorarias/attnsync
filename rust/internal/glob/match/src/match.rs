// todo common table of rune's length

use std::fmt;
use std::ops::{Deref, DerefMut};

use crate::{
    Any, AnyOf, BTree, Contains, EveryOf, List, Max, Min, Nothing, Prefix, PrefixAny, PrefixSuffix,
    Range, Row, Single, Suffix, SuffixAny, Super, Text,
};

pub(crate) const LEN_ONE: i64 = 1;
pub(crate) const LEN_ZERO: i64 = 0;
pub(crate) const LEN_NO: i64 = -1;

/// Go's `Matcher` interface, which every type of this package implements
/// and the compiler type-switches on: an enum of those types.
///
/// The input is a Go string, so bytes (see NOTES.md). `index` gives Go's
/// `(int, []int)`: the offset of the first match and the lengths it can
/// have there, or None for Go's `-1, nil`.
#[derive(Clone, Debug, PartialEq)]
pub enum Matcher {
    Any(Any),
    AnyOf(AnyOf),
    BTree(BTree),
    Contains(Contains),
    EveryOf(EveryOf),
    List(List),
    Max(Max),
    Min(Min),
    Nothing(Nothing),
    Prefix(Prefix),
    PrefixAny(PrefixAny),
    PrefixSuffix(PrefixSuffix),
    Range(Range),
    Row(Row),
    Single(Single),
    Suffix(Suffix),
    SuffixAny(SuffixAny),
    Super(Super),
    Text(Text),
}

macro_rules! each_matcher {
    ($self:expr, $m:ident => $e:expr) => {
        match $self {
            Matcher::Any($m) => $e,
            Matcher::AnyOf($m) => $e,
            Matcher::BTree($m) => $e,
            Matcher::Contains($m) => $e,
            Matcher::EveryOf($m) => $e,
            Matcher::List($m) => $e,
            Matcher::Max($m) => $e,
            Matcher::Min($m) => $e,
            Matcher::Nothing($m) => $e,
            Matcher::Prefix($m) => $e,
            Matcher::PrefixAny($m) => $e,
            Matcher::PrefixSuffix($m) => $e,
            Matcher::Range($m) => $e,
            Matcher::Row($m) => $e,
            Matcher::Single($m) => $e,
            Matcher::Suffix($m) => $e,
            Matcher::SuffixAny($m) => $e,
            Matcher::Super($m) => $e,
            Matcher::Text($m) => $e,
        }
    };
}

#[allow(clippy::len_without_is_empty)]
impl Matcher {
    pub fn is_match(&self, s: &[u8]) -> bool {
        each_matcher!(self, m => m.is_match(s))
    }

    pub fn index(&self, s: &[u8]) -> Option<(usize, Vec<usize>)> {
        each_matcher!(self, m => m.index(s))
    }

    pub fn len(&self) -> i64 {
        each_matcher!(self, m => m.len())
    }
}

impl fmt::Display for Matcher {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        each_matcher!(self, m => m.fmt(f))
    }
}

macro_rules! from_matcher {
    ($($t:ident),*) => {
        $(impl From<$t> for Matcher {
            fn from(m: $t) -> Matcher {
                Matcher::$t(m)
            }
        })*
    };
}

from_matcher!(
    Any,
    AnyOf,
    BTree,
    Contains,
    EveryOf,
    List,
    Max,
    Min,
    Nothing,
    Prefix,
    PrefixAny,
    PrefixSuffix,
    Range,
    Row,
    Single,
    Suffix,
    SuffixAny,
    Super,
    Text
);

#[derive(Clone, Debug, Default, PartialEq)]
pub struct Matchers(pub Vec<Matcher>);

impl Deref for Matchers {
    type Target = Vec<Matcher>;

    fn deref(&self) -> &Vec<Matcher> {
        &self.0
    }
}

impl DerefMut for Matchers {
    fn deref_mut(&mut self) -> &mut Vec<Matcher> {
        &mut self.0
    }
}

impl fmt::Display for Matchers {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let s: Vec<String> = self.iter().map(|matcher| matcher.to_string()).collect();

        f.write_str(&s.join(","))
    }
}

/// appendMerge merges and sorts given already SORTED and UNIQUE segments.
pub(crate) fn append_merge(mut target: Vec<usize>, sub: &[usize]) -> Vec<usize> {
    let (lt, ls) = (target.len(), sub.len());
    let mut out = Vec::with_capacity(lt + ls);

    let (mut x, mut y) = (0, 0);
    while x < lt || y < ls {
        if x >= lt {
            out.extend_from_slice(&sub[y..]);
            break;
        }

        if y >= ls {
            out.extend_from_slice(&target[x..]);
            break;
        }

        let x_value = target[x];
        let y_value = sub[y];

        match x_value.cmp(&y_value) {
            std::cmp::Ordering::Equal => {
                out.push(x_value);
                x += 1;
                y += 1;
            }

            std::cmp::Ordering::Less => {
                out.push(x_value);
                x += 1;
            }

            std::cmp::Ordering::Greater => {
                out.push(y_value);
                y += 1;
            }
        }
    }

    target.clear();
    target.extend_from_slice(&out);

    target
}

pub(crate) fn reverse_segments(input: &mut [usize]) {
    input.reverse();
}
