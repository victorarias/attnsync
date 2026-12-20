use std::fmt;

use data_encoding::HEXLOWER_PERMISSIVE;
use go::errors::{self, Error};
use go::strconv::quote;

use crate::deviceid::ShortID;

/// The Vector type represents a version vector. The zero value is a usable
/// version vector. The vector has slice semantics and some operations on it
/// are "append-like" in that they may return the same vector modified, or v
/// new allocated Vector with the modified contents.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub struct Vector {
    pub counters: Vec<Counter>,
}

impl fmt::Display for Vector {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (i, c) in self.counters.iter().enumerate() {
            if i > 0 {
                f.write_str(",")?;
            }
            write!(f, "{:016x}:{}", c.id.0, c.value)?;
        }
        Ok(())
    }
}

impl Vector {
    pub fn human_string(&self) -> String {
        let mut buf = String::new();
        for (i, c) in self.counters.iter().enumerate() {
            if i > 0 {
                buf.push(',');
            }
            buf.push_str(&format!("{}:{}", c.id, c.value));
        }
        buf
    }

    pub fn to_wire(&self) -> bep::Vector {
        bep::Vector {
            counters: self
                .counters
                .iter()
                .copied()
                .map(Counter::to_wire)
                .collect(),
        }
    }
}

pub fn vector_from_wire(w: Option<&bep::Vector>) -> Vector {
    let mut v = Vector::default();
    let Some(w) = w else {
        return v;
    };
    if w.counters.is_empty() {
        return v;
    }
    v.counters = w.counters.iter().map(counter_from_wire).collect();
    v
}

pub fn vector_from_string(s: &str) -> Result<Vector, Error> {
    let pairs: Vec<&str> = s.split(',').collect();
    let mut v = Vector {
        counters: Vec::with_capacity(pairs.len()),
    };
    for pair in pairs {
        let Some((id_str, val_str)) = pair.split_once(':') else {
            return Err(errors::new(format!("bad pair {}", quote(pair))));
        };
        let Ok(idslice) = HEXLOWER_PERMISSIVE.decode(id_str.as_bytes()) else {
            return Err(errors::new(format!("bad id in pair {}", quote(pair))));
        };
        let mut idbs = [0u8; 8];
        let start = 8usize
            .checked_sub(idslice.len())
            .expect("slice bounds out of range");
        idbs[start..].copy_from_slice(&idslice);
        let id = u64::from_be_bytes(idbs);
        let val = match parse_uint(val_str) {
            Some(val) => val,
            None => return Err(errors::new(format!("bad val in pair {}", quote(pair)))),
        };
        v.counters.push(Counter {
            id: ShortID(id),
            value: val,
        });
    }
    Ok(v)
}

/// Go's `strconv.ParseUint(s, 10, 64)`: decimal digits only, no sign.
fn parse_uint(s: &str) -> Option<u64> {
    if s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    s.parse().ok()
}

/// Counter represents a single counter in the version vector.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct Counter {
    pub id: ShortID,
    pub value: u64,
}

impl Counter {
    fn to_wire(self) -> bep::Counter {
        bep::Counter {
            id: self.id.0,
            value: self.value,
        }
    }
}

fn counter_from_wire(w: &bep::Counter) -> Counter {
    Counter {
        id: ShortID(w.id),
        value: w.value,
    }
}

impl Vector {
    /// Update returns a Vector with the index for the specific ID incremented by
    /// one. If it is possible, the vector v is updated and returned. If it is not,
    /// a copy will be created, updated and returned.
    pub fn update(self, id: ShortID) -> Vector {
        let now = go::time::now().unix() as u64;
        self.update_with_now(id, now)
    }

    pub(crate) fn update_with_now(mut self, id: ShortID, now: u64) -> Vector {
        for i in 0..self.counters.len() {
            if self.counters[i].id == id {
                // Update an existing index
                self.counters[i].value = (self.counters[i].value + 1).max(now);
                return self;
            } else if self.counters[i].id > id {
                // Insert a new index
                self.counters.insert(
                    i,
                    Counter {
                        id,
                        value: now.max(1),
                    },
                );
                return self;
            }
        }

        // Append a new index
        self.counters.push(Counter {
            id,
            value: now.max(1),
        });
        self
    }

    /// Merge returns the vector containing the maximum indexes from v and b. If it
    /// is possible, the vector v is updated and returned. If it is not, a copy
    /// will be created, updated and returned.
    pub fn merge(mut self, b: &Vector) -> Vector {
        let (mut vi, mut bi) = (0, 0);
        while bi < b.counters.len() {
            if vi == self.counters.len() {
                // We've reach the end of v, all that remains are appends
                self.counters.extend_from_slice(&b.counters[bi..]);
                return self;
            }

            if self.counters[vi].id > b.counters[bi].id {
                // The index from b should be inserted here
                self.counters.insert(vi, b.counters[bi]);
            }

            if self.counters[vi].id == b.counters[bi].id {
                let val = b.counters[bi].value;
                if val > self.counters[vi].value {
                    self.counters[vi].value = val;
                }
            }

            if bi < b.counters.len() && self.counters[vi].id == b.counters[bi].id {
                bi += 1;
            }
            vi += 1;
        }

        self
    }

    /// Copy returns an identical vector that is not shared with v.
    pub fn copy(&self) -> Vector {
        self.clone()
    }

    /// Equal returns true when the two vectors are equivalent.
    pub fn equal(&self, b: &Vector) -> bool {
        self.compare(b) == Ordering::Equal
    }

    /// LesserEqual returns true when the two vectors are equivalent or v is Lesser
    /// than b.
    pub fn lesser_equal(&self, b: &Vector) -> bool {
        let comp = self.compare(b);
        comp == Ordering::Lesser || comp == Ordering::Equal
    }

    /// GreaterEqual returns true when the two vectors are equivalent or v is Greater
    /// than b.
    pub fn greater_equal(&self, b: &Vector) -> bool {
        let comp = self.compare(b);
        comp == Ordering::Greater || comp == Ordering::Equal
    }

    /// Concurrent returns true when the two vectors are concurrent.
    pub fn concurrent(&self, b: &Vector) -> bool {
        let comp = self.compare(b);
        comp == Ordering::ConcurrentGreater || comp == Ordering::ConcurrentLesser
    }

    /// Counter returns the current value of the given counter ID.
    pub fn counter(&self, id: ShortID) -> u64 {
        for c in &self.counters {
            if c.id == id {
                return c.value;
            }
        }
        0
    }

    /// IsEmpty returns true when there are no counters.
    pub fn is_empty(&self) -> bool {
        self.counters.is_empty()
    }

    /// DropOthers removes all counters, keeping only the one with given id. If there
    /// is no such counter, an empty Vector is returned.
    pub fn drop_others(self, id: ShortID) -> Vector {
        for c in &self.counters {
            if c.id == id {
                return Vector { counters: vec![*c] };
            }
        }
        Vector::default()
    }
}

/// Ordering represents the relationship between two Vectors.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Ordering {
    Equal,
    Greater,
    Lesser,
    ConcurrentLesser,
    ConcurrentGreater,
}

// There's really no such thing as "concurrent lesser" and "concurrent
// greater" in version vectors, just "concurrent". But it's useful to be able
// to get a strict ordering between versions for stable sorts and so on, so we
// return both variants. The convenience method Concurrent() can be used to
// check for either case.

impl Vector {
    /// Compare returns the Ordering that describes a's relation to b.
    pub fn compare(&self, b: &Vector) -> Ordering {
        use Ordering::*;
        let (mut ai, mut bi) = (0, 0); // index into a and b

        let mut result = Equal;

        while ai < self.counters.len() || bi < b.counters.len() {
            let (mut a_missing, mut b_missing) = (false, false);

            let av = if ai < self.counters.len() {
                self.counters[ai]
            } else {
                a_missing = true;
                Counter::default()
            };

            let bv = if bi < b.counters.len() {
                b.counters[bi]
            } else {
                b_missing = true;
                Counter::default()
            };

            if av.id == bv.id {
                // We have a counter value for each side
                if av.value > bv.value {
                    if result == Lesser {
                        return ConcurrentLesser;
                    }
                    result = Greater;
                } else if av.value < bv.value {
                    if result == Greater {
                        return ConcurrentGreater;
                    }
                    result = Lesser;
                }
            } else if !a_missing && av.id < bv.id || b_missing {
                // Value is missing on the b side
                if av.value > 0 {
                    if result == Lesser {
                        return ConcurrentLesser;
                    }
                    result = Greater;
                }
            } else if !b_missing && bv.id < av.id || a_missing {
                // Value is missing on the a side
                if bv.value > 0 {
                    if result == Greater {
                        return ConcurrentGreater;
                    }
                    result = Lesser;
                }
            }

            if ai < self.counters.len() && (av.id <= bv.id || b_missing) {
                ai += 1;
            }
            if bi < b.counters.len() && (bv.id <= av.id || a_missing) {
                bi += 1;
            }
        }

        result
    }
}
