//! Conversion of `internal/itererr`: collecting, zipping and mapping iterators that report an error at the end.

mod itererr;

pub use itererr::{ErrFn, collect, map, map2, zip};
