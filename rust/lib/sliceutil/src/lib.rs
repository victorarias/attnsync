//! Conversion of `lib/sliceutil`: removing from and mapping over slices.

mod sliceutil;

#[cfg(test)]
mod sliceutil_test;

pub use sliceutil::{map, remove_and_zero};
