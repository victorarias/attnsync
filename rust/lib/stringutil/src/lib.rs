//! Conversion of `lib/stringutil`: deduplicating trimmed strings and rounding durations for display.

mod stringutil;

#[cfg(test)]
mod stringutil_test;

pub use stringutil::{nice_duration_string, unique_trimmed_strings};
