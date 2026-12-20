//! Conversion of `lib/ignore`: parses .stignore patterns (with includes and escapes) and matches paths against them.

mod ignore;

#[cfg(test)]
mod ignore_test;

pub use ignore::{
    ChangeDetector, Matcher, Option, ParseError, Pattern, is_parse_error, new, with_change_detector,
    write_ignores,
};
