//! Conversion of `lib/ignore/ignoreresult`: the flags an ignore match returns.

mod ignoreresult;
#[cfg(target_os = "macos")]
mod ignoreresult_foldcase;
#[cfg(not(target_os = "macos"))]
mod ignoreresult_nofoldcase;

#[cfg(test)]
mod ignoreresult_test;

pub use ignoreresult::{IGNORE_AND_SKIP, IGNORED, IGNORED_DELETABLE, NOT_IGNORED, R};
