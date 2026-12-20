//! Conversion of `internal/glob`: compiles glob patterns (`*`, `**`, `?`, `[…]`, `{…}`) and matches strings against them.

mod glob;

pub use glob::*;

#[cfg(test)]
mod glob_test;
