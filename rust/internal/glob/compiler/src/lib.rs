//! Conversion of `internal/glob/compiler`: compiles a pattern's syntax tree into a matcher.

mod compiler;

pub use compiler::*;

#[cfg(test)]
mod compiler_test;
