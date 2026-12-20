//! Conversion of `internal/glob/syntax/lexer`: splits a glob pattern into tokens.

mod lexer;
mod token;

pub use lexer::*;
pub use token::*;

#[cfg(test)]
mod lexer_test;
