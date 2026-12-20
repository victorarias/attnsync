//! Conversion of `lib/build`: the program's version, build tags and platform constants.

mod build;
mod parse;
mod runtimeos_gen;

pub use build::*;
pub use parse::*;
pub use runtimeos_gen::*;

#[cfg(test)]
mod build_test;
#[cfg(test)]
mod parse_test;
