//! Conversion of `lib/rand`: math/rand-style helpers on top of a secure random number generator.

mod random;
mod securesource;

pub use random::*;
pub use securesource::SecureSource;

#[cfg(test)]
mod random_test;
#[cfg(test)]
mod securesource_test;
