//! Conversion of `lib/semaphore`: a resizable counting semaphore and an ordered set of them.

mod semaphore;

#[cfg(test)]
mod semaphore_test;

pub use semaphore::{MultiSemaphore, Semaphore, new};
