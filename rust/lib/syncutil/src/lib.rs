//! Conversion of `lib/syncutil`: a condition variable whose waits time out.

mod timeoutcond;

#[cfg(test)]
mod timeoutcond_test;

pub use timeoutcond::{TimeoutCond, TimeoutCondWaiter};
