//! Conversion of `lib/watchaggregator`: aggregates filesystem watch events into batches of paths to scan.

mod aggregator;
#[cfg(test)]
mod aggregator_test;
mod debug;

pub use aggregator::aggregate;
