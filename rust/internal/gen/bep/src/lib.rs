//! Conversion of `internal/gen/bep`: the BEP protocol messages, generated
//! by prost from `proto/bep/bep.proto` at build time.

mod bep_pb;

pub use bep_pb::*;

#[cfg(test)]
mod golden_test;
