//! Conversion of `internal/gen/bep/bep.pb.go`: the prost output for
//! `proto/bep/bep.proto`, written by build.rs.

include!(concat!(env!("OUT_DIR"), "/bep.rs"));
