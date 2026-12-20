//! Conversion of `internal/gen/dbproto/structs.pb.go`: the prost output for
//! `proto/dbproto/structs.proto`, written by build.rs.

include!(concat!(env!("OUT_DIR"), "/dbproto.rs"));
