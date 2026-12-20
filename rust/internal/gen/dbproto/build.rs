//! Generates the Rust types of proto/dbproto/structs.proto, as protoc-gen-go
//! generates internal/gen/dbproto/structs.pb.go. The .proto is read in place.
//! Types from bep.proto come from the attnsync-gen-bep crate, Timestamp from
//! prost-types.

fn main() {
    let proto_dir = concat!(env!("CARGO_MANIFEST_DIR"), "/../../../../proto");
    let proto = format!("{proto_dir}/dbproto/structs.proto");
    println!("cargo:rerun-if-changed={proto}");
    println!("cargo:rerun-if-changed={proto_dir}/bep/bep.proto");
    let fds =
        protox::compile(["dbproto/structs.proto"], [proto_dir]).expect("compile structs.proto");
    prost_build::Config::new()
        .extern_path(".bep", "::bep")
        .compile_fds(fds)
        .expect("generate dbproto");
}
