//! Generates the Rust types of proto/bep/bep.proto, as protoc-gen-go generates
//! internal/gen/bep/bep.pb.go. The .proto is read in place.

fn main() {
    let proto_dir = concat!(env!("CARGO_MANIFEST_DIR"), "/../../../../proto");
    let proto = format!("{proto_dir}/bep/bep.proto");
    println!("cargo:rerun-if-changed={proto}");
    let fds = protox::compile(["bep/bep.proto"], [proto_dir]).expect("compile bep.proto");
    prost_build::Config::new()
        .compile_fds(fds)
        .expect("generate bep");
}
