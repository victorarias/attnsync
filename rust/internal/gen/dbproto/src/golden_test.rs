//! Wire compatibility with the Go generated code: each testdata/*.pb was
//! written by `go run ./rust/internal/gen/bep/golden` (bep/golden/main.go)
//! from the value the function of the same name below builds. Decoding must
//! give that value, and encoding it must give the Go bytes exactly. Nested bep
//! values come from bep's golden files, which attnsync-gen-bep proves equal to
//! the Go values.

use crate::*;
use prost::Message;
use std::fmt::Debug;

fn golden(dir: &str, name: &str) -> Vec<u8> {
    let path = format!("{}/{dir}/testdata/{name}.pb", env!("CARGO_MANIFEST_DIR"));
    std::fs::read(&path).unwrap_or_else(|e| panic!("read {path}: {e}"))
}

fn bep_golden<M: Message + Default>(name: &str) -> M {
    M::decode(golden("../bep", name).as_slice()).unwrap()
}

fn check<M: Message + Default + PartialEq + Debug>(name: &str, want: M) {
    let bs = golden(".", name);
    let got = M::decode(bs.as_slice()).unwrap_or_else(|e| panic!("{name}: decode: {e}"));
    assert_eq!(got, want, "{name}: decoded value");
    assert_eq!(want.encoded_len(), bs.len(), "{name}: encoded_len");
    assert_eq!(
        want.encode_to_vec(),
        bs,
        "{name}: encoding of the built value"
    );
    assert_eq!(
        got.encode_to_vec(),
        bs,
        "{name}: re-encoding of the decoded value"
    );
}

#[test]
fn golden_messages() {
    check("FileInfoTruncated", file_info_truncated());
    check("FileVersion", file_version());
    check("VersionList", version_list());
    check("BlockList", block_list());
    check("IndirectionHashesOnly", indirection_hashes_only());
    check("Counts", counts());
    check("CountsSet", counts_set());
    check("ObservedFolder", observed_folder());
    check("ObservedDevice", observed_device());
}

// The database reads only the indirection hashes, or everything but the
// blocks, out of a stored bep.FileInfo; the other fields are skipped.
#[test]
fn partial_messages_decode_a_file_info() {
    let fi = golden("../bep", "FileInfo");
    assert_eq!(
        IndirectionHashesOnly::decode(fi.as_slice()).unwrap(),
        indirection_hashes_only()
    );
    assert_eq!(
        FileInfoTruncated::decode(fi.as_slice()).unwrap(),
        file_info_truncated()
    );
}

fn file_info_truncated() -> FileInfoTruncated {
    let f: bep::FileInfo = bep_golden("FileInfo");
    FileInfoTruncated {
        name: f.name,
        size: f.size,
        modified_s: f.modified_s,
        modified_by: f.modified_by,
        version: f.version,
        sequence: f.sequence,
        symlink_target: f.symlink_target,
        blocks_hash: f.blocks_hash,
        previous_blocks_hash: f.previous_blocks_hash,
        encrypted: f.encrypted,
        r#type: f.r#type,
        permissions: f.permissions,
        modified_ns: f.modified_ns,
        block_size: f.block_size,
        platform: f.platform,
        local_flags: f.local_flags,
        version_hash: f.version_hash,
        encryption_trailer_size: f.encryption_trailer_size,
        deleted: f.deleted,
        invalid: f.invalid,
        no_permissions: f.no_permissions,
    }
}

fn file_version() -> FileVersion {
    FileVersion {
        version: Some(bep_golden("Vector")),
        deleted: true,
        devices: vec![vec![0x01, 0x02], vec![], vec![0xff]],
        invalid_devices: vec![vec![0x03]],
    }
}

fn version_list() -> VersionList {
    VersionList {
        versions: vec![file_version(), FileVersion::default()],
    }
}

fn block_list() -> BlockList {
    let block_info = |i: u8| bep::BlockInfo {
        hash: vec![i, 0x10, 0x20, 0x30],
        offset: i64::from(i) * (128 << 10),
        size: -i32::from(i) - 1,
    };
    BlockList {
        blocks: vec![block_info(0), block_info(1), block_info(2)],
    }
}

fn indirection_hashes_only() -> IndirectionHashesOnly {
    IndirectionHashesOnly {
        blocks_hash: vec![0xaa, 0xbb],
        version_hash: vec![0x01, 0x02, 0x03],
    }
}

fn counts() -> Counts {
    Counts {
        files: i32::MAX,
        directories: 12,
        symlinks: -1,
        deleted: 3,
        bytes: i64::MAX,
        sequence: i64::MIN,
        device_id: vec![0x10, 0x20],
        local_flags: 1 << 31,
    }
}

fn counts_set() -> CountsSet {
    CountsSet {
        counts: vec![counts(), Counts::default()],
        created: 1734700000123456789,
    }
}

fn observed_folder() -> ObservedFolder {
    ObservedFolder {
        time: Some(prost_types::Timestamp {
            seconds: 1734700000,
            nanos: 999999999,
        }),
        label: "Notebook".into(),
        receive_encrypted: true,
        remote_encrypted: true,
    }
}

fn observed_device() -> ObservedDevice {
    ObservedDevice {
        time: Some(prost_types::Timestamp {
            seconds: -62135596800,
            nanos: 0,
        }),
        name: "phone".into(),
        address: "tcp://192.0.2.1:22000".into(),
    }
}
