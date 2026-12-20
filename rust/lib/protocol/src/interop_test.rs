//! Wire interop with the Go implementation. The Go side is a throwaway
//! program (see NOTES.md) that framed a ClusterConfig, a representative
//! Index and a Close through a real Go connection, uncompressed and with
//! CompressionAlways, into testdata/go_*.bin. It also read the streams
//! Rust writes here (testdata/rust_*.bin) through a real Go connection and
//! received the same messages. These tests check that Rust reads Go's
//! streams, writes Go's uncompressed stream byte for byte, and still writes
//! the compressed stream Go was shown to read.

use std::io::{Cursor, Read, Write};
use std::path::PathBuf;
use std::sync::Arc;

use go::errors;
use parking_lot::Mutex;
use prost::Message as _;

use crate::bep_clusterconfig::{
    COMPRESSION_ALWAYS, COMPRESSION_NEVER, ClusterConfig, Compression, Folder,
};
use crate::bep_fileinfo::{
    BlockInfo, FILE_INFO_TYPE_DIRECTORY, FILE_INFO_TYPE_FILE, FILE_INFO_TYPE_SYMLINK, FileInfo,
    PlatformData, UnixData,
};
use crate::bep_index_updates::Index;
use crate::common_test::new_test_model;
use crate::deviceid::ShortID;
use crate::protocol::Connection;
use crate::protocol_test::{C0_ID, close_and_wait, get_raw_connection, new_test_connection};
use crate::testutil_test::{new_blocking_rw, pipe};
use crate::vector::{Counter, Vector};

fn block(i: u8, offset: i64, size: i64) -> BlockInfo {
    BlockInfo {
        hash: vec![i + 1; 32],
        offset,
        size,
    }
}

/// The same index the Go program sends.
fn representative_index() -> Index {
    let ver = Vector {
        counters: vec![
            Counter {
                id: ShortID(42),
                value: 7,
            },
            Counter {
                id: ShortID(1234567890123),
                value: 1,
            },
        ],
    };
    Index {
        folder: "default".into(),
        last_sequence: 9,
        files: vec![
            FileInfo {
                name: "file.txt".into(),
                r#type: FILE_INFO_TYPE_FILE,
                size: 300000,
                permissions: 0o644,
                modified_s: 1700000000,
                modified_ns: 123456789,
                modified_by: ShortID(42),
                version: ver.clone(),
                sequence: 5,
                raw_block_size: 131072,
                blocks: vec![
                    block(0, 0, 131072),
                    block(1, 131072, 131072),
                    block(2, 262144, 37856),
                ],
                blocks_hash: vec![0xab; 32],
                platform: PlatformData {
                    unix: Some(UnixData {
                        owner_name: "alice".into(),
                        group_name: "staff".into(),
                        uid: 1000,
                        gid: 20,
                    }),
                    ..Default::default()
                },
                ..Default::default()
            },
            FileInfo {
                name: "dir/sub".into(),
                r#type: FILE_INFO_TYPE_DIRECTORY,
                permissions: 0o755,
                modified_s: 1700000001,
                modified_by: ShortID(42),
                version: ver.clone(),
                sequence: 6,
                ..Default::default()
            },
            FileInfo {
                name: "link".into(),
                r#type: FILE_INFO_TYPE_SYMLINK,
                symlink_target: b"file.txt".to_vec(),
                no_permissions: true,
                modified_s: 1700000002,
                modified_by: ShortID(42),
                version: ver.clone(),
                sequence: 7,
                ..Default::default()
            },
            FileInfo {
                name: "gone.txt".into(),
                r#type: FILE_INFO_TYPE_FILE,
                deleted: true,
                modified_s: 1700000003,
                modified_by: ShortID(42),
                version: ver.clone(),
                sequence: 8,
                ..Default::default()
            },
            FileInfo {
                name: "caf\u{e9}.txt".into(),
                r#type: FILE_INFO_TYPE_FILE,
                size: 5,
                permissions: 0o600,
                modified_s: 1700000004,
                modified_by: ShortID(42),
                version: ver,
                sequence: 9,
                raw_block_size: 131072,
                blocks: vec![block(3, 0, 5)],
                ..Default::default()
            },
        ],
    }
}

fn cluster_config() -> ClusterConfig {
    ClusterConfig {
        folders: vec![Folder {
            id: "default".into(),
            label: "Default Folder".into(),
            ..Default::default()
        }],
        ..Default::default()
    }
}

fn testdata(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("testdata")
        .join(name)
}

/// Splits a stream into its frames' headers and (still compressed) bodies.
fn frames(mut bs: &[u8]) -> Vec<(bep::Header, Vec<u8>)> {
    let mut out = Vec::new();
    while !bs.is_empty() {
        let hdr_len = u16::from_be_bytes([bs[0], bs[1]]) as usize;
        let hdr = bep::Header::decode(&bs[2..2 + hdr_len]).unwrap();
        bs = &bs[2 + hdr_len..];
        let msg_len = u32::from_be_bytes(bs[..4].try_into().unwrap()) as usize;
        out.push((hdr, bs[4..4 + msg_len].to_vec()));
        bs = &bs[4 + msg_len..];
    }
    out
}

#[derive(Clone, Default)]
struct SharedBuffer(Arc<Mutex<Vec<u8>>>);

impl Write for SharedBuffer {
    fn write(&mut self, p: &[u8]) -> std::io::Result<usize> {
        self.0.lock().extend_from_slice(p);
        Ok(p.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// What the Go program does: a ClusterConfig, the index and a Close
/// through a real connection, returning the bytes it wrote.
fn write_stream(compress: Compression) -> Vec<u8> {
    let out = SharedBuffer::default();
    let (r, w) = pipe(); // never written: the connection reads nothing
    let m = new_test_model();
    let c = new_test_connection(*C0_ID, r.clone(), out.clone(), m.clone(), compress);
    c.start();
    Connection::cluster_config(&*c, cluster_config(), &Default::default());
    Connection::index(&*c, &go::context::background(), representative_index()).unwrap();
    Connection::close(&*c, errors::new("interop done"));
    m.closed_ch.wait();
    close_and_wait(&get_raw_connection(&c), &[&r, &w]);
    out.0.lock().clone()
}

/// What the Go program checks: a real connection reading the stream gets
/// the ClusterConfig, the index and the peer's Close.
fn read_stream(bs: Vec<u8>) {
    let m = new_test_model();
    let got_cc = Arc::new(Mutex::new(None));
    let got_index = Arc::new(Mutex::new(None));
    {
        let got_cc = got_cc.clone();
        *m.cc_fn.lock() = Some(Arc::new(move |cc: &ClusterConfig| {
            *got_cc.lock() = Some(cc.clone())
        }));
        let got_index = got_index.clone();
        *m.index_fn.lock() = Some(Arc::new(move |folder: &str, files: &[FileInfo]| {
            *got_index.lock() = Some((folder.to_string(), files.to_vec()));
        }));
    }
    // After the stream the reader blocks, as a live peer's would, so the
    // connection ends on the peer's Close and not on EOF.
    let rw = new_blocking_rw();
    let c = new_test_connection(
        *C0_ID,
        Cursor::new(bs).chain(rw.clone()),
        std::io::sink(),
        m.clone(),
        COMPRESSION_NEVER,
    );
    c.start();
    m.closed_ch.wait();
    let err = m.closed_error().unwrap();
    assert_eq!(err.to_string(), "closed by remote: interop done");
    assert_eq!(got_cc.lock().take(), Some(cluster_config()));
    #[allow(unused_mut)]
    let mut want = representative_index();
    // On macOS the native model hands the model NFD names, as Go's
    // nativemodel_darwin.go does.
    #[cfg(target_os = "macos")]
    for f in &mut want.files {
        use unicode_normalization::UnicodeNormalization;
        f.name = f.name.nfd().collect();
    }
    assert_eq!(got_index.lock().take(), Some((want.folder, want.files)));
    close_and_wait(&get_raw_connection(&c), &[&rw]);
}

#[test]
fn test_reads_go_streams() {
    for name in ["go_never.bin", "go_always.bin"] {
        read_stream(std::fs::read(testdata(name)).unwrap());
    }

    // Go compressed the index, so Rust decompressed what pierrec/lz4 made.
    let fs = frames(&std::fs::read(testdata("go_always.bin")).unwrap());
    assert_eq!(fs[1].0.r#type, bep::MessageType::Index as i32);
    assert_eq!(fs[1].0.compression, bep::MessageCompression::Lz4 as i32);
}

#[test]
fn test_writes_go_uncompressed_stream() {
    let go = std::fs::read(testdata("go_never.bin")).unwrap();
    let rust = write_stream(COMPRESSION_NEVER);
    assert!(
        rust == go,
        "Rust wrote\n{}\nGo wrote\n{}",
        data_encoding::HEXLOWER.encode(&rust),
        data_encoding::HEXLOWER.encode(&go)
    );
}

/// Set ST_PROTOCOL_UPDATE_TESTDATA=1 to rewrite testdata/rust_*.bin, then
/// have the Go program read them again.
#[test]
fn test_writes_stream_go_reads() {
    for (name, compress) in [
        ("rust_never.bin", COMPRESSION_NEVER),
        ("rust_always.bin", COMPRESSION_ALWAYS),
    ] {
        let rust = write_stream(compress);
        if std::env::var_os("ST_PROTOCOL_UPDATE_TESTDATA").is_some() {
            std::fs::write(testdata(name), &rust).unwrap();
        }
        let golden = std::fs::read(testdata(name)).unwrap();
        assert!(
            rust == golden,
            "{name}: Rust no longer writes the stream Go was shown to read"
        );
        read_stream(rust);
    }

    // Rust compressed the index, so Go decompressed what lz4_flex made.
    let fs = frames(&std::fs::read(testdata("rust_always.bin")).unwrap());
    assert_eq!(fs[1].0.r#type, bep::MessageType::Index as i32);
    assert_eq!(fs[1].0.compression, bep::MessageCompression::Lz4 as i32);
}
