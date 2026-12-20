//! Wire compatibility with the Go generated code: each testdata/*.pb was
//! written by `go run ./rust/internal/gen/bep/golden` (golden/main.go) from
//! the value the function of the same name below builds. Decoding must give
//! that value, and encoding it must give the Go bytes exactly.

use crate::*;
use prost::Message;
use std::fmt::Debug;

fn golden(name: &str) -> Vec<u8> {
    let path = format!("{}/testdata/{name}.pb", env!("CARGO_MANIFEST_DIR"));
    std::fs::read(&path).unwrap_or_else(|e| panic!("read {path}: {e}"))
}

fn check<M: Message + Default + PartialEq + Debug>(name: &str, want: M) {
    let bs = golden(name);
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
    check("Hello", hello());
    check("Header", header());
    check("ClusterConfig", cluster_config());
    check("Folder", folder());
    check("Device", device());
    check("Index", index());
    check("IndexUpdate", index_update());
    check("FileInfo", file_info());
    check("FileInfo_empty_nested", file_info_empty_nested());
    check("BlockInfo", block_info(1));
    check("Vector", vector());
    check("Counter", counter());
    check("PlatformData", platform_data());
    check("UnixData", unix_data());
    check("WindowsData", windows_data());
    check("XattrData", xattr_data());
    check("Xattr", xattr());
    check("Request", request());
    check("Response", response());
    check("DownloadProgress", download_progress());
    check(
        "FileDownloadProgressUpdate",
        file_download_progress_update(),
    );
    check("Ping", Ping {});
    check("Close", close_msg());
}

// A set-but-empty nested message is present on the wire and stays Some,
// unlike an unset one, as Go keeps a non-nil pointer.
#[test]
fn empty_nested_message_presence() {
    let got = FileInfo::decode(golden("FileInfo_empty_nested").as_slice()).unwrap();
    assert_eq!(got.version, Some(Vector::default()));
    assert_eq!(
        got.platform.as_ref().unwrap().unix,
        Some(UnixData::default())
    );
    assert_eq!(got.platform.as_ref().unwrap().windows, None);
    assert_ne!(
        got,
        FileInfo {
            name: "empty-nested".into(),
            ..Default::default()
        }
    );
}

// Go's typed enum fields are i32 in prost; values outside the enum survive
// a round trip, as they do in Go's open enums.
#[test]
fn unknown_enum_value_round_trips() {
    let h = Header {
        r#type: 99,
        compression: MessageCompression::Lz4 as i32,
    };
    let back = Header::decode(h.encode_to_vec().as_slice()).unwrap();
    assert_eq!(back.r#type, 99);
    assert!(MessageType::try_from(back.r#type).is_err());
    assert_eq!(back.compression(), MessageCompression::Lz4);
}

fn hello() -> Hello {
    Hello {
        device_name: "laptop ✓".into(),
        client_name: "syncthing".into(),
        client_version: "v2.0.0-attn".into(),
        num_connections: -3,
        timestamp: i64::MIN,
    }
}

fn header() -> Header {
    Header {
        r#type: MessageType::Close as i32,
        compression: MessageCompression::Lz4 as i32,
    }
}

fn cluster_config() -> ClusterConfig {
    ClusterConfig {
        folders: vec![
            folder(),
            Folder {
                id: "empty".into(),
                ..Default::default()
            },
        ],
        secondary: true,
    }
}

fn folder() -> Folder {
    Folder {
        id: "abcd-1234".into(),
        label: "Notebook".into(),
        r#type: FolderType::ReceiveEncrypted as i32,
        stop_reason: FolderStopReason::Paused as i32,
        devices: vec![
            device(),
            Device {
                name: "bare".into(),
                ..Default::default()
            },
        ],
    }
}

fn device() -> Device {
    Device {
        id: vec![0x00, 0x01, 0xfe, 0xff, 0x80, 0x7f],
        name: "phone".into(),
        addresses: vec!["dynamic".into(), "tcp://192.0.2.1:22000".into(), "".into()],
        compression: Compression::Always as i32,
        cert_name: "syncthing".into(),
        max_sequence: i64::MAX,
        introducer: true,
        index_id: u64::MAX,
        skip_introduction_removals: true,
        encryption_password_token: b"token".to_vec(),
    }
}

fn index() -> Index {
    Index {
        folder: "abcd-1234".into(),
        files: vec![
            file_info(),
            FileInfo {
                name: "plain".into(),
                ..Default::default()
            },
        ],
        last_sequence: 1 << 40,
    }
}

fn index_update() -> IndexUpdate {
    IndexUpdate {
        folder: "abcd-1234".into(),
        files: vec![file_info()],
        last_sequence: 99,
        prev_sequence: -1,
    }
}

fn file_info() -> FileInfo {
    FileInfo {
        name: "dir/file name.txt".into(),
        size: 1 << 33,
        modified_s: -62135596800,
        modified_by: 0xdeadbeefcafebabe,
        version: Some(vector()),
        sequence: 123456789,
        blocks: vec![block_info(0), block_info(1)],
        symlink_target: b"../target".to_vec(),
        blocks_hash: vec![0xaa, 0xbb],
        previous_blocks_hash: vec![0xcc],
        encrypted: vec![0x00],
        r#type: FileInfoType::Symlink as i32,
        permissions: 0o755,
        modified_ns: 999999999,
        block_size: 128 << 10,
        platform: Some(platform_data()),
        local_flags: u32::MAX,
        version_hash: vec![0x01, 0x02, 0x03],
        encryption_trailer_size: i32::MIN,
        deleted: true,
        invalid: true,
        no_permissions: true,
    }
}

fn file_info_empty_nested() -> FileInfo {
    FileInfo {
        name: "empty-nested".into(),
        version: Some(Vector::default()),
        platform: Some(PlatformData {
            unix: Some(UnixData::default()),
            ..Default::default()
        }),
        ..Default::default()
    }
}

fn block_info(i: u8) -> BlockInfo {
    BlockInfo {
        hash: vec![i, 0x10, 0x20, 0x30],
        offset: i64::from(i) * (128 << 10),
        size: -i32::from(i) - 1,
    }
}

fn vector() -> Vector {
    Vector {
        counters: vec![
            counter(),
            Counter { id: 1, value: 0 },
            Counter { id: 0, value: 1 },
        ],
    }
}

fn counter() -> Counter {
    Counter {
        id: u64::MAX,
        value: 1 << 63,
    }
}

fn platform_data() -> PlatformData {
    PlatformData {
        unix: Some(unix_data()),
        windows: Some(windows_data()),
        linux: Some(xattr_data()),
        darwin: Some(XattrData::default()),
        freebsd: None,
        netbsd: Some(XattrData {
            xattrs: vec![Xattr {
                name: "n".into(),
                value: vec![],
            }],
        }),
    }
}

fn unix_data() -> UnixData {
    UnixData {
        owner_name: "victor".into(),
        group_name: "staff".into(),
        uid: 501,
        gid: -2,
    }
}

fn windows_data() -> WindowsData {
    WindowsData {
        owner_name: "Administrators".into(),
        owner_is_group: true,
    }
}

fn xattr_data() -> XattrData {
    XattrData {
        xattrs: vec![
            xattr(),
            Xattr {
                name: "user.empty".into(),
                value: vec![],
            },
        ],
    }
}

fn xattr() -> Xattr {
    Xattr {
        name: "user.attn".into(),
        value: vec![0x00, 0xff, 0x00],
    }
}

fn request() -> Request {
    Request {
        id: i32::MAX,
        folder: "abcd-1234".into(),
        name: "dir/file name.txt".into(),
        offset: 1 << 50,
        size: 131072,
        hash: vec![0x01, 0x02],
        from_temporary: true,
        block_no: -7,
    }
}

fn response() -> Response {
    Response {
        id: i32::MIN,
        data: b"block data \x00\x01".to_vec(),
        code: ErrorCode::InvalidFile as i32,
    }
}

fn download_progress() -> DownloadProgress {
    DownloadProgress {
        folder: "abcd-1234".into(),
        updates: vec![
            file_download_progress_update(),
            FileDownloadProgressUpdate {
                name: "forgotten".into(),
                update_type: FileDownloadProgressUpdateType::Forget as i32,
                ..Default::default()
            },
        ],
    }
}

fn file_download_progress_update() -> FileDownloadProgressUpdate {
    FileDownloadProgressUpdate {
        update_type: FileDownloadProgressUpdateType::Append as i32,
        name: "dir/file name.txt".into(),
        version: Some(vector()),
        block_indexes: vec![0, 1, -1, i32::MAX, i32::MIN, 0],
        block_size: 131072,
    }
}

fn close_msg() -> Close {
    Close {
        reason: "read timeout".into(),
    }
}
