use std::io::Write;
use std::os::unix::net::UnixStream;

use prost::Message as _;

use crate::bep_hello::{
    ERR_TOO_OLD_VERSION, ERR_UNKNOWN_MAGIC, HELLO_MESSAGE_MAGIC, Hello, exchange_hello, read_hello,
};

#[test]
fn test_version14_hello() {
    // Tests that we can send and receive a version 0.14 hello message.

    let expected = Hello {
        device_name: "test device".into(),
        client_name: "syncthing".into(),
        client_version: "v0.14.5".into(),
        ..Default::default()
    };
    let msg_buf = expected.to_wire().encode_to_vec();

    let mut hdr_buf = vec![0u8; 6];
    hdr_buf[..4].copy_from_slice(&HELLO_MESSAGE_MAGIC.to_be_bytes());
    hdr_buf[4..].copy_from_slice(&(msg_buf.len() as u16).to_be_bytes());

    let mut out_buf = Vec::new();
    out_buf.extend_from_slice(&hdr_buf);
    out_buf.extend_from_slice(&msg_buf);

    let conn = hello_peer(out_buf);

    let send = Hello {
        device_name: "this device".into(),
        client_name: "other client".into(),
        client_version: "v0.14.6".into(),
        timestamp: 1234567890,
        ..Default::default()
    };

    let res = exchange_hello(&conn, send).unwrap();

    assert_eq!(
        res.client_name, expected.client_name,
        "incorrect ClientName"
    );
    assert_eq!(
        res.client_version, expected.client_version,
        "incorrect ClientVersion"
    );
    assert_eq!(
        res.device_name, expected.device_name,
        "incorrect DeviceName"
    );
}

#[test]
fn test_old_hello_msgs() {
    // Tests that we can correctly identify old/missing/unknown hello
    // messages.

    let cases: [(&[u8], &go::errors::Error); 3] = [
        (&[0x00, 0x01, 0x00, 0x01], &ERR_TOO_OLD_VERSION), // v12
        (&[0x9F, 0x79, 0xBC, 0x40], &ERR_TOO_OLD_VERSION), // v13
        (&[0x12, 0x34, 0x56, 0x78], &ERR_UNKNOWN_MAGIC),
    ];

    for (msg, want) in cases {
        let conn = hello_peer(msg.to_vec());

        let send = Hello {
            device_name: "this device".into(),
            client_name: "other client".into(),
            client_version: "v1.0.0".into(),
            timestamp: 1234567890,
            ..Default::default()
        };

        let err = exchange_hello(&conn, send).expect_err("hello should fail");
        assert!(err == *want, "unexpected error {err} != {want}");
    }
}

/// Go's `helloPeer`, with a socket pair for `net.Pipe`. The peer is
/// closed when it is done; the local end closes when the caller drops it.
fn hello_peer(message: Vec<u8>) -> UnixStream {
    let (local, remote) = UnixStream::pair().unwrap();
    std::thread::spawn(move || {
        std::thread::scope(|s| {
            let written = s.spawn(|| {
                let _ = (&remote).write_all(&message);
            });
            let _ = read_hello(&mut &remote);
            let _ = written.join();
        });
        let _ = remote.shutdown(std::net::Shutdown::Both);
    });
    local
}
