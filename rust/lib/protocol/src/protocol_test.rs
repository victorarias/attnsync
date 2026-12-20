use std::collections::HashMap;
use std::io::Read;
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use go::chan::{self, select};
use go::context;
use go::errors::{self, Error};
use go::sync::Done;
use parking_lot::Mutex;
use prost::Message as _;

use crate::bep_clusterconfig::{
    COMPRESSION_ALWAYS, COMPRESSION_NEVER, ClusterConfig, Compression, Folder,
};
use crate::bep_fileinfo::{
    BlockInfo, FILE_INFO_TYPE_DIRECTORY, FILE_INFO_TYPE_FILE, FILE_INFO_TYPE_SYMLINK, FileInfo,
    block_size,
};
use crate::bep_index_updates::Index;
use crate::bep_request_response::{Request, Response};
use crate::common_test::{TestModel, new_test_model};
use crate::deviceid::{DeviceID, new_device_id};
use crate::encryption_test::TEST_KEY_GEN;
use crate::indexid::IndexID;
use crate::mocked_connection_info_test::MockedConnectionInfo;
use crate::protocol::{
    AsyncMessage, Closer, Connection, DEPRECATED_SYNTHETIC_DIRECTORY_SIZE, ERR_CLOSED, ERR_TIMEOUT,
    GIB, KIB, MAX_REQUEST_SIZE, MIB, Message, RawConnection, RawModel, RequestResponse,
    check_file_info_consistency, check_filename, close_timeout, lz4_compress, lz4_decompress,
    new_raw_connection, new_wire_format_connection, set_close_timeout, type_of,
};
use crate::testutil_test::{NoopCloser, NoopRW, new_blocking_rw, pipe};
use crate::wireformat::WireFormatConnection;

pub(crate) static C0_ID: LazyLock<DeviceID> = LazyLock::new(|| new_device_id(&[1]));
pub(crate) static C1_ID: LazyLock<DeviceID> = LazyLock::new(|| new_device_id(&[2]));

/// Go's `NewConnection` with the test key generator and a mocked
/// ConnectionInfo, returning the concrete connection.
pub(crate) fn new_test_connection(
    id: DeviceID,
    reader: impl Read + Send + 'static,
    writer: impl std::io::Write + Send + 'static,
    model: Arc<TestModel>,
    compress: Compression,
) -> Arc<WireFormatConnection> {
    new_wire_format_connection(
        id,
        Box::new(reader),
        Box::new(writer),
        Box::new(NoopCloser),
        model,
        Arc::new(MockedConnectionInfo::default()),
        compress,
        TEST_KEY_GEN.clone(),
        &[],
    )
}

fn no_passwords() -> &'static HashMap<String, String> {
    static NONE: LazyLock<HashMap<String, String>> = LazyLock::new(HashMap::new);
    &NONE
}

#[test]
fn test_ping() {
    let (ar, aw) = pipe();
    let (br, bw) = pipe();

    let c0 = get_raw_connection(&new_test_connection(
        *C0_ID,
        ar.clone(),
        bw.clone(),
        new_test_model(),
        COMPRESSION_ALWAYS,
    ));
    c0.start();
    go::defer!(close_and_wait(&c0, &[&ar, &bw]));
    let c1 = get_raw_connection(&new_test_connection(
        *C1_ID,
        br,
        aw,
        new_test_model(),
        COMPRESSION_ALWAYS,
    ));
    c1.start();
    go::defer!(close_and_wait(&c1, &[&ar, &bw]));
    c0.cluster_config(ClusterConfig::default(), no_passwords());
    c1.cluster_config(ClusterConfig::default(), no_passwords());

    assert!(c0.ping(), "c0 ping failed");
    assert!(c1.ping(), "c1 ping failed");
}

static ERR_MANUAL: LazyLock<Error> = LazyLock::new(|| errors::new("manual close"));

#[test]
fn test_close() {
    let m0 = new_test_model();
    let m1 = new_test_model();

    let (ar, aw) = pipe();
    let (br, bw) = pipe();

    let c0 = get_raw_connection(&new_test_connection(
        *C0_ID,
        ar.clone(),
        bw.clone(),
        m0.clone(),
        COMPRESSION_ALWAYS,
    ));
    c0.start();
    go::defer!(close_and_wait(&c0, &[&ar, &bw]));
    let c1 = new_test_connection(*C1_ID, br, aw, m1, COMPRESSION_ALWAYS);
    c1.start();
    go::defer!(close_and_wait(&get_raw_connection(&c1), &[&ar, &bw]));
    c0.cluster_config(ClusterConfig::default(), no_passwords());
    Connection::cluster_config(&*c1, ClusterConfig::default(), no_passwords());

    c0.internal_close(ERR_MANUAL.clone());

    c0.closed.wait();
    assert!(
        m0.closed_error() == Some(ERR_MANUAL.clone()),
        "Connection should be closed"
    );

    // None of these should panic, some should return an error

    assert!(!c0.ping(), "Ping should not return true");

    let ctx = context::background();

    let _ = c0.index(
        &ctx,
        Index {
            folder: "default".into(),
            ..Default::default()
        },
    );
    let _ = c0.index(
        &ctx,
        Index {
            folder: "default".into(),
            ..Default::default()
        },
    );

    let res = c0.request(
        &ctx,
        Request {
            folder: "default".into(),
            name: "foo".into(),
            ..Default::default()
        },
    );
    assert!(res.is_err(), "Request should return an error");
}

/// Tests that change CloseTimeout hold this, since tests run in parallel.
static CLOSE_TIMEOUT_LOCK: Mutex<()> = Mutex::new(());

/// TestCloseOnBlockingSend checks that the connection does not deadlock when
/// Close is called while the underlying connection is broken (send blocks).
/// https://github.com/syncthing/syncthing/pull/5442
#[test]
fn test_close_on_blocking_send() {
    let _lock = CLOSE_TIMEOUT_LOCK.lock();
    let old_close_timeout = close_timeout();
    set_close_timeout(Duration::from_millis(100));
    go::defer!(set_close_timeout(old_close_timeout));

    let m = new_test_model();

    let rw = new_blocking_rw();
    let c = get_raw_connection(&new_test_connection(
        *C0_ID,
        rw.clone(),
        rw.clone(),
        m,
        COMPRESSION_ALWAYS,
    ));
    c.start();
    go::defer!(close_and_wait(&c, &[&rw]));

    let wg = go::sync::WaitGroup::new();

    let c1 = c.clone();
    wg.go("cluster config", move || {
        c1.cluster_config(ClusterConfig::default(), no_passwords());
    });

    let c1 = c.clone();
    wg.go("close", move || {
        c1.close(ERR_MANUAL.clone());
    });

    // This simulates an error from ping timeout
    let c1 = c.clone();
    wg.go("internal close", move || {
        c1.internal_close(ERR_TIMEOUT.clone());
    });

    let done = Arc::new(Done::new());
    let d = done.clone();
    std::thread::spawn(move || {
        wg.wait();
        d.close();
    });

    select! {
        recv(done.chan()) -> _ => {},
        recv(chan::after(Duration::from_secs(1))) -> _ => panic!("timed out before all functions returned"),
    }
}

#[test]
fn test_close_race() {
    let index_received = Arc::new(Done::new());
    let unblock_index = Arc::new(Done::new());
    let m0 = new_test_model();
    {
        let index_received = index_received.clone();
        let unblock_index = unblock_index.clone();
        *m0.index_fn.lock() = Some(Arc::new(move |_: &str, _: &[FileInfo]| {
            index_received.close();
            unblock_index.wait();
        }));
    }
    let m1 = new_test_model();

    let (ar, aw) = pipe();
    let (br, bw) = pipe();

    let c0 = get_raw_connection(&new_test_connection(
        *C0_ID,
        ar.clone(),
        bw.clone(),
        m0.clone(),
        COMPRESSION_NEVER,
    ));
    c0.start();
    go::defer!(close_and_wait(&c0, &[&ar, &bw]));
    let c1 = new_test_connection(*C1_ID, br, aw, m1, COMPRESSION_NEVER);
    c1.start();
    go::defer!(close_and_wait(&get_raw_connection(&c1), &[&ar, &bw]));
    c0.cluster_config(ClusterConfig::default(), no_passwords());
    Connection::cluster_config(
        &*c1,
        ClusterConfig {
            folders: vec![Folder {
                id: "default".into(),
                ..Default::default()
            }],
            ..Default::default()
        },
        no_passwords(),
    );

    let _ = Connection::index(
        &*c1,
        &context::background(),
        Index {
            folder: "default".into(),
            ..Default::default()
        },
    );
    select! {
        recv(index_received.chan()) -> _ => {},
        recv(chan::after(Duration::from_secs(1))) -> _ => panic!("timed out before receiving index"),
    }

    let c = c0.clone();
    std::thread::spawn(move || c.internal_close(ERR_MANUAL.clone()));
    select! {
        recv(c0.closed.chan()) -> _ => {},
        recv(chan::after(Duration::from_secs(1))) -> _ => panic!("timed out before c0.closed was closed"),
    }

    assert!(
        !m0.closed_ch.is_closed(),
        "receiver.Closed called before receiver.Index"
    );

    unblock_index.close();

    assert!(
        m0.closed_error() == Some(ERR_MANUAL.clone()),
        "Connection should be closed"
    );
}

fn ping_message() -> AsyncMessage {
    AsyncMessage {
        msg: Message::Ping(bep::Ping {}),
        done: None,
    }
}

#[test]
fn test_cluster_config_first() {
    let m = new_test_model();

    let rw = new_blocking_rw();
    let c = get_raw_connection(&new_test_connection(
        *C0_ID,
        rw.clone(),
        NoopRW,
        m.clone(),
        COMPRESSION_ALWAYS,
    ));
    c.start();
    go::defer!(close_and_wait(&c, &[&rw]));

    // Allow some time for c.writerLoop to set up after c.Start
    if c.outbox
        .0
        .send_timeout(ping_message(), Duration::from_millis(100))
        .is_ok()
    {
        panic!("able to send ping before cluster config");
    }

    c.cluster_config(ClusterConfig::default(), no_passwords());

    let done = Arc::new(Done::new());
    if !c.send(
        &context::background(),
        Message::Ping(bep::Ping {}),
        Some(done.clone()),
    ) {
        panic!("send ping after cluster config returned false");
    }
    select! {
        recv(done.chan()) -> _ => {},
        recv(chan::after(Duration::from_secs(1))) -> _ => panic!("timed out before ping was sent"),
    }

    let done = Arc::new(Done::new());
    {
        let c = c.clone();
        let done = done.clone();
        std::thread::spawn(move || {
            c.internal_close(ERR_MANUAL.clone());
            done.close();
        });
    }

    select! {
        recv(done.chan()) -> _ => {},
        recv(chan::after(Duration::from_secs(5))) -> _ => panic!("Close didn't return before timeout"),
    }

    assert!(
        m.closed_error() == Some(ERR_MANUAL.clone()),
        "Connection should be closed"
    );
}

/// TestCloseTimeout checks that calling Close times out and proceeds, if sending
/// the close message does not succeed.
#[test]
fn test_close_timeout() {
    let _lock = CLOSE_TIMEOUT_LOCK.lock();
    let old_close_timeout = close_timeout();
    set_close_timeout(Duration::from_millis(100));
    go::defer!(set_close_timeout(old_close_timeout));

    let m = new_test_model();

    let rw = new_blocking_rw();
    let c = get_raw_connection(&new_test_connection(
        *C0_ID,
        rw.clone(),
        rw.clone(),
        m,
        COMPRESSION_ALWAYS,
    ));
    c.start();
    go::defer!(close_and_wait(&c, &[&rw]));

    let done = Arc::new(Done::new());
    {
        let c = c.clone();
        let done = done.clone();
        std::thread::spawn(move || {
            c.close(ERR_MANUAL.clone());
            done.close();
        });
    }

    select! {
        recv(done.chan()) -> _ => {},
        recv(chan::after(5 * close_timeout())) -> _ => panic!("timed out before Close returned"),
    }
}

#[test]
fn test_unmarshal_fdpu_v16v17() {
    let m0 = data_encoding::HEXLOWER.decode(b"08cda1e2e3011278f3918787f3b89b8af2958887f0aa9389f3a08588f3aa8f96f39aa8a5f48b9188f19286a0f3848da4f3aba799f3beb489f0a285b9f487b684f2a3bda2f48598b4f2938a89f2a28badf187a0a2f2aebdbdf4849494f4808fbbf2b3a2adf2bb95bff0a6ada4f198ab9af29a9c8bf1abb793f3baabb2f188a6ba1a0020bb9390f60220f6d9e42220b0c7e2b2fdffffffff0120fdb2dfcdfbffffffff0120cedab1d50120bd8784c0feffffffff0120ace99591fdffffffff0120eed7d09af9ffffffff01").unwrap();
    if let Err(err) = bep::FileDownloadProgressUpdate::decode(&m0[..]) {
        panic!("Unmarshalling message from v0.14.16: {err}");
    }

    let m1 = data_encoding::HEXLOWER.decode(b"0880f1969905128401f099b192f0abb1b9f3b280aff19e9aa2f3b89e84f484b39df1a7a6b0f1aea4b1f0adac94f3b39caaf1939281f1928a8af0abb1b0f0a8b3b3f3a88e94f2bd85acf29c97a9f2969da6f0b7a188f1908ea2f09a9c9bf19d86a6f29aada8f389bb95f0bf9d88f1a09d89f1b1a4b5f29b9eabf298a59df1b2a589f2979ebdf0b69880f18986b21a440a1508c7d8fb8897ca93d90910e8c4d8e8f2f8f0ccee010a1508afa8ffd8c085b393c50110e5bdedc3bddefe9b0b0a1408a1bedddba4cac5da3c10b8e5d9958ca7e3ec19225ae2f88cb2f8ffffffff018ceda99cfbffffffff01b9c298a407e295e8e9fcffffffff01f3b9ade5fcffffffff01c08bfea9fdffffffff01a2c2e5e1ffffffffff0186dcc5dafdffffffff01e9ffc7e507c9d89db8fdffffffff01").unwrap();
    if let Err(err) = bep::FileDownloadProgressUpdate::decode(&m1[..]) {
        panic!("Unmarshalling message from v0.14.16: {err}");
    }
}

/// A model for raw connections built without one (Go's nil model); the
/// tests that use it never deliver a message.
struct NoModel;

impl RawModel for NoModel {
    fn index(&self, _: Index) -> Result<(), Error> {
        unreachable!()
    }
    fn index_update(&self, _: crate::bep_index_updates::IndexUpdate) -> Result<(), Error> {
        unreachable!()
    }
    fn request(&self, _: Request) -> Result<Arc<dyn RequestResponse>, Error> {
        unreachable!()
    }
    fn cluster_config(&self, _: ClusterConfig) -> Result<(), Error> {
        unreachable!()
    }
    fn closed(&self, _: Error) {}
    fn download_progress(
        &self,
        _: crate::bep_download_progress::DownloadProgress,
    ) -> Result<(), Error> {
        unreachable!()
    }
}

/// A raw connection that is never started, reading and writing the given
/// ends, as Go's `&rawConnection{cr: ..., cw: ..., compression: ...}`.
pub(crate) fn bare_raw_connection(
    reader: impl Read + Send + 'static,
    writer: impl std::io::Write + Send + 'static,
    compression: Compression,
) -> Arc<RawConnection> {
    new_raw_connection(
        *C0_ID,
        Box::new(reader),
        Box::new(writer),
        Box::new(NoopCloser),
        Arc::new(NoModel),
        Arc::new(MockedConnectionInfo::default()),
        compression,
        &[],
    )
}

#[test]
fn test_write_compressed() {
    for random in [false, true] {
        let (r, w) = pipe();
        let c = bare_raw_connection(r, w, COMPRESSION_ALWAYS);

        let mut msg = Response {
            data: vec![0u8; 10240],
            ..Default::default()
        }
        .into_wire();
        if random {
            // This should make the message incompressible.
            rand::read(&mut msg.data).unwrap();
        }
        let msg = Message::Response(msg);

        c.write_message(&msg).unwrap();
        let got = c.read_message(&mut [0u8; 4]).unwrap();
        assert!(got == msg, "received the wrong message");

        let hdr = bep::Header {
            r#type: type_of(&msg) as i32,
            ..Default::default()
        };
        let size = (2 + hdr.encoded_len() + 4 + msg.size()) as i64;
        assert!(
            c.cr.tot() <= size,
            "compression enlarged message from {size} to {}",
            c.cr.tot()
        );
    }
}

/// pierrec/lz4's CompressBlockBound.
fn compress_block_bound(n: usize) -> usize {
    n + n / 255 + 16
}

#[test]
fn test_lz4_compression() {
    for i in 0..10 {
        let data_len = 150 + rand::intn(150) as usize;
        let mut data = vec![0u8; data_len];
        rand::read(&mut data[100..]).unwrap();

        let mut comp = vec![0u8; compress_block_bound(data_len)];
        let comp_len = match lz4_compress(&data, &mut comp) {
            Ok(n) => n,
            Err(err) => panic!("compressing {data_len} bytes: {err}"),
        };

        let res = match lz4_decompress(&comp[..comp_len]) {
            Ok(res) => res,
            Err(err) => panic!("decompressing {} bytes to {data_len}: {err}", comp.len()),
        };
        assert_eq!(res.len(), data.len(), "Incorrect len");
        assert_eq!(data, res, "Incorrect decompressed data");
        println!("OK #{i}, {data_len} -> {} -> {data_len}", comp.len());
    }
}

#[test]
fn test_lz4_compression_update() {
    let uncompressed = b"this is some arbitrary yet fairly compressible data";

    // Compressed, as created by the LZ4 implementation in Syncthing 1.18.6 and earlier.
    let old_compressed = data_encoding::HEXLOWER.decode(b"00000033f0247468697320697320736f6d65206172626974726172792079657420666169726c7920636f6d707265737369626c652064617461").unwrap();

    // Verify that we can decompress

    let res = lz4_decompress(&old_compressed).unwrap();
    assert_eq!(&uncompressed[..], &res[..], "result does not match");

    // Verify that our current compression is equivalent

    let mut buf = vec![0u8; 128];
    let n = lz4_compress(uncompressed, &mut buf).unwrap();
    assert_eq!(
        data_encoding::HEXLOWER.encode(&old_compressed),
        data_encoding::HEXLOWER.encode(&buf[..n]),
        "compression does not match"
    );
}

#[test]
fn test_check_filename() {
    let cases = [
        // Valid filenames
        ("foo", true),
        ("foo/bar/baz", true),
        ("foo/bar:baz", true), // colon is ok in general, will be filtered on windows
        ("\\", true),          // path separator on the wire is forward slash, so as above
        ("\\.", true),
        ("\\..", true),
        (".foo", true),
        ("foo..", true),
        // Invalid filenames
        ("foo/..", false),
        ("foo/../bar", false),
        ("../foo/../bar", false),
        ("", false),
        (".", false),
        ("..", false),
        ("/", false),
        ("/.", false),
        ("/..", false),
        ("/foo", false),
        ("./foo", false),
        ("foo./", false),
        ("foo/.", false),
        ("foo/", false),
    ];

    for (name, ok) in cases {
        let res = check_filename(name);
        assert_eq!(
            res.is_ok(),
            ok,
            "Unexpected result for checkFilename({name:?}): {res:?}"
        );
    }
}

#[test]
fn test_check_consistency() {
    let block = || {
        vec![BlockInfo {
            size: 1234,
            offset: 0,
            hash: vec![1, 2, 3, 4],
        }]
    };
    let cases = [
        // valid
        (
            FileInfo {
                name: "foo".into(),
                r#type: FILE_INFO_TYPE_FILE,
                blocks: block(),
                ..Default::default()
            },
            true,
        ),
        // deleted with blocks
        (
            FileInfo {
                name: "foo".into(),
                deleted: true,
                r#type: FILE_INFO_TYPE_FILE,
                blocks: block(),
                ..Default::default()
            },
            false,
        ),
        // no blocks
        (
            FileInfo {
                name: "foo".into(),
                r#type: FILE_INFO_TYPE_FILE,
                ..Default::default()
            },
            false,
        ),
        // directory with blocks
        (
            FileInfo {
                name: "foo".into(),
                r#type: FILE_INFO_TYPE_DIRECTORY,
                blocks: block(),
                ..Default::default()
            },
            false,
        ),
        // directory with zero size
        (
            FileInfo {
                name: "foo".into(),
                r#type: FILE_INFO_TYPE_DIRECTORY,
                ..Default::default()
            },
            true,
        ),
        // directory with synthetic size
        (
            FileInfo {
                name: "foo".into(),
                r#type: FILE_INFO_TYPE_DIRECTORY,
                size: DEPRECATED_SYNTHETIC_DIRECTORY_SIZE,
                ..Default::default()
            },
            true,
        ),
        // directory with arbitrary size
        (
            FileInfo {
                name: "foo".into(),
                r#type: FILE_INFO_TYPE_DIRECTORY,
                size: 42,
                ..Default::default()
            },
            false,
        ),
        // symlink with zero size
        (
            FileInfo {
                name: "foo".into(),
                r#type: FILE_INFO_TYPE_SYMLINK,
                symlink_target: b"bar".to_vec(),
                ..Default::default()
            },
            true,
        ),
        // symlink with synthetic directory size (not permitted)
        (
            FileInfo {
                name: "foo".into(),
                r#type: FILE_INFO_TYPE_SYMLINK,
                symlink_target: b"bar".to_vec(),
                size: DEPRECATED_SYNTHETIC_DIRECTORY_SIZE,
                ..Default::default()
            },
            false,
        ),
        // symlink with arbitrary size
        (
            FileInfo {
                name: "foo".into(),
                r#type: FILE_INFO_TYPE_SYMLINK,
                symlink_target: b"bar".to_vec(),
                size: 42,
                ..Default::default()
            },
            false,
        ),
    ];

    for (fi, ok) in cases {
        let res = check_file_info_consistency(&fi);
        if ok {
            assert!(res.is_ok(), "Unexpected error {res:?} (want nil) for {fi}");
        } else {
            assert!(res.is_err(), "Unexpected nil error for {fi}");
        }
    }
}

#[test]
fn test_block_size() {
    let cases: [(i64, i64); 10] = [
        (1 << KIB, 128 << KIB),
        (1 << MIB, 128 << KIB),
        (499 << MIB, 256 << KIB),
        (500 << MIB, 512 << KIB),
        (501 << MIB, 512 << KIB),
        (1 << GIB, 1 << MIB),
        (2 << GIB, 2 << MIB),
        (3 << GIB, 2 << MIB),
        (500 << GIB, 16 << MIB),
        (50000 << GIB, 16 << MIB),
    ];

    for (file_size, want) in cases {
        let size = block_size(file_size);
        assert_eq!(
            size, want,
            "BlockSize({file_size}), size={size}, expected {want}"
        );
    }
}

/// TestClusterConfigAfterClose checks that ClusterConfig does not deadlock when
/// ClusterConfig is called on a closed connection.
#[test]
fn test_cluster_config_after_close() {
    let m = new_test_model();

    let rw = new_blocking_rw();
    let c = get_raw_connection(&new_test_connection(
        *C0_ID,
        rw.clone(),
        rw.clone(),
        m,
        COMPRESSION_ALWAYS,
    ));
    c.start();
    go::defer!(close_and_wait(&c, &[&rw]));

    c.internal_close(ERR_MANUAL.clone());

    let done = Arc::new(Done::new());
    {
        let c = c.clone();
        let done = done.clone();
        std::thread::spawn(move || {
            c.cluster_config(ClusterConfig::default(), no_passwords());
            done.close();
        });
    }

    select! {
        recv(done.chan()) -> _ => {},
        recv(chan::after(Duration::from_secs(1))) -> _ => panic!("timed out before Cluster Config returned"),
    }
}

#[test]
fn test_dispatcher_to_close_deadlock() {
    // Verify that we don't deadlock when calling Close() from within one of
    // the model callbacks (ClusterConfig).
    let m = new_test_model();
    let rw = new_blocking_rw();
    let c = get_raw_connection(&new_test_connection(
        *C0_ID,
        rw.clone(),
        NoopRW,
        m.clone(),
        COMPRESSION_ALWAYS,
    ));
    {
        let c = Arc::downgrade(&c);
        *m.cc_fn.lock() = Some(Arc::new(move |_: &ClusterConfig| {
            if let Some(c) = c.upgrade() {
                c.close(ERR_MANUAL.clone());
            }
        }));
    }
    c.start();
    go::defer!(close_and_wait(&c, &[&rw]));

    c.inbox
        .0
        .send(Message::ClusterConfig(bep::ClusterConfig::default()))
        .unwrap();

    select! {
        recv(c.dispatcher_loop_stopped.chan()) -> _ => {},
        recv(chan::after(Duration::from_secs(1))) -> _ => panic!("timed out before dispatcher loop terminated"),
    }
}

fn request(id: i32, name: &str, size: i32) -> Message {
    Message::Request(bep::Request {
        id,
        name: name.into(),
        size,
        hash: vec![42],
        ..Default::default()
    })
}

fn is_response(res: &AsyncMessage, id: i32) -> bool {
    matches!(&res.msg, Message::Response(m) if m.id == id)
}

#[test]
fn test_request_max_size() {
    let invalid_size = [-65536i64, -1, MAX_REQUEST_SIZE + 1];
    for s in invalid_size {
        // invalid/{s}
        let m = new_test_model();
        let rw = new_blocking_rw();
        let c = get_raw_connection(&new_test_connection(
            *C0_ID,
            rw.clone(),
            NoopRW,
            m.clone(),
            COMPRESSION_ALWAYS,
        ));
        c.start();
        go::defer!(close_and_wait(&c, &[&rw]));

        c.inbox
            .0
            .send(Message::ClusterConfig(bep::ClusterConfig::default()))
            .unwrap();

        // A request at exactly MaxRequestSize should be accepted.
        c.inbox
            .0
            .send(request(1, "valid", MAX_REQUEST_SIZE as i32))
            .unwrap();

        let res = c.outbox.1.recv().unwrap();
        assert!(
            is_response(&res, 1),
            "invalid/{s}: bad response {:?}",
            res.msg
        );

        // A request with an invalid size should cause the dispatcher to
        // return with a protocol error.
        c.inbox.0.send(request(2, "invalid", s as i32)).unwrap();

        select! {
            recv(c.dispatcher_loop_stopped.chan()) -> _ => {},
            recv(chan::after(Duration::from_secs(1))) -> _ => panic!("invalid/{s}: timed out before dispatcher loop terminated"),
        }

        let err = m.closed_error().unwrap_or_else(|| {
            panic!("invalid/{s}: expected connection to be closed with an error")
        });
        assert!(
            err.to_string().contains("protocol error"),
            "invalid/{s}: expected a protocol error, got {err}"
        );
    }
}

#[test]
fn test_request_zero_size() {
    // A zero-sized request should be accepted, since current versions of
    // Syncthing send these. See https://github.com/syncthing/syncthing/issues/10709.
    let m = new_test_model();
    let rw = new_blocking_rw();
    let c = get_raw_connection(&new_test_connection(
        *C0_ID,
        rw.clone(),
        NoopRW,
        m,
        COMPRESSION_ALWAYS,
    ));
    c.start();
    go::defer!(close_and_wait(&c, &[&rw]));

    c.inbox
        .0
        .send(Message::ClusterConfig(bep::ClusterConfig::default()))
        .unwrap();
    c.inbox.0.send(request(1, "valid", 0)).unwrap();

    select! {
        recv(c.outbox.1) -> res => {
            let res = res.unwrap();
            assert!(is_response(&res, 1), "bad response {:?}", res.msg);
        },
        recv(c.dispatcher_loop_stopped.chan()) -> _ => {
            panic!("dispatcher loop terminated, expected zero-sized request to be accepted");
        },
        recv(chan::after(Duration::from_secs(1))) -> _ => panic!("timed out waiting for response"),
    }
}

#[test]
fn test_request_invalid_filename() {
    let m = new_test_model();
    let rw = new_blocking_rw();
    let c = get_raw_connection(&new_test_connection(
        *C0_ID,
        rw.clone(),
        NoopRW,
        m.clone(),
        COMPRESSION_ALWAYS,
    ));
    c.start();
    go::defer!(close_and_wait(&c, &[&rw]));

    c.inbox
        .0
        .send(Message::ClusterConfig(bep::ClusterConfig::default()))
        .unwrap();
    c.inbox.0.send(request(1, "../escape", 1024)).unwrap();

    select! {
        recv(c.dispatcher_loop_stopped.chan()) -> _ => {},
        recv(chan::after(Duration::from_secs(1))) -> _ => panic!("timed out before dispatcher loop terminated"),
    }

    let err = m
        .closed_error()
        .expect("expected connection to be closed with an error");
    assert!(
        err.to_string().contains("protocol error"),
        "expected a protocol error, got {err}"
    );
}

#[test]
fn test_index_id_string() {
    // Index ID is a 64 bit, zero padded hex integer.
    let i = IndexID(42);
    assert_eq!(i.to_string(), "0x000000000000002A");
}

pub(crate) fn close_and_wait(raw: &Arc<RawConnection>, closers: &[&dyn Closer]) {
    for closer in closers {
        let _ = closer.close();
    }
    raw.internal_close(ERR_CLOSED.clone());
    raw.loop_wg.wait();
}

pub(crate) fn get_raw_connection(c: &Arc<WireFormatConnection>) -> Arc<RawConnection> {
    c.connection.conn.clone()
}
