// Prevents import loop, for internal testing
//go:generate go tool counterfeiter -o mocked_connection_info_test.go --fake-name mockedConnectionInfo . ConnectionInfo
//go:generate go run ../../script/prune_mocks.go -t mocked_connection_info_test.go

//go:generate go tool counterfeiter -o mocks/connection_info.go --fake-name ConnectionInfo . ConnectionInfo
//go:generate go tool counterfeiter -o mocks/connection.go --fake-name Connection . Connection

use std::collections::{HashMap, HashSet};
use std::convert::Infallible;
use std::fmt;
use std::io::{Read, Write};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Once, OnceLock, Weak};
use std::time::Duration;

use go::chan::{self, Receiver, Sender, select};
use go::context::{self, Context};
use go::errorf;
use go::errors::{self, Error};
use go::slog::Logger;
use go::sync::{Done, WaitGroup};
use go::time::{self, Time, Timer};
use parking_lot::Mutex;
use prost::Message as _;

use crate::bep_clusterconfig::{
    COMPRESSION_ALWAYS, COMPRESSION_METADATA, COMPRESSION_NEVER, ClusterConfig, Compression,
    FOLDER_STOP_REASON_RUNNING, cluster_config_from_wire,
};
use crate::bep_download_progress::{DownloadProgress, download_progress_from_wire};
use crate::bep_fileinfo::{FILE_INFO_TYPE_FILE, FileInfo};
use crate::bep_hello::{proto_error, read_full};
use crate::bep_index_updates::{Index, IndexUpdate, index_from_wire, index_update_from_wire};
use crate::bep_request_response::{Request, Response, request_from_wire, response_from_wire};
use crate::bufferpool::BUFFER_POOL;
use crate::counting::{CountingReader, CountingWriter};
use crate::deviceid::DeviceID;
use crate::encryption::{
    FolderKeyRegistry, KeyGenerator, new_encrypted_connection, new_encrypted_model,
};
use crate::errors::{code_to_error, error_to_code};
use crate::nativemodel::make_native;
use crate::wireformat::WireFormatConnection;

// Shifts
pub const KIB: i64 = 10;
pub const MIB: i64 = 20;
pub const GIB: i64 = 30;

/// MaxMessageLen is the largest message size allowed on the wire. (500 MB)
pub const MAX_MESSAGE_LEN: i64 = 500 * 1000 * 1000;

/// MinBlockSize is the minimum block size allowed
pub const MIN_BLOCK_SIZE: i64 = 128 << KIB;

/// MaxBlockSize is the maximum block size allowed
pub const MAX_BLOCK_SIZE: i64 = 16 << MIB;

/// MaxRequestSize is the largest amount of data that can be read in a
/// single request
pub const MAX_REQUEST_SIZE: i64 = 2 * MAX_BLOCK_SIZE;

/// DesiredPerFileBlocks is the number of blocks we aim for per file
pub const DESIRED_PER_FILE_BLOCKS: i64 = 2000;

// We used to send this size for directories and still accept that for compat.
pub(crate) const DEPRECATED_SYNTHETIC_DIRECTORY_SIZE: i64 = 128;

// don't bother compressing messages smaller than this many bytes
const COMPRESSION_THRESHOLD: usize = 128;

const STATE_INITIAL: i64 = 0;
const STATE_READY: i64 = 1;

pub static ERR_CLOSED: LazyLock<Error> = LazyLock::new(|| errors::new("connection closed"));
pub static ERR_TIMEOUT: LazyLock<Error> = LazyLock::new(|| errors::new("read timeout"));
static ERR_NOT_COMPRESSIBLE: LazyLock<Error> = LazyLock::new(|| errors::new("not compressible"));
pub(crate) static ERR_UNKNOWN_MESSAGE: LazyLock<Error> =
    LazyLock::new(|| errors::new("unknown message"));
static ERR_INVALID_FILENAME: LazyLock<Error> = LazyLock::new(|| errors::new("filename is invalid"));
static ERR_UNCLEAN_FILENAME: LazyLock<Error> =
    LazyLock::new(|| errors::new("filename not in canonical format"));
static ERR_DELETED_HAS_BLOCKS: LazyLock<Error> =
    LazyLock::new(|| errors::new("deleted file with non-empty block list"));
static ERR_NON_FILE_HAS_BLOCKS: LazyLock<Error> =
    LazyLock::new(|| errors::new("non-file type with non-empty block list"));
static ERR_NON_FILE_HAS_SIZE: LazyLock<Error> =
    LazyLock::new(|| errors::new("non-file type with nonzero size"));
static ERR_FILE_HAS_NO_BLOCKS: LazyLock<Error> =
    LazyLock::new(|| errors::new("file with empty block list"));

/// The messages a Model receives. Each takes the message by value: Go's
/// pointer parameters say the model may keep or change it.
pub trait Model: Send + Sync {
    /// An index was received from the peer device
    fn index(&self, conn: &Arc<dyn Connection>, idx: Index) -> Result<(), Error>;
    /// An index update was received from the peer device
    fn index_update(&self, conn: &Arc<dyn Connection>, idx_up: IndexUpdate) -> Result<(), Error>;
    /// A request was made by the peer device
    fn request(
        &self,
        conn: &Arc<dyn Connection>,
        req: Request,
    ) -> Result<Arc<dyn RequestResponse>, Error>;
    /// A cluster configuration message was received
    fn cluster_config(
        &self,
        conn: &Arc<dyn Connection>,
        config: ClusterConfig,
    ) -> Result<(), Error>;
    /// The peer device closed the connection or an error occurred
    fn closed(&self, conn: &Arc<dyn Connection>, err: Error);
    /// The peer device sent progress updates for the files it is currently downloading
    fn download_progress(
        &self,
        conn: &Arc<dyn Connection>,
        p: DownloadProgress,
    ) -> Result<(), Error>;
}

/// rawModel is the Model interface, but without the initial Connection
/// parameter. Internal use only.
pub(crate) trait RawModel: Send + Sync {
    fn index(&self, idx: Index) -> Result<(), Error>;
    fn index_update(&self, idx_up: IndexUpdate) -> Result<(), Error>;
    fn request(&self, req: Request) -> Result<Arc<dyn RequestResponse>, Error>;
    fn cluster_config(&self, config: ClusterConfig) -> Result<(), Error>;
    fn closed(&self, err: Error);
    fn download_progress(&self, p: DownloadProgress) -> Result<(), Error>;
}

pub trait RequestResponse: Send + Sync {
    fn data(&self) -> &[u8];
    fn close(&self); // Must always be called once the byte slice is no longer in use
    fn wait(&self); // Blocks until Close is called
}

pub trait Connection: ConnectionInfo + Send + Sync {
    /// Send an Index message to the peer device. The message in the
    /// parameter may be altered by the connection and should not be used
    /// further by the caller.
    fn index(&self, ctx: &Context, idx: Index) -> Result<(), Error>;

    /// Send an Index Update message to the peer device. The message in the
    /// parameter may be altered by the connection and should not be used
    /// further by the caller.
    fn index_update(&self, ctx: &Context, idx_up: IndexUpdate) -> Result<(), Error>;

    /// Send a Request message to the peer device. The message in the
    /// parameter may be altered by the connection and should not be used
    /// further by the caller.
    fn request(&self, ctx: &Context, req: Request) -> Result<Vec<u8>, Error>;

    /// Send a Cluster Configuration message to the peer device. The message
    /// in the parameter may be altered by the connection and should not be
    /// used further by the caller.
    /// For any folder that must be encrypted for the connected device, the
    /// password must be provided.
    fn cluster_config(&self, config: ClusterConfig, passwords: &HashMap<String, String>);

    /// Send a Download Progress message to the peer device. The message in
    /// the parameter may be altered by the connection and should not be used
    /// further by the caller.
    fn download_progress(&self, ctx: &Context, dp: DownloadProgress);

    fn start(&self);
    fn close(&self, err: Error);
    fn device_id(&self) -> DeviceID;
    fn statistics(&self) -> Statistics;
    /// Go's `Closed() <-chan struct{}`: a channel that never delivers and
    /// disconnects when the connection closes.
    fn closed(&self) -> Receiver<Infallible>;
}

pub trait ConnectionInfo: Send + Sync {
    fn r#type(&self) -> String;
    fn transport(&self) -> String;
    fn is_local(&self) -> bool;
    /// Go's `net.Addr`, which may be nil.
    fn remote_addr(&self) -> Option<Arc<dyn Addr>>;
    fn priority(&self) -> i64;
    /// Go's `String()`.
    fn string(&self) -> String;
    fn crypto(&self) -> String;
    fn established_at(&self) -> Time;
    fn connection_id(&self) -> String;
}

/// Go's `net.Addr`: `Display` is its `String()`.
pub trait Addr: fmt::Display + Send + Sync {
    fn network(&self) -> String;
}

impl Addr for std::net::SocketAddr {
    fn network(&self) -> String {
        "tcp".to_string()
    }
}

/// Go's `io.Closer`. It takes `&self` because closing is how another
/// thread's blocked read or write is ended.
pub trait Closer: Send + Sync {
    fn close(&self) -> Result<(), Error>;
}

impl Closer for std::net::TcpStream {
    fn close(&self) -> Result<(), Error> {
        self.shutdown(std::net::Shutdown::Both)?;
        Ok(())
    }
}

#[cfg(unix)]
impl Closer for std::os::unix::net::UnixStream {
    fn close(&self) -> Result<(), Error> {
        self.shutdown(std::net::Shutdown::Both)?;
        Ok(())
    }
}

/// The protobuf messages that travel on the wire; Go passes them as
/// `proto.Message` and switches on the type.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Message {
    ClusterConfig(bep::ClusterConfig),
    Index(bep::Index),
    IndexUpdate(bep::IndexUpdate),
    Request(bep::Request),
    Response(bep::Response),
    DownloadProgress(bep::DownloadProgress),
    Ping(bep::Ping),
    Close(bep::Close),
}

macro_rules! each_message {
    ($msg:expr, $m:ident => $e:expr) => {
        match $msg {
            Message::ClusterConfig($m) => $e,
            Message::Index($m) => $e,
            Message::IndexUpdate($m) => $e,
            Message::Request($m) => $e,
            Message::Response($m) => $e,
            Message::DownloadProgress($m) => $e,
            Message::Ping($m) => $e,
            Message::Close($m) => $e,
        }
    };
}

impl Message {
    /// Go's `proto.Size(msg)`.
    pub(crate) fn size(&self) -> usize {
        each_message!(self, m => m.encoded_len())
    }

    fn marshal_to(&self, buf: &mut [u8]) -> Result<usize, Error> {
        each_message!(self, m => protoutil::marshal_to(buf, m))
    }
}

pub(crate) struct RawConnection {
    sl: Logger,
    connection_info: Arc<dyn ConnectionInfo>,

    device_id: DeviceID,
    model: Arc<dyn RawModel>,
    /// Go reads `startTime` without a lock where it races; here it has its
    /// own small lock, written while `start_stop_mut` is held.
    start_time: Mutex<Time>,
    started: Done,

    pub(crate) cr: CountingReader,
    pub(crate) cw: CountingWriter,
    closer: Box<dyn Closer>, // Closing the underlying connection and thus cr and cw

    awaiting_mut: Mutex<Awaiting>, // Protects awaiting and nextID.

    idx_mut: Mutex<()>, // ensures serialization of Index calls

    // ccMut protects the ClusterConfig slot and the folders announced by
    // the last written ClusterConfig. A newer ClusterConfig replaces an
    // unwritten older one, and the writer writes the slot before any
    // outbox message, so ClusterConfigs reach the wire in the order they
    // were given. Index and IndexUpdate wait for their folder to be
    // announced as running.
    cc_mut: Mutex<CcState>,
    cc_pending: (Sender<()>, Receiver<()>), // capacity one; signals that pendingCC is set

    pub(crate) inbox: (Sender<Message>, Receiver<Message>),
    pub(crate) outbox: (Sender<AsyncMessage>, Receiver<AsyncMessage>),
    close_box: (Sender<AsyncMessage>, Receiver<AsyncMessage>),
    pub(crate) dispatcher_loop_stopped: Done,
    pub(crate) closed: Done,
    close_once: Once,
    send_close_once: Once,
    compression: Compression,
    start_stop_mut: Mutex<()>, // start and stop must be serialized

    pub(crate) loop_wg: WaitGroup, // Need to ensure no leftover routines in testing
}

struct Awaiting {
    awaiting: HashMap<i64, Sender<AsyncResult>>,
    next_id: i64,
}

struct CcState {
    pending_cc: Option<ClusterConfig>,
    announced: HashSet<String>,
    announced_ch: Arc<Done>, // closed and replaced whenever announced changes
}

struct AsyncResult {
    val: Vec<u8>,
    err: Option<Error>,
}

pub(crate) struct AsyncMessage {
    pub(crate) msg: Message,
    pub(crate) done: Option<Arc<Done>>, // done closes when we're done sending the message
}

/// PingSendInterval is how often we make sure to send a message, by
/// triggering pings if necessary.
pub const PING_SEND_INTERVAL: Duration = Duration::from_secs(90);
/// ReceiveTimeout is the longest we'll wait for a message from the other
/// side before closing the connection.
pub const RECEIVE_TIMEOUT: Duration = Duration::from_secs(300);

/// CloseTimeout is the longest we'll wait when trying to send the close
/// message before just closing the connection.
/// Should not be modified in production code, just for testing.
static CLOSE_TIMEOUT_NANOS: AtomicU64 = AtomicU64::new(10_000_000_000);

/// Go's `CloseTimeout` variable.
pub fn close_timeout() -> Duration {
    Duration::from_nanos(CLOSE_TIMEOUT_NANOS.load(Ordering::Relaxed))
}

/// Go's `CloseTimeout = d`. Should not be modified in production code, just for testing.
pub fn set_close_timeout(d: Duration) {
    CLOSE_TIMEOUT_NANOS.store(d.as_nanos() as u64, Ordering::Relaxed);
}

#[allow(clippy::too_many_arguments)]
pub fn new_connection(
    device_id: DeviceID,
    reader: Box<dyn Read + Send>,
    writer: Box<dyn Write + Send>,
    closer: Box<dyn Closer>,
    model: Arc<dyn Model>,
    conn_info: Arc<dyn ConnectionInfo>,
    compress: Compression,
    key_gen: Arc<KeyGenerator>,
    loggers: &[Logger],
) -> Arc<dyn Connection> {
    new_wire_format_connection(
        device_id, reader, writer, closer, model, conn_info, compress, key_gen, loggers,
    )
}

/// NewConnection, returning the concrete connection so tests can reach the
/// raw connection inside it.
#[allow(clippy::too_many_arguments)]
pub(crate) fn new_wire_format_connection(
    device_id: DeviceID,
    reader: Box<dyn Read + Send>,
    writer: Box<dyn Write + Send>,
    closer: Box<dyn Closer>,
    model: Arc<dyn Model>,
    conn_info: Arc<dyn ConnectionInfo>,
    compress: Compression,
    key_gen: Arc<KeyGenerator>,
    loggers: &[Logger],
) -> Arc<WireFormatConnection> {
    // We create the wrapper for the model first, as it needs to be passed
    // in at the lowest level in the stack. At the end of construction,
    // before returning, we add the connection to cwm so that it can be used
    // by the model.
    let cwm = Arc::new(ConnectionWrappingModel {
        model,
        conn: OnceLock::new(),
    });

    // Encryption / decryption is first (outermost) before conversion to
    // native path formats.
    let nm = make_native(cwm.clone());
    let em = new_encrypted_model(nm, key_gen.clone());
    let folder_keys = em.folder_keys.clone();

    // We do the wire format conversion first (outermost) so that the
    // metadata is in wire format when it reaches the encryption step.
    let rc = new_raw_connection(
        device_id,
        reader,
        writer,
        closer,
        Arc::new(em),
        conn_info,
        compress,
        loggers,
    );
    let ec = new_encrypted_connection(rc.clone(), folder_keys.clone(), key_gen.clone());
    let wc = Arc::new(WireFormatConnection { connection: ec });

    let _ = cwm.conn.set(WeakConnection {
        conn: Arc::downgrade(&rc),
        folder_keys,
        key_gen,
    });
    wc
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn new_raw_connection(
    device_id: DeviceID,
    reader: Box<dyn Read + Send>,
    writer: Box<dyn Write + Send>,
    closer: Box<dyn Closer>,
    receiver: Arc<dyn RawModel>,
    conn_info: Arc<dyn ConnectionInfo>,
    compress: Compression,
    loggers: &[Logger],
) -> Arc<RawConnection> {
    let cr = CountingReader::new(reader);
    let cw = CountingWriter::new(writer);

    Arc::new(RawConnection {
        sl: slogutil::logger(loggers.first()),
        connection_info: conn_info,
        device_id,
        model: receiver,
        start_time: Mutex::new(Time::default()),
        started: Done::new(),
        cr,
        cw,
        closer,
        awaiting_mut: Mutex::new(Awaiting {
            awaiting: HashMap::new(),
            next_id: 0,
        }),
        idx_mut: Mutex::new(()),
        cc_mut: Mutex::new(CcState {
            pending_cc: None,
            announced: HashSet::new(),
            announced_ch: Arc::new(Done::new()),
        }),
        cc_pending: chan::bounded(1),
        inbox: chan::bounded(0),
        outbox: chan::bounded(0),
        close_box: chan::bounded(0),
        dispatcher_loop_stopped: Done::new(),
        closed: Done::new(),
        close_once: Once::new(),
        send_close_once: Once::new(),
        compression: compress,
        start_stop_mut: Mutex::new(()),
        loop_wg: WaitGroup::new(),
    })
}

fn spawn(name: &str, f: impl FnOnce() + Send + 'static) {
    std::thread::Builder::new()
        .name(name.to_string())
        .spawn(f)
        .expect("spawning a thread");
}

impl RawConnection {
    /// Start creates the goroutines for sending and receiving of messages. It must
    /// be called once after creating a connection. It should only be called once,
    /// subsequent calls will have no effect.
    pub(crate) fn start(self: &Arc<Self>) {
        let _guard = self.start_stop_mut.lock();

        if self.started.is_closed() {
            return;
        }
        if self.closed.is_closed() {
            // we have already closed the connection before starting processing
            // on it.
            return;
        }

        self.loop_wg.add(5);
        let c = self.clone();
        spawn("protocol.readerLoop", move || {
            c.reader_loop();
            c.loop_wg.done();
        });
        let c = self.clone();
        spawn("protocol.dispatcherLoop", move || {
            let err = c.dispatcher_loop();
            c.close(err);
            c.loop_wg.done();
        });
        let c = self.clone();
        spawn("protocol.writerLoop", move || {
            c.writer_loop();
            c.loop_wg.done();
        });
        let c = self.clone();
        spawn("protocol.pingSender", move || {
            c.ping_sender();
            c.loop_wg.done();
        });
        let c = self.clone();
        spawn("protocol.pingReceiver", move || {
            c.ping_receiver();
            c.loop_wg.done();
        });

        *self.start_time.lock() = time::now().truncate(Duration::from_secs(1));
        self.started.close();
    }

    pub(crate) fn device_id(&self) -> DeviceID {
        self.device_id
    }

    /// Index writes the list of file information to the connected peer device
    pub(crate) fn index(&self, ctx: &Context, idx: Index) -> Result<(), Error> {
        self.await_announced(ctx, &idx.folder)?;
        let _g = self.idx_mut.lock();
        self.send(ctx, Message::Index(idx.to_wire()), None);
        Ok(())
    }

    /// IndexUpdate writes the list of file information to the connected peer device as an update
    pub(crate) fn index_update(&self, ctx: &Context, idx_up: IndexUpdate) -> Result<(), Error> {
        self.await_announced(ctx, &idx_up.folder)?;
        let _g = self.idx_mut.lock();
        self.send(ctx, Message::IndexUpdate(idx_up.to_wire()), None);
        Ok(())
    }

    /// Request returns the bytes for the specified block after fetching them from the connected peer.
    pub(crate) fn request(&self, ctx: &Context, mut req: Request) -> Result<Vec<u8>, Error> {
        if self.closed.is_closed() {
            return Err(ERR_CLOSED.clone());
        }
        if let Some(err) = ctx.err() {
            return Err(err);
        }

        let (tx, rc) = chan::bounded(1);

        let id = {
            let mut a = self.awaiting_mut.lock();
            let id = a.next_id;
            a.next_id += 1;
            if a.awaiting.contains_key(&id) {
                drop(a);
                panic!("id taken");
            }
            a.awaiting.insert(id, tx);
            id
        };

        req.id = id;
        let ok = self.send(ctx, Message::Request(req.to_wire()), None);
        if !ok {
            return Err(ERR_CLOSED.clone());
        }

        select! {
            recv(rc) -> res => match res {
                Ok(res) => match res.err {
                    Some(err) => Err(err),
                    None => Ok(res.val),
                },
                Err(_) => Err(ERR_CLOSED.clone()),
            },
            recv(ctx.done()) -> _ => Err(ctx.err().unwrap_or_else(|| context::CANCELED.clone())),
        }
    }

    /// awaitAnnounced blocks until the last ClusterConfig written on this
    /// connection announced folder as running, so the peer never receives an
    /// index for a folder it was not told about.
    fn await_announced(&self, ctx: &Context, folder: &str) -> Result<(), Error> {
        loop {
            let (ok, changed) = {
                let cc = self.cc_mut.lock();
                (cc.announced.contains(folder), cc.announced_ch.clone())
            };
            if ok {
                return Ok(());
            }
            select! {
                recv(changed.chan()) -> _ => {},
                recv(self.closed.chan()) -> _ => return Err(ERR_CLOSED.clone()),
                recv(ctx.done()) -> _ => {
                    return Err(ctx.err().unwrap_or_else(|| context::CANCELED.clone()));
                }
            }
        }
    }

    /// ClusterConfig sends the cluster configuration message to the peer. It
    /// never blocks: the message replaces any older one not yet written.
    /// Callers must not call it concurrently for one connection, so that the
    /// last one given is the newest.
    pub(crate) fn cluster_config(&self, config: ClusterConfig, _: &HashMap<String, String>) {
        self.cc_mut.lock().pending_cc = Some(config);
        let _ = self.cc_pending.0.try_send(());
    }

    /// writePendingClusterConfig writes the ClusterConfig in the slot, if any,
    /// and records the folders it announces as running.
    fn write_pending_cluster_config(&self) -> Result<(), Error> {
        let Some(cc) = self.cc_mut.lock().pending_cc.take() else {
            return Ok(());
        };
        self.write_message(&Message::ClusterConfig(cc.to_wire()))?;
        let announced: HashSet<String> = cc
            .folders
            .iter()
            .filter(|f| f.stop_reason == FOLDER_STOP_REASON_RUNNING)
            .map(|f| f.id.clone())
            .collect();
        let mut st = self.cc_mut.lock();
        st.announced = announced;
        st.announced_ch.close();
        st.announced_ch = Arc::new(Done::new());
        Ok(())
    }

    /// writeAnnounced writes an outbox message, dropping an index for a folder
    /// the last written ClusterConfig does not announce. That happens only when
    /// a newer ClusterConfig stopped announcing the folder after the index
    /// passed awaitAnnounced; the peer would reject it, and its next
    /// ClusterConfig for the folder restarts the index from its own sequence.
    fn write_announced(&self, msg: &Message) -> Result<(), Error> {
        let folder = match msg {
            Message::Index(m) => &m.folder,
            Message::IndexUpdate(m) => &m.folder,
            _ => return self.write_message(msg),
        };
        let ok = self.cc_mut.lock().announced.contains(folder);
        if !ok {
            slogutil::adapter(Some(&self.sl)).debugf(format_args!(
                "Dropping index for folder {} no longer announced to {}",
                go::strconv::quote(folder),
                self.device_id.short()
            ));
            return Ok(());
        }
        self.write_message(msg)
    }

    pub(crate) fn closed(&self) -> Receiver<Infallible> {
        self.closed.chan().clone()
    }

    /// DownloadProgress sends the progress updates for the files that are currently being downloaded.
    pub(crate) fn download_progress(&self, ctx: &Context, dp: DownloadProgress) {
        self.send(ctx, Message::DownloadProgress(dp.to_wire()), None);
    }

    pub(crate) fn ping(&self) -> bool {
        self.send(&context::background(), Message::Ping(bep::Ping {}), None)
    }

    fn reader_loop(self: &Arc<Self>) {
        let mut four_byte_buf = [0u8; 4];
        loop {
            let msg = match self.read_message(&mut four_byte_buf) {
                Ok(msg) => msg,
                Err(err) => {
                    if errors::is(&err, &ERR_UNKNOWN_MESSAGE) {
                        // Unknown message types are skipped, for future extensibility.
                        continue;
                    }
                    self.internal_close(err);
                    return;
                }
            };
            select! {
                send(self.inbox.0, msg) -> _ => {},
                recv(self.closed.chan()) -> _ => return,
            }
        }
    }

    fn dispatcher_loop(self: &Arc<Self>) -> Error {
        go::defer!(self.dispatcher_loop_stopped.close());
        let mut state = STATE_INITIAL;
        loop {
            if self.closed.is_closed() {
                return ERR_CLOSED.clone();
            }
            let msg = select! {
                recv(self.inbox.1) -> msg => match msg {
                    Ok(msg) => msg,
                    Err(_) => return ERR_CLOSED.clone(),
                },
                recv(self.closed.chan()) -> _ => return ERR_CLOSED.clone(),
            };

            let msg_context = message_context(&msg);
            slogutil::adapter(Some(&self.sl))
                .debugf(format_args!("handle {} message", msg_context));

            match &msg {
                Message::ClusterConfig(_) => {
                    if state == STATE_INITIAL {
                        state = STATE_READY;
                    }
                }
                Message::Close(m) => {
                    return errors::new(format!("closed by remote: {}", m.reason));
                }
                _ => {
                    if state != STATE_READY {
                        return new_protocol_error(
                            &errors::new(format!("invalid state {state}")),
                            &msg_context,
                        );
                    }
                }
            }

            let res = match msg {
                Message::ClusterConfig(m) => {
                    self.model.cluster_config(cluster_config_from_wire(&m))
                }

                Message::Index(m) => {
                    let idx = index_from_wire(&m);
                    if let Err(err) = check_index_consistency(&idx.files) {
                        return new_protocol_error(&err, &msg_context);
                    }
                    self.handle_index(idx)
                }

                Message::IndexUpdate(m) => {
                    let idx_up = index_update_from_wire(&m);
                    if let Err(err) = check_index_consistency(&idx_up.files) {
                        return new_protocol_error(&err, &msg_context);
                    }
                    self.handle_index_update(idx_up)
                }

                Message::Request(m) => {
                    if let Err(err) = check_filename(&m.name) {
                        return new_protocol_error(&err, &msg_context);
                    }
                    if m.size < 0 {
                        return new_protocol_error(
                            &errors::new(format!("request size {} too small", m.size)),
                            &msg_context,
                        );
                    }
                    if m.size as i64 > MAX_REQUEST_SIZE {
                        return new_protocol_error(
                            &errors::new(format!(
                                "request size {} exceeds maximum allowed",
                                m.size
                            )),
                            &msg_context,
                        );
                    }
                    if m.hash.is_empty() {
                        // Syncthing versions older than v1.28.1 omit the hash in
                        // encrypted requests from trusted devices (a rare config)
                        // and will run into this.
                        return new_protocol_error(
                            &errors::new("request missing block hash"),
                            &msg_context,
                        );
                    }
                    let c = self.clone();
                    let req = request_from_wire(&m);
                    spawn("protocol.handleRequest", move || c.handle_request(req));
                    Ok(())
                }

                Message::Response(m) => {
                    self.handle_response(response_from_wire(m));
                    Ok(())
                }

                Message::DownloadProgress(m) => self
                    .model
                    .download_progress(download_progress_from_wire(&m)),

                Message::Ping(_) | Message::Close(_) => Ok(()),
            };
            if let Err(err) = res {
                return new_handle_error(&err, &msg_context);
            }
        }
    }

    pub(crate) fn read_message(&self, four_byte_buf: &mut [u8; 4]) -> Result<Message, Error> {
        let hdr = self.read_header(four_byte_buf)?;

        self.read_message_after_header(&hdr, four_byte_buf)
    }

    fn read_message_after_header(
        &self,
        hdr: &bep::Header,
        four_byte_buf: &mut [u8; 4],
    ) -> Result<Message, Error> {
        // First comes a 4 byte message length

        if let Err(err) = read_full(&mut &self.cr, &mut four_byte_buf[..4]) {
            return Err(errorf!(err; "reading message length: {}", err));
        }
        let msg_len = u32::from_be_bytes(*four_byte_buf) as i32;
        if msg_len < 0 {
            return Err(errors::new(format!("negative message length {msg_len}")));
        } else if msg_len as i64 > MAX_MESSAGE_LEN {
            return Err(errors::new(format!(
                "message length {msg_len} exceeds maximum {MAX_MESSAGE_LEN}"
            )));
        }

        // Then comes the message

        let mut buf = BUFFER_POOL.get(msg_len as usize);
        let res = self.read_message_body(hdr, &mut buf);
        BUFFER_POOL.put(buf);
        res
    }

    fn read_message_body(&self, hdr: &bep::Header, buf: &mut [u8]) -> Result<Message, Error> {
        if let Err(err) = read_full(&mut &self.cr, buf) {
            return Err(errorf!(err; "reading message: {}", err));
        }

        // ... which might be compressed

        match bep::MessageCompression::try_from(hdr.compression) {
            Ok(bep::MessageCompression::None) => {
                // Nothing

                // ... and is then unmarshalled
                new_message(hdr.r#type, buf)
            }

            Ok(bep::MessageCompression::Lz4) => {
                let decomp = match lz4_decompress(buf) {
                    Ok(d) => d,
                    Err(err) => return Err(errorf!(err; "decompressing message: {}", err)),
                };
                let msg = new_message(hdr.r#type, &decomp);
                BUFFER_POOL.put(decomp);
                msg
            }

            Err(_) => Err(errors::new(format!(
                "unknown message compression {}",
                hdr.compression
            ))),
        }
    }

    fn read_header(&self, four_byte_buf: &mut [u8; 4]) -> Result<bep::Header, Error> {
        // First comes a 2 byte header length

        if let Err(err) = read_full(&mut &self.cr, &mut four_byte_buf[..2]) {
            return Err(errorf!(err; "reading length: {}", err));
        }
        let hdr_len = u16::from_be_bytes([four_byte_buf[0], four_byte_buf[1]]) as i16;
        if hdr_len < 0 {
            return Err(errors::new(format!("negative header length {hdr_len}")));
        }

        // Then comes the header

        let mut buf = BUFFER_POOL.get(hdr_len as usize);
        let res = match read_full(&mut &self.cr, &mut buf) {
            Err(err) => Err(errorf!(err; "reading header: {}", err)),
            Ok(_) => bep::Header::decode(&buf[..]).map_err(|e| {
                let err = proto_error(e);
                errorf!(err; "unmarshalling header: {}", err)
            }),
        };
        BUFFER_POOL.put(buf);
        res
    }

    fn handle_index(&self, im: Index) -> Result<(), Error> {
        slogutil::adapter(Some(&self.sl)).debugf(format_args!(
            "Index({}, {}, {} file)",
            self.device_id,
            im.folder,
            im.files.len()
        ));
        self.model.index(im)
    }

    fn handle_index_update(&self, im: IndexUpdate) -> Result<(), Error> {
        slogutil::adapter(Some(&self.sl)).debugf(format_args!(
            "queueing IndexUpdate({}, {}, {} files)",
            self.device_id,
            im.folder,
            im.files.len()
        ));
        self.model.index_update(im)
    }
}

/// checkIndexConsistency verifies a number of invariants on FileInfos received in
/// index messages.
pub(crate) fn check_index_consistency(fs: &[FileInfo]) -> Result<(), Error> {
    for f in fs {
        if let Err(err) = check_file_info_consistency(f) {
            return Err(errorf!(err; "{}: {}", go::strconv::quote(&f.name), err));
        }
    }
    Ok(())
}

/// checkFileInfoConsistency verifies a number of invariants on the given FileInfo
pub(crate) fn check_file_info_consistency(f: &FileInfo) -> Result<(), Error> {
    check_filename(&f.name)?;

    if f.deleted && !f.blocks.is_empty() {
        // Deleted files should have no blocks
        return Err(ERR_DELETED_HAS_BLOCKS.clone());
    }
    if f.r#type != FILE_INFO_TYPE_FILE && !f.blocks.is_empty() {
        // Only files should have blocks
        return Err(ERR_NON_FILE_HAS_BLOCKS.clone());
    }
    if f.is_directory() && f.size != 0 && f.size != DEPRECATED_SYNTHETIC_DIRECTORY_SIZE {
        // Directories should be size zero or the synthetic directory size
        return Err(ERR_NON_FILE_HAS_SIZE.clone());
    }
    if f.is_symlink() && f.size != 0 {
        // Symlinks should be size zero
        return Err(ERR_NON_FILE_HAS_SIZE.clone());
    }
    if !f.deleted && !f.is_invalid() && f.r#type == FILE_INFO_TYPE_FILE && f.blocks.is_empty() {
        // Non-deleted, non-invalid files should have at least one block
        return Err(ERR_FILE_HAS_NO_BLOCKS.clone());
    }
    Ok(())
}

/// checkFilename verifies that the given filename is valid according to the
/// spec on what's allowed over the wire. A filename failing this test is
/// grounds for disconnecting the device.
pub(crate) fn check_filename(name: &str) -> Result<(), Error> {
    let cleaned_name = go::path::clean(name);
    if cleaned_name != name {
        // The filename on the wire should be in canonical format. If
        // Clean() managed to clean it up, there was something wrong with
        // it.
        return Err(ERR_UNCLEAN_FILENAME.clone());
    }

    match name {
        "" | "." | ".." => {
            // These names are always invalid.
            return Err(ERR_INVALID_FILENAME.clone());
        }
        _ => {}
    }
    if name.starts_with('/') {
        // Names are folder relative, not absolute.
        return Err(ERR_INVALID_FILENAME.clone());
    }
    if name.starts_with("../") {
        // Starting with a dotdot is not allowed. Any other dotdots would
        // have been handled by the Clean() call at the top.
        return Err(ERR_INVALID_FILENAME.clone());
    }
    Ok(())
}

impl RawConnection {
    fn handle_request(&self, req: Request) {
        let res = match self.model.request(req.clone()) {
            Err(err) => {
                let resp = Response {
                    id: req.id,
                    code: error_to_code(Some(&err)),
                    ..Default::default()
                };
                self.send(
                    &context::background(),
                    Message::Response(resp.into_wire()),
                    None,
                );
                return;
            }
            Ok(res) => res,
        };
        let done = Arc::new(Done::new());
        let resp = Response {
            id: req.id,
            data: res.data().to_vec(),
            code: error_to_code(None),
        };
        self.send(
            &context::background(),
            Message::Response(resp.into_wire()),
            Some(done.clone()),
        );
        done.wait();
        res.close();
    }

    fn handle_response(&self, resp: Response) {
        let mut a = self.awaiting_mut.lock();
        if let Some(rc) = a.awaiting.remove(&resp.id) {
            let _ = rc.send(AsyncResult {
                err: code_to_error(resp.code),
                val: resp.data,
            });
            // close(rc): dropping the only sender.
        }
    }

    pub(crate) fn send(&self, ctx: &Context, msg: Message, done: Option<Arc<Done>>) -> bool {
        let hm = AsyncMessage {
            msg,
            done: done.clone(),
        };
        select! {
            send(self.outbox.0, hm) -> _ => return true,
            recv(self.closed.chan()) -> _ => {},
            recv(ctx.done()) -> _ => {},
        }
        if let Some(done) = done {
            done.close();
        }
        false
    }

    fn writer_loop(self: &Arc<Self>) {
        select! {
            recv(self.cc_pending.1) -> _ => {
                if let Err(err) = self.write_pending_cluster_config() {
                    self.internal_close(err);
                    return;
                }
            },
            recv(self.close_box.1) -> hm => {
                if let Ok(hm) = hm {
                    let _ = self.write_message(&hm.msg);
                    if let Some(done) = hm.done {
                        done.close();
                    }
                }
                return;
            },
            recv(self.closed.chan()) -> _ => return,
        }
        loop {
            // When the connection is closing or closed, that should happen
            // immediately, not compete with the (potentially very busy) outbox.
            select! {
                recv(self.close_box.1) -> hm => {
                    if let Ok(hm) = hm {
                        let _ = self.write_message(&hm.msg);
                        if let Some(done) = hm.done {
                            done.close();
                        }
                    }
                    return;
                },
                recv(self.closed.chan()) -> _ => return,
                default => {},
            }
            // A pending ClusterConfig goes before any outbox message, so an
            // index never overtakes the ClusterConfig that announces its folder.
            if self.cc_pending.1.try_recv().is_ok() {
                if let Err(err) = self.write_pending_cluster_config() {
                    self.internal_close(err);
                    return;
                }
                continue;
            }
            select! {
                recv(self.cc_pending.1) -> _ => {
                    if let Err(err) = self.write_pending_cluster_config() {
                        self.internal_close(err);
                        return;
                    }
                },
                recv(self.outbox.1) -> hm => {
                    let Ok(hm) = hm else { return };
                    let res = self.write_announced(&hm.msg);
                    if let Some(done) = hm.done {
                        done.close();
                    }
                    if let Err(err) = res {
                        self.internal_close(err);
                        return;
                    }
                },
                recv(self.close_box.1) -> hm => {
                    if let Ok(hm) = hm {
                        let _ = self.write_message(&hm.msg);
                        if let Some(done) = hm.done {
                            done.close();
                        }
                    }
                    return;
                },
                recv(self.closed.chan()) -> _ => return,
            }
        }
    }

    pub(crate) fn write_message(&self, msg: &Message) -> Result<(), Error> {
        let msg_context = message_context(msg);
        slogutil::adapter(Some(&self.sl)).debugf(format_args!("Writing {}", msg_context));

        let size = msg.size();
        let hdr = bep::Header {
            r#type: type_of(msg) as i32,
            ..Default::default()
        };
        let hdr_size = hdr.encoded_len();
        if hdr_size > (1 << 16) - 1 {
            panic!("impossibly large header");
        }

        let overhead = 2 + hdr_size + 4;
        let tot_size = overhead + size;
        let mut buf = BUFFER_POOL.get(tot_size);
        let res = self.write_message_into(msg, &hdr, hdr_size, size, &mut buf);
        BUFFER_POOL.put(buf);
        res
    }

    fn write_message_into(
        &self,
        msg: &Message,
        hdr: &bep::Header,
        hdr_size: usize,
        size: usize,
        buf: &mut [u8],
    ) -> Result<(), Error> {
        let overhead = 2 + hdr_size + 4;

        // Message
        if let Err(err) = msg.marshal_to(&mut buf[overhead..]) {
            return Err(errorf!(err; "marshalling message: {}", err));
        }

        if self.should_compress_message(msg) {
            let (ok, res) = self.write_compressed_message(msg, &buf[overhead..]);
            if ok {
                return res;
            }
        }

        // Header length
        buf[..2].copy_from_slice(&(hdr_size as u16).to_be_bytes());
        // Header
        if let Err(err) = protoutil::marshal_to(&mut buf[2..], hdr) {
            return Err(errorf!(err; "marshalling header: {}", err));
        }
        // Message length
        buf[2 + hdr_size..2 + hdr_size + 4].copy_from_slice(&(size as u32).to_be_bytes());

        let (n, res) = self.cw.write(buf);

        let err = res.err().map(Error::from);
        slogutil::adapter(Some(&self.sl)).debugf(format_args!(
            "wrote {} bytes on the wire (2 bytes length, {} bytes header, 4 bytes message length, {} bytes message), err={}",
            n,
            hdr_size,
            size,
            nil_or(&err)
        ));
        if let Some(err) = err {
            return Err(errorf!(err; "writing message: {}", err));
        }
        Ok(())
    }

    /// Write msg out compressed, given its uncompressed marshaled payload.
    ///
    /// The first return value indicates whether compression succeeded.
    /// If not, the caller should retry without compression.
    fn write_compressed_message(
        &self,
        msg: &Message,
        marshaled: &[u8],
    ) -> (bool, Result<(), Error>) {
        let hdr = bep::Header {
            r#type: type_of(msg) as i32,
            compression: bep::MessageCompression::Lz4 as i32,
        };
        let hdr_size = hdr.encoded_len();
        if hdr_size > (1 << 16) - 1 {
            panic!("impossibly large header");
        }

        let c_overhead = 2 + hdr_size + 4;

        // The compressed size may be at most n-n/32 = .96875*n bytes,
        // I.e., if we can't save at least 3.125% bandwidth, we forgo compression.
        // This number is arbitrary but cheap to compute.
        let max_compressed = c_overhead + marshaled.len() - marshaled.len() / 32;
        let mut buf = BUFFER_POOL.get(max_compressed);
        let res = self.write_compressed_into(&hdr, hdr_size, marshaled, &mut buf);
        BUFFER_POOL.put(buf);
        res
    }

    fn write_compressed_into(
        &self,
        hdr: &bep::Header,
        hdr_size: usize,
        marshaled: &[u8],
        buf: &mut [u8],
    ) -> (bool, Result<(), Error>) {
        let c_overhead = 2 + hdr_size + 4;
        let compressed_size = match lz4_compress(marshaled, &mut buf[c_overhead..]) {
            Ok(n) => n,
            Err(_) => return (false, Ok(())),
        };
        let tot_size = compressed_size + c_overhead;

        // Header length
        buf[..2].copy_from_slice(&(hdr_size as u16).to_be_bytes());
        // Header
        if let Err(err) = protoutil::marshal_to(&mut buf[2..], hdr) {
            return (true, Err(errorf!(err; "marshalling header: {}", err)));
        }
        // Message length
        buf[2 + hdr_size..2 + hdr_size + 4]
            .copy_from_slice(&(compressed_size as u32).to_be_bytes());

        let (n, res) = self.cw.write(&buf[..tot_size]);
        let err = res.err().map(Error::from);
        slogutil::adapter(Some(&self.sl)).debugf(format_args!(
            "wrote {} bytes on the wire (2 bytes length, {} bytes header, 4 bytes message length, {} bytes message ({} uncompressed)), err={}",
            n,
            hdr_size,
            compressed_size,
            marshaled.len(),
            nil_or(&err)
        ));
        if let Some(err) = err {
            return (true, Err(errorf!(err; "writing message: {}", err)));
        }
        (true, Ok(()))
    }
}

/// Go's `%v` of an error that may be nil.
fn nil_or(err: &Option<Error>) -> String {
    match err {
        Some(err) => err.to_string(),
        None => "<nil>".to_string(),
    }
}

pub(crate) fn type_of(msg: &Message) -> bep::MessageType {
    match msg {
        Message::ClusterConfig(_) => bep::MessageType::ClusterConfig,
        Message::Index(_) => bep::MessageType::Index,
        Message::IndexUpdate(_) => bep::MessageType::IndexUpdate,
        Message::Request(_) => bep::MessageType::Request,
        Message::Response(_) => bep::MessageType::Response,
        Message::DownloadProgress(_) => bep::MessageType::DownloadProgress,
        Message::Ping(_) => bep::MessageType::Ping,
        Message::Close(_) => bep::MessageType::Close,
    }
}

/// Go's `newMessage(t)` followed by `proto.Unmarshal` into it.
fn new_message(t: i32, buf: &[u8]) -> Result<Message, Error> {
    fn dec<M: prost::Message + Default>(buf: &[u8]) -> Result<M, Error> {
        M::decode(buf).map_err(|e| {
            let err = proto_error(e);
            errorf!(err; "unmarshalling message: {}", err)
        })
    }
    let Ok(t) = bep::MessageType::try_from(t) else {
        return Err(ERR_UNKNOWN_MESSAGE.clone());
    };
    Ok(match t {
        bep::MessageType::ClusterConfig => Message::ClusterConfig(dec(buf)?),
        bep::MessageType::Index => Message::Index(dec(buf)?),
        bep::MessageType::IndexUpdate => Message::IndexUpdate(dec(buf)?),
        bep::MessageType::Request => Message::Request(dec(buf)?),
        bep::MessageType::Response => Message::Response(dec(buf)?),
        bep::MessageType::DownloadProgress => Message::DownloadProgress(dec(buf)?),
        bep::MessageType::Ping => Message::Ping(dec(buf)?),
        bep::MessageType::Close => Message::Close(dec(buf)?),
    })
}

impl RawConnection {
    fn should_compress_message(&self, msg: &Message) -> bool {
        match self.compression {
            COMPRESSION_NEVER => false,

            COMPRESSION_ALWAYS => {
                // Use compression for large enough messages
                msg.size() >= COMPRESSION_THRESHOLD
            }

            COMPRESSION_METADATA => {
                let is_response = matches!(msg, Message::Response(_));
                // Compress if it's large enough and not a response message
                !is_response && msg.size() >= COMPRESSION_THRESHOLD
            }

            _ => panic!("unknown compression setting"),
        }
    }

    /// Close is called when the connection is regularly closed and thus the Close
    /// BEP message is sent before terminating the actual connection. The error
    /// argument specifies the reason for closing the connection.
    pub(crate) fn close(self: &Arc<Self>, err: Error) {
        // Go reads startTime under startStopMut; it has its own lock here,
        // so that a model callback closing the connection while
        // internalClose waits for the dispatcher cannot deadlock.
        let started = !self.start_time.lock().is_zero();
        if !started {
            let c = self.clone();
            spawn("protocol.internalClose", move || c.internal_close(err));
            return;
        }

        self.send_close_once.call_once(|| {
            let done = Arc::new(Done::new());
            let timeout = Timer::new(close_timeout());
            let hm = AsyncMessage {
                msg: Message::Close(bep::Close {
                    reason: err.error(),
                }),
                done: Some(done.clone()),
            };
            select! {
                send(self.close_box.0, hm) -> _ => {
                    select! {
                        recv(done.chan()) -> _ => {},
                        recv(timeout.c()) -> _ => {},
                        recv(self.closed.chan()) -> _ => {},
                    }
                },
                recv(timeout.c()) -> _ => {},
                recv(self.closed.chan()) -> _ => {},
            }
        });

        // Close might be called from a method that is called from within
        // dispatcherLoop, resulting in a deadlock.
        // The sending above must happen before spawning the routine, to prevent
        // the underlying connection from terminating before sending the close msg.
        let c = self.clone();
        spawn("protocol.internalClose", move || c.internal_close(err));
    }

    /// internalClose is called if there is an unexpected error during normal operation.
    pub(crate) fn internal_close(self: &Arc<Self>, err: Error) {
        self.close_once.call_once(|| {
            let guard = self.start_stop_mut.lock();

            slogutil::adapter(Some(&self.sl)).debugf(format_args!(
                "close connection to {} at {} due to {}",
                self.device_id.short(),
                self.connection_info.string(),
                err
            ));
            if let Err(cerr) = self.closer.close() {
                slogutil::adapter(Some(&self.sl)).debugf(format_args!(
                    "failed to close underlying conn {} at {} {}:",
                    self.device_id.short(),
                    self.connection_info.string(),
                    cerr
                ));
            }
            self.closed.close();

            self.awaiting_mut.lock().awaiting.clear();

            if !self.start_time.lock().is_zero() {
                // Wait for the dispatcher loop to exit, if it was started to
                // begin with.
                self.dispatcher_loop_stopped.wait();
            }

            drop(guard);

            // We don't want to call into the model while holding the
            // startStopMut.
            self.model.closed(err);
        });
    }

    /// The pingSender makes sure that we've sent a message within the last
    /// PingSendInterval. If we already have something sent in the last
    /// PingSendInterval/2, we do nothing. Otherwise we send a ping message. This
    /// results in an effecting ping interval of somewhere between
    /// PingSendInterval/2 and PingSendInterval.
    fn ping_sender(&self) {
        let ticker = chan::tick(PING_SEND_INTERVAL / 2);

        loop {
            select! {
                recv(ticker) -> _ => {
                    let d = time::since(self.cw.last());
                    if d < PING_SEND_INTERVAL / 2 {
                        slogutil::adapter(Some(&self.sl)).debugln(&[
                            &self.device_id,
                            &"ping skipped after wr",
                            &time::format_duration(d),
                        ]);
                        continue;
                    }

                    slogutil::adapter(Some(&self.sl)).debugln(&[
                        &self.device_id,
                        &"ping -> after",
                        &time::format_duration(d),
                    ]);
                    self.ping();
                },
                recv(self.closed.chan()) -> _ => return,
            }
        }
    }

    /// The pingReceiver checks that we've received a message (any message will do,
    /// but we expect pings in the absence of other messages) within the last
    /// ReceiveTimeout. If not, we close the connection with an ErrTimeout.
    fn ping_receiver(self: &Arc<Self>) {
        let ticker = chan::tick(RECEIVE_TIMEOUT / 2);

        loop {
            select! {
                recv(ticker) -> _ => {
                    let d = time::since(self.cr.last());
                    if d > RECEIVE_TIMEOUT {
                        slogutil::adapter(Some(&self.sl)).debugln(&[
                            &self.device_id,
                            &"ping timeout",
                            &time::format_duration(d),
                        ]);
                        self.internal_close(ERR_TIMEOUT.clone());
                    }

                    slogutil::adapter(Some(&self.sl)).debugln(&[
                        &self.device_id,
                        &"last read within",
                        &time::format_duration(d),
                    ]);
                },
                recv(self.closed.chan()) -> _ => return,
            }
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, serde::Serialize)]
pub struct Statistics {
    #[serde(rename = "at")]
    pub at: Time,
    #[serde(rename = "inBytesTotal")]
    pub in_bytes_total: i64,
    #[serde(rename = "outBytesTotal")]
    pub out_bytes_total: i64,
    #[serde(rename = "startedAt")]
    pub started_at: Time,
}

impl RawConnection {
    pub(crate) fn statistics(&self) -> Statistics {
        Statistics {
            at: time::now().truncate(Duration::from_secs(1)),
            in_bytes_total: self.cr.tot(),
            out_bytes_total: self.cw.tot(),
            started_at: *self.start_time.lock(),
        }
    }
}

impl ConnectionInfo for RawConnection {
    fn r#type(&self) -> String {
        self.connection_info.r#type()
    }
    fn transport(&self) -> String {
        self.connection_info.transport()
    }
    fn is_local(&self) -> bool {
        self.connection_info.is_local()
    }
    fn remote_addr(&self) -> Option<Arc<dyn Addr>> {
        self.connection_info.remote_addr()
    }
    fn priority(&self) -> i64 {
        self.connection_info.priority()
    }
    fn string(&self) -> String {
        self.connection_info.string()
    }
    fn crypto(&self) -> String {
        self.connection_info.crypto()
    }
    fn established_at(&self) -> Time {
        self.connection_info.established_at()
    }
    fn connection_id(&self) -> String {
        self.connection_info.connection_id()
    }
}

pub(crate) fn lz4_compress(src: &[u8], buf: &mut [u8]) -> Result<usize, Error> {
    if buf.len() < 4 {
        return Err(ERR_NOT_COMPRESSIBLE.clone());
    }
    let n = lz4_compress_block(src, &mut buf[4..])?;

    // The compressed block is prefixed by the size of the uncompressed data.
    buf[..4].copy_from_slice(&(src.len() as u32).to_be_bytes());

    Ok(n + 4)
}

/// pierrec/lz4's `CompressBlock`: compresses into dst, or fails when the
/// block does not fit. lz4_flex refuses any dst smaller than its worst case
/// up front, so a smaller dst gets the block through a scratch buffer.
fn lz4_compress_block(src: &[u8], dst: &mut [u8]) -> Result<usize, Error> {
    let bound = lz4_flex::block::get_maximum_output_size(src.len());
    let res = if dst.len() >= bound {
        lz4_flex::block::compress_into(src, dst).ok()
    } else {
        let mut scratch = BUFFER_POOL.get(bound);
        let res = match lz4_flex::block::compress_into(src, &mut scratch) {
            Ok(n) if n <= dst.len() => {
                dst[..n].copy_from_slice(&scratch[..n]);
                Some(n)
            }
            _ => None,
        };
        BUFFER_POOL.put(scratch);
        res
    };
    match res {
        Some(n) if n > 0 => Ok(n),
        _ => Err(ERR_NOT_COMPRESSIBLE.clone()),
    }
}

pub(crate) fn lz4_decompress(src: &[u8]) -> Result<Vec<u8>, Error> {
    if src.len() < 4 {
        return Err(errors::new(format!(
            "compressed message len {} is too short",
            src.len()
        )));
    }
    let size = u32::from_be_bytes(src[..4].try_into().expect("4 bytes"));
    if size as i64 > MAX_MESSAGE_LEN {
        return Err(errors::new(format!(
            "decompressed message len {size} is too large"
        )));
    }
    let mut buf = BUFFER_POOL.get(size as usize);

    match lz4_flex::block::decompress_into(&src[4..], &mut buf) {
        Ok(n) => {
            buf.truncate(n);
            Ok(buf)
        }
        Err(e) => {
            BUFFER_POOL.put(buf);
            Err(errors::new(format!("lz4: {e}")))
        }
    }
}

fn new_protocol_error(err: &Error, msg_context: &str) -> Error {
    errorf!(err; "protocol error on {}: {}", msg_context, err)
}

fn new_handle_error(err: &Error, msg_context: &str) -> Error {
    errorf!(err; "handling {}: {}", msg_context, err)
}

/// Go's `messageContext`. Its "unknown or empty message" error cannot
/// happen: [Message] names every message type.
pub(crate) fn message_context(msg: &Message) -> String {
    match msg {
        Message::ClusterConfig(_) => "cluster-config".to_string(),
        Message::Index(m) => format!("index for {}", m.folder),
        Message::IndexUpdate(m) => format!("index-update for {}", m.folder),
        Message::Request(m) => format!(r#"request for "{}" in {}"#, m.name, m.folder),
        Message::Response(_) => "response".to_string(),
        Message::DownloadProgress(m) => format!("download-progress for {}", m.folder),
        Message::Ping(_) => "ping".to_string(),
        Message::Close(_) => "close".to_string(),
    }
}

/// connectionWrappingModel takes the Model interface from the model package,
/// which expects the Connection as the first parameter in all methods, and
/// wraps it to conform to the rawModel interface.
///
/// Go holds the connection itself, a cycle the garbage collector breaks.
/// Here it holds a weak reference to the raw connection and builds the
/// connection handle for each call; the raw connection is alive whenever
/// it calls its model.
pub(crate) struct ConnectionWrappingModel {
    conn: OnceLock<WeakConnection>,
    model: Arc<dyn Model>,
}

struct WeakConnection {
    conn: Weak<RawConnection>,
    folder_keys: Arc<FolderKeyRegistry>,
    key_gen: Arc<KeyGenerator>,
}

impl ConnectionWrappingModel {
    fn conn(&self) -> Arc<dyn Connection> {
        let w = self.conn.get().expect("connection set before start");
        let raw = w
            .conn
            .upgrade()
            .expect("the raw connection is alive while it calls its model");
        Arc::new(WireFormatConnection {
            connection: new_encrypted_connection(raw, w.folder_keys.clone(), w.key_gen.clone()),
        })
    }
}

impl RawModel for ConnectionWrappingModel {
    fn index(&self, m: Index) -> Result<(), Error> {
        self.model.index(&self.conn(), m)
    }

    fn index_update(&self, idx_up: IndexUpdate) -> Result<(), Error> {
        self.model.index_update(&self.conn(), idx_up)
    }

    fn request(&self, req: Request) -> Result<Arc<dyn RequestResponse>, Error> {
        self.model.request(&self.conn(), req)
    }

    fn cluster_config(&self, config: ClusterConfig) -> Result<(), Error> {
        self.model.cluster_config(&self.conn(), config)
    }

    fn closed(&self, err: Error) {
        self.model.closed(&self.conn(), err)
    }

    fn download_progress(&self, p: DownloadProgress) -> Result<(), Error> {
        self.model.download_progress(&self.conn(), p)
    }
}
