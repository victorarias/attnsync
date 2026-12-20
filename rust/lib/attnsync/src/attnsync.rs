// Copyright (C) 2026 The attn Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

// Conversion of lib/attnsync/attnsync.go.

use std::fmt;
use std::io::{self, Read, Write};
use std::ops::Deref;
#[cfg(unix)]
use std::os::unix::net::UnixStream;
use std::sync::Arc;
use std::time::Duration;

use go::chan::{Receiver, select};
use go::context::{self, Context};
use go::errors::{self, Error};
use go::filepath;
use go::slog::Logger;
use go::strconv;
use go::time::{self, Time};
use protocol::{Addr, Closer, ConnectionInfo, DeviceID, Hello, KeyGenerator};

pub const VERSION: &str = "v0.1.7";

pub struct Engine {
    pub id: DeviceID,
    pub(crate) cfg: Arc<dyn config::Wrapper>,
    pub(crate) model: Arc<dyn model::Model>,
    pub(crate) database: Arc<sqlite::DB>,
    pub(crate) keys: Arc<KeyGenerator>,
    pub(crate) events: Arc<dyn events::Logger>,
    pub(crate) logger: Logger,
    pub(crate) supervisor: suture::Supervisor,
}

/// Configuration returns defaults for attn's externally managed transport.
pub fn configuration(id: DeviceID) -> config::Configuration {
    let mut cfg = config::new(id);
    cfg.gui.enabled = false;
    let o = &mut cfg.options;
    o.set_low_priority = false;
    o.ur_accepted = -1;
    o.cr_enabled = false;
    o.auto_upgrade_interval_h = 0;
    (
        o.global_ann_enabled,
        o.local_ann_enabled,
        o.relays_enabled,
        o.nat_enabled,
    ) = (false, false, false, false);
    (o.raw_listen_addresses, o.raw_stun_servers) = (Vec::new(), Vec::new());
    cfg.defaults.device.raw_num_connections = 1;
    let f = &mut cfg.defaults.folder;
    f.max_conflicts = -1;
    f.fs_watcher_delay_s = 1.0;
    f.marker_name = ".attn/notebook-sync".to_string();
    f.ignore_patterns = ["/.attn", ".*.tmp.*", ".seed-transfer-*", "(?d).DS_Store"]
        .map(String::from)
        .to_vec();
    cfg
}

/// New opens an index directory. Serve owns the engine and closes its database
/// when it returns. Each engine receives its own logger; None discards logs.
pub fn new(
    index_path: &str,
    cfg: config::Configuration,
    id: DeviceID,
    logger: Option<&Logger>,
) -> Result<Arc<Engine>, Error> {
    let mut cfg = cfg.copy();
    prepare(&mut cfg, id, logger)?;
    if !filepath::is_abs(index_path) {
        return Err(errors::new(format!(
            "index path must be absolute: {}",
            strconv::quote(index_path)
        )));
    }
    let logger = slogutil::logger(logger);
    let database = sqlite::open(index_path, &[sqlite::with_logger(logger.clone())])?;
    let ev = events::new_logger(Some(&logger));
    let wrapper = config::wrap("", cfg, id, ev.clone(), Some(&logger));
    let keys = protocol::new_key_generator();
    let m = model::new_model(
        wrapper.clone(),
        id,
        database.clone(),
        Vec::new(),
        ev.clone(),
        keys.clone(),
        Some(&logger),
    );
    let sup = suture::new("attnsync", svcutil::spec_with_info_logger(Some(&logger)));
    sup.add(wrapper.clone());
    sup.add(m.clone());
    sup.add(database.service(Duration::from_secs(8 * 3600)));
    Ok(Arc::new(Engine {
        id,
        cfg: wrapper,
        model: m,
        database,
        keys,
        events: ev,
        logger,
        supervisor: sup,
    }))
}

fn prepare(
    cfg: &mut config::Configuration,
    id: DeviceID,
    logger: Option<&Logger>,
) -> Result<(), Error> {
    cfg.set_logger(logger);
    for f in &mut cfg.folders {
        if !filepath::is_abs(&f.path) {
            return Err(errors::new(format!(
                "folder {} path must be absolute: {}",
                f.id,
                strconv::quote(&f.path)
            )));
        }
        if f.marker_name.is_empty() {
            f.marker_name = ".attn/notebook-sync".to_string();
        }
        if !filepath::is_local(&f.marker_name) || f.marker_name == config::DEFAULT_MARKER_NAME {
            return Err(errors::new(format!(
                "folder {} marker must be a custom path under the folder: {}",
                f.id,
                strconv::quote(&f.marker_name)
            )));
        }
        if let Err(err) =
            ignore::new(f.filesystem(&[]), Vec::new()).parse_memory(&f.ignore_patterns)
        {
            return Err(go::errorf!(err; "folder {} ignores: {}", f.id, err));
        }
    }
    cfg.prepare(id)
}

impl Engine {
    pub fn serve(&self, ctx: &Context) -> Result<(), Error> {
        go::defer!(let _ = self.database.close());
        let (logging, stop_logging) = context::with_cancel(&context::without_cancel(ctx));
        let events = self.events.clone();
        let logged = std::thread::Builder::new()
            .name("attnsync.events".to_string())
            .spawn(move || {
                let _ = events.serve(logging);
            })
            .expect("spawn events thread");
        go::defer!({
            stop_logging.cancel();
            let _ = logged.join();
        });
        self.supervisor.serve(ctx.clone())
    }

    /// Go's `Ready() <-chan struct{}`: disconnects once the model has started.
    pub fn ready(&self) -> Receiver<std::convert::Infallible> {
        self.model.started()
    }

    /// Configure replaces the in-memory configuration and waits for application.
    pub fn configure(&self, cfg: config::Configuration) -> Result<(), Error> {
        let mut cfg = cfg.copy();
        prepare(&mut cfg, self.id, Some(&self.logger))?;
        let waiter = self
            .cfg
            .modify(Box::new(move |current: &mut config::Configuration| {
                *current = cfg
            }))?;
        waiter.wait();
        Ok(())
    }

    pub fn subscribe(&self, mask: events::EventType) -> Arc<dyn events::Subscription> {
        self.events.subscribe(mask)
    }

    pub fn subscribe_context(
        &self,
        ctx: &Context,
        mask: events::EventType,
    ) -> Result<Arc<dyn events::Subscription>, Error> {
        self.events.subscribe_context(ctx, mask)
    }
}

#[derive(Clone, Debug, Default)]
pub struct FolderState {
    pub state: String,
    pub changed: Time,
    pub need_files: i64,
    pub need_bytes: i64,
    pub error: Option<Error>,
}

impl Engine {
    pub fn folder_state(&self, folder: &str) -> Result<FolderState, Error> {
        let (state, changed, health) = self.model.state(folder);
        let need = self.model.need_size(folder, protocol::LOCAL_DEVICE_ID)?;
        Ok(FolderState {
            state,
            changed,
            need_files: need.files,
            need_bytes: need.bytes,
            error: health,
        })
    }

    pub fn completion(
        &self,
        peer: DeviceID,
        folder: &str,
    ) -> Result<model::FolderCompletion, Error> {
        self.model.completion(peer, folder)
    }

    /// ServeConn takes ownership of an authenticated byte stream. It adds no TLS,
    /// listener, dialer, retry or certificate exchange. Cancellation closes the stream,
    /// including while the peer has not completed the protocol hello.
    pub fn serve_conn(&self, ctx: &Context, conn: impl Conn, peer: DeviceID) -> Result<(), Error> {
        let conn = Stream(Arc::new(conn));
        go::defer!(let _ = conn.close());
        let device = match self.cfg.device(peer) {
            Some(device) if peer != self.id => device,
            _ => return Err(errors::new(format!("unknown peer {peer}"))),
        };
        if device.paused {
            return Err(errors::new(format!("peer {peer} is paused")));
        }
        let stop = {
            let conn = conn.clone();
            context::after_func(ctx, move || {
                let _ = conn.close();
            })
        };
        go::defer!(stop.stop());
        select! {
            recv(self.ready()) -> _ => {}
            recv(ctx.done()) -> _ => return Err(ctx.err().expect("done context has an error")),
        }
        let mut hello = Hello {
            client_name: "attn".to_string(),
            client_version: VERSION.to_string(),
            timestamp: time::now().unix_nano(),
            num_connections: 1,
            ..Default::default()
        };
        if let Some(me) = self.cfg.device(self.id) {
            hello.device_name = me.name;
        }
        let theirs = protocol::exchange_hello(&conn, hello.clone())?;
        self.model
            .on_hello(peer, conn.0.remote_addr(), theirs.clone())?;
        let info = Arc::new(ConnectionInfoImpl {
            conn: conn.clone(),
            id: format!("{:x}-{:x}", hello.timestamp, theirs.timestamp),
            at: time::now(),
        });
        let pc = protocol::new_connection(
            peer,
            Box::new(conn.clone()),
            Box::new(conn.clone()),
            Box::new(conn.clone()),
            self.model.clone(),
            info,
            device.compression.to_protocol(),
            self.keys.clone(),
            std::slice::from_ref(&self.logger),
        );
        let closed = self.model.add_connection(pc.clone(), theirs);
        go::defer!(let _ = closed.recv());
        select! {
            recv(pc.closed()) -> _ => Err(errors::new("connection closed")),
            recv(ctx.done()) -> _ => {
                let _ = conn.close();
                let err = ctx.err().expect("done context has an error");
                pc.close(err.clone());
                let _ = pc.closed().recv();
                Err(err)
            }
        }
    }
}

/// Go's `net.Conn`, the part ServeConn uses: a byte stream one thread reads
/// while another writes, which `close` ends from any thread.
pub trait Conn: Send + Sync + 'static {
    fn read(&self, buf: &mut [u8]) -> io::Result<usize>;
    fn write(&self, buf: &[u8]) -> io::Result<usize>;
    fn close(&self) -> Result<(), Error>;
    /// Go's `RemoteAddr()`, which may be nil.
    fn remote_addr(&self) -> Option<Arc<dyn Addr>>;
}

#[cfg(unix)]
impl Conn for UnixStream {
    fn read(&self, buf: &mut [u8]) -> io::Result<usize> {
        let mut s = self;
        Read::read(&mut s, buf)
    }
    fn write(&self, buf: &[u8]) -> io::Result<usize> {
        let mut s = self;
        Write::write(&mut s, buf)
    }
    fn close(&self) -> Result<(), Error> {
        Closer::close(self)
    }
    fn remote_addr(&self) -> Option<Arc<dyn Addr>> {
        let addr = self.peer_addr().ok()?;
        let name = addr
            .as_pathname()
            .map(|p| p.to_string_lossy().into_owned())
            .unwrap_or_default();
        Some(Arc::new(UnixAddr(name)))
    }
}

/// Go's `*net.UnixAddr` with network "unix".
#[derive(Debug)]
pub struct UnixAddr(pub String);

impl fmt::Display for UnixAddr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl Addr for UnixAddr {
    fn network(&self) -> String {
        "unix".to_string()
    }
}

/// The caller's stream, shared by the hello exchange, the connection's reader,
/// writer and closer, and the cancellation.
#[derive(Clone)]
struct Stream(Arc<dyn Conn>);

impl Read for &Stream {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.0.read(buf)
    }
}

impl Write for &Stream {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0.write(buf)
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl Read for Stream {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.0.read(buf)
    }
}

impl Write for Stream {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0.write(buf)
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl Closer for Stream {
    fn close(&self) -> Result<(), Error> {
        self.0.close()
    }
}

/// Go's `connectionInfo`.
struct ConnectionInfoImpl {
    conn: Stream,
    id: String,
    at: Time,
}

impl ConnectionInfo for ConnectionInfoImpl {
    fn r#type(&self) -> String {
        "attn-bridge".to_string()
    }
    fn transport(&self) -> String {
        "attn-bridge".to_string()
    }
    fn is_local(&self) -> bool {
        false
    }
    fn remote_addr(&self) -> Option<Arc<dyn Addr>> {
        self.conn.0.remote_addr()
    }
    fn priority(&self) -> i64 {
        0
    }
    fn string(&self) -> String {
        let addr = self
            .remote_addr()
            .map(|a| a.to_string())
            .unwrap_or_else(|| "<nil>".to_string());
        format!("attn-bridge {addr}")
    }
    fn crypto(&self) -> String {
        "authenticated by caller".to_string()
    }
    fn established_at(&self) -> Time {
        self.at
    }
    fn connection_id(&self) -> String {
        self.id.clone()
    }
}

/// IsConflict reports whether a file name is a Syncthing conflict copy.
pub fn is_conflict(path: &str) -> bool {
    filepath::base(path).contains(".sync-conflict-")
}

/// Go embeds `FolderState`; its fields read through `Deref`.
#[derive(Clone, Debug, Default)]
pub struct FolderSnapshot {
    pub folder_state: FolderState,
    pub scan_complete: bool,
    pub local_sequence: i64,
    pub peer_sequence: i64,
    pub need_items: i64,
    pub need_deletes: i64,
    pub errors: Vec<model::FileError>,
}

impl Deref for FolderSnapshot {
    type Target = FolderState;
    fn deref(&self) -> &FolderState {
        &self.folder_state
    }
}

impl Engine {
    /// Snapshot reads the peer's sequence before the need and the local sequence
    /// after it, so an index change between the reads leaves the snapshot claiming
    /// less progress, never more: its need never counts files its local sequence
    /// has not recorded or a peer index its peer sequence has not reached.
    pub fn snapshot(&self, folder: &str, peer: DeviceID) -> Result<FolderSnapshot, Error> {
        let mut snapshot = FolderSnapshot {
            scan_complete: self.model.scan_complete(folder)?,
            ..Default::default()
        };
        snapshot.peer_sequence = self.model.sequence(folder, peer)?;
        let local = self.model.completion(self.id, folder)?;
        snapshot.local_sequence = self.model.sequence(folder, protocol::LOCAL_DEVICE_ID)?;
        snapshot.folder_state = self.folder_state(folder)?;
        snapshot.errors = self.model.folder_errors(folder)?;
        (snapshot.need_items, snapshot.need_deletes) = (local.need_items, local.need_deletes);
        Ok(snapshot)
    }
}
