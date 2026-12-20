// Copyright (C) 2026 The attn Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

// Conversion of cmd/attnsync-peer/main.go.

//! Command attnsync-peer runs one attnsync Engine over one notebook folder in
//! its own process, for the interop harness in lib/attnsync. Its interface is
//! specified in lib/attnsync/INTEROP.md; a peer written in another language
//! implements the same interface.

use std::collections::{BTreeMap, HashMap};
use std::io::{BufRead, Write};
use std::os::fd::FromRawFd;
use std::os::unix::net::UnixStream;
use std::sync::{Arc, Mutex};

use go::chan::{bounded, select};
use go::context::{self, CancelFunc};
use go::errors::{self, Error};
use go::slog::{self, Attr, Handler, Level, Logger, Record};
use go::sync::Done;
use go::time::{RFC3339_NANO, Time};
use protocol::DeviceID;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

/// peerConfig is the JSON file named by the single argument.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(default)]
struct PeerConfig {
    index_dir: String,
    folder_path: String,
    folder_id: String,
    device_id: String,
    peer_device_id: String,
    role: String,
    trash_dir: String,
}

/// eventMask is the set attn's daemon subscribes to (internal/daemon/notebook_sync.go).
const EVENT_MASK: events::EventType = events::EventType(
    events::STATE_CHANGED.0
        | events::LOCAL_INDEX_UPDATED.0
        | events::REMOTE_INDEX_UPDATED.0
        | events::FOLDER_ERRORS.0
        | events::REMOTE_DOWNLOAD_PROGRESS.0
        | events::CLUSTER_CONFIG_RECEIVED.0
        | events::DEVICE_CONNECTED.0
        | events::DEVICE_DISCONNECTED.0,
);

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
struct Command {
    id: i64,
    cmd: String,
    socket: String,
}

#[derive(Debug, Serialize)]
struct Snapshot {
    state: String,
    changed: String,
    need_files: i64,
    need_bytes: i64,
    error: Option<String>,
    scan_complete: bool,
    local_sequence: i64,
    peer_sequence: i64,
    need_items: i64,
    need_deletes: i64,
    errors: Vec<FileError>,
}

#[derive(Debug, Serialize)]
struct FileError {
    path: String,
    error: String,
}

/// A line the peer writes: Go's `map[string]any`, whose keys encoding/json sorts.
type Line = BTreeMap<&'static str, Value>;

struct Peer {
    cfg: PeerConfig,
    other: DeviceID,
    engine: Arc<attnsync::Engine>,

    out: Mutex<()>, // serializes stdout lines

    conn: Mutex<ConnState>,
}

/// The fields Go's `conn` mutex guards.
#[derive(Default)]
struct ConnState {
    serial: i64,
    cancel: Option<Arc<CancelFunc>>,
    finished: Option<Arc<Done>>,
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    if args.len() != 2 {
        eprintln!("usage: attnsync-peer CONFIG.json");
        std::process::exit(2);
    }
    if let Err(err) = run(&args[1]) {
        eprintln!("attnsync-peer: {err}");
        std::process::exit(1);
    }
}

fn run(path: &str) -> Result<(), Error> {
    let data = std::fs::read(path).map_err(|err| {
        Error::from(errors::PathError {
            op: "open".to_string(),
            path: path.to_string(),
            err: Error::from(err),
        })
    })?;
    let cfg: PeerConfig =
        serde_json::from_slice(&data).map_err(|err| errors::new(format!("config: {err}")))?;
    let id = protocol::device_id_from_string(&cfg.device_id)
        .map_err(|err| go::errorf!(err; "device_id: {}", err))?;
    let other = protocol::device_id_from_string(&cfg.peer_device_id)
        .map_err(|err| go::errorf!(err; "peer_device_id: {}", err))?;
    // attn logs the engine at warn level (internal/daemon/notebook_sync.go).
    let logger = Logger::new(Arc::new(TextHandler::new(Level::WARN)))
        .with(&[go::attr!("peer", cfg.role.clone())]);
    let engine = attnsync::new(
        &cfg.index_dir,
        engine_config(&cfg, id, other),
        id,
        Some(&logger),
    )?;
    let p = Arc::new(Peer {
        cfg,
        other,
        engine: engine.clone(),
        out: Mutex::new(()),
        conn: Mutex::new(ConnState::default()),
    });

    let (ctx, stop) = context::with_cancel(&context::background());
    go::defer!(stop.cancel());
    let (served_tx, served) = bounded::<Result<(), Error>>(1);
    {
        let (engine, ctx) = (engine.clone(), ctx.clone());
        std::thread::Builder::new()
            .name("attnsync-peer.serve".to_string())
            .spawn(move || {
                let _ = served_tx.send(engine.serve(&ctx));
            })
            .expect("spawn serve thread");
    }
    select! {
        recv(engine.ready()) -> _ => {}
        recv(served) -> err => {
            let err = match err {
                Ok(Err(err)) => err.to_string(),
                _ => "<nil>".to_string(),
            };
            return Err(errors::new(format!("engine stopped before it was ready: {err}")));
        }
    }
    let sub = engine.subscribe_context(&ctx, EVENT_MASK)?;
    let forwarded = {
        let (p, sub) = (p.clone(), sub.clone());
        std::thread::Builder::new()
            .name("attnsync-peer.forward".to_string())
            .spawn(move || p.forward(&sub))
            .expect("spawn forward thread")
    };

    // SAFETY: fd 3 is the stream the harness passes; nothing else in this
    // process owns it.
    let conn = unsafe { UnixStream::from_raw_fd(3) };
    if let Err(err) = conn.local_addr() {
        let err = Error::from(err);
        return Err(go::errorf!(err; "fd 3: {}", err));
    }
    p.emit(Line::from([
        ("kind", json!("ready")),
        ("device_id", json!(id.to_string())),
    ]));
    p.serve(conn);

    let stdin = std::io::stdin();
    let mut commands = stdin.lock();
    let mut line = Vec::new();
    loop {
        line.clear();
        match commands.read_until(b'\n', &mut line) {
            Ok(0) | Err(_) => break,
            Ok(_) => {}
        }
        // bufio.Scanner with a 1 MiB buffer stops at a longer line.
        if line.len() > 1 << 20 {
            break;
        }
        let text = line.strip_suffix(b"\n").unwrap_or(&line);
        let text = text.strip_suffix(b"\r").unwrap_or(text);
        let c: Command = match serde_json::from_slice(text) {
            Ok(c) => c,
            Err(err) => {
                // Go keeps the fields it decoded before the error.
                let id = serde_json::from_slice::<Value>(text)
                    .ok()
                    .and_then(|v| v.get("id")?.as_i64())
                    .unwrap_or(0);
                p.emit(Line::from([
                    ("kind", json!("reply")),
                    ("id", json!(id)),
                    ("error", json!(format!("decode command: {err}"))),
                ]));
                continue;
            }
        };
        if c.cmd == "shutdown" {
            break;
        }
        let mut reply = Line::from([("kind", json!("reply")), ("id", json!(c.id))]);
        if let Err(err) = p.handle(&c, &mut reply) {
            reply.insert("error", json!(err.to_string()));
        }
        p.emit(reply);
    }
    // Shutdown, or stdin closed: the harness is gone, so stop either way.
    p.disconnect();
    stop.cancel();
    let mut err = served.recv().unwrap_or(Ok(())).err();
    sub.unsubscribe();
    let _ = forwarded.join();
    if let Some(e) = &err
        && errors::is(e, &context::CANCELED)
    {
        err = None;
    }
    let mut reply = Line::from([("kind", json!("reply")), ("cmd", json!("shutdown"))]);
    if let Some(err) = err {
        reply.insert("error", json!(err.to_string()));
    }
    p.emit(reply);
    Ok(())
}

/// engineConfig mirrors notebookEngineConfig in attn's internal/daemon/notebook_sync.go
/// for one folder shared with one peer. The home and the outpost build the same
/// configuration; only the device IDs differ.
fn engine_config(cfg: &PeerConfig, id: DeviceID, other: DeviceID) -> config::Configuration {
    let mut c = attnsync::configuration(id);
    let mut device = c.defaults.device.copy();
    device.device_id = other;
    c.devices.push(device);
    let mut folder = c.defaults.folder.copy();
    (folder.id, folder.path, folder.r#type, folder.paused) = (
        cfg.folder_id.clone(),
        cfg.folder_path.clone(),
        config::FOLDER_TYPE_SEND_RECEIVE,
        false,
    );
    folder.rescan_interval_s = 3600;
    folder.fs_watcher_enabled = true;
    folder.versioning.r#type = "trashcan".to_string();
    folder.versioning.fs_path = cfg.trash_dir.clone();
    folder.versioning.params = BTreeMap::from([("cleanoutDays".to_string(), 30.to_string())]);
    folder.devices = vec![
        config::FolderDeviceConfiguration {
            device_id: id,
            ..Default::default()
        },
        config::FolderDeviceConfiguration {
            device_id: other,
            ..Default::default()
        },
    ];
    c.folders.push(folder);
    c
}

impl Peer {
    fn handle(self: &Arc<Self>, c: &Command, reply: &mut Line) -> Result<(), Error> {
        reply.insert("cmd", json!(c.cmd));
        match c.cmd.as_str() {
            "snapshot" => {
                let s = self.engine.snapshot(&self.cfg.folder_id, self.other)?;
                reply.insert(
                    "snapshot",
                    serde_json::to_value(encode_snapshot(&s)).expect("snapshot encodes"),
                );
                Ok(())
            }
            "disconnect" => {
                self.disconnect();
                Ok(())
            }
            "connect" => {
                let busy = self.conn.lock().unwrap().cancel.is_some();
                if busy {
                    return Err(errors::new("a stream is already being served"));
                }
                let conn = UnixStream::connect(&c.socket).map_err(|err| {
                    let err = Error::from(err);
                    go::errorf!(err; "dial unix {}: connect: {}", c.socket, err)
                })?;
                self.serve(conn);
                Ok(())
            }
            _ => Err(errors::new(format!(
                "unknown command {}",
                go::strconv::quote(&c.cmd)
            ))),
        }
    }

    /// serve runs ServeConn on conn until it ends or disconnect cancels it, then
    /// reports conn_ended.
    fn serve(self: &Arc<Self>, conn: UnixStream) {
        let (ctx, cancel) = context::with_cancel(&context::background());
        let cancel = Arc::new(cancel);
        let finished = Arc::new(Done::new());
        let serial = {
            let mut st = self.conn.lock().unwrap();
            st.serial += 1;
            (st.cancel, st.finished) = (Some(cancel.clone()), Some(finished.clone()));
            st.serial
        };
        let p = self.clone();
        std::thread::Builder::new()
            .name("attnsync-peer.conn".to_string())
            .spawn(move || {
                go::defer!(finished.close());
                let err = p.engine.serve_conn(&ctx, conn, p.other);
                {
                    let mut st = p.conn.lock().unwrap();
                    if st.serial == serial {
                        (st.cancel, st.finished) = (None, None);
                    }
                }
                cancel.cancel();
                let mut ended =
                    Line::from([("kind", json!("conn_ended")), ("conn", json!(serial))]);
                if let Err(err) = err {
                    ended.insert("error", json!(err.to_string()));
                }
                p.emit(ended);
            })
            .expect("spawn conn thread");
    }

    fn disconnect(&self) {
        let (cancel, finished) = {
            let st = self.conn.lock().unwrap();
            (st.cancel.clone(), st.finished.clone())
        };
        if let (Some(cancel), Some(finished)) = (cancel, finished) {
            cancel.cancel();
            finished.wait();
        }
    }

    fn forward(&self, sub: &Arc<dyn events::Subscription>) {
        loop {
            select! {
                recv(sub.c()) -> ev => {
                    let Ok(ev) = ev else { return };
                    let folder = event_folder(&ev);
                    self.emit(Line::from([
                        ("kind", json!("event")),
                        ("type", json!(ev.r#type.to_string())),
                        ("folder", json!(folder)),
                        ("time", json!(ev.time.utc().format(RFC3339_NANO))),
                    ]));
                }
                recv(sub.overflow()) -> _ => {
                    self.emit(Line::from([("kind", json!("overflow"))]));
                }
            }
        }
    }

    fn emit(&self, line: Line) {
        let mut data = serde_json::to_vec(&line).expect("line encodes");
        data.push(b'\n');
        let _guard = self.out.lock().unwrap();
        let mut stdout = std::io::stdout().lock();
        let _ = stdout.write_all(&data);
        let _ = stdout.flush();
    }
}

/// Go's `ev.Data.(map[string]any)["folder"]` or `ev.Data.(map[string]string)["folder"]`;
/// the Rust model logs those payloads as JSON objects or string maps.
fn event_folder(ev: &events::Event) -> String {
    let folder = if let Some(Value::Object(m)) = ev.data_as::<Value>() {
        m.get("folder").and_then(Value::as_str).map(str::to_string)
    } else if let Some(m) = ev.data_as::<HashMap<String, Value>>() {
        m.get("folder").and_then(Value::as_str).map(str::to_string)
    } else if let Some(m) = ev.data_as::<HashMap<String, String>>() {
        m.get("folder").cloned()
    } else if let Some(m) = ev.data_as::<BTreeMap<String, String>>() {
        m.get("folder").cloned()
    } else {
        None
    };
    folder.unwrap_or_default()
}

fn encode_snapshot(s: &attnsync::FolderSnapshot) -> Snapshot {
    Snapshot {
        state: s.state.clone(),
        changed: s.changed.utc().format(RFC3339_NANO),
        need_files: s.need_files,
        need_bytes: s.need_bytes,
        error: s.error.as_ref().map(|e| e.to_string()),
        scan_complete: s.scan_complete,
        local_sequence: s.local_sequence,
        peer_sequence: s.peer_sequence,
        need_items: s.need_items,
        need_deletes: s.need_deletes,
        errors: s
            .errors
            .iter()
            .map(|e| FileError {
                path: e.path.clone(),
                error: e.err.clone(),
            })
            .collect(),
    }
}

/// Go's `slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level})`:
/// one `key=value` line per record. The go crate has no text handler
/// (see NOTES.md).
#[derive(Clone)]
struct TextHandler {
    level: Level,
    /// Attributes from With, already formatted.
    prefix: String,
    groups: Vec<String>,
}

impl TextHandler {
    fn new(level: Level) -> TextHandler {
        TextHandler {
            level,
            prefix: String::new(),
            groups: Vec::new(),
        }
    }

    fn group_prefix(&self) -> String {
        self.groups.iter().map(|g| format!("{g}.")).collect()
    }
}

/// Go's text handler quotes a value that is empty or holds a space, '=',
/// '"' or a character that is not printable.
fn text_value(s: &str) -> String {
    let needs_quoting = s.is_empty()
        || s.chars()
            .any(|c| c == ' ' || c == '=' || c == '"' || c.is_control());
    if needs_quoting {
        go::strconv::quote(s)
    } else {
        s.to_string()
    }
}

fn append_attr(out: &mut String, prefix: &str, a: &Attr) {
    let value = a.value.resolve();
    if value.kind() == slog::Kind::Group {
        let prefix = if a.key.is_empty() {
            prefix.to_string()
        } else {
            format!("{prefix}{}.", a.key)
        };
        for a in value.as_group() {
            append_attr(out, &prefix, a);
        }
        return;
    }
    if a.is_empty() {
        return;
    }
    out.push(' ');
    out.push_str(&text_value(&format!("{prefix}{}", a.key)));
    out.push('=');
    out.push_str(&text_value(&value.to_string()));
}

impl Handler for TextHandler {
    fn enabled(&self, _: &go::context::Context, level: Level) -> bool {
        level.0 >= self.level.0
    }

    fn handle(&self, _: &go::context::Context, r: Record) -> Result<(), Error> {
        let mut line = String::new();
        if r.time != Time::default() {
            line.push_str("time=");
            line.push_str(&r.time.format("2006-01-02T15:04:05.000Z07:00"));
            line.push(' ');
        }
        line.push_str("level=");
        line.push_str(&r.level.to_string());
        line.push_str(" msg=");
        line.push_str(&text_value(&r.message));
        line.push_str(&self.prefix);
        let prefix = self.group_prefix();
        r.attrs(|a| {
            append_attr(&mut line, &prefix, a);
            true
        });
        line.push('\n');
        let mut stderr = std::io::stderr().lock();
        stderr.write_all(line.as_bytes())?;
        Ok(())
    }

    fn with_attrs(&self, attrs: Vec<Attr>) -> Arc<dyn Handler> {
        let mut h = self.clone();
        let prefix = self.group_prefix();
        for a in &attrs {
            append_attr(&mut h.prefix, &prefix, a);
        }
        Arc::new(h)
    }

    fn with_group(&self, name: &str) -> Arc<dyn Handler> {
        let mut h = self.clone();
        h.groups.push(name.to_string());
        Arc::new(h)
    }
}
