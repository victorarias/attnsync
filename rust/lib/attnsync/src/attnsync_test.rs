// Copyright (C) 2026 The attn Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

// Conversion of lib/attnsync/attnsync_test.go.

use std::fmt::Write as _;
use std::io::Read;
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::UnixStream;
use std::sync::{Arc, Mutex};
use std::time::Instant;

use go::context::{self, Context};
use go::errors::{self, Error};
use go::filepath;
use go::slog::{self, Attr, Handler, Level, Logger, Record};
use protocol::DeviceID;

use crate::{Engine, FolderSnapshot};

/// Go's `testing.T` for these tests: temporary directories and
/// cleanups, which run in reverse order when it drops, before the
/// directories go.
#[derive(Default)]
pub(crate) struct T {
    cleanups: Mutex<Vec<Box<dyn FnOnce() + Send>>>,
    dirs: Mutex<Vec<tempfile::TempDir>>,
}

impl T {
    pub(crate) fn temp_dir(&self) -> String {
        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().to_str().expect("utf-8 temp dir").to_string();
        self.dirs.lock().unwrap().push(dir);
        path
    }

    pub(crate) fn cleanup(&self, f: impl FnOnce() + Send + 'static) {
        self.cleanups.lock().unwrap().push(Box::new(f));
    }
}

impl Drop for T {
    fn drop(&mut self) {
        let mut cleanups = std::mem::take(&mut *self.cleanups.lock().unwrap());
        while let Some(f) = cleanups.pop() {
            f();
        }
    }
}

/// The string of an event payload's field: Go's `ev.Data.(map[string]any)[key]`
/// and `ev.Data.(map[string]string)[key]`.
pub(crate) fn event_field(ev: &events::Event, key: &str) -> Option<String> {
    use serde_json::Value;
    use std::collections::{BTreeMap, HashMap};
    fn json(v: Option<&Value>) -> Option<String> {
        v.and_then(Value::as_str).map(str::to_string)
    }
    if let Some(m) = ev.data_as::<HashMap<String, Value>>() {
        return json(m.get(key));
    }
    if let Some(m) = ev.data_as::<BTreeMap<String, Value>>() {
        return json(m.get(key));
    }
    if let Some(m) = ev.data_as::<serde_json::Map<String, Value>>() {
        return json(m.get(key));
    }
    if let Some(Value::Object(m)) = ev.data_as::<Value>() {
        return json(m.get(key));
    }
    if let Some(m) = ev.data_as::<HashMap<String, String>>() {
        return m.get(key).cloned();
    }
    if let Some(m) = ev.data_as::<BTreeMap<String, String>>() {
        return m.get(key).cloned();
    }
    None
}

#[test]
fn test_caller_owned_stream_and_memory_ignores() {
    // Go also checks that the engine leaves slog.Default alone; Rust has no
    // default logger to replace.
    let t = T::default();
    let (a_id, b_id) = (protocol::new_device_id(b"a"), protocol::new_device_id(b"b"));
    let (mut a_cfg, a_root) = configuration(&t, a_id, b_id);
    let (mut b_cfg, b_root) = configuration(&t, b_id, a_id);
    // A disk ignore file must not change the embedder's patterns.
    write(&filepath::join(&[&a_root, ".stignore"]), "shared.md\n");
    write(&filepath::join(&[&a_root, "shared.md"]), "hello");
    write(&filepath::join(&[&a_root, "private.md"]), "ignored");
    a_cfg.folders[0]
        .ignore_patterns
        .extend(["/private.md".to_string(), "/.stignore".to_string()]);
    b_cfg.folders[0]
        .ignore_patterns
        .extend(["/private.md".to_string(), "/.stignore".to_string()]);
    let a = start(&t, a_cfg.clone(), a_id, None);
    let b = start(&t, b_cfg, b_id, None);
    let (a_events, b_events) = (
        a.subscribe(events::ALL_EVENTS),
        b.subscribe(events::ALL_EVENTS),
    );
    go::defer!(b_events.unsubscribe());
    // Drain A, while waiting on B, so event delivery never depends on a timeout.
    let drained = {
        let a_events = a_events.clone();
        std::thread::spawn(move || for _ in a_events.c().iter() {})
    };
    write(
        &filepath::join(&[&a_root, "later-private.md"]),
        "configured ignore",
    );
    a_cfg.folders[0]
        .ignore_patterns
        .push("/later-private.md".to_string());
    a.configure(a_cfg.clone()).unwrap();
    let mut invalid = a_cfg.copy();
    invalid.folders[0].ignore_patterns = vec!["foo\n#include outside".to_string()];
    assert!(
        a.configure(invalid).is_err(),
        "included disk file through Configure"
    );
    let (left, right) = UnixStream::pair().unwrap();
    let (conn_ctx, cancel) = context::with_cancel(&context::background());
    let ended = serve_pair(&a, left, b_id, &b, right, a_id, &conn_ctx);
    for event in b_events.c().iter() {
        if event.r#type == events::ITEM_FINISHED
            && event_field(&event, "item").as_deref() == Some("shared.md")
        {
            break;
        }
    }
    let content = std::fs::read_to_string(filepath::join(&[&b_root, "shared.md"]));
    assert!(
        matches!(&content, Ok(c) if c == "hello"),
        "synced file: {content:?}"
    );
    let not_exist = |path: String, what: &str| {
        let err = std::fs::metadata(&path).map(|_| ()).map_err(Error::from);
        assert!(
            matches!(&err, Err(e) if errors::is_not_exist(e)),
            "{what}: {err:?}"
        );
    };
    not_exist(
        filepath::join(&[&b_root, "private.md"]),
        "ignored file arrived",
    );
    not_exist(
        filepath::join(&[&b_root, "later-private.md"]),
        "configured ignore arrived",
    );
    for root in [&a_root, &b_root] {
        not_exist(
            filepath::join(&[root, ".stfolder"]),
            "default marker created",
        );
    }
    not_exist(
        filepath::join(&[&b_root, ".stignore"]),
        "disk ignores created",
    );
    cancel.cancel();
    for e in ended {
        let _ = e.join();
    }
    a_events.unsubscribe();
    drained.join().unwrap();
}

/// Serves both ends of a stream on their own threads, as the Go tests'
/// `go func() { ended <- a.ServeConn(…) }()` pairs do.
pub(crate) fn serve_pair(
    a: &Arc<Engine>,
    left: impl crate::Conn,
    b_id: DeviceID,
    b: &Arc<Engine>,
    right: impl crate::Conn,
    a_id: DeviceID,
    ctx: &Context,
) -> [std::thread::JoinHandle<Result<(), Error>>; 2] {
    let (a, actx) = (a.clone(), ctx.clone());
    let (b, bctx) = (b.clone(), ctx.clone());
    [
        std::thread::spawn(move || a.serve_conn(&actx, left, b_id)),
        std::thread::spawn(move || b.serve_conn(&bctx, right, a_id)),
    ]
}

#[test]
fn test_unknown_peer_and_cancelled_hello() {
    let t = T::default();
    let (id, peer) = (protocol::new_device_id(b"a"), protocol::new_device_id(b"b"));
    let (cfg, _) = configuration(&t, id, peer);
    let engine = start(&t, cfg, id, None);
    let (a, mut b) = UnixStream::pair().unwrap();
    let err = engine.serve_conn(
        &context::background(),
        a,
        protocol::new_device_id(b"unknown"),
    );
    assert!(
        matches!(&err, Err(e) if e.to_string().contains("unknown peer")),
        "unknown peer: {err:?}"
    );
    let read = b.read(&mut [0u8; 1]);
    assert!(
        matches!(read, Ok(0)),
        "refused connection remains open: {read:?}"
    );
    drop(b);
    let (a, _b) = UnixStream::pair().unwrap();
    let (ctx, cancel) = context::with_cancel(&context::background());
    cancel.cancel();
    assert!(
        engine.serve_conn(&ctx, a, peer).is_err(),
        "cancelled hello succeeded"
    );
}

#[test]
fn test_reject_include_before_opening_state() {
    let t = T::default();
    let (id, peer) = (protocol::new_device_id(b"a"), protocol::new_device_id(b"b"));
    let (mut cfg, _) = configuration(&t, id, peer);
    cfg.folders[0].ignore_patterns = vec!["foo\n#include /outside".to_string()];
    let state = filepath::join(&[&t.temp_dir(), "index"]);
    let err = crate::new(&state, cfg, id, None).err();
    assert!(
        matches!(&err, Some(e) if e.to_string().contains("#include")),
        "include: {err:?}"
    );
    let stat = std::fs::metadata(&state).map(|_| ()).map_err(Error::from);
    assert!(
        matches!(&stat, Err(e) if errors::is_not_exist(e)),
        "invalid config created state: {stat:?}"
    );
}

pub(crate) fn configuration(
    t: &T,
    id: DeviceID,
    peer: DeviceID,
) -> (config::Configuration, String) {
    let root = t.temp_dir();
    write(&filepath::join(&[&root, ".attn/notebook-sync"]), "");
    let mut cfg = crate::configuration(id);
    let mut d = cfg.defaults.device.copy();
    d.device_id = peer;
    cfg.devices.push(d);
    let mut f = cfg.defaults.folder.copy();
    f.id = "notebook".to_string();
    f.path = root.clone();
    f.devices = vec![
        config::FolderDeviceConfiguration {
            device_id: id,
            ..Default::default()
        },
        config::FolderDeviceConfiguration {
            device_id: peer,
            ..Default::default()
        },
    ];
    cfg.folders = vec![f];
    (cfg, root)
}

pub(crate) fn start(
    t: &T,
    cfg: config::Configuration,
    id: DeviceID,
    logger: Option<&Logger>,
) -> Arc<Engine> {
    let engine = crate::new(&filepath::join(&[&t.temp_dir(), "index"]), cfg, id, logger)
        .unwrap_or_else(|err| panic!("{err}"));
    let (ctx, cancel) = context::with_cancel(&context::background());
    let done = {
        let engine = engine.clone();
        std::thread::spawn(move || engine.serve(&ctx))
    };
    t.cleanup(move || {
        cancel.cancel();
        let _ = done.join();
    });
    let _ = engine.ready().recv();
    engine
}

pub(crate) fn write(path: &str, content: &str) {
    std::fs::create_dir_all(filepath::dir(path)).unwrap();
    std::fs::write(path, content).unwrap();
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)).unwrap();
}

/// Go's `capture` behind `slog.NewJSONHandler` or `slog.NewTextHandler`:
/// a handler that writes each record, with its attributes and the logger's,
/// as one text line into a shared buffer. The go crate has no text or JSON
/// handler; these tests read only the words in the lines.
#[derive(Clone, Default)]
pub(crate) struct Capture {
    bytes: Arc<Mutex<String>>,
    level: Option<Level>,
    attrs: Vec<Attr>,
    groups: Vec<String>,
}

impl Capture {
    pub(crate) fn new(level: Option<Level>) -> Capture {
        Capture {
            level,
            ..Default::default()
        }
    }

    pub(crate) fn string(&self) -> String {
        self.bytes.lock().unwrap().clone()
    }

    pub(crate) fn logger(&self) -> Logger {
        Logger::new(Arc::new(self.clone()))
    }
}

fn format_attr(out: &mut String, prefix: &str, a: &Attr) {
    let value = a.value.resolve();
    if value.kind() == slog::Kind::Group {
        let prefix = if a.key.is_empty() {
            prefix.to_string()
        } else {
            format!("{prefix}{}.", a.key)
        };
        for a in value.as_group() {
            format_attr(out, &prefix, a);
        }
        return;
    }
    let _ = write!(out, " {prefix}{}={:?}", a.key, value.to_string());
}

impl Handler for Capture {
    fn enabled(&self, _: &Context, level: Level) -> bool {
        level >= self.level.unwrap_or(Level::INFO)
    }

    fn handle(&self, _: &Context, r: Record) -> Result<(), Error> {
        let mut line = format!("level={} msg={:?}", r.level, r.message);
        for a in &self.attrs {
            format_attr(&mut line, "", a);
        }
        let prefix: String = self.groups.iter().map(|g| format!("{g}.")).collect();
        r.attrs(|a| {
            format_attr(&mut line, &prefix, a);
            true
        });
        line.push('\n');
        self.bytes.lock().unwrap().push_str(&line);
        Ok(())
    }

    fn with_attrs(&self, attrs: Vec<Attr>) -> Arc<dyn Handler> {
        let prefix: String = self.groups.iter().map(|g| format!("{g}.")).collect();
        let mut c = self.clone();
        c.attrs.extend(
            attrs
                .into_iter()
                .map(|a| Attr::new(format!("{prefix}{}", a.key), a.value)),
        );
        Arc::new(c)
    }

    fn with_group(&self, name: &str) -> Arc<dyn Handler> {
        let mut c = self.clone();
        c.groups.push(name.to_string());
        Arc::new(c)
    }
}

#[test]
fn test_engine_loggers_stay_independent() {
    let t = T::default();
    let (id, peer) = (protocol::new_device_id(b"a"), protocol::new_device_id(b"b"));
    let (mut a_cfg, _) = configuration(&t, id, peer);
    a_cfg.folders[0].id = "folder-a".to_string();
    let (mut b_cfg, _) = configuration(&t, peer, id);
    b_cfg.folders[0].id = "folder-b".to_string();
    let (a, b) = (Capture::new(None), Capture::new(None));
    start(&t, a_cfg, id, Some(&a.logger()));
    start(&t, b_cfg, peer, Some(&b.logger()));
    assert!(
        a.string().contains("folder-a") && !a.string().contains("folder-b"),
        "A logs: {}",
        a.string()
    );
    assert!(
        b.string().contains("folder-b") && !b.string().contains("folder-a"),
        "B logs: {}",
        b.string()
    );
}

#[test]
fn test_configure_after_shutdown() {
    let t = T::default();
    let (id, peer) = (protocol::new_device_id(b"a"), protocol::new_device_id(b"b"));
    let (cfg, _) = configuration(&t, id, peer);
    let engine = crate::new(
        &filepath::join(&[&t.temp_dir(), "index"]),
        cfg.clone(),
        id,
        None,
    )
    .unwrap();
    let (ctx, cancel) = context::with_cancel(&context::background());
    let done = {
        let engine = engine.clone();
        std::thread::spawn(move || engine.serve(&ctx))
    };
    let _ = engine.ready().recv();
    cancel.cancel();
    let _ = done.join();
    assert!(
        engine.configure(cfg).is_err(),
        "stopped engine accepted configuration"
    );
}

#[test]
fn test_cancel_before_protocol_promotion() {
    let t = T::default();
    let (a_id, b_id) = (protocol::new_device_id(b"a"), protocol::new_device_id(b"b"));
    let (a_cfg, _) = configuration(&t, a_id, b_id);
    let (b_cfg, _) = configuration(&t, b_id, a_id);
    let (a, b) = (start(&t, a_cfg, a_id, None), start(&t, b_cfg, b_id, None));
    let sub = a.subscribe(events::DEVICE_CONNECTED);
    go::defer!(sub.unsubscribe());
    let (left, right) = UnixStream::pair().unwrap();
    let (ctx, cancel) = context::with_cancel(&context::background());
    go::defer!(cancel.cancel());
    let ended = serve_pair(&a, left, b_id, &b, right, a_id, &ctx);
    let _ = sub.c().recv();
    let at = Instant::now();
    cancel.cancel();
    for e in ended {
        let _ = e.join();
    }
    let elapsed = at.elapsed();
    assert!(
        elapsed < std::time::Duration::from_millis(100),
        "cancel before protocol promotion took {elapsed:?}, want <100ms"
    );
}

#[test]
fn test_snapshot_distinguishes_an_empty_scan_from_an_unknown_folder_and_keeps_errors_current() {
    let t = T::default();
    let (id, peer) = (
        protocol::new_device_id(b"snapshot-local"),
        protocol::new_device_id(b"snapshot-peer"),
    );
    let (mut cfg, root) = configuration(&t, id, peer);
    let marker = filepath::join(&[&root, ".attn/notebook-sync"]);
    std::fs::remove_file(&marker).unwrap();
    let engine = start(&t, cfg.clone(), id, None);
    let sub = engine.subscribe(events::ALL_EVENTS);
    go::defer!(sub.unsubscribe());
    let wait = |matches: &dyn Fn(&FolderSnapshot) -> bool| -> FolderSnapshot {
        loop {
            let snapshot = engine.snapshot("notebook", peer);
            if let Ok(s) = &snapshot
                && matches(s)
            {
                return s.clone();
            }
            if sub.c().recv().is_err() {
                panic!("events ended: {snapshot:?}");
            }
        }
    };
    let failed = wait(&|s| s.error.is_some());
    assert!(
        !failed.scan_complete,
        "missing marker counted as a completed scan"
    );
    let restart_folder = |cfg: &mut config::Configuration| {
        cfg.folders[0].paused = true;
        engine.configure(cfg.clone()).unwrap();
        cfg.folders[0].paused = false;
        engine.configure(cfg.clone()).unwrap();
    };
    write(&marker, "");
    restart_folder(&mut cfg);
    let empty = wait(&|s| s.scan_complete && s.state == "idle");
    assert!(
        empty.local_sequence == 0
            && empty.need_items == 0
            && empty.need_deletes == 0
            && empty.error.is_none()
            && empty.errors.is_empty(),
        "empty scan: {empty:?}"
    );
    let blocked = filepath::join(&[&root, "blocked.md"]);
    write(&blocked, "cannot hash this");
    std::fs::set_permissions(&blocked, std::fs::Permissions::from_mode(0o000)).unwrap();
    {
        let blocked = blocked.clone();
        t.cleanup(move || {
            let _ = std::fs::set_permissions(&blocked, std::fs::Permissions::from_mode(0o600));
        });
    }
    restart_folder(&mut cfg);
    let failure = wait(&|s| !s.errors.is_empty());
    assert!(
        failure.errors[0].path == "blocked.md"
            && failure.errors[0].err.contains("permission denied"),
        "file error missing its reason: {failure:?}"
    );
    std::fs::set_permissions(&blocked, std::fs::Permissions::from_mode(0o600)).unwrap();
    restart_folder(&mut cfg);
    let repaired = wait(&|s| s.scan_complete && s.state == "idle" && s.errors.is_empty());
    assert!(
        repaired.error.is_none() && repaired.local_sequence != 0,
        "repaired scan: {repaired:?}"
    );
}

#[test]
fn test_subscription_cancellation_before_serve_and_after_shutdown() {
    let t = T::default();
    let id = protocol::new_device_id(b"subscription-cancellation");
    let (cfg, _) = configuration(&t, id, protocol::new_device_id(b"peer"));
    let engine = crate::new(&t.temp_dir(), cfg, id, None).unwrap();
    let (ctx, cancel) = context::with_cancel(&context::background());
    cancel.cancel();
    let sub = engine.subscribe_context(&ctx, events::ALL_EVENTS);
    assert!(
        matches!(&sub, Err(e) if errors::is(e, &context::CANCELED)),
        "before Serve: {:?}",
        sub.err()
    );
    let (serving, stop) = context::with_cancel(&context::background());
    let ended = {
        let (engine, serving) = (engine.clone(), serving.clone());
        std::thread::spawn(move || engine.serve(&serving))
    };
    let _ = engine.ready().recv();
    let sub = engine
        .subscribe_context(&serving, events::ALL_EVENTS)
        .unwrap();
    stop.cancel();
    if let Err(err) = ended.join().unwrap()
        && !errors::is(&err, &context::CANCELED)
    {
        panic!("{err}");
    }
    sub.unsubscribe();
    let sub = engine.subscribe_context(&serving, events::ALL_EVENTS);
    assert!(
        matches!(&sub, Err(e) if errors::is(e, &context::CANCELED)),
        "after shutdown: {:?}",
        sub.err()
    );
}

/// Go runs this in a synctest bubble, which also fails when a goroutine the
/// engine started outlives Serve. Rust threads give no signal of their end
/// to code that did not start them, so this checks only that Serve returns.
#[test]
fn test_engine_shutdown_leaves_no_background_work() {
    let t = T::default();
    let id = protocol::new_device_id(b"shutdown");
    let (cfg, _) = configuration(&t, id, protocol::new_device_id(b"peer"));
    let engine = crate::new(&t.temp_dir(), cfg, id, None).unwrap();
    let (ctx, cancel) = context::with_cancel(&context::background());
    let done = {
        let engine = engine.clone();
        std::thread::spawn(move || engine.serve(&ctx))
    };
    let _ = engine.ready().recv();
    cancel.cancel();
    let _ = done.join();
}
