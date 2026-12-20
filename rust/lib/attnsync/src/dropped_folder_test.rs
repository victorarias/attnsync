// Copyright (C) 2026 The attn Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

// Conversion of lib/attnsync/dropped_folder_test.go.

use std::io;
use std::os::unix::net::UnixStream;
use std::sync::{Arc, Mutex, Once};

use go::chan::select;
use go::context::{self, Context};
use go::errors::Error;
use go::filepath;
use go::slog::{Attr, Handler, Level, Logger, Record};
use go::sync::Done;

use crate::Conn;
use crate::attnsync_test::{Capture, T, configuration, event_field, start, write};

/// gatedConn holds reads while closed, so the test can keep one direction of
/// a connection from delivering what the other side wrote.
struct GatedConn {
    conn: UnixStream,
    open: Mutex<Option<Arc<Done>>>,
}

impl GatedConn {
    fn hold(&self) {
        *self.open.lock().unwrap() = Some(Arc::new(Done::new()));
    }

    fn release(&self) {
        if let Some(open) = self.open.lock().unwrap().take() {
            open.close();
        }
    }
}

impl Conn for Arc<GatedConn> {
    fn read(&self, buf: &mut [u8]) -> io::Result<usize> {
        let open = self.open.lock().unwrap().clone();
        if let Some(open) = open {
            open.wait();
        }
        Conn::read(&self.conn, buf)
    }
    fn write(&self, buf: &[u8]) -> io::Result<usize> {
        Conn::write(&self.conn, buf)
    }
    fn close(&self) -> Result<(), Error> {
        Conn::close(&self.conn)
    }
    fn remote_addr(&self) -> Option<Arc<dyn protocol::Addr>> {
        Conn::remote_addr(&self.conn)
    }
}

/// logSignal closes seen when a log record containing want is handled.
#[derive(Clone)]
struct LogSignal {
    handler: Arc<dyn Handler>,
    want: String,
    once: Arc<Once>,
    seen: Arc<Done>,
}

impl Handler for LogSignal {
    fn enabled(&self, _: &Context, _: Level) -> bool {
        true
    }
    fn handle(&self, ctx: &Context, r: Record) -> Result<(), Error> {
        if r.message.contains(&self.want) {
            self.once.call_once(|| self.seen.close());
        }
        self.handler.handle(ctx, r)
    }
    // Go's logSignal embeds the text handler, so its With and WithGroup
    // return the text handler's and drop the signal.
    fn with_attrs(&self, attrs: Vec<Attr>) -> Arc<dyn Handler> {
        self.handler.with_attrs(attrs)
    }
    fn with_group(&self, name: &str) -> Arc<dyn Handler> {
        self.handler.with_group(name)
    }
}

/// B removes a folder while A, not yet told, sends an index update for it. B
/// drops the update and keeps the connection; once B adds the folder again,
/// the file A wrote in between reaches B.
#[test]
fn test_index_for_a_folder_the_receiver_removed_keeps_the_connection() {
    let t = T::default();
    let (a_id, b_id) = (protocol::new_device_id(b"a"), protocol::new_device_id(b"b"));
    let (a_cfg, a_root) = configuration(&t, a_id, b_id);
    let (b_cfg, b_root) = configuration(&t, b_id, a_id);
    let (a_log, b_log) = (
        Capture::new(Some(Level::DEBUG)),
        Capture::new(Some(Level::DEBUG)),
    );
    let a = start(&t, a_cfg, a_id, Some(&a_log.logger()));
    let dropped = LogSignal {
        handler: Arc::new(b_log.clone()),
        want: "\"notebook\": dropped".to_string(),
        once: Arc::new(Once::new()),
        seen: Arc::new(Done::new()),
    };
    let b = start(
        &t,
        b_cfg.clone(),
        b_id,
        Some(&Logger::new(Arc::new(dropped.clone()))),
    );
    let dump_logs = (a_log.clone(), b_log.clone());
    go::defer!(if std::thread::panicking() {
        eprintln!(
            "A log:\n{}\nB log:\n{}",
            dump_logs.0.string(),
            dump_logs.1.string()
        );
    });
    let b_events = b.subscribe(events::ITEM_FINISHED);
    go::defer!(b_events.unsubscribe());

    // A reads what B writes through the gate.
    let (left, right) = UnixStream::pair().unwrap();
    let gate = Arc::new(GatedConn {
        conn: left,
        open: Mutex::new(None),
    });
    let (ctx, cancel) = context::with_cancel(&context::background());
    let (a_ended, b_ended) = (Arc::new(Done::new()), Arc::new(Done::new()));
    let b_err: Arc<Mutex<Option<Error>>> = Arc::default();
    let a_thread = {
        let (a, ctx, gate, a_ended) = (a.clone(), ctx.clone(), gate.clone(), a_ended.clone());
        std::thread::spawn(move || {
            let _ = a.serve_conn(&ctx, gate, b_id);
            a_ended.close();
        })
    };
    let b_thread = {
        let (b, ctx, b_ended, b_err) = (b.clone(), ctx.clone(), b_ended.clone(), b_err.clone());
        std::thread::spawn(move || {
            *b_err.lock().unwrap() = b.serve_conn(&ctx, right, a_id).err();
            b_ended.close();
        })
    };
    {
        let gate = gate.clone();
        let (a_ended, b_ended) = (a_ended.clone(), b_ended.clone());
        t.cleanup(move || {
            cancel.cancel();
            gate.release();
            a_ended.wait();
            b_ended.wait();
            let _ = a_thread.join();
            let _ = b_thread.join();
        });
    }

    write(&filepath::join(&[&a_root, "first.md"]), "first");
    wait_for_item(&b_events, &b_ended, &b_err, "first.md");

    // Hold B's ClusterConfig without the folder, so A keeps sending for it.
    gate.hold();
    let mut removed = b_cfg.copy();
    removed.folders = Vec::new();
    b.configure(removed).unwrap();
    write(&filepath::join(&[&a_root, "second.md"]), "second");
    select! {
        recv(dropped.seen.chan()) -> _ => {}
        recv(b_ended.chan()) -> _ => panic!(
            "B's connection ended on an index update for a folder it removed: {:?}",
            b_err.lock().unwrap()
        ),
    }
    gate.release();

    // A learns that B shares the folder again only from B's ClusterConfig,
    // and B learns nothing new from A: A's earlier ClusterConfig still
    // announces the folder.
    b.configure(b_cfg).unwrap();
    wait_for_item(&b_events, &b_ended, &b_err, "second.md");
    let content = std::fs::read_to_string(filepath::join(&[&b_root, "second.md"]));
    assert!(
        matches!(&content, Ok(c) if c == "second"),
        "second.md on B: {content:?}"
    );
}

fn wait_for_item(
    sub: &Arc<dyn events::Subscription>,
    ended: &Done,
    err: &Mutex<Option<Error>>,
    item: &str,
) {
    loop {
        select! {
            recv(sub.c()) -> event => {
                if let Ok(event) = event && event_field(&event, "item").as_deref() == Some(item) {
                    return;
                }
            }
            recv(ended.chan()) -> _ => panic!(
                "connection ended while waiting for {item}: {:?}",
                err.lock().unwrap()
            ),
        }
    }
}
