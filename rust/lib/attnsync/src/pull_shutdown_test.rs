// Copyright (C) 2026 The attn Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

// Conversion of lib/attnsync/pull_shutdown_test.go.

use std::os::unix::net::UnixStream;

use go::context;
use go::filepath;
use go::sync::Done;
use std::sync::Arc;

use crate::attnsync_test::{T, configuration, serve_pair, start, write};

/// Go runs this in a synctest bubble, which also fails when a goroutine the
/// engine started outlives the test. Rust threads give no signal of their
/// end to code that did not start them, so this checks that shutting down
/// during a pull returns, and that both streams then end.
#[test]
fn test_shutdown_during_a_pull_leaves_no_background_work() {
    const FILES: usize = 400;
    const FINISHED_BEFORE_SHUTDOWN: usize = 200;
    let t = T::default();
    let (a_id, b_id) = (
        protocol::new_device_id(b"pull-source"),
        protocol::new_device_id(b"pull-target"),
    );
    let (mut a_cfg, a_root) = configuration(&t, a_id, b_id);
    let (mut b_cfg, _) = configuration(&t, b_id, a_id);
    (
        a_cfg.folders[0].fs_watcher_enabled,
        b_cfg.folders[0].fs_watcher_enabled,
    ) = (false, false);
    for i in 0..FILES {
        write(
            &filepath::join(&[&a_root, &format!("note-{i:03}.md")]),
            "note",
        );
    }
    let a = start(&t, a_cfg, a_id, None);
    let b = crate::new(
        &filepath::join(&[&t.temp_dir(), "index"]),
        b_cfg,
        b_id,
        None,
    )
    .unwrap();
    let (serving, shutdown) = context::with_cancel(&context::background());
    let stopped = {
        let b = b.clone();
        std::thread::spawn(move || b.serve(&serving))
    };
    let _ = b.ready().recv();
    let finished = b.subscribe(events::ITEM_FINISHED);
    let pulling = Arc::new(Done::new());
    let counter = {
        let (finished, pulling) = (finished.clone(), pulling.clone());
        std::thread::spawn(move || {
            let mut count = 0;
            for _ in finished.c().iter() {
                count += 1;
                if count == FINISHED_BEFORE_SHUTDOWN {
                    pulling.close();
                }
            }
        })
    };
    let (left, right) = UnixStream::pair().unwrap();
    let (connected, disconnect) = context::with_cancel(&context::background());
    let ended = serve_pair(&a, left, b_id, &b, right, a_id, &connected);
    pulling.wait();
    shutdown.cancel();
    let _ = stopped.join();
    disconnect.cancel();
    for e in ended {
        let _ = e.join();
    }
    finished.unsubscribe();
    let _ = counter.join();
}
