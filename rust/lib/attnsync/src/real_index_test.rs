// Copyright (C) 2026 The attn Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

// Not a conversion of a Go file. The real-index engine check: opens the Rust
// engine on a copy of this machine's production notebook index and folder,
// configured as attn configures it, and reports the snapshot after the first
// scan. With ATTNSYNC_REAL_INDEX_GO naming the Go program cmd/attnsync-realindex
// (go build ./cmd/attnsync-realindex), it runs the Go engine on a second, identical
// copy and checks that both snapshots agree. Runs only with
// ATTNSYNC_REAL_INDEX_ENGINE=1. Production data is only read, by cp.

use std::process::Command;
use std::time::{Duration, Instant};

use go::context;
use go::filepath;
use protocol::DeviceID;
use serde::{Deserialize, Serialize};

use crate::FolderSnapshot;

/// The fields both engines report, as the peer program writes them.
#[derive(Clone, Debug, Deserialize, PartialEq)]
struct Reported {
    state: String,
    need_files: i64,
    need_bytes: i64,
    error: Option<String>,
    scan_complete: bool,
    local_sequence: i64,
    peer_sequence: i64,
    need_items: i64,
    need_deletes: i64,
    errors: Vec<ReportedError>,
}

#[derive(Clone, Debug, Deserialize, PartialEq)]
struct ReportedError {
    path: String,
    error: String,
}

impl From<&FolderSnapshot> for Reported {
    fn from(s: &FolderSnapshot) -> Reported {
        Reported {
            state: s.state.clone(),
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
                .map(|e| ReportedError {
                    path: e.path.clone(),
                    error: e.err.clone(),
                })
                .collect(),
        }
    }
}

/// The peer program's configuration file (lib/attnsync/INTEROP.md), which the
/// Go program reads too.
#[derive(Serialize)]
struct EngineSetup {
    index_dir: String,
    folder_path: String,
    folder_id: String,
    device_id: String,
    peer_device_id: String,
    role: String,
    trash_dir: String,
}

#[derive(Deserialize)]
struct Enrollment {
    role: String,
    #[serde(default)]
    home_daemon_id: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct SyncState {
    folders: std::collections::BTreeMap<String, SyncFolder>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct SyncFolder {
    root: String,
    initialized: bool,
}

/// attn's notebookDevice (internal/daemon/notebook_sync.go).
fn notebook_device(daemon_id: &str) -> DeviceID {
    protocol::new_device_id(format!("attn-daemon:{daemon_id}").as_bytes())
}

/// attn's notebookEngineConfig for one prepared folder shared with one peer,
/// as cmd/attnsync-peer builds it.
fn engine_config(s: &EngineSetup, id: DeviceID, other: DeviceID) -> config::Configuration {
    let mut c = crate::configuration(id);
    let mut device = c.defaults.device.copy();
    device.device_id = other;
    c.devices.push(device);
    let mut folder = c.defaults.folder.copy();
    (folder.id, folder.path, folder.r#type, folder.paused) = (
        s.folder_id.clone(),
        s.folder_path.clone(),
        config::FOLDER_TYPE_SEND_RECEIVE,
        false,
    );
    folder.rescan_interval_s = 3600;
    folder.fs_watcher_enabled = true;
    folder.versioning.r#type = "trashcan".to_string();
    folder.versioning.fs_path = s.trash_dir.clone();
    folder.versioning.params = [("cleanoutDays".to_string(), "30".to_string())].into();
    folder.devices = [id, other]
        .map(|device_id| config::FolderDeviceConfiguration {
            device_id,
            ..Default::default()
        })
        .to_vec();
    c.folders.push(folder);
    c
}

fn cp(args: &[&str]) {
    let status = Command::new("cp").args(args).status().expect("run cp");
    assert!(status.success(), "cp {args:?}: {status}");
}

fn read(path: &str) -> String {
    std::fs::read_to_string(path).unwrap_or_else(|err| panic!("read {path}: {err}"))
}

/// A tripwire, not a wait: the Go engine's first scan of the 14 GB notebook
/// from an empty index takes 19-21 s (INTEROP.md); a scan against a stored
/// index is faster. Only a stuck engine reaches it.
const FIRST_SCAN_DEADLINE: Duration = Duration::from_secs(600);

#[test]
fn test_real_index_engine() {
    if std::env::var("ATTNSYNC_REAL_INDEX_ENGINE").as_deref() != Ok("1") {
        eprintln!("set ATTNSYNC_REAL_INDEX_ENGINE=1 to open a copy of the production index");
        return;
    }
    let home = std::env::var("HOME").expect("HOME");
    let attn = filepath::join(&[&home, ".attn"]);
    let daemon_id = read(&filepath::join(&[&attn, "daemon-id"]))
        .trim()
        .to_string();
    let enrollment: Enrollment =
        serde_json::from_str(&read(&filepath::join(&[&attn, "enrollment.json"]))).unwrap();
    // A home lists its outposts from attn.db; this check covers an outpost,
    // whose one peer is its home (notebookSyncPeers).
    assert_eq!(
        enrollment.role, "outpost",
        "the check supports an outpost's index"
    );
    let state: SyncState = serde_json::from_str(&read(&filepath::join(&[
        &attn,
        "notebook-sync",
        "state.json",
    ])))
    .unwrap();
    assert_eq!(state.folders.len(), 1, "one notebook folder");
    let (folder_id, folder) = state.folders.iter().next().unwrap();
    assert!(
        folder.initialized,
        "the folder is prepared, so attn serves it unpaused"
    );
    let (id, other) = (
        notebook_device(&daemon_id),
        notebook_device(&enrollment.home_daemon_id),
    );

    let cache = filepath::join(&[&home, ".cache"]);
    std::fs::create_dir_all(&cache).unwrap();
    let work = tempfile::Builder::new()
        .prefix("attnsync-real-index-")
        .tempdir_in(&cache)
        .unwrap();
    let work = work.path().to_str().unwrap().to_string();
    let at = |name: &str| filepath::join(&[&work, name]);
    let copying = Instant::now();
    cp(&[
        "-a",
        &filepath::join(&[&attn, "notebook-sync", "index"]),
        &at("index-rust"),
    ]);
    cp(&["-a", "--reflink=always", &folder.root, &at("notebook-rust")]);
    cp(&["-a", &at("index-rust"), &at("index-go")]);
    cp(&["-a", &at("index-rust"), &at("index-probe")]);
    cp(&[
        "-a",
        "--reflink=always",
        &at("notebook-rust"),
        &at("notebook-go"),
    ]);
    eprintln!("copied index and folder twice in {:?}", copying.elapsed());

    let stored = {
        let probe = sqlite::open(&at("index-probe"), &[]).unwrap();
        let seq = probe
            .get_device_sequence(folder_id, protocol::LOCAL_DEVICE_ID)
            .unwrap();
        let _ = probe.close();
        seq
    };

    let setup = |side: &str| EngineSetup {
        index_dir: at(&format!("index-{side}")),
        folder_path: at(&format!("notebook-{side}")),
        folder_id: folder_id.clone(),
        device_id: id.to_string(),
        peer_device_id: other.to_string(),
        role: enrollment.role.clone(),
        trash_dir: at(&format!("trash-{side}")),
    };

    let rust_setup = setup("rust");
    let opening = Instant::now();
    let engine = crate::new(
        &rust_setup.index_dir,
        engine_config(&rust_setup, id, other),
        id,
        None,
    )
    .unwrap();
    let (ctx, cancel) = context::with_cancel(&context::background());
    let served = {
        let (engine, ctx) = (engine.clone(), ctx.clone());
        std::thread::spawn(move || engine.serve(&ctx))
    };
    let _ = engine.ready().recv();
    let sub = engine.subscribe(events::ALL_EVENTS);
    let rust = loop {
        let snapshot = engine.snapshot(folder_id, other);
        if let Ok(s) = &snapshot
            && s.scan_complete
            && s.state == "idle"
        {
            break s.clone();
        }
        if let Err(err) = sub.c().recv_timeout(FIRST_SCAN_DEADLINE) {
            panic!(
                "no first scan within {FIRST_SCAN_DEADLINE:?}: {err}; last snapshot {snapshot:?}"
            );
        }
    };
    let rust_took = opening.elapsed();
    sub.unsubscribe();
    cancel.cancel();
    let _ = served.join();
    let rust = Reported::from(&rust);
    eprintln!("stored local sequence {stored}");
    eprintln!("rust engine, first scan after {rust_took:?}: {rust:?}");
    assert!(
        rust.local_sequence >= stored,
        "the Rust engine restarted the local sequence: stored {stored}, now {}",
        rust.local_sequence
    );

    let Ok(go_program) = std::env::var("ATTNSYNC_REAL_INDEX_GO") else {
        eprintln!("set ATTNSYNC_REAL_INDEX_GO to a Go program to compare the Go engine");
        return;
    };
    let go_setup = setup("go");
    let go_config = at("go.json");
    std::fs::write(&go_config, serde_json::to_vec(&go_setup).unwrap()).unwrap();
    let opening = Instant::now();
    let output = Command::new(&go_program)
        .arg(&go_config)
        .output()
        .expect("run the Go program");
    let go_took = opening.elapsed();
    assert!(
        output.status.success(),
        "Go program: {}\n{}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
    let line = String::from_utf8_lossy(&output.stdout);
    let go: Reported =
        serde_json::from_str(line.trim()).unwrap_or_else(|err| panic!("{err}: {line}"));
    eprintln!("go engine, first scan after {go_took:?}: {go:?}");
    assert!(
        go.local_sequence >= stored,
        "the Go engine restarted the local sequence: stored {stored}, now {}",
        go.local_sequence
    );
    assert_eq!(rust, go, "the Rust and Go snapshots differ");
}
