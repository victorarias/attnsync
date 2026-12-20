// The Go package has no tests in this fork. These check, through the public
// functions, what lib/fs relies on: events for a recursive watch with
// platform-specific masks, platform-independent events, and Stop.

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use go::chan::{Receiver, Sender, bounded};

use crate::{CREATE, Event, EventInfo, REMOVE, stop, watch};
#[cfg(target_os = "linux")]
use crate::{IN_CREATE, IN_DELETE, watch_with_filter};

/// Fails the test instead of hanging it when an event never comes.
const TRIPWIRE: Duration = Duration::from_secs(30);

type Chan = (Sender<Arc<dyn EventInfo>>, Receiver<Arc<dyn EventInfo>>);

fn chan() -> Chan {
    bounded(128)
}

fn canonical_dir() -> (tempfile::TempDir, String) {
    let dir = tempfile::tempdir().unwrap();
    let path = std::fs::canonicalize(dir.path())
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();
    (dir, path)
}

/// Receives until every wanted (event, path) has arrived, in any order: the
/// tree dispatches each event on its own thread.
fn expect(rx: &Receiver<Arc<dyn EventInfo>>, mut want: Vec<(Event, String)>) {
    while !want.is_empty() {
        let ei = rx
            .recv_timeout(TRIPWIRE)
            .unwrap_or_else(|_| panic!("still waiting for {want:?}"));
        want.retain(|(e, p)| !(ei.event() == *e && ei.path() == p));
    }
}

#[cfg(target_os = "linux")]
#[test]
fn recursive_watch_reports_inotify_events_in_subdirectories() {
    let (_dir, root) = canonical_dir();
    let sub = format!("{root}/sub");
    std::fs::create_dir(&sub).unwrap();
    let (tx, rx) = chan();
    // lib/fs's call: a recursive watch with a filter (here one that keeps all).
    let keep_all = |_: &str| false;
    watch_with_filter(
        &format!("{root}/..."),
        &tx,
        Some(&keep_all),
        &[IN_CREATE, IN_DELETE],
    )
    .unwrap();

    let file = format!("{sub}/file");
    std::fs::write(&file, b"x").unwrap();
    std::fs::remove_file(&file).unwrap();
    expect(&rx, vec![(IN_CREATE, file.clone()), (IN_DELETE, file)]);
    stop(&tx);
}

#[test]
fn watch_reports_platform_independent_events() {
    let (_dir, root) = canonical_dir();
    let (tx, rx) = chan();
    watch(&root, &tx, &[CREATE, REMOVE]).unwrap();

    let file = format!("{root}/file");
    std::fs::write(&file, b"x").unwrap();
    std::fs::remove_file(&file).unwrap();
    expect(&rx, vec![(CREATE, file.clone()), (REMOVE, file)]);
    stop(&tx);
}

#[test]
fn stop_ends_delivery_to_its_channel_only() {
    let (_dir, root) = canonical_dir();
    let (stopped, stopped_rx) = chan();
    let (kept, kept_rx) = chan();
    watch(&root, &stopped, &[CREATE]).unwrap();
    watch(&root, &kept, &[CREATE]).unwrap();
    stop(&stopped);

    let file = format!("{root}/file");
    std::fs::write(&file, b"x").unwrap();
    expect(&kept_rx, vec![(CREATE, file)]);
    assert!(
        stopped_rx.try_recv().is_err(),
        "a stopped channel got an event"
    );
    stop(&kept);
}

#[test]
fn watch_fails_for_a_missing_path() {
    let (_dir, root) = canonical_dir();
    let (tx, _rx) = chan();
    let missing = Path::new(&root).join("missing");
    let err = watch(missing.to_str().unwrap(), &tx, &[CREATE]).unwrap_err();
    assert!(go::errors::is_not_exist(&err), "got {err}");
}
