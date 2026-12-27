//! How often a scan allocates for each file. Only this test runs in this program, because it
//! counts for the whole program: the disk has threads of its own.
//!
//! The numbers are Linux's. The code above the disk is the same on macOS. What SQLite allocates
//! itself is not counted.
#![cfg(target_os = "linux")]
#![expect(
    clippy::disallowed_methods,
    reason = "the test makes the files, and a scan runs on a real disk"
)]

use std::alloc::{GlobalAlloc, Layout, System};
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime};

use attnsync_clock::{Clock, Instant, RealClock};
use attnsync_disk::{Disk, IgnoreList, RealDisk, ScanOptions, scan_full};
use attnsync_store::{DbBackend, Role, Store};
use tokio_util::sync::CancellationToken;

struct Counting;

static ALLOCATIONS: AtomicU64 = AtomicU64::new(0);

#[expect(
    unsafe_code,
    reason = "it hands everything on to the system's allocator"
)]
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        ALLOCATIONS.fetch_add(1, Ordering::Relaxed);
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        ALLOCATIONS.fetch_add(1, Ordering::Relaxed);
        unsafe { System.realloc(ptr, layout, size) }
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

/// A scan reads a file again that changed in the last second. Here none did.
#[derive(Clone)]
struct AnHourLater;

impl Clock for AnHourLater {
    fn now(&self) -> SystemTime {
        RealClock.now() + Duration::from_secs(3_600)
    }

    fn instant(&self) -> Instant {
        RealClock.instant()
    }

    async fn sleep_until(&self, deadline: Instant) {
        RealClock.sleep_until(deadline).await;
    }
}

/// The allocations of a first scan, which reads each file, and of the next one, which finds
/// each as it was.
async fn scans(files: usize) -> [u64; 2] {
    let dir = tempfile::tempdir().unwrap();
    let base = std::fs::canonicalize(dir.path()).unwrap();
    let root = base.join("folder");
    std::fs::create_dir_all(root.join(".attn")).unwrap();
    let marker = root.join(".attn/marker");
    std::fs::write(&marker, "").unwrap();
    for i in 0..files {
        let folder = root.join(format!("folder {:03}", i / 20));
        std::fs::create_dir_all(&folder).unwrap();
        std::fs::write(folder.join(format!("note {i:05}.md")), format!("note {i}")).unwrap();
    }
    let disk = RealDisk::new();
    let cancel = CancellationToken::new();
    let database = base.join("index.sqlite");
    let store = Store::open(&database, DbBackend::Native, Role::Home, cancel.clone());
    let store = store.await.unwrap();
    let opts = ScanOptions {
        root: &root,
        marker_abs: &marker,
        fs_behavior: disk.fs_behavior(&root.join(".attn")).await.unwrap(),
        ignores: &IgnoreList::empty(),
        deletes: &BTreeSet::new(),
        root_id: None,
        follow: None,
        cancel: &cancel,
    };
    let mut counts = [0; 2];
    for (i, count) in counts.iter_mut().enumerate() {
        let before = ALLOCATIONS.load(Ordering::Relaxed);
        let report = scan_full(&disk, &AnHourLater, &store, &opts).await.unwrap();
        *count = ALLOCATIONS.load(Ordering::Relaxed) - before;
        assert_eq!(report.hashed_files, [files, 0][i]);
    }
    store.close().await.unwrap();
    counts
}

#[tokio::test]
async fn a_scan_allocates_little_for_each_file() {
    // The difference leaves out what a scan costs without files.
    let (few, many) = (scans(1_000).await, scans(3_000).await);
    let each = [0, 1].map(|i| (many[i] - few[i]) as f64 / 2_000.0);
    println!("{each:?}");
    // Receipt (2026-12-27, 5 runs): 57.4 and 24.2.
    assert!(each[0] <= 58.0 && each[1] <= 24.8, "{each:?}");
}
