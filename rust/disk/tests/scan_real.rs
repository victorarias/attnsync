#![expect(
    clippy::disallowed_methods,
    reason = "real-disk scan integration tests use tokio::test, SystemClock, and real OS syscalls"
)]

use std::collections::BTreeSet;
use std::path::PathBuf;
use std::process::Command;
use std::time::{Duration, UNIX_EPOCH};

use attnsync_clock::{Clock, RealClock};
#[cfg(target_os = "linux")]
use attnsync_disk::NameErrorKind;
use attnsync_disk::{Disk, IgnoreList, RealDisk, ScanError, ScanOptions, ScanReport};
use attnsync_store::{DbBackend, EntryKind, NfcPath, Role, Store};
use tempfile::TempDir;
use tokio_util::sync::CancellationToken;

fn temp_root() -> (TempDir, PathBuf) {
    let tmp = TempDir::new().unwrap();
    let canon = std::fs::canonicalize(tmp.path()).unwrap();
    (tmp, canon)
}

/// Any row may go here, whatever `ScanOptions::deletes` says. Which ones may go, and
/// when, is for the folder to say, not for the scan.
async fn every_row(store: &Store) -> BTreeSet<NfcPath> {
    // A store that cannot answer fails the scan too.
    let rows = store.list_paths(None).await.unwrap_or_default();
    rows.into_iter().map(|row| row.path).collect()
}

async fn scan_full<D: Disk, C: Clock>(
    disk: &D,
    clock: &C,
    store: &Store,
    opts: &ScanOptions<'_>,
) -> Result<ScanReport, ScanError> {
    let opts = ScanOptions {
        deletes: &every_row(store).await,
        ..*opts
    };
    attnsync_disk::scan_full(disk, clock, store, &opts).await
}

async fn scan_scoped<D: Disk, C: Clock>(
    disk: &D,
    clock: &C,
    store: &Store,
    opts: &ScanOptions<'_>,
    scopes: &[NfcPath],
) -> Result<ScanReport, ScanError> {
    let opts = ScanOptions {
        deletes: &every_row(store).await,
        ..*opts
    };
    attnsync_disk::scan_scoped(disk, clock, store, &opts, scopes, &BTreeSet::new()).await
}

#[tokio::test]
async fn real_disk_scan_detects_ctime_restored_mtime_skips_fifo_and_handles_symlink_and_non_utf8() {
    let (_tmp, base) = temp_root();
    let root = base.join("folder");
    let attn_dir = root.join(".attn");
    let marker = attn_dir.join("marker");
    let db_path = base.join("index.sqlite");

    std::fs::create_dir_all(&attn_dir).unwrap();
    std::fs::write(&marker, b"marker").unwrap();

    let disk = RealDisk::new();
    let clock = RealClock;

    // 1. Regular file with an old mtime (well outside RACY_WINDOW).
    let file_path = root.join("note.txt");
    std::fs::write(&file_path, b"hello world").unwrap();
    let old_mtime = UNIX_EPOCH + Duration::from_secs(1_700_000_000);
    disk.set_mtime(&file_path, old_mtime).await.unwrap();

    // 2. Real FIFO (named pipe) — scanner MUST skip without blocking in both
    //    `scan_full` and `scan_scoped`.
    let fifo_path = root.join("pipe.fifo");
    let status = Command::new("mkfifo")
        .arg(&fifo_path)
        .status()
        .expect("run mkfifo");
    assert!(status.success(), "mkfifo failed: {status}");

    // 3. Symlink pointing to a subdirectory — scanner MUST NOT descend into it.
    let sub_dir = root.join("sub");
    std::fs::create_dir(&sub_dir).unwrap();
    std::fs::write(sub_dir.join("child.txt"), b"child").unwrap();
    std::os::unix::fs::symlink("sub", root.join("sub_link")).unwrap();

    // 4. On Linux, create a non-UTF-8 filename and verify `NameErrorKind::NonUtf8`.
    #[cfg(target_os = "linux")]
    {
        use std::ffi::OsStr;
        use std::os::unix::ffi::OsStrExt;
        let bad_name = OsStr::from_bytes(b"bad\xffname.txt");
        std::fs::write(root.join(bad_name), b"non-utf8").unwrap();
    }

    let beh = disk.fs_behavior(&attn_dir).await.unwrap();
    let ignores = IgnoreList::empty();
    let cancel = CancellationToken::new();
    let store = Store::open(&db_path, DbBackend::Native, Role::Home, cancel.clone())
        .await
        .unwrap();
    let opts = ScanOptions {
        deletes: &BTreeSet::new(),
        root_id: None,
        follow: None,
        root: &root,
        marker_abs: &marker,
        fs_behavior: beh,
        ignores: &ignores,
        cancel: &cancel,
    };

    let r1 = scan_full(&disk, &clock, &store, &opts).await.unwrap();
    assert_eq!(r1.hashed_files, 2);
    assert!(
        store
            .get_path(&NfcPath::parse("pipe.fifo").unwrap())
            .await
            .unwrap()
            .is_none(),
        "FIFO must be skipped cleanly"
    );
    assert!(
        store
            .get_path(&NfcPath::parse("sub_link/child.txt").unwrap())
            .await
            .unwrap()
            .is_none(),
        "symlink to directory must not be descended into"
    );
    assert!(matches!(
        store
            .get_path(&NfcPath::parse("sub_link").unwrap())
            .await
            .unwrap()
            .unwrap()
            .kind,
        EntryKind::Symlink { ref target } if target == "sub"
    ));

    #[cfg(target_os = "linux")]
    assert!(
        r1.name_errors
            .iter()
            .any(|e| e.reason == NameErrorKind::NonUtf8),
        "expected NonUtf8 error on Linux, got {:?}",
        r1.name_errors
    );

    // Scoped scan targeting the FIFO directly also skips it without blocking or failing.
    let r_fifo = scan_scoped(
        &disk,
        &clock,
        &store,
        &opts,
        &[NfcPath::parse("pipe.fifo").unwrap()],
    )
    .await
    .unwrap();
    assert_eq!(r_fifo.upserts, 0);
    assert_eq!(r_fifo.deletes, 0);

    // Real POSIX `st_ctime` check: overwrite `note.txt` with same byte length
    // and restore the exact old `mtime`. Because `utimensat` updates kernel
    // `st_ctime` (and `row_before.racy` is also true within 1s of creation),
    // `scan_full` must re-hash and detect the new content.
    let row_before = store
        .get_path(&NfcPath::parse("note.txt").unwrap())
        .await
        .unwrap()
        .unwrap();
    std::fs::write(&file_path, b"HELLO WORLD").unwrap();
    disk.set_mtime(&file_path, old_mtime).await.unwrap();
    let meta_after = disk.lstat(&file_path).await.unwrap();
    assert_eq!(meta_after.mtime, old_mtime);
    assert_eq!(meta_after.len, row_before.size);
    let r2 = scan_full(&disk, &clock, &store, &opts).await.unwrap();
    assert!(r2.hashed_files >= 1);
    let row_after = store
        .get_path(&NfcPath::parse("note.txt").unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_ne!(
        row_after.kind, row_before.kind,
        "real-disk scan must detect same-size overwrite with restored mtime"
    );

    // Finding #12 regression: replacing a synced regular file with a real FIFO
    // must NOT abort the scan during commit_scan's delete re-check (special
    // files are treated as gone, matching the walk).
    let replace_path = root.join("becomes_fifo.txt");
    std::fs::write(&replace_path, b"synced").unwrap();
    scan_full(&disk, &clock, &store, &opts).await.unwrap();
    assert!(
        store
            .get_path(&NfcPath::parse("becomes_fifo.txt").unwrap())
            .await
            .unwrap()
            .is_some()
    );
    std::fs::remove_file(&replace_path).unwrap();
    let status = Command::new("mkfifo")
        .arg(&replace_path)
        .status()
        .expect("run mkfifo");
    assert!(status.success(), "mkfifo failed: {status}");
    let r_fifo_replace = scan_full(&disk, &clock, &store, &opts)
        .await
        .expect("FIFO replacing a synced file must not abort scan");
    assert_eq!(r_fifo_replace.deletes, 1);
    assert!(
        store
            .get_path(&NfcPath::parse("becomes_fifo.txt").unwrap())
            .await
            .unwrap()
            .is_none()
    );

    store.close().await.unwrap();
}
