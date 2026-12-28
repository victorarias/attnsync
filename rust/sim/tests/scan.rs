use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::time::{Duration, UNIX_EPOCH};

use attnsync_clock::Clock;
use attnsync_disk::{
    Disk, FsBehavior, IgnoreList, IgnoreRule, NameErrorKind, RACY_WINDOW, ScanError, ScanOptions,
    ScanReport,
};
use attnsync_sim::{Fault, FaultKind, Item, Storage, StorageConfig, block_on};
use attnsync_store::{EntryKind, NfcPath, Role, Store, StoreError};
use tokio_util::sync::CancellationToken;

const FOLDER: &str = "/folder";
const MARKER: &str = "/folder/.attn/marker";
const DB_DIR: &str = "/data";
const DB_PATH: &str = "/data/index.sqlite";

fn setup_folder(st: &Storage) {
    st.user_mkdir(Path::new("/folder/.attn")).unwrap();
    st.user_write(Path::new(MARKER), b"marker", false).unwrap();
    st.user_mkdir(Path::new(DB_DIR)).unwrap();
}

fn attn_ignores() -> IgnoreList {
    IgnoreList::new(vec![
        IgnoreRule::new(".DS_Store", true),
        IgnoreRule::new(".seed-transfer-*", true),
        IgnoreRule::new(".*.tmp.*", true),
        IgnoreRule::new("/build/out", false),
    ])
}

async fn advance_clock(clock: &attnsync_sim::SimClock, d: Duration) {
    let target = clock.instant() + d;
    clock.sleep_until(target).await;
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

#[test]
fn scan_indexes_tree_skips_unchanged_and_detects_ctime_mtime_restoration() {
    block_on(1, async {
        let st = Storage::new(&StorageConfig::default(), 1);
        setup_folder(&st);
        let clock = st.clock();
        let disk = st.disk();
        let beh = disk.fs_behavior(Path::new("/folder/.attn")).await.unwrap();
        let ignores = attn_ignores();
        let cancel = CancellationToken::new();

        st.user_mkdir(Path::new("/folder/sub")).unwrap();
        st.user_write(Path::new("/folder/sub/note.md"), b"hello world", false)
            .unwrap();
        // Ignored entries must not enter `paths`.
        st.user_write(Path::new("/folder/sub/.DS_Store"), b"junk", false)
            .unwrap();
        st.user_write(Path::new("/folder/sub/.note.tmp.99"), b"tmp", false)
            .unwrap();
        st.user_write(Path::new("/folder/sub/.seed-transfer-1"), b"tr", false)
            .unwrap();
        // `.tmp.foo` has only one leading dot and MUST be synced.
        st.user_write(Path::new("/folder/sub/.tmp.foo"), b"real", false)
            .unwrap();
        st.user_mkdir(Path::new("/folder/build/out")).unwrap();
        st.user_write(Path::new("/folder/build/out/a.o"), b"obj", false)
            .unwrap();
        // Conflict copies (both Rust and Go-era formats).
        st.user_write(
            Path::new("/folder/sub/note.sync-conflict-mac-11223344.md"),
            b"alt1",
            false,
        )
        .unwrap();
        st.user_write(
            Path::new("/folder/sub/note.sync-conflict-20260101-120000-ABCDEFG.md"),
            b"alt2",
            false,
        )
        .unwrap();
        disk.make_symlink(Path::new("note.md"), Path::new("/folder/sub/link"))
            .await
            .unwrap();
        disk.sync_dir(Path::new("/folder/sub")).await.unwrap();

        // Advance past the 1s racy window so initial scan records `racy = false`.
        advance_clock(&clock, RACY_WINDOW + Duration::from_secs(2)).await;

        let store = Store::open(
            Path::new(DB_PATH),
            disk.db_backend(),
            Role::Home,
            cancel.clone(),
        )
        .await
        .unwrap();
        let opts = ScanOptions {
            deletes: &BTreeSet::new(),
            root_id: None,
            follow: None,
            root: Path::new(FOLDER),
            marker_abs: Path::new(MARKER),
            fs_behavior: beh,
            ignores: &ignores,
            cancel: &cancel,
        };

        let r1 = scan_full(&disk, &clock, &store, &opts).await.unwrap();
        assert_eq!(r1.hashed_files, 4);
        assert_eq!(r1.deletes, 0);
        assert!(r1.name_errors.is_empty());
        assert!(r1.unreadable_paths.is_empty());
        assert_eq!(r1.counter, 1);

        let conflicts = store.list_conflicts().await.unwrap();
        assert_eq!(conflicts.len(), 2);
        for (_, orig) in &conflicts {
            assert_eq!(orig.as_ref().map(NfcPath::as_str), Some("sub/note.md"));
        }

        // Second scan on unchanged tree: ZERO files hashed, ZERO DB writes!
        let r2 = scan_full(&disk, &clock, &store, &opts).await.unwrap();
        assert_eq!(r2.hashed_files, 0);
        assert_eq!(r2.upserts, 0);
        assert_eq!(r2.deletes, 0);
        assert_eq!(r2.counter, 1);

        // Overwrite `sub/note.md` in-place with SAME length and RESTORE its old
        // mtime (simulating `tar`/`git`/editor restoring mtime). Because POSIX
        // `utimensat` advances `ctime`, the scanner MUST detect and re-hash it!
        let old_row = store
            .get_path(&NfcPath::parse("sub/note.md").unwrap())
            .await
            .unwrap()
            .unwrap();
        assert!(!old_row.racy);
        advance_clock(&clock, Duration::from_secs(5)).await;
        st.user_write(Path::new("/folder/sub/note.md"), b"HELLO WORLD", false)
            .unwrap();
        st.user_set_mtime(Path::new("/folder/sub/note.md"), old_row.mtime)
            .unwrap();
        let after_meta = disk.lstat(Path::new("/folder/sub/note.md")).await.unwrap();
        assert_eq!(after_meta.mtime, old_row.mtime);
        assert_ne!(after_meta.ctime, old_row.ctime);
        assert_eq!(after_meta.len, old_row.size);

        advance_clock(&clock, RACY_WINDOW + Duration::from_secs(2)).await;
        let r3 = scan_full(&disk, &clock, &store, &opts).await.unwrap();
        assert_eq!(
            r3.hashed_files, 1,
            "ctime advance must trigger re-hash even when mtime/size/inode match"
        );
        assert_eq!(r3.counter, 2);
        let new_row = store
            .get_path(&NfcPath::parse("sub/note.md").unwrap())
            .await
            .unwrap()
            .unwrap();
        assert_ne!(new_row.kind, old_row.kind);

        store.close().await.unwrap();
    });
}

#[test]
fn scan_stored_racy_flag_survives_partial_scan_and_restart_and_clears_without_bumping_counter() {
    block_on(2, async {
        let st = Storage::new(&StorageConfig::default(), 2);
        setup_folder(&st);
        let clock = st.clock();
        let disk = st.disk();
        let beh = disk.fs_behavior(Path::new("/folder/.attn")).await.unwrap();
        let ignores = IgnoreList::empty();
        let cancel = CancellationToken::new();

        // Write `racy.txt` right now (within RACY_WINDOW of scan_start).
        st.user_write(Path::new("/folder/racy.txt"), b"aaaa", false)
            .unwrap();
        st.user_write(Path::new("/folder/other.txt"), b"xxxx", false)
            .unwrap();

        let store = Store::open(
            Path::new(DB_PATH),
            disk.db_backend(),
            Role::Home,
            cancel.clone(),
        )
        .await
        .unwrap();
        let opts = ScanOptions {
            deletes: &BTreeSet::new(),
            root_id: None,
            follow: None,
            root: Path::new(FOLDER),
            marker_abs: Path::new(MARKER),
            fs_behavior: beh,
            ignores: &ignores,
            cancel: &cancel,
        };

        let r1 = scan_full(&disk, &clock, &store, &opts).await.unwrap();
        assert_eq!(r1.counter, 1);
        let row1 = store
            .get_path(&NfcPath::parse("racy.txt").unwrap())
            .await
            .unwrap()
            .unwrap();
        assert!(
            row1.racy,
            "file modified within RACY_WINDOW must store racy=true"
        );

        // Same-tick overwrite in-place (same size, same inode, same mtime & ctime!).
        st.user_write(Path::new("/folder/racy.txt"), b"bbbb", false)
            .unwrap();

        // Advance time AND run an unrelated scoped scan of `other.txt`, then
        // close & reopen the Store (simulating restart).
        advance_clock(&clock, RACY_WINDOW + Duration::from_secs(5)).await;
        scan_scoped(
            &disk,
            &clock,
            &store,
            &opts,
            &[NfcPath::parse("other.txt").unwrap()],
        )
        .await
        .unwrap();
        store.close().await.unwrap();

        let store2 = Store::open(
            Path::new(DB_PATH),
            disk.db_backend(),
            Role::Home,
            cancel.clone(),
        )
        .await
        .unwrap();
        let r2 = scan_full(&disk, &clock, &store2, &opts).await.unwrap();
        assert_eq!(
            r2.hashed_files, 1,
            "stored racy=true must force re-hash of racy.txt across partial scan and restart"
        );
        let row2 = store2
            .get_path(&NfcPath::parse("racy.txt").unwrap())
            .await
            .unwrap()
            .unwrap();
        assert_ne!(row2.kind, row1.kind, "same-tick overwrite must be detected");
        assert!(
            !row2.racy,
            "racy must clear once timestamp is past RACY_WINDOW"
        );

        // Now verify clearing `racy = true -> false` when content did NOT change
        // does NOT bump `meta.counter`.
        st.user_write(Path::new("/folder/fresh.txt"), b"same", false)
            .unwrap();
        let r3 = scan_full(&disk, &clock, &store2, &opts).await.unwrap();
        let counter_after_add = r3.counter;
        assert!(
            store2
                .get_path(&NfcPath::parse("fresh.txt").unwrap())
                .await
                .unwrap()
                .unwrap()
                .racy
        );
        advance_clock(&clock, RACY_WINDOW + Duration::from_secs(5)).await;
        let r4 = scan_full(&disk, &clock, &store2, &opts).await.unwrap();
        assert_eq!(r4.hashed_files, 1);
        assert_eq!(
            r4.counter, counter_after_add,
            "clearing racy flag on unchanged content must not bump counter"
        );
        assert!(
            !store2
                .get_path(&NfcPath::parse("fresh.txt").unwrap())
                .await
                .unwrap()
                .unwrap()
                .racy
        );

        // One more scan: completely settled -> 0 hashed files, 0 writes.
        let r5 = scan_full(&disk, &clock, &store2, &opts).await.unwrap();
        assert_eq!(r5.hashed_files, 0);
        assert_eq!(r5.upserts, 0);
        store2.close().await.unwrap();
    });
}

#[test]
fn scan_handles_linux_nfc_normalization_collisions_and_unreadable_entries_without_deleting() {
    block_on(3, async {
        let st = Storage::new(&StorageConfig::default(), 3);
        setup_folder(&st);
        let clock = st.clock();
        let disk = st.disk();
        let beh = disk.fs_behavior(Path::new("/folder/.attn")).await.unwrap();
        let ignores = IgnoreList::empty();
        let cancel = CancellationToken::new();

        // 1. NFD file inside a read-only directory on Linux -> scanner lifts RO
        //    parent, renames NFD -> NFC, restores RO parent, and indexes NFC.
        st.user_mkdir(Path::new("/folder/ro")).unwrap();
        st.user_write(Path::new("/folder/ro/cafe\u{0301}.txt"), b"nfc-me", false)
            .unwrap();
        st.user_set_mode(Path::new("/folder/ro"), 0o555).unwrap();

        // 2. Existing baseline files that will later collide or become unreadable.
        st.user_write(Path::new("/folder/café.md"), b"nfc-orig", false)
            .unwrap();
        st.user_write(Path::new("/folder/Foo.txt"), b"upper", false)
            .unwrap();
        st.user_mkdir(Path::new("/folder/secret")).unwrap();
        st.user_write(Path::new("/folder/secret/inside.txt"), b"keep", false)
            .unwrap();
        st.user_write(Path::new("/folder/unreadable.txt"), b"priv", false)
            .unwrap();

        let store = Store::open(
            Path::new(DB_PATH),
            disk.db_backend(),
            Role::Home,
            cancel.clone(),
        )
        .await
        .unwrap();
        let opts = ScanOptions {
            deletes: &BTreeSet::new(),
            root_id: None,
            follow: None,
            root: Path::new(FOLDER),
            marker_abs: Path::new(MARKER),
            fs_behavior: beh,
            ignores: &ignores,
            cancel: &cancel,
        };

        let r1 = scan_full(&disk, &clock, &store, &opts).await.unwrap();
        assert!(r1.name_errors.is_empty());
        assert!(
            store
                .get_path(&NfcPath::parse("ro/café.txt").unwrap())
                .await
                .unwrap()
                .is_some()
        );
        // RO parent must be restored to non-writable.
        assert!(
            !disk
                .lstat(Path::new("/folder/ro"))
                .await
                .unwrap()
                .owner_writable
        );

        // Now introduce:
        // - NFD collision beside existing `café.md`
        // - Case collision `foo.txt` beside existing `Foo.txt`
        // - Unreadable file `unreadable.txt` (`0o000`) & unreadable dir `secret` (`0o000`)
        st.user_write(Path::new("/folder/cafe\u{0301}.md"), b"nfd-dup", false)
            .unwrap();
        st.user_write(Path::new("/folder/foo.txt"), b"lower", false)
            .unwrap();
        st.user_set_mode(Path::new("/folder/unreadable.txt"), 0o000)
            .unwrap();
        st.user_set_mode(Path::new("/folder/secret"), 0o000)
            .unwrap();

        let r2 = scan_full(&disk, &clock, &store, &opts).await.unwrap();
        assert!(
            r2.name_errors
                .iter()
                .any(|e| e.path == "café.md" && e.reason == NameErrorKind::NfcCollision),
            "{:?}",
            r2.name_errors
        );
        assert!(
            r2.name_errors
                .iter()
                .any(|e| e.path == "Foo.txt" && e.reason == NameErrorKind::CaseOrNormCollision),
            "{:?}",
            r2.name_errors
        );
        assert!(
            r2.name_errors
                .iter()
                .any(|e| e.path == "foo.txt" && e.reason == NameErrorKind::CaseOrNormCollision),
            "{:?}",
            r2.name_errors
        );
        assert!(
            r2.unreadable_paths
                .iter()
                .any(|p| p.as_str() == "unreadable.txt"),
            "{:?}",
            r2.unreadable_paths
        );
        assert!(
            r2.unreadable_paths.iter().any(|p| p.as_str() == "secret"),
            "{:?}",
            r2.unreadable_paths
        );
        assert_eq!(
            r2.deletes, 0,
            "collisions and unreadable paths must NEVER cause Pass-2 deletions"
        );
        assert!(
            store
                .get_path(&NfcPath::parse("café.md").unwrap())
                .await
                .unwrap()
                .is_some()
        );
        assert!(
            store
                .get_path(&NfcPath::parse("Foo.txt").unwrap())
                .await
                .unwrap()
                .is_some()
        );
        assert!(
            store
                .get_path(&NfcPath::parse("unreadable.txt").unwrap())
                .await
                .unwrap()
                .is_some()
        );
        assert!(
            store
                .get_path(&NfcPath::parse("secret/inside.txt").unwrap())
                .await
                .unwrap()
                .is_some()
        );

        store.close().await.unwrap();
    });
}

#[test]
fn scan_health_checks_block_mass_deletion_when_marker_or_root_missing() {
    block_on(4, async {
        let st = Storage::new(&StorageConfig::default(), 4);
        setup_folder(&st);
        let clock = st.clock();
        let disk = st.disk();
        let beh = disk.fs_behavior(Path::new("/folder/.attn")).await.unwrap();
        let ignores = IgnoreList::empty();
        let cancel = CancellationToken::new();

        st.user_write(Path::new("/folder/keep.txt"), b"important", false)
            .unwrap();
        let store = Store::open(
            Path::new(DB_PATH),
            disk.db_backend(),
            Role::Home,
            cancel.clone(),
        )
        .await
        .unwrap();
        let opts = ScanOptions {
            deletes: &BTreeSet::new(),
            root_id: None,
            follow: None,
            root: Path::new(FOLDER),
            marker_abs: Path::new(MARKER),
            fs_behavior: beh,
            ignores: &ignores,
            cancel: &cancel,
        };
        scan_full(&disk, &clock, &store, &opts).await.unwrap();

        // Remove the marker AND remove `keep.txt`: scanner MUST fail with
        // `MarkerMissing` and leave `keep.txt` untouched in SQLite.
        st.user_remove(Path::new(MARKER)).unwrap();
        st.user_remove(Path::new("/folder/keep.txt")).unwrap();
        let err = scan_full(&disk, &clock, &store, &opts).await.unwrap_err();
        assert!(matches!(err, ScanError::MarkerMissing(_)), "{err:?}");
        assert!(
            store
                .get_path(&NfcPath::parse("keep.txt").unwrap())
                .await
                .unwrap()
                .is_some(),
            "missing marker must never record deletions"
        );

        // Missing folder root -> `FolderMissing`.
        let missing_opts = ScanOptions {
            deletes: &BTreeSet::new(),
            root_id: None,
            follow: None,
            root: Path::new("/no-such-folder"),
            marker_abs: Path::new("/no-such-folder/.attn/marker"),
            fs_behavior: beh,
            ignores: &ignores,
            cancel: &cancel,
        };
        let err2 = scan_full(&disk, &clock, &store, &missing_opts)
            .await
            .unwrap_err();
        assert!(matches!(err2, ScanError::FolderMissing(_)), "{err2:?}");

        store.close().await.unwrap();
    });
}

#[test]
fn scan_scoped_ensures_ancestors_prunes_replaced_dirs_and_respects_apfs_spelling() {
    block_on(5, async {
        let cfg = StorageConfig {
            case_insensitive: true,
            normalization_insensitive: true,
            ..StorageConfig::default()
        };
        let st = Storage::new(&cfg, 5);
        setup_folder(&st);
        let clock = st.clock();
        let disk = st.disk();
        let beh = disk.fs_behavior(Path::new("/folder/.attn")).await.unwrap();
        assert!(!beh.case_sensitive && !beh.normalization_sensitive);
        let ignores = IgnoreList::empty();
        let cancel = CancellationToken::new();

        // On APFS, NFD file on disk is indexed under NFC without renaming on disk.
        st.user_mkdir(Path::new("/folder/Dir/Sub")).unwrap();
        st.user_write(Path::new("/folder/Dir/Sub/cafe\u{0301}.md"), b"v1", false)
            .unwrap();
        let store = Store::open(
            Path::new(DB_PATH),
            disk.db_backend(),
            Role::Home,
            cancel.clone(),
        )
        .await
        .unwrap();
        let opts = ScanOptions {
            deletes: &BTreeSet::new(),
            root_id: None,
            follow: None,
            root: Path::new(FOLDER),
            marker_abs: Path::new(MARKER),
            fs_behavior: beh,
            ignores: &ignores,
            cancel: &cancel,
        };

        // Scoped scan on the deep leaf must create ancestor Folder rows too.
        let r1 = scan_scoped(
            &disk,
            &clock,
            &store,
            &opts,
            &[NfcPath::parse("Dir/Sub/café.md").unwrap()],
        )
        .await
        .unwrap();
        assert_eq!(r1.hashed_files, 1);
        let names: Vec<String> = store
            .list_paths(None)
            .await
            .unwrap()
            .into_iter()
            .map(|r| r.path.into_string())
            .collect();
        assert_eq!(names, vec!["Dir", "Dir/Sub", "Dir/Sub/café.md"]);

        // Scoped scan on wrong casing `"dir/sub/café.md"` must NOT create a bogus row.
        scan_scoped(
            &disk,
            &clock,
            &store,
            &opts,
            &[NfcPath::parse("dir/sub/café.md").unwrap()],
        )
        .await
        .unwrap();
        assert!(
            store
                .get_path(&NfcPath::parse("dir/sub/café.md").unwrap())
                .await
                .unwrap()
                .is_none()
        );

        // Replace `Dir/Sub` directory with a regular file -> scoped scan on
        // `Dir/Sub` must prune its old child `Dir/Sub/café.md`.
        st.user_remove(Path::new("/folder/Dir/Sub/cafe\u{0301}.md"))
            .unwrap();
        disk.remove_empty_dir(Path::new("/folder/Dir/Sub"))
            .await
            .unwrap();
        st.user_write(Path::new("/folder/Dir/Sub"), b"now-a-file", false)
            .unwrap();
        let r2 = scan_scoped(
            &disk,
            &clock,
            &store,
            &opts,
            &[NfcPath::parse("Dir/Sub").unwrap()],
        )
        .await
        .unwrap();
        assert_eq!(r2.deletes, 1);
        assert!(
            store
                .get_path(&NfcPath::parse("Dir/Sub/café.md").unwrap())
                .await
                .unwrap()
                .is_none()
        );
        assert!(matches!(
            store
                .get_path(&NfcPath::parse("Dir/Sub").unwrap())
                .await
                .unwrap()
                .unwrap()
                .kind,
            EntryKind::File { .. }
        ));

        store.close().await.unwrap();
    });
}

#[test]
fn scan_crash_at_every_disk_write_and_db_write_failure_preserve_consistency() {
    // Exercises C421 for scan: crashes at EVERY disk write (both `lose_unsynced = true`
    // and `false`) during a scan that includes Linux NFD normalization + SQLite DB
    // commits, plus `FaultKind::Fail` on DB writes.
    for &lose_unsynced in &[false, true] {
        let mut writes_hit = 0u64;
        for after in 0u64.. {
            let mut hit_crash = false;
            block_on(100 + after, async {
                let st = Storage::new(&StorageConfig::default(), 100 + after);
                setup_folder(&st);
                st.user_write(Path::new("/folder/a.txt"), b"alpha", false)
                    .unwrap();
                st.user_write(Path::new("/folder/cafe\u{0301}.txt"), b"beta", false)
                    .unwrap();

                let clock = st.clock();
                let disk = st.disk();
                let beh = FsBehavior {
                    case_sensitive: true,
                    normalization_sensitive: true,
                };
                let ignores = IgnoreList::empty();
                let cancel = CancellationToken::new();

                let store = Store::open(
                    Path::new(DB_PATH),
                    disk.db_backend(),
                    Role::Home,
                    cancel.clone(),
                )
                .await
                .unwrap();

                st.arm(Fault {
                    after,
                    kind: FaultKind::CrashAfter { lose_unsynced },
                    under: None,
                });
                let opts = ScanOptions {
                    deletes: &BTreeSet::new(),
                    root_id: None,
                    follow: None,
                    root: Path::new(FOLDER),
                    marker_abs: Path::new(MARKER),
                    fs_behavior: beh,
                    ignores: &ignores,
                    cancel: &cancel,
                };
                let res = scan_full(&disk, &clock, &store, &opts).await;
                let crashed = st.fired().crashes > 0;
                st.disarm();

                if !crashed {
                    assert!(res.is_ok(), "unexpected error without crash: {res:?}");
                    store.close().await.unwrap();
                    return;
                }
                hit_crash = true;
                drop(store);

                // Restart, reopen, and rescan: DB MUST open cleanly and match disk!
                let disk2 = st.restart();
                let clock2 = st.clock();
                let store2 = Store::open(
                    Path::new(DB_PATH),
                    disk2.db_backend(),
                    Role::Home,
                    CancellationToken::new(),
                )
                .await
                .unwrap_or_else(|e| {
                    panic!(
                        "reopen failed after scan crash (after={after}, lose_unsynced={lose_unsynced}): {e:?}"
                    )
                });
                let cancel2 = CancellationToken::new();
                let opts2 = ScanOptions {
                    deletes: &BTreeSet::new(),
                    root_id: None,
                    follow: None,
                    root: Path::new(FOLDER),
                    marker_abs: Path::new(MARKER),
                    fs_behavior: beh,
                    ignores: &ignores,
                    cancel: &cancel2,
                };
                scan_full(&disk2, &clock2, &store2, &opts2).await.unwrap();
                let rows = store2.list_paths(None).await.unwrap();
                let paths: Vec<&str> = rows.iter().map(|r| r.path.as_str()).collect();
                assert_eq!(paths, vec!["a.txt", "café.txt"]);
                let tree = st.tree(Path::new(FOLDER), &[".attn"]);
                assert_eq!(tree.len(), 2);
                assert!(
                    matches!(tree.get("a.txt"), Some(Item::File { content, .. }) if content == b"alpha")
                );
                assert!(
                    matches!(tree.get("café.txt"), Some(Item::File { content, .. }) if content == b"beta")
                );
                store2.close().await.unwrap();
            });
            if !hit_crash {
                writes_hit = after;
                break;
            }
        }
        assert!(
            writes_hit >= 5,
            "expected multiple disk writes during scan (lose_unsynced={lose_unsynced}), got {writes_hit}"
        );
    }

    // DB write failure (`FaultKind::Fail` under `/data`) returns `ScanError::Store`
    // and poisons the store without corrupting prior state.
    block_on(200, async {
        let st = Storage::new(&StorageConfig::default(), 200);
        setup_folder(&st);
        st.user_write(Path::new("/folder/first.txt"), b"one", false)
            .unwrap();
        let clock = st.clock();
        let disk = st.disk();
        let beh = disk.fs_behavior(Path::new("/folder/.attn")).await.unwrap();
        let ignores = IgnoreList::empty();
        let cancel = CancellationToken::new();
        let store = Store::open(
            Path::new(DB_PATH),
            disk.db_backend(),
            Role::Home,
            cancel.clone(),
        )
        .await
        .unwrap();
        let opts = ScanOptions {
            deletes: &BTreeSet::new(),
            root_id: None,
            follow: None,
            root: Path::new(FOLDER),
            marker_abs: Path::new(MARKER),
            fs_behavior: beh,
            ignores: &ignores,
            cancel: &cancel,
        };
        scan_full(&disk, &clock, &store, &opts).await.unwrap();

        st.user_write(Path::new("/folder/second.txt"), b"two", false)
            .unwrap();
        st.arm(Fault {
            after: 0,
            kind: FaultKind::Fail,
            under: Some(PathBuf::from(DB_DIR)),
        });
        let err = scan_full(&disk, &clock, &store, &opts).await.unwrap_err();
        st.disarm();
        assert!(
            matches!(
                err,
                ScanError::Store(StoreError::Io(_) | StoreError::Sqlite(_))
            ),
            "{err:?}"
        );
        assert!(store.is_poisoned());
        store.close().await.unwrap();

        // Reopen and verify prior commit survived and rescan catches `second.txt`.
        let store2 = Store::open(
            Path::new(DB_PATH),
            disk.db_backend(),
            Role::Home,
            CancellationToken::new(),
        )
        .await
        .unwrap();
        assert!(
            store2
                .get_path(&NfcPath::parse("first.txt").unwrap())
                .await
                .unwrap()
                .is_some()
        );
        scan_full(&disk, &clock, &store2, &opts).await.unwrap();
        assert!(
            store2
                .get_path(&NfcPath::parse("second.txt").unwrap())
                .await
                .unwrap()
                .is_some()
        );
        store2.close().await.unwrap();
    });

    // Touch UNIX_EPOCH import check (pre-1970 mtime scan).
    block_on(201, async {
        let st = Storage::new(&StorageConfig::default(), 201);
        setup_folder(&st);
        let clock = st.clock();
        let disk = st.disk();
        let beh = disk.fs_behavior(Path::new("/folder/.attn")).await.unwrap();
        let ignores = IgnoreList::empty();
        let cancel = CancellationToken::new();
        let pre1970 = UNIX_EPOCH - Duration::from_secs(60);
        st.user_write(Path::new("/folder/old.txt"), b"ancient", false)
            .unwrap();
        st.user_set_mtime(Path::new("/folder/old.txt"), pre1970)
            .unwrap();
        advance_clock(&clock, RACY_WINDOW + Duration::from_secs(2)).await;

        let store = Store::open(
            Path::new(DB_PATH),
            disk.db_backend(),
            Role::Home,
            cancel.clone(),
        )
        .await
        .unwrap();
        let opts = ScanOptions {
            deletes: &BTreeSet::new(),
            root_id: None,
            follow: None,
            root: Path::new(FOLDER),
            marker_abs: Path::new(MARKER),
            fs_behavior: beh,
            ignores: &ignores,
            cancel: &cancel,
        };
        scan_full(&disk, &clock, &store, &opts).await.unwrap();
        let row = store
            .get_path(&NfcPath::parse("old.txt").unwrap())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(row.mtime, pre1970);
        assert!(!row.racy);
        store.close().await.unwrap();
    });
}

#[test]
fn scan_scoped_ignores_do_not_delete_live_ancestors_and_handles_collisions_and_case_rename() {
    // Regression test for P0 #1 (ignored scoped path deleting ancestor),
    // collapse_scopes segment ordering (`notes`, `notes.md`, `notes/page.md`),
    // scoped Linux NFD/collisions, APFS case-rename stale cleanup, `NotADirectory`
    // parent, and `0o000` unsearchable parent.
    block_on(300, async {
        let st = Storage::new(&StorageConfig::default(), 300);
        setup_folder(&st);
        let clock = st.clock();
        let disk = st.disk();
        let beh = disk.fs_behavior(Path::new("/folder/.attn")).await.unwrap();
        let ignores = attn_ignores();
        let cancel = CancellationToken::new();

        st.user_mkdir(Path::new("/folder/notes")).unwrap();
        st.user_write(Path::new("/folder/notes/page.md"), b"page", false)
            .unwrap();
        st.user_write(Path::new("/folder/notes.md"), b"top", false)
            .unwrap();
        st.user_mkdir(Path::new("/folder/locked")).unwrap();
        st.user_write(Path::new("/folder/locked/keep.txt"), b"keep", false)
            .unwrap();

        let store = Store::open(
            Path::new(DB_PATH),
            disk.db_backend(),
            Role::Home,
            cancel.clone(),
        )
        .await
        .unwrap();
        let opts = ScanOptions {
            deletes: &BTreeSet::new(),
            root_id: None,
            follow: None,
            root: Path::new(FOLDER),
            marker_abs: Path::new(MARKER),
            fs_behavior: beh,
            ignores: &ignores,
            cancel: &cancel,
        };

        // `collapse_scopes` with `notes`, `notes.md`, `notes/page.md` must collapse
        // `notes/page.md` under `notes` and still index `notes.md`.
        let r0 = scan_scoped(
            &disk,
            &clock,
            &store,
            &opts,
            &[
                NfcPath::parse("notes.md").unwrap(),
                NfcPath::parse("notes/page.md").unwrap(),
                NfcPath::parse("notes").unwrap(),
                NfcPath::parse("locked").unwrap(),
            ],
        )
        .await
        .unwrap();
        assert_eq!(r0.hashed_files, 3);
        assert!(
            store
                .get_path(&NfcPath::parse("notes").unwrap())
                .await
                .unwrap()
                .is_some()
        );
        assert!(
            store
                .get_path(&NfcPath::parse("notes.md").unwrap())
                .await
                .unwrap()
                .is_some()
        );
        assert!(
            store
                .get_path(&NfcPath::parse("notes/page.md").unwrap())
                .await
                .unwrap()
                .is_some()
        );

        // P0 #1: Scoped scan for an ignored child `notes/.DS_Store` MUST NOT
        // delete `notes` or `notes/page.md`!
        st.user_write(Path::new("/folder/notes/.DS_Store"), b"junk", false)
            .unwrap();
        let r_ign = scan_scoped(
            &disk,
            &clock,
            &store,
            &opts,
            &[NfcPath::parse("notes/.DS_Store").unwrap()],
        )
        .await
        .unwrap();
        assert_eq!(r_ign.deletes, 0);
        assert_eq!(r_ign.upserts, 0);
        assert!(
            store
                .get_path(&NfcPath::parse("notes").unwrap())
                .await
                .unwrap()
                .is_some()
        );
        assert!(
            store
                .get_path(&NfcPath::parse("notes/page.md").unwrap())
                .await
                .unwrap()
                .is_some()
        );

        // Scoped scan on Linux normalizes NFD, reports collisions, and rejects `.ATTN`.
        st.user_write(Path::new("/folder/notes/cafe\u{0301}.md"), b"nfd", false)
            .unwrap();
        st.user_write(Path::new("/folder/notes/Page.md"), b"case-dup", false)
            .unwrap();
        st.user_write(Path::new("/folder/.ATTN"), b"reserved", false)
            .unwrap();
        let r_linux = scan_scoped(
            &disk,
            &clock,
            &store,
            &opts,
            &[
                NfcPath::parse("notes/café.md").unwrap(),
                NfcPath::parse("notes/Page.md").unwrap(),
                NfcPath::parse(".ATTN").unwrap(),
            ],
        )
        .await
        .unwrap();
        assert!(
            store
                .get_path(&NfcPath::parse("notes/café.md").unwrap())
                .await
                .unwrap()
                .is_some(),
            "scoped scan must normalize NFD on Linux"
        );
        assert!(
            r_linux.name_errors.iter().any(
                |e| e.path == "notes/Page.md" && e.reason == NameErrorKind::CaseOrNormCollision
            ),
            "{:?}",
            r_linux.name_errors
        );
        assert!(
            r_linux
                .name_errors
                .iter()
                .any(|e| e.path == ".ATTN" && e.reason == NameErrorKind::CaseOrNormCollision),
            "{:?}",
            r_linux.name_errors
        );

        // `0o000` unsearchable parent dir: scoped scan of `locked/keep.txt`
        // reports unreadable and MUST NOT delete `locked/keep.txt`.
        st.user_set_mode(Path::new("/folder/locked"), 0o000)
            .unwrap();
        let r_locked = scan_scoped(
            &disk,
            &clock,
            &store,
            &opts,
            &[NfcPath::parse("locked/keep.txt").unwrap()],
        )
        .await
        .unwrap();
        assert!(
            !r_locked.unreadable_paths.is_empty(),
            "expected unreadable_paths for 0o000 parent"
        );
        assert_eq!(r_locked.deletes, 0);
        assert!(
            store
                .get_path(&NfcPath::parse("locked/keep.txt").unwrap())
                .await
                .unwrap()
                .is_some()
        );

        // Parent replaced by regular file (`NotADirectory`): scoped scan of a
        // child under it removes the stale child row without failing.
        st.user_set_mode(Path::new("/folder/locked"), 0o755)
            .unwrap();
        st.user_remove(Path::new("/folder/locked/keep.txt"))
            .unwrap();
        disk.remove_empty_dir(Path::new("/folder/locked"))
            .await
            .unwrap();
        st.user_write(Path::new("/folder/locked"), b"file-now", false)
            .unwrap();
        let r_notdir = scan_scoped(
            &disk,
            &clock,
            &store,
            &opts,
            &[NfcPath::parse("locked/keep.txt").unwrap()],
        )
        .await
        .unwrap();
        assert_eq!(r_notdir.deletes, 1);
        assert!(
            store
                .get_path(&NfcPath::parse("locked/keep.txt").unwrap())
                .await
                .unwrap()
                .is_none()
        );
        store.close().await.unwrap();
    });

    // APFS case-rename stale cleanup via `scan_scoped`: renaming `Old.txt` -> `old.txt`
    // and passing `old.txt` to `scan_scoped` must remove stale `Old.txt` and insert `old.txt`.
    block_on(301, async {
        let cfg = StorageConfig {
            case_insensitive: true,
            normalization_insensitive: true,
            ..StorageConfig::default()
        };
        let st = Storage::new(&cfg, 301);
        setup_folder(&st);
        let clock = st.clock();
        let disk = st.disk();
        let beh = disk.fs_behavior(Path::new("/folder/.attn")).await.unwrap();
        let ignores = IgnoreList::empty();
        let cancel = CancellationToken::new();

        st.user_write(Path::new("/folder/Old.txt"), b"body", false)
            .unwrap();
        let store = Store::open(
            Path::new(DB_PATH),
            disk.db_backend(),
            Role::Home,
            cancel.clone(),
        )
        .await
        .unwrap();
        let opts = ScanOptions {
            deletes: &BTreeSet::new(),
            root_id: None,
            follow: None,
            root: Path::new(FOLDER),
            marker_abs: Path::new(MARKER),
            fs_behavior: beh,
            ignores: &ignores,
            cancel: &cancel,
        };
        scan_full(&disk, &clock, &store, &opts).await.unwrap();
        assert!(
            store
                .get_path(&NfcPath::parse("Old.txt").unwrap())
                .await
                .unwrap()
                .is_some()
        );

        disk.rename_case(Path::new("/folder/Old.txt"), Path::new("/folder/old.txt"))
            .await
            .unwrap();
        let r = scan_scoped(
            &disk,
            &clock,
            &store,
            &opts,
            &[NfcPath::parse("old.txt").unwrap()],
        )
        .await
        .unwrap();
        assert_eq!(r.deletes, 1);
        assert_eq!(r.upserts, 1);
        assert!(
            store
                .get_path(&NfcPath::parse("Old.txt").unwrap())
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            store
                .get_path(&NfcPath::parse("old.txt").unwrap())
                .await
                .unwrap()
                .is_some()
        );
        store.close().await.unwrap();
    });
}

#[test]
fn scan_full_deletions_exec_bit_symlink_dir_invalid_name_cancel_and_multibatch_prefix_closure() {
    block_on(302, async {
        let st = Storage::new(&StorageConfig::default(), 302);
        setup_folder(&st);
        let clock = st.clock();
        let disk = st.disk();
        let beh = disk.fs_behavior(Path::new("/folder/.attn")).await.unwrap();
        let ignores = IgnoreList::empty();
        let cancel = CancellationToken::new();

        // Symlink to a directory MUST NOT be descended into.
        st.user_mkdir(Path::new("/folder/real_dir")).unwrap();
        st.user_write(Path::new("/folder/real_dir/inside.txt"), b"in", false)
            .unwrap();
        disk.make_symlink(Path::new("real_dir"), Path::new("/folder/dir_link"))
            .await
            .unwrap();
        // Executable bit test file.
        st.user_write(Path::new("/folder/run.sh"), b"#!/bin/sh\n", false)
            .unwrap();
        // >255-byte name -> `NameErrorKind::InvalidPath`.
        let too_long = "x".repeat(256);
        st.user_write(&Path::new("/folder").join(&too_long), b"long", false)
            .unwrap();
        // `.ATTN` on Linux -> `NameErrorKind::CaseOrNormCollision`.
        st.user_write(Path::new("/folder/.ATTN"), b"res", false)
            .unwrap();

        advance_clock(&clock, RACY_WINDOW + Duration::from_secs(2)).await;
        let store = Store::open(
            Path::new(DB_PATH),
            disk.db_backend(),
            Role::Home,
            cancel.clone(),
        )
        .await
        .unwrap();
        let opts = ScanOptions {
            deletes: &BTreeSet::new(),
            root_id: None,
            follow: None,
            root: Path::new(FOLDER),
            marker_abs: Path::new(MARKER),
            fs_behavior: beh,
            ignores: &ignores,
            cancel: &cancel,
        };

        let r1 = scan_full(&disk, &clock, &store, &opts).await.unwrap();
        assert!(
            r1.name_errors
                .iter()
                .any(|e| e.reason == NameErrorKind::InvalidPath),
            "{:?}",
            r1.name_errors
        );
        assert!(
            r1.name_errors
                .iter()
                .any(|e| e.path == ".ATTN" && e.reason == NameErrorKind::CaseOrNormCollision),
            "{:?}",
            r1.name_errors
        );
        assert!(
            store
                .get_path(&NfcPath::parse("dir_link/inside.txt").unwrap())
                .await
                .unwrap()
                .is_none(),
            "scanner must never descend through symlink to directory"
        );
        assert!(matches!(
            store
                .get_path(&NfcPath::parse("dir_link").unwrap())
                .await
                .unwrap()
                .unwrap()
                .kind,
            EntryKind::Symlink { ref target } if target == "real_dir"
        ));

        // Flip exec bit (`0o644` -> `0o755`): scanner must detect and update `exec = true`.
        advance_clock(&clock, Duration::from_secs(2)).await;
        st.user_set_mode(Path::new("/folder/run.sh"), 0o755)
            .unwrap();
        let r2 = scan_full(&disk, &clock, &store, &opts).await.unwrap();
        assert_eq!(r2.hashed_files, 1);
        assert!(matches!(
            store
                .get_path(&NfcPath::parse("run.sh").unwrap())
                .await
                .unwrap()
                .unwrap()
                .kind,
            EntryKind::File { exec: true, .. }
        ));

        // Normal file + directory deletions in `scan_full`.
        st.user_remove(Path::new("/folder/real_dir/inside.txt"))
            .unwrap();
        disk.remove_empty_dir(Path::new("/folder/real_dir"))
            .await
            .unwrap();
        let r3 = scan_full(&disk, &clock, &store, &opts).await.unwrap();
        assert_eq!(r3.deletes, 2);
        assert!(
            store
                .get_path(&NfcPath::parse("real_dir").unwrap())
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            store
                .get_path(&NfcPath::parse("real_dir/inside.txt").unwrap())
                .await
                .unwrap()
                .is_none()
        );

        // Multi-batch (> 512 rows) creates and deletes preserve `Tree` prefix-closure
        // across every batch boundary. Advance clock past RACY_WINDOW first so
        // `run.sh` settles during the setup scan and `r4` measures only the batch.
        advance_clock(&clock, RACY_WINDOW + Duration::from_secs(2)).await;
        st.user_mkdir(Path::new("/folder/batch_del")).unwrap();
        for i in 0..300usize {
            st.user_write(
                &PathBuf::from(format!("/folder/batch_del/f{i:03}.txt")),
                b"old",
                false,
            )
            .unwrap();
        }
        scan_full(&disk, &clock, &store, &opts).await.unwrap();

        // Remove all 300 old files + dir, and create 300 new files + dir (> 512 total ops).
        for i in 0..300usize {
            st.user_remove(&PathBuf::from(format!("/folder/batch_del/f{i:03}.txt")))
                .unwrap();
        }
        disk.remove_empty_dir(Path::new("/folder/batch_del"))
            .await
            .unwrap();
        st.user_mkdir(Path::new("/folder/batch_new")).unwrap();
        for i in 0..300usize {
            st.user_write(
                &PathBuf::from(format!("/folder/batch_new/n{i:03}.txt")),
                b"new",
                false,
            )
            .unwrap();
        }
        let r4 = scan_full(&disk, &clock, &store, &opts).await.unwrap();
        assert_eq!(r4.deletes, 301);
        assert_eq!(r4.upserts, 301);
        let rows = store.list_paths(None).await.unwrap();
        let tree_entries: Vec<(attnsync_kernel::RelPath, attnsync_kernel::Kind)> = rows
            .iter()
            .map(|r| {
                let p = attnsync_kernel::RelPath::parse(r.path.as_str()).unwrap();
                let e = match &r.kind {
                    EntryKind::File { hash, exec } => attnsync_kernel::Kind::File {
                        hash: attnsync_kernel::Hash(hash.0),
                        exec: *exec,
                    },
                    EntryKind::Folder => attnsync_kernel::Kind::Folder,
                    EntryKind::Symlink { target } => attnsync_kernel::Kind::Symlink {
                        target: target.clone(),
                    },
                };
                (p, e)
            })
            .collect();
        attnsync_kernel::Tree::from_entries(tree_entries)
            .expect("store paths must form a valid prefix-closed kernel Tree");

        // Pre-cancelled token returns `ScanError::Cancelled` cleanly.
        cancel.cancel();
        let cerr = scan_full(&disk, &clock, &store, &opts).await.unwrap_err();
        assert!(matches!(cerr, ScanError::Cancelled), "{cerr:?}");

        store.close().await.unwrap();
    });
}

#[test]
fn finding_1_newly_ignored_path_is_never_deleted_in_full_or_scoped_scan() {
    block_on(401, async {
        let st = Storage::new(&StorageConfig::default(), 401);
        setup_folder(&st);
        let clock = st.clock();
        let disk = st.disk();
        let beh = disk.fs_behavior(Path::new("/folder/.attn")).await.unwrap();
        let cancel = CancellationToken::new();

        st.user_mkdir(Path::new("/folder/logs")).unwrap();
        st.user_write(Path::new("/folder/logs/run.log"), b"precious", false)
            .unwrap();
        st.user_write(Path::new("/folder/logs/keep.txt"), b"keep", false)
            .unwrap();
        advance_clock(&clock, RACY_WINDOW + Duration::from_secs(2)).await;

        let store = Store::open(
            Path::new(DB_PATH),
            disk.db_backend(),
            Role::Home,
            cancel.clone(),
        )
        .await
        .unwrap();
        let empty = IgnoreList::empty();
        let opts_empty = ScanOptions {
            deletes: &BTreeSet::new(),
            root_id: None,
            follow: None,
            root: Path::new(FOLDER),
            marker_abs: Path::new(MARKER),
            fs_behavior: beh,
            ignores: &empty,
            cancel: &cancel,
        };
        let r1 = scan_full(&disk, &clock, &store, &opts_empty).await.unwrap();
        assert_eq!(r1.upserts, 3);

        // Now add `*.log` to ignores: neither `scan_full` nor `scan_scoped`
        // may delete `logs/run.log` from `paths` or bump `counter`, even when
        // the ignored file is removed from disk (tested for plain `*.log`,
        // rooted `/logs`, and slash `logs/run.log` patterns).
        for pattern in ["*.log", "/logs", "logs/run.log"] {
            let st_p = Storage::new(&StorageConfig::default(), 401);
            setup_folder(&st_p);
            let clock_p = st_p.clock();
            let disk_p = st_p.disk();
            let beh_p = disk_p
                .fs_behavior(Path::new("/folder/.attn"))
                .await
                .unwrap();
            st_p.user_mkdir(Path::new("/folder/logs")).unwrap();
            st_p.user_write(Path::new("/folder/logs/run.log"), b"precious", false)
                .unwrap();
            st_p.user_write(Path::new("/folder/logs/keep.txt"), b"keep", false)
                .unwrap();
            advance_clock(&clock_p, RACY_WINDOW + Duration::from_secs(2)).await;
            let store_p = Store::open(
                Path::new(DB_PATH),
                disk_p.db_backend(),
                Role::Home,
                cancel.clone(),
            )
            .await
            .unwrap();
            let opts_e = ScanOptions {
                deletes: &BTreeSet::new(),
                root_id: None,
                follow: None,
                root: Path::new(FOLDER),
                marker_abs: Path::new(MARKER),
                fs_behavior: beh_p,
                ignores: &empty,
                cancel: &cancel,
            };
            let r_init = scan_full(&disk_p, &clock_p, &store_p, &opts_e)
                .await
                .unwrap();

            // Remove the ignored file from disk, then scan with the ignore rule.
            st_p.user_remove(Path::new("/folder/logs/run.log")).unwrap();
            let ign_p = IgnoreList::new(vec![IgnoreRule::new(pattern, false)]);
            let opts_i = ScanOptions {
                deletes: &BTreeSet::new(),
                root_id: None,
                follow: None,
                root: Path::new(FOLDER),
                marker_abs: Path::new(MARKER),
                fs_behavior: beh_p,
                ignores: &ign_p,
                cancel: &cancel,
            };
            let r_full = scan_full(&disk_p, &clock_p, &store_p, &opts_i)
                .await
                .unwrap();
            assert_eq!(
                r_full.deletes, 0,
                "removed ignored file must not be deleted for pattern {pattern:?}"
            );
            assert_eq!(
                r_full.counter, r_init.counter,
                "counter must not bump for removed ignored file ({pattern:?})"
            );
            assert!(
                store_p
                    .get_path(&NfcPath::parse("logs/run.log").unwrap())
                    .await
                    .unwrap()
                    .is_some(),
                "row for ignored file must remain for pattern {pattern:?}"
            );
            let r_sc = scan_scoped(
                &disk_p,
                &clock_p,
                &store_p,
                &opts_i,
                &[NfcPath::parse("logs").unwrap()],
            )
            .await
            .unwrap();
            assert_eq!(
                r_sc.deletes, 0,
                "scoped scan must not delete removed ignored child ({pattern:?})"
            );
            store_p.close().await.unwrap();
        }

        let ign = IgnoreList::new(vec![IgnoreRule::new("*.log", false)]);
        let opts_ign = ScanOptions {
            deletes: &BTreeSet::new(),
            root_id: None,
            follow: None,
            root: Path::new(FOLDER),
            marker_abs: Path::new(MARKER),
            fs_behavior: beh,
            ignores: &ign,
            cancel: &cancel,
        };
        let r_full = scan_full(&disk, &clock, &store, &opts_ign).await.unwrap();
        assert_eq!(r_full.deletes, 0, "newly ignored file must not be deleted");
        assert_eq!(r_full.counter, r1.counter);
        assert!(
            store
                .get_path(&NfcPath::parse("logs/run.log").unwrap())
                .await
                .unwrap()
                .is_some()
        );

        let r_scoped = scan_scoped(
            &disk,
            &clock,
            &store,
            &opts_ign,
            &[NfcPath::parse("logs").unwrap()],
        )
        .await
        .unwrap();
        assert_eq!(
            r_scoped.deletes, 0,
            "scoped scan must not delete ignored child"
        );
        assert!(
            store
                .get_path(&NfcPath::parse("logs/run.log").unwrap())
                .await
                .unwrap()
                .is_some()
        );
        store.close().await.unwrap();
    });
}

#[test]
fn finding_2_scan_commits_large_rename_in_one_atomic_transaction() {
    block_on(402, async {
        let st = Storage::new(&StorageConfig::default(), 402);
        setup_folder(&st);
        let clock = st.clock();
        let disk = st.disk();
        let beh = disk.fs_behavior(Path::new("/folder/.attn")).await.unwrap();
        let ignores = IgnoreList::empty();
        let cancel = CancellationToken::new();

        st.user_mkdir(Path::new("/folder/many")).unwrap();
        for i in 0..800usize {
            st.user_write(&PathBuf::from(format!("/folder/many/f{i:04}")), b"x", false)
                .unwrap();
        }
        advance_clock(&clock, RACY_WINDOW + Duration::from_secs(2)).await;

        let store = Store::open(
            Path::new(DB_PATH),
            disk.db_backend(),
            Role::Home,
            cancel.clone(),
        )
        .await
        .unwrap();
        let opts = ScanOptions {
            deletes: &BTreeSet::new(),
            root_id: None,
            follow: None,
            root: Path::new(FOLDER),
            marker_abs: Path::new(MARKER),
            fs_behavior: beh,
            ignores: &ignores,
            cancel: &cancel,
        };
        let r0 = scan_full(&disk, &clock, &store, &opts).await.unwrap();
        let full_count = store.list_paths(None).await.unwrap().len();
        assert_eq!(full_count, 801);

        disk.rename_noreplace(Path::new("/folder/many"), Path::new("/folder/moved"))
            .await
            .unwrap();
        advance_clock(&clock, RACY_WINDOW + Duration::from_secs(2)).await;

        let done = std::cell::Cell::new(false);
        let mut saw_partial = false;
        let scan_fut = async {
            let r = scan_full(&disk, &clock, &store, &opts).await.unwrap();
            done.set(true);
            r
        };
        let reader_fut = async {
            while !done.get() {
                let (m, rows) = store.snapshot().await.unwrap();
                if rows.len() != full_count {
                    saw_partial = true;
                }
                assert!(
                    m.counter == r0.counter || m.counter == r0.counter + 1,
                    "counter jumped by more than 1 during single scan: {} -> {}",
                    r0.counter,
                    m.counter
                );
                tokio::task::yield_now().await;
            }
        };
        let (r1, ()) = tokio::join!(scan_fut, reader_fut);
        assert!(
            !saw_partial,
            "reader observed partial intermediate state during one scan commit"
        );
        assert_eq!(
            r1.counter,
            r0.counter + 1,
            "single scan commit must advance counter by exactly 1"
        );
        store.close().await.unwrap();
    });
}

#[test]
fn finding_9_collision_protects_all_existing_rows_matching_fold_key() {
    block_on(409, async {
        let st = Storage::new(&StorageConfig::default(), 409);
        setup_folder(&st);
        let clock = st.clock();
        let disk = st.disk();
        let beh = disk.fs_behavior(Path::new("/folder/.attn")).await.unwrap();
        let ignores = IgnoreList::empty();
        let cancel = CancellationToken::new();

        st.user_mkdir(Path::new("/folder/Notes")).unwrap();
        st.user_write(Path::new("/folder/Notes/a.md"), b"important", false)
            .unwrap();
        advance_clock(&clock, RACY_WINDOW + Duration::from_secs(2)).await;

        let store = Store::open(
            Path::new(DB_PATH),
            disk.db_backend(),
            Role::Home,
            cancel.clone(),
        )
        .await
        .unwrap();
        let opts = ScanOptions {
            deletes: &BTreeSet::new(),
            root_id: None,
            follow: None,
            root: Path::new(FOLDER),
            marker_abs: Path::new(MARKER),
            fs_behavior: beh,
            ignores: &ignores,
            cancel: &cancel,
        };
        scan_full(&disk, &clock, &store, &opts).await.unwrap();

        // Rename `Notes` -> `notes` AND create `NOTES` on Linux:
        // `notes` and `NOTES` collide on fold_key `"notes"`. Existing rows
        // `Notes` and `Notes/a.md` share that fold key and MUST be protected!
        disk.rename_noreplace(Path::new("/folder/Notes"), Path::new("/folder/notes"))
            .await
            .unwrap();
        st.user_mkdir(Path::new("/folder/NOTES")).unwrap();

        let r2 = scan_full(&disk, &clock, &store, &opts).await.unwrap();
        assert_eq!(
            r2.deletes, 0,
            "existing rows matching colliding fold_key must not be deleted"
        );
        assert!(
            store
                .get_path(&NfcPath::parse("Notes").unwrap())
                .await
                .unwrap()
                .is_some()
        );
        assert!(
            store
                .get_path(&NfcPath::parse("Notes/a.md").unwrap())
                .await
                .unwrap()
                .is_some()
        );
        store.close().await.unwrap();
    });
}

#[test]
fn finding_10_future_mtime_is_not_rehashed_on_subsequent_scans() {
    block_on(410, async {
        let st = Storage::new(&StorageConfig::default(), 410);
        setup_folder(&st);
        let clock = st.clock();
        let disk = st.disk();
        let beh = disk.fs_behavior(Path::new("/folder/.attn")).await.unwrap();
        let ignores = IgnoreList::empty();
        let cancel = CancellationToken::new();

        st.user_write(Path::new("/folder/future.bin"), b"future-data", false)
            .unwrap();
        let future = clock.now() + Duration::from_secs(3600 * 24 * 365);
        st.user_set_mtime(Path::new("/folder/future.bin"), future)
            .unwrap();
        advance_clock(&clock, RACY_WINDOW + Duration::from_secs(5)).await;

        let store = Store::open(
            Path::new(DB_PATH),
            disk.db_backend(),
            Role::Home,
            cancel.clone(),
        )
        .await
        .unwrap();
        let opts = ScanOptions {
            deletes: &BTreeSet::new(),
            root_id: None,
            follow: None,
            root: Path::new(FOLDER),
            marker_abs: Path::new(MARKER),
            fs_behavior: beh,
            ignores: &ignores,
            cancel: &cancel,
        };
        let r1 = scan_full(&disk, &clock, &store, &opts).await.unwrap();
        assert_eq!(r1.hashed_files, 1);
        let row = store
            .get_path(&NfcPath::parse("future.bin").unwrap())
            .await
            .unwrap()
            .unwrap();
        assert!(
            !row.racy,
            "future mtime with settled ctime must not be racy"
        );

        advance_clock(&clock, Duration::from_secs(60)).await;
        let r2 = scan_full(&disk, &clock, &store, &opts).await.unwrap();
        assert_eq!(
            r2.hashed_files, 0,
            "future mtime must not force re-hash on every scan"
        );
        store.close().await.unwrap();
    });
}

#[test]
fn finding_11_single_file_io_error_during_hash_reports_unreadable_and_keeps_row() {
    use attnsync_disk::{DiskFile, Meta, Space};
    use std::io;

    #[derive(Clone)]
    struct FailOneFileDisk {
        inner: attnsync_sim::MemDisk,
        bad_path: PathBuf,
    }

    struct FailReadFile;
    impl DiskFile for FailReadFile {
        async fn read_at(&mut self, _offset: u64, _len: usize) -> io::Result<Vec<u8>> {
            Err(io::Error::other("simulated EIO on bad sector"))
        }
        async fn write_at(&mut self, _offset: u64, _buf: &[u8]) -> io::Result<()> {
            unreachable!()
        }
        async fn set_len(&mut self, _len: u64) -> io::Result<()> {
            unreachable!()
        }
        async fn sync(&mut self) -> io::Result<()> {
            unreachable!()
        }
        async fn meta(&mut self) -> io::Result<Meta> {
            Ok(Meta {
                file_type: attnsync_disk::FileType::File,
                len: 10,
                mtime: UNIX_EPOCH,
                ctime: UNIX_EPOCH,
                inode: 1,
                device: 1,
                exec: false,
                owner_writable: true,
                mode: 0o644,
            })
        }
    }

    enum MaybeFailFile {
        Ok(attnsync_sim::MemFile),
        Fail(FailReadFile),
    }
    impl DiskFile for MaybeFailFile {
        async fn read_at(&mut self, offset: u64, len: usize) -> io::Result<Vec<u8>> {
            match self {
                Self::Ok(f) => f.read_at(offset, len).await,
                Self::Fail(f) => f.read_at(offset, len).await,
            }
        }
        async fn write_at(&mut self, offset: u64, buf: &[u8]) -> io::Result<()> {
            match self {
                Self::Ok(f) => f.write_at(offset, buf).await,
                Self::Fail(f) => f.write_at(offset, buf).await,
            }
        }
        async fn set_len(&mut self, len: u64) -> io::Result<()> {
            match self {
                Self::Ok(f) => f.set_len(len).await,
                Self::Fail(f) => f.set_len(len).await,
            }
        }
        async fn sync(&mut self) -> io::Result<()> {
            match self {
                Self::Ok(f) => f.sync().await,
                Self::Fail(f) => f.sync().await,
            }
        }
        async fn meta(&mut self) -> io::Result<Meta> {
            match self {
                Self::Ok(f) => f.meta().await,
                Self::Fail(f) => f.meta().await,
            }
        }
    }

    impl Disk for FailOneFileDisk {
        type File = MaybeFailFile;
        type Watch = attnsync_sim::MemWatch;
        async fn resolve_root(&self, path: &Path) -> io::Result<PathBuf> {
            self.inner.resolve_root(path).await
        }
        async fn open(&self, path: &Path) -> io::Result<Self::File> {
            if path == self.bad_path {
                Ok(MaybeFailFile::Fail(FailReadFile))
            } else {
                self.inner.open(path).await.map(MaybeFailFile::Ok)
            }
        }
        async fn open_rw(&self, path: &Path) -> io::Result<Self::File> {
            self.inner.open_rw(path).await.map(MaybeFailFile::Ok)
        }
        async fn create_new(&self, path: &Path) -> io::Result<Self::File> {
            self.inner.create_new(path).await.map(MaybeFailFile::Ok)
        }
        async fn lstat(&self, path: &Path) -> io::Result<Meta> {
            self.inner.lstat(path).await
        }
        async fn read_dir(&self, path: &Path) -> io::Result<Vec<attnsync_disk::DirEntry>> {
            self.inner.read_dir(path).await
        }
        async fn read_link(&self, path: &Path) -> io::Result<PathBuf> {
            self.inner.read_link(path).await
        }
        async fn make_dir(&self, path: &Path) -> io::Result<()> {
            self.inner.make_dir(path).await
        }
        async fn make_symlink(&self, target: &Path, path: &Path) -> io::Result<()> {
            self.inner.make_symlink(target, path).await
        }
        async fn set_mode(&self, path: &Path, mode: u32) -> io::Result<()> {
            self.inner.set_mode(path, mode).await
        }
        async fn set_mtime(&self, path: &Path, mtime: std::time::SystemTime) -> io::Result<()> {
            self.inner.set_mtime(path, mtime).await
        }
        async fn set_writable(&self, path: &Path, writable: bool) -> io::Result<()> {
            self.inner.set_writable(path, writable).await
        }
        async fn swap(&self, a: &Path, b: &Path) -> io::Result<()> {
            self.inner.swap(a, b).await
        }
        async fn rename_noreplace(&self, from: &Path, to: &Path) -> io::Result<()> {
            self.inner.rename_noreplace(from, to).await
        }
        async fn rename_case(&self, from: &Path, to: &Path) -> io::Result<()> {
            self.inner.rename_case(from, to).await
        }
        async fn remove_file(&self, path: &Path) -> io::Result<()> {
            self.inner.remove_file(path).await
        }
        async fn remove_empty_dir(&self, path: &Path) -> io::Result<()> {
            self.inner.remove_empty_dir(path).await
        }
        async fn sync_dir(&self, path: &Path) -> io::Result<()> {
            self.inner.sync_dir(path).await
        }
        async fn free_space(&self, path: &Path) -> io::Result<Space> {
            self.inner.free_space(path).await
        }
        async fn fs_behavior(&self, probe_dir: &Path) -> io::Result<FsBehavior> {
            self.inner.fs_behavior(probe_dir).await
        }
        async fn exact_name(&self, path: &Path) -> io::Result<std::ffi::OsString> {
            self.inner.exact_name(path).await
        }
        async fn watch(&self, root: &Path) -> io::Result<Self::Watch> {
            self.inner.watch(root).await
        }
        fn db_backend(&self) -> attnsync_store::DbBackend {
            self.inner.db_backend()
        }
    }

    block_on(411, async {
        let st = Storage::new(&StorageConfig::default(), 411);
        setup_folder(&st);
        let clock = st.clock();
        let disk = st.disk();
        let beh = disk.fs_behavior(Path::new("/folder/.attn")).await.unwrap();
        let ignores = IgnoreList::empty();
        let cancel = CancellationToken::new();

        st.user_write(Path::new("/folder/bad.txt"), b"v1", false)
            .unwrap();
        st.user_write(Path::new("/folder/good.txt"), b"ok1", false)
            .unwrap();
        advance_clock(&clock, RACY_WINDOW + Duration::from_secs(2)).await;

        let store = Store::open(
            Path::new(DB_PATH),
            disk.db_backend(),
            Role::Home,
            cancel.clone(),
        )
        .await
        .unwrap();
        let opts = ScanOptions {
            deletes: &BTreeSet::new(),
            root_id: None,
            follow: None,
            root: Path::new(FOLDER),
            marker_abs: Path::new(MARKER),
            fs_behavior: beh,
            ignores: &ignores,
            cancel: &cancel,
        };
        scan_full(&disk, &clock, &store, &opts).await.unwrap();

        // Modify both files, and inject EIO when hashing `bad.txt`.
        st.user_write(Path::new("/folder/bad.txt"), b"v2-bad", false)
            .unwrap();
        st.user_write(Path::new("/folder/good.txt"), b"ok2-updated", false)
            .unwrap();
        let flaky_disk = FailOneFileDisk {
            inner: disk.clone(),
            bad_path: PathBuf::from("/folder/bad.txt"),
        };
        let r2 = scan_full(&flaky_disk, &clock, &store, &opts)
            .await
            .expect("single-file EIO during hash must not abort scan");
        assert!(
            r2.unreadable_paths.iter().any(|p| p.as_str() == "bad.txt"),
            "expected bad.txt in unreadable_paths: {:?}",
            r2.unreadable_paths
        );
        assert_eq!(r2.deletes, 0);
        assert!(
            store
                .get_path(&NfcPath::parse("bad.txt").unwrap())
                .await
                .unwrap()
                .is_some(),
            "existing row for EIO file must be preserved"
        );
        assert_eq!(
            store
                .get_path(&NfcPath::parse("good.txt").unwrap())
                .await
                .unwrap()
                .unwrap()
                .size,
            b"ok2-updated".len() as u64,
            "sibling file must still be indexed"
        );
        store.close().await.unwrap();
    });
}

#[test]
fn finding_12_reappeared_file_before_commit_drops_delete() {
    // Editor deletes `z.md` before Pass 1 reaches it, then rewrites `z.md`
    // while Pass 1 is still busy hashing other files (before commit). Because
    // commit_scan re-checks the topmost path of each deleted subtree via lstat,
    // the transient delete MUST be dropped.
    block_on(412, async {
        let st = Storage::new(&StorageConfig::default(), 412);
        setup_folder(&st);
        let clock = st.clock();
        let disk = st.disk();
        let beh = disk.fs_behavior(Path::new("/folder/.attn")).await.unwrap();
        let ignores = IgnoreList::empty();
        let cancel = CancellationToken::new();

        st.user_write(Path::new("/folder/z.md"), b"orig", false)
            .unwrap();
        for i in 0..40usize {
            st.user_write(
                &PathBuf::from(format!("/folder/a{i:02}.txt")),
                b"payload",
                false,
            )
            .unwrap();
        }
        advance_clock(&clock, RACY_WINDOW + Duration::from_secs(2)).await;

        let store = Store::open(
            Path::new(DB_PATH),
            disk.db_backend(),
            Role::Home,
            cancel.clone(),
        )
        .await
        .unwrap();
        let opts = ScanOptions {
            deletes: &BTreeSet::new(),
            root_id: None,
            follow: None,
            root: Path::new(FOLDER),
            marker_abs: Path::new(MARKER),
            fs_behavior: beh,
            ignores: &ignores,
            cancel: &cancel,
        };
        scan_full(&disk, &clock, &store, &opts).await.unwrap();

        // Remove `z.md` and modify `a00..a39` so Pass 1 hashes them.
        st.user_remove(Path::new("/folder/z.md")).unwrap();
        for i in 0..40usize {
            st.user_write(
                &PathBuf::from(format!("/folder/a{i:02}.txt")),
                b"changed-payload",
                false,
            )
            .unwrap();
        }

        // Recreate `z.md` shortly after scan starts (after root `read_dir` has
        // already omitted `z.md`, before commit_scan runs).
        let st2 = st.clone();
        let c2 = clock.clone();
        let rewriter = async move {
            advance_clock(&c2, Duration::from_millis(5)).await;
            st2.user_write(Path::new("/folder/z.md"), b"rewritten", false)
                .unwrap();
        };
        let (r, ()) = tokio::join!(scan_full(&disk, &clock, &store, &opts), rewriter);
        let r = r.unwrap();
        assert_eq!(
            r.deletes, 0,
            "reappeared file must not be committed as deleted"
        );
        assert!(
            store
                .get_path(&NfcPath::parse("z.md").unwrap())
                .await
                .unwrap()
                .is_some(),
            "z.md row must stay in store when recreated before commit"
        );
        store.close().await.unwrap();
    });
}
