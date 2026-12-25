#![expect(
    clippy::disallowed_methods,
    reason = "real-disk Store integration tests use tokio::test, threads, and inspect fixture files"
)]

use std::path::{Path, PathBuf};
use std::sync::{Arc, Barrier};
use std::time::{Duration, UNIX_EPOCH};

use attnsync_store::{
    AgreedBatch, AgreedRow, AgreedStamp, AgreedTermMode, DbBackend, EntryKind, Hash,
    IntentCompletion, IntentOp, NewIntent, NfcPath, NotedOffer, OfferedChange, PathRow, Role,
    Store, StoreError, Written, read_copy,
};
use rusqlite::Connection;
use tempfile::TempDir;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

/// Canonicalizes `TempDir` once (matching `Disk::resolve_root`) so macOS's
/// `/var -> /private/var` symlink never trips `SQLITE_OPEN_NOFOLLOW`.
fn temp_root() -> (TempDir, PathBuf) {
    let tmp = TempDir::new().unwrap();
    let canon = std::fs::canonicalize(tmp.path()).unwrap();
    (tmp, canon)
}

fn hash_byte(b: u8) -> Hash {
    Hash([b; 32])
}

fn sample_file(path: &str, h: u8, exec: bool, size: u64, mtime: std::time::SystemTime) -> PathRow {
    PathRow {
        path: NfcPath::parse(path).unwrap(),
        kind: EntryKind::File {
            hash: hash_byte(h),
            exec,
        },
        size,
        mtime,
        ctime: mtime,
        racy: false,
        inode: 0x8000_0000_0000_0000 | u64::from(h), // exercises high-bit inode bitcast
        device: 0xF000_0000_0000_0000 | u64::from(h),
        is_conflict: false,
        original: None,
    }
}

async fn poll_once_drop<F: std::future::Future>(f: F) -> bool {
    tokio::select! {
        biased;
        _ = f => true,
        () = std::future::ready(()) => false,
    }
}

fn folder(path: &str) -> AgreedRow {
    AgreedRow {
        path: NfcPath::parse(path).unwrap(),
        kind: EntryKind::Folder,
    }
}

/// One offer of each kind.
fn sample_offers() -> Vec<NotedOffer> {
    let path = |path| NfcPath::parse(path).unwrap();
    let link = AgreedRow {
        path: path("notes/latest"),
        kind: EntryKind::Symlink {
            target: "café.md".into(),
        },
    };
    let renamed = OfferedChange::RenameCase {
        from: path("notes/readme"),
        to: path("notes/README"),
    };
    vec![
        NotedOffer {
            op_id: 9,
            change: OfferedChange::Put(link),
        },
        NotedOffer {
            op_id: 4,
            change: OfferedChange::Delete(path("notes/café.md")),
        },
        NotedOffer {
            op_id: i64::MAX as u64,
            change: renamed,
        },
    ]
}

async fn populate_fixture(db_path: &Path) {
    let cancel = CancellationToken::new();
    let store = Store::open(db_path, DbBackend::Native, Role::Home, cancel)
        .await
        .expect("open fixture store");
    store.set_folder_id("folder-one").await.unwrap();

    store.begin_term("term-zero".into(), None).await.unwrap();

    let pre_1970 = UNIX_EPOCH - Duration::new(0, 500_000_000);
    let post_2025 = UNIX_EPOCH + Duration::new(1_735_689_600, 123_456_789);

    let mut file_row = sample_file("notes/café.md", 0x11, true, 128, pre_1970);
    file_row.ctime = post_2025;
    file_row.racy = true;
    let dir_row = PathRow {
        path: NfcPath::parse("notes").unwrap(),
        kind: EntryKind::Folder,
        size: 0,
        mtime: post_2025,
        ctime: post_2025,
        racy: false,
        inode: 101,
        device: 7,
        is_conflict: false,
        original: None,
    };
    let link_row = PathRow {
        path: NfcPath::parse("notes/latest").unwrap(),
        kind: EntryKind::Symlink {
            target: "café.md".into(),
        },
        size: 0,
        mtime: post_2025,
        ctime: post_2025,
        racy: false,
        inode: 102,
        device: 7,
        is_conflict: false,
        original: None,
    };
    let conflict_row = PathRow {
        path: NfcPath::parse("notes/café.sync-conflict-mac-11111111.md").unwrap(),
        kind: EntryKind::File {
            hash: hash_byte(0x22),
            exec: false,
        },
        size: 64,
        mtime: post_2025,
        ctime: post_2025,
        racy: false,
        inode: 103,
        device: 7,
        is_conflict: true,
        original: Some(NfcPath::parse("notes/café.md").unwrap()),
    };

    let c = store
        .apply_scan_batch(
            vec![dir_row, file_row, link_row, conflict_row],
            vec![],
            true,
        )
        .await
        .unwrap();
    assert_eq!(c, 1);
    store.begin_term("term-alpha".into(), None).await.unwrap();

    store
        .switch_agreed_term("term-alpha".into(), 0, AgreedTermMode::DiscardRows)
        .await
        .unwrap();
    store
        .record_agreed_batch(AgreedBatch {
            upserts: vec![
                folder("notes"),
                AgreedRow {
                    path: NfcPath::parse("notes/café.md").unwrap(),
                    kind: EntryKind::File {
                        hash: hash_byte(0x11),
                        exec: true,
                    },
                },
            ],
            deletes: vec![],
            stamp: AgreedStamp {
                term: "term-alpha".into(),
                counter: 1,
            },
        })
        .await
        .unwrap();
    store.note_offers(sample_offers()).await.unwrap();

    // Complete one intent to seed the `accepted` table, then insert one live
    // pending intent (at most one pending intent per folder) so all tables
    // in the fixture have representative rows.
    let done_id = store
        .insert_intent(NewIntent {
            written: None,
            op: IntentOp::Create,
            path: NfcPath::parse("notes/added.txt").unwrap(),
            to_path: None,
            agreed_from: None,
            stage_path: "stage-done".into(),
            stage_inode: 555,
            parent_was_ro: false,
            target_was_ro: false,
            expected: None,
            new_entry: Some(EntryKind::File {
                hash: hash_byte(0x33),
                exec: false,
            }),
            agreed_stamp: None,
            accepted: Some(("outpost-a".into(), 7)),
            bump_counter: false,
            original: None,
        })
        .await
        .unwrap();
    store
        .complete_intent(
            done_id,
            IntentCompletion {
                accepted_keep_last: 10,
                ..IntentCompletion::default()
            },
        )
        .await
        .unwrap();

    store
        .insert_intent(NewIntent {
            written: Some(Written {
                size: 12,
                mtime: UNIX_EPOCH + Duration::new(1_800_000_000, 7),
            }),
            op: IntentOp::Replace,
            path: NfcPath::parse("notes/café.md").unwrap(),
            to_path: None,
            agreed_from: None,
            stage_path: "stage-pending".into(),
            stage_inode: 0x9000_0000_0000_0001,
            parent_was_ro: true,
            target_was_ro: false,
            expected: Some(EntryKind::File {
                hash: hash_byte(0x11),
                exec: true,
            }),
            new_entry: Some(EntryKind::File {
                hash: hash_byte(0x44),
                exec: false,
            }),
            agreed_stamp: Some(AgreedStamp {
                term: "term-alpha".into(),
                counter: 2,
            }),
            accepted: Some(("outpost-a".into(), 8)),
            bump_counter: true,
            original: None,
        })
        .await
        .unwrap();

    store.close().await.unwrap();
}

#[tokio::test]
#[ignore = "run once manually to regenerate tests/fixtures/schema_v1.db"]
async fn generate_schema_v1_fixture() {
    let fixture_dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures");
    std::fs::create_dir_all(&fixture_dir).unwrap();
    let dst = fixture_dir.join("schema_v1.db");
    let _ = std::fs::remove_file(&dst);
    populate_fixture(&dst).await;
    let _ = std::fs::remove_file(fixture_dir.join("schema_v1.db-wal"));
    let _ = std::fs::remove_file(fixture_dir.join("schema_v1.db-shm"));
}

#[tokio::test]
async fn opens_committed_schema_v1_fixture_and_reads_all_tables() {
    let (_tmp, root) = temp_root();
    let fixture_src = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/schema_v1.db");
    let db_path = root.join("schema_v1.db");
    std::fs::copy(&fixture_src, &db_path).expect("schema_v1.db fixture must exist");

    // Passing Role::Outpost must NOT overwrite the existing DB's Role::Home.
    let store = Store::open(
        &db_path,
        DbBackend::Native,
        Role::Outpost,
        CancellationToken::new(),
    )
    .await
    .expect("open schema_v1 fixture");

    let id = store.folder_id().await.unwrap();
    assert_eq!(id.as_deref(), Some("folder-one"));
    let other = store.set_folder_id("folder-two").await.unwrap_err();
    assert!(matches!(other, StoreError::InvalidArgument(_)), "{other}");
    store.set_folder_id("folder-one").await.unwrap();

    let (meta, paths) = store.snapshot().await.unwrap();
    assert_eq!(meta.role, Role::Home);
    assert_eq!(meta.term, "term-alpha");
    assert_eq!(meta.counter, 1);
    assert!(store.trusts("term-zero", 1).await.unwrap());
    assert!(!store.trusts("term-zero", 2).await.unwrap());
    assert_eq!(meta.agreed_term, "term-alpha");
    assert_eq!(meta.agreed_counter, 1);

    assert_eq!(paths.len(), 4);
    assert_eq!(paths[0].path.as_str(), "notes");
    assert_eq!(paths[0].kind, EntryKind::Folder);
    assert_eq!(paths[1].path.as_str(), "notes/café.md");
    assert_eq!(
        paths[1].kind,
        EntryKind::File {
            hash: hash_byte(0x11),
            exec: true,
        }
    );
    assert_eq!(paths[1].mtime, UNIX_EPOCH - Duration::new(0, 500_000_000));
    assert_eq!(
        paths[1].ctime,
        UNIX_EPOCH + Duration::new(1_735_689_600, 123_456_789)
    );
    assert!(paths[1].racy);
    assert_eq!(paths[1].inode, 0x8000_0000_0000_0011);
    assert_eq!(paths[1].device, 0xF000_0000_0000_0011);

    assert_eq!(
        paths[2].path.as_str(),
        "notes/café.sync-conflict-mac-11111111.md"
    );
    assert!(paths[2].is_conflict);
    assert_eq!(
        paths[2].original.as_ref().map(NfcPath::as_str),
        Some("notes/café.md")
    );
    assert_eq!(paths[3].path.as_str(), "notes/latest");
    assert_eq!(
        paths[3].kind,
        EntryKind::Symlink {
            target: "café.md".into(),
        }
    );

    let (full_meta, full_paths, agreed) = store.full_snapshot().await.unwrap();
    assert_eq!(full_meta, meta);
    assert_eq!(full_paths, paths);
    assert_eq!(agreed.len(), 2);
    assert_eq!(agreed[0], folder("notes"));
    assert_eq!(agreed[1].path.as_str(), "notes/café.md");
    assert_eq!(store.list_offers().await.unwrap(), sample_offers());

    let intents = store.list_intents().await.unwrap();
    assert_eq!(intents.len(), 1);
    assert_eq!(intents[0].op, IntentOp::Replace);
    assert_eq!(intents[0].to_path, None);
    assert_eq!(intents[0].agreed_from, None);
    assert_eq!(intents[0].stage_path, "stage-pending");
    assert_eq!(intents[0].stage_inode, 0x9000_0000_0000_0001);
    let written = Written {
        size: 12,
        mtime: UNIX_EPOCH + Duration::new(1_800_000_000, 7),
    };
    assert_eq!(intents[0].written, Some(written));
    assert!(intents[0].parent_was_ro);
    assert!(!intents[0].target_was_ro);
    assert_eq!(
        intents[0].agreed_stamp,
        Some(AgreedStamp {
            term: "term-alpha".into(),
            counter: 2,
        })
    );
    assert_eq!(intents[0].accepted, Some(("outpost-a".into(), 8)));
    assert!(intents[0].bump_counter);

    let accepted = store.list_accepted("outpost-a", &[7, 99]).await.unwrap();
    assert_eq!(accepted.len(), 1);
    assert_eq!(accepted[0].op_id, 7);
    assert_eq!(accepted[0].path.as_str(), "notes/added.txt");

    store.close().await.unwrap();
}

#[tokio::test]
async fn unsupported_and_foreign_databases_fail_without_modifying_or_deleting() {
    let (_tmp, root) = temp_root();

    // 1. Future schema version (user_version = 99).
    let future_db = root.join("future.db");
    {
        let conn = rusqlite::Connection::open(&future_db).unwrap();
        conn.pragma_update(None, "user_version", 99u32).unwrap();
    }
    let before = std::fs::read(&future_db).unwrap();
    let err = Store::open(
        &future_db,
        DbBackend::Native,
        Role::Home,
        CancellationToken::new(),
    )
    .await
    .err()
    .expect("must reject future schema");
    assert!(matches!(err, StoreError::UnsupportedSchema(99)), "{err:?}");
    assert_eq!(before, std::fs::read(&future_db).unwrap());

    // 2. Foreign SQLite file with user_version = 0 (held by an active reader).
    let locked_foreign = root.join("foreign-locked.db");
    let reader = rusqlite::Connection::open(&locked_foreign).unwrap();
    reader
        .execute_batch("CREATE TABLE notes(x); INSERT INTO notes VALUES (1),(2); BEGIN;")
        .unwrap();
    let _: i64 = reader
        .query_row("SELECT COUNT(*) FROM notes", [], |r| r.get(0))
        .unwrap();
    let err = Store::open(
        &locked_foreign,
        DbBackend::Native,
        Role::Home,
        CancellationToken::new(),
    )
    .await
    .err()
    .expect("must refuse foreign locked DB");
    assert!(matches!(err, StoreError::Locked | StoreError::Sqlite(_)));
    assert!(locked_foreign.exists(), "open must NEVER unlink foreign DB");
    drop(reader);

    // 3. Foreign SQLite file with user_version = 0 and a conflicting `meta` table.
    let table_foreign = root.join("foreign-table.db");
    {
        let c = rusqlite::Connection::open(&table_foreign).unwrap();
        c.execute_batch("CREATE TABLE meta(x); INSERT INTO meta VALUES (1);")
            .unwrap();
    }
    let before_foreign = std::fs::read(&table_foreign).unwrap();
    let err = Store::open(
        &table_foreign,
        DbBackend::Native,
        Role::Home,
        CancellationToken::new(),
    )
    .await
    .err()
    .expect("must refuse user_version=0 foreign DB");
    assert!(matches!(err, StoreError::Sqlite(_)), "{err:?}");
    assert_eq!(
        before_foreign,
        std::fs::read(&table_foreign).unwrap(),
        "open must never modify or delete foreign user_version=0 DB"
    );
}

#[test]
fn concurrent_openers_and_dropped_open_never_lose_acknowledged_commit() {
    let (_tmp, root) = temp_root();

    // 1. Three concurrent openers racing on fresh DB creation (8 rounds).
    for i in 0..8usize {
        let db = root.join(format!("race-{i}.db"));
        let barrier = Arc::new(Barrier::new(3));
        let handles: Vec<_> = (0..3usize)
            .map(|t| {
                let db = db.clone();
                let barrier = barrier.clone();
                std::thread::spawn(move || {
                    let rt = tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .build()
                        .unwrap();
                    rt.block_on(async {
                        barrier.wait();
                        match Store::open(
                            &db,
                            DbBackend::Native,
                            Role::Home,
                            CancellationToken::new(),
                        )
                        .await
                        {
                            Ok(s) => {
                                let c = s
                                    .apply_scan_batch(
                                        vec![sample_file(
                                            &format!("t{t}.txt"),
                                            t as u8 + 1,
                                            false,
                                            1,
                                            UNIX_EPOCH,
                                        )],
                                        vec![],
                                        true,
                                    )
                                    .await;
                                let cl = s.close().await;
                                Ok((c.is_ok(), cl.is_ok()))
                            }
                            Err(e) => Err(e),
                        }
                    })
                })
            })
            .collect();
        let results: Vec<_> = handles.into_iter().map(|h| h.join().unwrap()).collect();
        let wins = results
            .iter()
            .filter(|r| matches!(r, Ok((true, true))))
            .count();
        if wins > 0 {
            assert!(db.exists(), "DB vanished after concurrent open round {i}");
            let c = rusqlite::Connection::open(&db).unwrap();
            let n: i64 = c
                .query_row("SELECT COUNT(*) FROM paths", [], |r| r.get(0))
                .unwrap();
            assert_eq!(n as usize, wins, "lost acknowledged commit on round {i}");
        }
    }

    // 2. Dropped `Store::open` future followed by a single open attempt (no
    //    Locked spin-loop): if open succeeds and commits, the commit is never
    //    lost.
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    for i in 0..8usize {
        let db = root.join(format!("reopen-{i}.db"));
        rt.block_on(async {
            let _ = poll_once_drop(Store::open(
                &db,
                DbBackend::Native,
                Role::Home,
                CancellationToken::new(),
            ))
            .await;
            match Store::open(&db, DbBackend::Native, Role::Home, CancellationToken::new()).await {
                Ok(s) => {
                    s.apply_scan_batch(
                        vec![sample_file("keep.txt", 1, false, 1, UNIX_EPOCH)],
                        vec![],
                        true,
                    )
                    .await
                    .unwrap();
                    s.close().await.unwrap();
                    assert!(db.exists(), "DB vanished after dropped open on round {i}");
                    let c = rusqlite::Connection::open(&db).unwrap();
                    let n: i64 = c
                        .query_row("SELECT COUNT(*) FROM paths", [], |r| r.get(0))
                        .unwrap();
                    assert_eq!(n, 1, "lost commit after dropped open on round {i}");
                }
                Err(StoreError::Locked) => {}
                Err(e) => panic!("unexpected reopen err on round {i}: {e:?}"),
            }
        });
    }

    // 3. Pre-existing leftover `.init-*` files (e.g. from prior crashes or PID
    //    reuse) never fail `Store::open` and are swept once open under lock.
    let sweep_db = root.join("sweep.db");
    let pid = std::process::id();
    for seq in 0..10u64 {
        std::fs::write(root.join(format!(".sweep.db.init-{pid}-{seq}")), b"stale").unwrap();
    }
    std::fs::write(root.join(".sweep.db.init-99999-0"), b"stale").unwrap();
    rt.block_on(async {
        let s = Store::open(
            &sweep_db,
            DbBackend::Native,
            Role::Home,
            CancellationToken::new(),
        )
        .await
        .expect("open must skip colliding .init-* files");
        s.close().await.unwrap();
    });
    let leftovers: Vec<_> = std::fs::read_dir(&root)
        .unwrap()
        .flatten()
        .filter(|e| {
            e.file_name()
                .to_string_lossy()
                .starts_with(".sweep.db.init-")
        })
        .collect();
    assert!(
        leftovers.is_empty(),
        "expected leftover .init-* files to be swept, found {leftovers:?}"
    );
}

#[tokio::test]
async fn paths_prefix_range_conflicts_agreed_and_zero_write_empty_batch() {
    let (_tmp, root) = temp_root();
    let db_path = root.join("store.db");
    let store = Store::open(
        &db_path,
        DbBackend::Native,
        Role::Home,
        CancellationToken::new(),
    )
    .await
    .unwrap();

    let t = UNIX_EPOCH + Duration::from_secs(1_700_000_000);
    let rows = vec![
        sample_file("a", 1, false, 1, t),
        sample_file("a/b", 2, false, 2, t),
        sample_file("a/b/c", 3, false, 3, t),
        sample_file("a-other/x", 4, false, 4, t),
        sample_file("a0/x", 5, false, 5, t),
        sample_file("a_%/y", 6, false, 6, t),
        PathRow {
            is_conflict: true,
            original: Some(NfcPath::parse("a/b").unwrap()),
            ..sample_file("a/b.sync-conflict-x-02020202", 7, false, 7, t)
        },
    ];
    assert_eq!(store.apply_scan_batch(rows, vec![], true).await.unwrap(), 1);
    assert_eq!(
        store.apply_scan_batch(vec![], vec![], true).await.unwrap(),
        1
    );

    let prefix_a = store
        .list_paths(Some(&NfcPath::parse("a").unwrap()))
        .await
        .unwrap();
    let names: Vec<&str> = prefix_a.iter().map(|r| r.path.as_str()).collect();
    assert_eq!(
        names,
        vec!["a", "a/b", "a/b.sync-conflict-x-02020202", "a/b/c"]
    );

    let conflicts = store.list_conflicts().await.unwrap();
    assert_eq!(
        conflicts,
        vec![(
            NfcPath::parse("a/b.sync-conflict-x-02020202").unwrap(),
            Some(NfcPath::parse("a/b").unwrap()),
        )]
    );

    // Exercise switch_agreed_term + record_agreed_batch: wrong term refused,
    // out-of-order lower counter keeps MAX(agreed_counter, stamp).
    let wrong_term = store
        .record_agreed_batch(AgreedBatch {
            upserts: vec![],
            deletes: vec![],
            stamp: AgreedStamp {
                term: "term-1".into(),
                counter: 5,
            },
        })
        .await
        .unwrap_err();
    assert!(matches!(wrong_term, StoreError::InvalidArgument(_)));
    assert!(!store.is_poisoned());

    store
        .switch_agreed_term("term-1".into(), 0, AgreedTermMode::DiscardRows)
        .await
        .unwrap();
    store
        .record_agreed_batch(AgreedBatch {
            upserts: vec![folder("a"), folder("a/b"), folder("a/b/c")],
            deletes: vec![],
            stamp: AgreedStamp {
                term: "term-1".into(),
                counter: 5,
            },
        })
        .await
        .unwrap();
    assert_eq!(store.list_agreed().await.unwrap().len(), 3);
    assert_eq!(store.meta().await.unwrap().agreed_term, "term-1");
    assert_eq!(store.meta().await.unwrap().agreed_counter, 5);
    // Out-of-order completion at lower counter 3 keeps agreed_counter = 5 (MAX).
    store
        .record_agreed_batch(AgreedBatch {
            upserts: vec![],
            deletes: vec![NfcPath::parse("a/b/c").unwrap()],
            stamp: AgreedStamp {
                term: "term-1".into(),
                counter: 3,
            },
        })
        .await
        .unwrap();
    assert_eq!(store.list_agreed().await.unwrap().len(), 2);
    assert_eq!(store.meta().await.unwrap().agreed_term, "term-1");
    assert_eq!(store.meta().await.unwrap().agreed_counter, 5);

    assert_eq!(
        store
            .apply_scan_batch(vec![], vec![NfcPath::parse("a/b/c").unwrap()], true)
            .await
            .unwrap(),
        2
    );
    assert!(
        store
            .get_path(&NfcPath::parse("a/b/c").unwrap())
            .await
            .unwrap()
            .is_none()
    );

    store.close().await.unwrap();
}

/// Notes a rename of a folder and completes it. Returns the counter after it.
async fn rename(
    store: &Store,
    from: &NfcPath,
    to: &NfcPath,
    agreed: Option<(NfcPath, AgreedStamp)>,
) -> u64 {
    let (agreed_from, agreed_stamp) = agreed.unzip();
    let intent = NewIntent {
        op: IntentOp::Rename,
        path: from.clone(),
        to_path: Some(to.clone()),
        agreed_from,
        stage_path: String::new(),
        stage_inode: 1,
        parent_was_ro: false,
        target_was_ro: false,
        expected: None,
        new_entry: None,
        written: None,
        agreed_stamp,
        accepted: None,
        bump_counter: true,
        original: None,
    };
    let id = store.insert_intent(intent).await.unwrap();
    store.complete_rename_intent(id, 10).await.unwrap()
}

#[tokio::test]
async fn a_rename_moves_all_that_is_below_the_name() {
    let (_tmp, root) = temp_root();
    let db_path = root.join("rename.db");
    let store = Store::open(
        &db_path,
        DbBackend::Native,
        Role::Home,
        CancellationToken::new(),
    )
    .await
    .unwrap();

    let t = UNIX_EPOCH + Duration::from_secs(1_700_000_000);
    let rows = vec![
        PathRow {
            path: NfcPath::parse("café").unwrap(),
            kind: EntryKind::Folder,
            size: 0,
            mtime: t,
            ctime: t,
            racy: false,
            inode: 1,
            device: 1,
            is_conflict: false,
            original: None,
        },
        sample_file("café/sub/note.md", 1, false, 10, t),
        PathRow {
            is_conflict: true,
            original: Some(NfcPath::parse("café/sub/note.md").unwrap()),
            ..sample_file("café/sub/note.sync-conflict-m-01010101.md", 2, false, 10, t)
        },
        sample_file("café-other/keep.md", 3, false, 10, t),
        sample_file("taken/sub/note.md", 4, false, 10, t),
    ];
    store.apply_scan_batch(rows, vec![], false).await.unwrap();
    store
        .switch_agreed_term("term-r".into(), 0, AgreedTermMode::DiscardRows)
        .await
        .unwrap();
    store
        .record_agreed_batch(AgreedBatch {
            upserts: vec![
                folder("café"),
                folder("café/sub"),
                AgreedRow {
                    path: NfcPath::parse("café/sub/note.md").unwrap(),
                    kind: EntryKind::File {
                        hash: hash_byte(1),
                        exec: false,
                    },
                },
            ],
            deletes: vec![],
            stamp: AgreedStamp {
                term: "term-r".into(),
                counter: 1,
            },
        })
        .await
        .unwrap();

    let from = NfcPath::parse("café").unwrap();
    let to = NfcPath::parse("Café").unwrap();
    // Without a stamp only the paths are renamed, and what is agreed stays.
    assert_eq!(rename(&store, &from, &to, None).await, 1);
    assert_eq!(
        store.list_agreed().await.unwrap()[2].path.as_str(),
        "café/sub/note.md",
        "local rename must not rewrite agreed"
    );

    // Three-way remote case rename (`paths`: `Café -> CAFÉ`, `agreed`: `café -> CAFÉ`)
    // via `complete_rename_intent` takes `from`, `to`, `agreed_from`, `agreed_stamp`,
    // `accepted`, and `bump_counter` directly from the stored intent.
    let rename_id = store
        .insert_intent(NewIntent {
            op: IntentOp::Rename,
            path: to.clone(),
            to_path: Some(NfcPath::parse("CAFÉ").unwrap()),
            agreed_from: Some(from.clone()),
            stage_path: String::new(),
            stage_inode: 1,
            parent_was_ro: false,
            target_was_ro: false,
            expected: None,
            new_entry: Some(EntryKind::Folder),
            written: None,
            agreed_stamp: Some(AgreedStamp {
                term: "term-r".into(),
                counter: 2,
            }),
            accepted: Some(("o-ren".into(), 9)),
            bump_counter: true,
            original: None,
        })
        .await
        .unwrap();
    // Completing a rename intent via `complete_intent` fails cleanly.
    assert!(matches!(
        store
            .complete_intent(rename_id, IntentCompletion::default())
            .await,
        Err(StoreError::InvalidArgument(_))
    ));
    let c2 = store.complete_rename_intent(rename_id, 10).await.unwrap();
    assert_eq!(c2, 2);
    assert!(store.list_intents().await.unwrap().is_empty());
    assert_eq!(store.meta().await.unwrap().agreed_counter, 2);
    let acc_ren = store.list_accepted("o-ren", &[9]).await.unwrap();
    assert_eq!(acc_ren.len(), 1);
    assert_eq!(acc_ren[0].path.as_str(), "CAFÉ");
    assert_eq!(acc_ren[0].kind, Some(EntryKind::Folder));
    assert_eq!(
        store.list_agreed().await.unwrap()[2].path.as_str(),
        "CAFÉ/sub/note.md",
        "three-way agreed_from rename must update agreed rows"
    );
    let all = store.list_paths(None).await.unwrap();
    let names: Vec<&str> = all.iter().map(|r| r.path.as_str()).collect();
    assert_eq!(
        names,
        vec![
            "CAFÉ",
            "CAFÉ/sub/note.md",
            "CAFÉ/sub/note.sync-conflict-m-01010101.md",
            "café-other/keep.md",
            "taken/sub/note.md",
        ]
    );
    let conflicts = store.list_conflicts().await.unwrap();
    assert_eq!(
        conflicts,
        vec![(
            NfcPath::parse("CAFÉ/sub/note.sync-conflict-m-01010101.md").unwrap(),
            Some(NfcPath::parse("CAFÉ/sub/note.md").unwrap()),
        )]
    );

    // Three-way rename where `from` and `agreed_from` have DIFFERENT char lengths
    // (e.g. German `ß` (1 char) vs `SS` (2 chars), which share fold_key).
    store
        .apply_scan_batch(
            vec![
                PathRow {
                    path: NfcPath::parse("straße").unwrap(),
                    kind: EntryKind::Folder,
                    size: 0,
                    mtime: t,
                    ctime: t,
                    racy: false,
                    inode: 50,
                    device: 1,
                    is_conflict: false,
                    original: None,
                },
                sample_file("straße/map.txt", 8, false, 10, t),
            ],
            vec![],
            false,
        )
        .await
        .unwrap();
    store
        .record_agreed_batch(AgreedBatch {
            upserts: vec![
                folder("STRASSE"),
                AgreedRow {
                    path: NfcPath::parse("STRASSE/map.txt").unwrap(),
                    kind: EntryKind::File {
                        hash: hash_byte(8),
                        exec: false,
                    },
                },
            ],
            deletes: vec![],
            stamp: AgreedStamp {
                term: "term-r".into(),
                counter: 3,
            },
        })
        .await
        .unwrap();
    let stamp = AgreedStamp {
        term: "term-r".into(),
        counter: 4,
    };
    rename(
        &store,
        &NfcPath::parse("straße").unwrap(),
        &NfcPath::parse("Strasse").unwrap(),
        Some((NfcPath::parse("STRASSE").unwrap(), stamp)),
    )
    .await;
    assert!(
        store
            .get_path(&NfcPath::parse("Strasse/map.txt").unwrap())
            .await
            .unwrap()
            .is_some()
    );
    assert!(
        store
            .list_agreed()
            .await
            .unwrap()
            .iter()
            .any(|r| r.path.as_str() == "Strasse/map.txt"),
        "agreed_from with different char length (`STRASSE` vs `straße`) must rewrite cleanly"
    );

    store.close().await.unwrap();
}

#[tokio::test]
async fn complete_intent_accepted_insertion_order_and_pruning() {
    let (_tmp, root) = temp_root();
    let db_path = root.join("intents.db");
    let store = Store::open(
        &db_path,
        DbBackend::Native,
        Role::Home,
        CancellationToken::new(),
    )
    .await
    .unwrap();

    let t = UNIX_EPOCH + Duration::from_secs(1_700_000_000);
    store
        .switch_agreed_term("term-remote".into(), 0, AgreedTermMode::DiscardRows)
        .await
        .unwrap();

    // Missing intent id fails and rolls back all side effects.
    let err = store
        .complete_intent(
            999,
            IntentCompletion {
                path_upserts: vec![sample_file("ghost.txt", 1, false, 5, t)],
                path_deletes: vec![],
                agreed_upserts: vec![AgreedRow {
                    path: NfcPath::parse("ghost.txt").unwrap(),
                    kind: EntryKind::File {
                        hash: hash_byte(1),
                        exec: false,
                    },
                }],
                agreed_deletes: vec![],
                accepted_keep_last: 10,
            },
        )
        .await
        .unwrap_err();
    assert!(matches!(err, StoreError::InvalidArgument(_)));
    assert!(store.list_paths(None).await.unwrap().is_empty());
    assert!(store.list_agreed().await.unwrap().is_empty());
    assert_eq!(store.meta().await.unwrap().counter, 0);

    // Insert and clear an aborted intent via `clear_intent`.
    let aborted = store
        .insert_intent(NewIntent {
            op: IntentOp::Create,
            path: NfcPath::parse("aborted.txt").unwrap(),
            to_path: None,
            agreed_from: None,
            stage_path: "st-abort".into(),
            stage_inode: 11,
            parent_was_ro: false,
            target_was_ro: false,
            expected: None,
            new_entry: None,
            written: None,
            agreed_stamp: None,
            accepted: None,
            bump_counter: false,
            original: None,
        })
        .await
        .unwrap();
    assert_eq!(store.list_intents().await.unwrap().len(), 1);
    store.clear_intent(aborted).await.unwrap();
    assert!(store.list_intents().await.unwrap().is_empty());
    store.clear_intent(aborted).await.unwrap();

    // Insert non-monotonic op_ids [100, 101, 102, 1] with keep_last=3:
    // pruning MUST go by insertion order (retaining [1, 101, 102], dropping 100),
    // NOT by op_id (which would drop 1 in the commit that inserted it!).
    for (idx, &op_id) in [100u64, 101, 102, 1].iter().enumerate() {
        let id = store
            .insert_intent(NewIntent {
                written: None,
                op: IntentOp::Replace,
                path: NfcPath::parse("doc.md").unwrap(),
                to_path: None,
                agreed_from: None,
                stage_path: format!("st-{op_id}"),
                stage_inode: op_id,
                parent_was_ro: false,
                target_was_ro: false,
                expected: None,
                new_entry: Some(EntryKind::File {
                    hash: hash_byte(op_id as u8),
                    exec: false,
                }),
                agreed_stamp: Some(AgreedStamp {
                    term: "term-remote".into(),
                    counter: (idx + 1) as u64,
                }),
                accepted: Some(("outpost-1".into(), op_id)),
                bump_counter: true,
                original: None,
            })
            .await
            .unwrap();
        let mut upserts = vec![sample_file("doc.md", op_id as u8, false, op_id, t)];
        if idx == 3 {
            upserts.push(PathRow {
                is_conflict: true,
                original: Some(NfcPath::parse("doc.md").unwrap()),
                ..sample_file("doc.sync-conflict-host-05050505.md", 0x55, false, 12, t)
            });
        }
        let c = store
            .complete_intent(
                id,
                IntentCompletion {
                    path_upserts: upserts,
                    path_deletes: vec![],
                    agreed_upserts: vec![AgreedRow {
                        path: NfcPath::parse("doc.md").unwrap(),
                        kind: EntryKind::File {
                            hash: hash_byte(op_id as u8),
                            exec: false,
                        },
                    }],
                    agreed_deletes: vec![],
                    accepted_keep_last: 3,
                },
            )
            .await
            .unwrap();
        assert_eq!(c, (idx + 1) as u64);
    }

    assert_eq!(store.list_conflicts().await.unwrap().len(), 1);
    let many_ids: Vec<u64> = (1..=650).collect();
    let acc1 = store.list_accepted("outpost-1", &many_ids).await.unwrap();
    let got_ids: Vec<u64> = acc1.iter().map(|a| a.op_id).collect();
    assert_eq!(
        got_ids,
        vec![1, 101, 102],
        "keep_last=3 must prune by insertion order, keeping 101, 102, 1"
    );

    assert_eq!(store.meta().await.unwrap().agreed_term, "term-remote");
    assert_eq!(store.meta().await.unwrap().agreed_counter, 4);

    store.close().await.unwrap();
}

#[tokio::test]
async fn native_double_open_locked_nofollow_cancel_and_corrupt_rows() {
    let (_tmp, root) = temp_root();
    let db_path = root.join("excl.db");
    let cancel = CancellationToken::new();
    let store1 = Store::open(&db_path, DbBackend::Native, Role::Home, cancel.clone())
        .await
        .unwrap();

    let err = Store::open(
        &db_path,
        DbBackend::Native,
        Role::Home,
        CancellationToken::new(),
    )
    .await
    .err()
    .expect("second open must fail");
    assert!(matches!(err, StoreError::Locked), "{err:?}");

    cancel.cancel();
    assert!(matches!(store1.meta().await, Err(StoreError::Cancelled)));
    assert!(matches!(
        store1
            .record_agreed_batch(AgreedBatch {
                upserts: vec![],
                deletes: vec![],
                stamp: AgreedStamp {
                    term: "t".into(),
                    counter: 0,
                },
            })
            .await,
        Err(StoreError::Cancelled)
    ));
    assert!(matches!(
        store1.list_accepted("o1", &[]).await,
        Err(StoreError::Cancelled)
    ));
    assert!(!store1.is_poisoned());
    store1.close().await.unwrap();

    // Reopen existing WAL DB (no writes yet) -> second open still fails Locked.
    let reopened = Store::open(
        &db_path,
        DbBackend::Native,
        Role::Home,
        CancellationToken::new(),
    )
    .await
    .unwrap();
    let err2 = Store::open(
        &db_path,
        DbBackend::Native,
        Role::Home,
        CancellationToken::new(),
    )
    .await
    .err()
    .expect("double open on existing WAL DB must fail");
    assert!(matches!(err2, StoreError::Locked), "{err2:?}");
    reopened.close().await.unwrap();

    // Corrupted rows (non-NFC path, bad hash len) surface as StoreError::Sqlite.
    {
        let raw = rusqlite::Connection::open(&db_path).unwrap();
        raw.execute(
            "INSERT INTO paths (path, kind, hash) VALUES ('cafe\u{0301}', 0, X'0102')",
            [],
        )
        .unwrap();
    }
    let corrupt = Store::open(
        &db_path,
        DbBackend::Native,
        Role::Home,
        CancellationToken::new(),
    )
    .await
    .unwrap();
    assert!(matches!(
        corrupt.list_paths(None).await,
        Err(StoreError::Sqlite(_))
    ));
    corrupt.close().await.unwrap();

    // Symlink at DB path must be rejected (SQLITE_OPEN_NOFOLLOW).
    let link_path = root.join("link.db");
    std::os::unix::fs::symlink(&db_path, &link_path).unwrap();
    let link_err = Store::open(
        &link_path,
        DbBackend::Native,
        Role::Home,
        CancellationToken::new(),
    )
    .await
    .err()
    .expect("symlink DB path must fail");
    assert!(
        matches!(link_err, StoreError::Io(_) | StoreError::Sqlite(_)),
        "{link_err:?}"
    );

    // NfcPath validation rejects invalid paths, NFD, and >255-byte segments.
    let too_long_ascii = "a".repeat(256);
    let max_ascii = "a".repeat(255);
    let too_long_utf8 = "é".repeat(128); // 256 bytes in UTF-8 NFC
    for bad in [
        "",
        "/abs",
        "trailing/",
        "a//b",
        ".",
        "a/./b",
        "..",
        "a/../b",
        "a\0b",
        "cafe\u{0301}",
        too_long_ascii.as_str(),
        too_long_utf8.as_str(),
    ] {
        assert!(NfcPath::parse(bad).is_err(), "expected error for {bad:?}");
    }
    assert!(NfcPath::parse(max_ascii).is_ok());
    assert!(NfcPath::normalize(&too_long_utf8).is_err());
    assert_eq!(NfcPath::normalize("cafe\u{0301}").unwrap().as_str(), "café");
}

#[tokio::test]
async fn native_drop_aborts_large_in_flight_batch_without_committing() {
    let (_tmp, root) = temp_root();
    let db = root.join("dropblock.db");
    let store = Store::open(&db, DbBackend::Native, Role::Home, CancellationToken::new())
        .await
        .unwrap();

    // Queue a 50,000-row batch, drop the future immediately, and drop `Store`.
    // That nothing committed is the deterministic proof `Drop` aborted the batch.
    let rows: Vec<PathRow> = (0..50_000u64)
        .map(|k| sample_file(&format!("dir/some/long/path/p{k}"), 1, false, k, UNIX_EPOCH))
        .collect();
    let completed = poll_once_drop(store.apply_scan_batch(rows, vec![], true)).await;
    assert!(!completed);

    drop(store);

    let reopened = Store::open(&db, DbBackend::Native, Role::Home, CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(
        reopened.list_paths(None).await.unwrap().len(),
        0,
        "dropped batch must roll back cleanly instead of committing 50k rows"
    );
    reopened.close().await.unwrap();
}

#[tokio::test]
async fn interrupted_content_comparison_discards_stale_agreed_rows_and_keeps_max_counter() {
    let (_tmp, root) = temp_root();
    let db = root.join("agreed_term.db");
    let store = Store::open(
        &db,
        DbBackend::Native,
        Role::Outpost,
        CancellationToken::new(),
    )
    .await
    .unwrap();

    // 1. Outpost previously agreed with old Home term `T-old` at counter 10 on
    //    two files: `kept.md` and `deleted.md`. Later, while disconnected from
    //    Home, Outpost deleted `deleted.md` locally.
    store
        .switch_agreed_term("T-old".into(), 10, AgreedTermMode::DiscardRows)
        .await
        .unwrap();
    store
        .record_agreed_batch(AgreedBatch {
            upserts: vec![
                AgreedRow {
                    path: NfcPath::parse("kept.md").unwrap(),
                    kind: EntryKind::File {
                        hash: hash_byte(1),
                        exec: false,
                    },
                },
                AgreedRow {
                    path: NfcPath::parse("deleted.md").unwrap(),
                    kind: EntryKind::File {
                        hash: hash_byte(2),
                        exec: false,
                    },
                },
            ],
            deletes: vec![],
            stamp: AgreedStamp {
                term: "T-old".into(),
                counter: 10,
            },
        })
        .await
        .unwrap();

    // 2. Trying to record rows directly under a new term `T-new` without
    //    switching terms first MUST be refused (never silently stamping stale
    //    rows under the new term).
    let refused = store
        .record_agreed_batch(AgreedBatch {
            upserts: vec![AgreedRow {
                path: NfcPath::parse("kept.md").unwrap(),
                kind: EntryKind::File {
                    hash: hash_byte(1),
                    exec: false,
                },
            }],
            deletes: vec![],
            stamp: AgreedStamp {
                term: "T-new".into(),
                counter: 20,
            },
        })
        .await
        .unwrap_err();
    assert!(matches!(refused, StoreError::InvalidArgument(_)));
    assert!(!store.is_poisoned());
    assert_eq!(store.meta().await.unwrap().agreed_term, "T-old");

    // 3. Home does NOT trust `T-old` and falls back to content comparison under
    //    `T-new`. Outpost switches term with `DiscardRows`, then commits ONLY
    //    the first partial batch (`kept.md`) before the connection drops.
    let m = store
        .switch_agreed_term("T-new".into(), 0, AgreedTermMode::DiscardRows)
        .await
        .unwrap();
    assert_eq!(m.agreed_term, "T-new");
    assert_eq!(m.agreed_counter, 0);
    assert!(store.list_agreed().await.unwrap().is_empty());

    store
        .record_agreed_batch(AgreedBatch {
            upserts: vec![AgreedRow {
                path: NfcPath::parse("kept.md").unwrap(),
                kind: EntryKind::File {
                    hash: hash_byte(1),
                    exec: false,
                },
            }],
            deletes: vec![],
            stamp: AgreedStamp {
                term: "T-new".into(),
                counter: 20,
            },
        })
        .await
        .unwrap();

    // Out-of-order fetch completion started at counter 15 finishes after 20:
    // accepted without wedging, keeping `agreed_counter = 20` (MAX).
    store
        .record_agreed_batch(AgreedBatch {
            upserts: vec![AgreedRow {
                path: NfcPath::parse("late.md").unwrap(),
                kind: EntryKind::File {
                    hash: hash_byte(3),
                    exec: false,
                },
            }],
            deletes: vec![],
            stamp: AgreedStamp {
                term: "T-new".into(),
                counter: 15,
            },
        })
        .await
        .unwrap();
    assert_eq!(store.meta().await.unwrap().agreed_counter, 20);

    // Reconnect after the drop: `deleted.md` is NOT in `agreed`, so the next
    // Hello (`Agreed` under `T-new`) brings `deleted.md` back instead of
    // sending a delete to Home.
    store.close().await.unwrap();
    let reopened = Store::open(
        &db,
        DbBackend::Native,
        Role::Outpost,
        CancellationToken::new(),
    )
    .await
    .unwrap();
    let (meta, _, agreed) = reopened.full_snapshot().await.unwrap();
    assert_eq!(meta.agreed_term, "T-new");
    assert_eq!(meta.agreed_counter, 20);
    let agreed_paths: Vec<&str> = agreed.iter().map(|r| r.path.as_str()).collect();
    assert_eq!(agreed_paths, vec!["kept.md", "late.md"]);

    // 4. Normal Home Move (`T-move` follows `T-new`): `KeepRows` preserves
    //    existing `agreed` rows and updates `(agreed_term, agreed_counter)`.
    let m2 = reopened
        .switch_agreed_term("T-move".into(), 0, AgreedTermMode::KeepRows)
        .await
        .unwrap();
    assert_eq!(m2.agreed_term, "T-move");
    assert_eq!(m2.agreed_counter, 0);
    assert_eq!(reopened.list_agreed().await.unwrap().len(), 2);

    // Refuses empty term or decreasing counter on same term when `KeepRows`.
    assert!(matches!(
        reopened
            .switch_agreed_term(String::new(), 0, AgreedTermMode::KeepRows)
            .await,
        Err(StoreError::InvalidArgument(_))
    ));
    assert!(matches!(
        reopened
            .record_agreed_batch(AgreedBatch {
                upserts: vec![],
                deletes: vec![],
                stamp: AgreedStamp {
                    term: String::new(),
                    counter: 0,
                },
            })
            .await,
        Err(StoreError::InvalidArgument(_))
    ));
    assert!(matches!(
        reopened
            .insert_intent(NewIntent {
                op: IntentOp::Delete,
                path: NfcPath::parse("kept.md").unwrap(),
                to_path: None,
                agreed_from: None,
                stage_path: String::new(),
                stage_inode: 0,
                parent_was_ro: false,
                target_was_ro: false,
                expected: None,
                new_entry: None,
                written: None,
                agreed_stamp: Some(AgreedStamp {
                    term: String::new(),
                    counter: 0,
                }),
                accepted: None,
                bump_counter: false,
                original: None,
            })
            .await,
        Err(StoreError::InvalidArgument(_))
    ));
    reopened
        .switch_agreed_term("T-move".into(), 5, AgreedTermMode::KeepRows)
        .await
        .unwrap();
    assert!(matches!(
        reopened
            .switch_agreed_term("T-move".into(), 4, AgreedTermMode::KeepRows)
            .await,
        Err(StoreError::InvalidArgument(_))
    ));
    // `DiscardRows` resets even on the SAME term (Home snapshot rollback -> content comparison).
    let m3 = reopened
        .switch_agreed_term("T-move".into(), 0, AgreedTermMode::DiscardRows)
        .await
        .unwrap();
    assert_eq!(m3.agreed_term, "T-move");
    assert_eq!(m3.agreed_counter, 0);
    assert!(reopened.list_agreed().await.unwrap().is_empty());
    assert!(!reopened.is_poisoned());
    reopened.close().await.unwrap();
}

#[tokio::test]
async fn finding_3_4_6_7_store_guards_pending_intents_and_batch_overlap() {
    let (_tmp, root) = temp_root();
    let db = root.join("guards.db");
    let store = Store::open(
        &db,
        DbBackend::Native,
        Role::Outpost,
        CancellationToken::new(),
    )
    .await
    .unwrap();
    let t = UNIX_EPOCH + Duration::from_secs(1_700_000_000);

    // Setup initial rows and agreed term.
    store
        .apply_scan_batch(
            vec![
                PathRow {
                    path: NfcPath::parse("a").unwrap(),
                    kind: EntryKind::Folder,
                    size: 0,
                    mtime: t,
                    ctime: t,
                    racy: false,
                    inode: 1,
                    device: 1,
                    is_conflict: false,
                    original: None,
                },
                sample_file("a/f", 1, false, 10, t),
                sample_file("x.md", 2, false, 10, t),
            ],
            vec![],
            true,
        )
        .await
        .unwrap();
    store
        .switch_agreed_term("T1".into(), 50, AgreedTermMode::DiscardRows)
        .await
        .unwrap();

    // Finding #6: `apply_scan_batch` and `record_agreed_batch` must refuse a
    // path that appears in BOTH `upserts` and `deletes` without poisoning.
    let dup_scan = store
        .apply_scan_batch(
            vec![sample_file("x.md", 3, false, 10, t)],
            vec![NfcPath::parse("x.md").unwrap()],
            true,
        )
        .await
        .unwrap_err();
    assert!(
        matches!(dup_scan, StoreError::InvalidArgument(_)),
        "expected InvalidArgument for duplicate path in apply_scan_batch, got {dup_scan:?}"
    );
    let dup_agreed = store
        .record_agreed_batch(AgreedBatch {
            upserts: vec![AgreedRow {
                path: NfcPath::parse("x.md").unwrap(),
                kind: EntryKind::File {
                    hash: hash_byte(3),
                    exec: false,
                },
            }],
            deletes: vec![NfcPath::parse("x.md").unwrap()],
            stamp: AgreedStamp {
                term: "T1".into(),
                counter: 50,
            },
        })
        .await
        .unwrap_err();
    assert!(
        matches!(dup_agreed, StoreError::InvalidArgument(_)),
        "expected InvalidArgument for duplicate path in record_agreed_batch, got {dup_agreed:?}"
    );
    assert!(!store.is_poisoned());

    // Insert a pending rename intent on `a -> A`.
    let id1 = store
        .insert_intent(NewIntent {
            op: IntentOp::Rename,
            path: NfcPath::parse("a").unwrap(),
            to_path: Some(NfcPath::parse("A").unwrap()),
            agreed_from: None,
            stage_path: String::new(),
            stage_inode: 1,
            parent_was_ro: false,
            target_was_ro: false,
            expected: None,
            new_entry: Some(EntryKind::Folder),
            written: None,
            agreed_stamp: Some(AgreedStamp {
                term: "T1".into(),
                counter: 50,
            }),
            accepted: None,
            bump_counter: true,
            original: None,
        })
        .await
        .unwrap();

    // At most one pending intent per folder: `insert_intent` refuses ANY
    // second intent (even on an unrelated path!) while one is pending.
    let second = store
        .insert_intent(NewIntent {
            op: IntentOp::Create,
            path: NfcPath::parse("unrelated.md").unwrap(),
            to_path: None,
            agreed_from: None,
            stage_path: "st-other".into(),
            stage_inode: 2,
            parent_was_ro: false,
            target_was_ro: false,
            expected: None,
            new_entry: None,
            written: None,
            agreed_stamp: None,
            accepted: None,
            bump_counter: true,
            original: None,
        })
        .await
        .unwrap_err();
    assert!(
        matches!(second, StoreError::InvalidArgument(_)),
        "expected InvalidArgument for second pending intent, got {second:?}"
    );

    // Finding #3: `switch_agreed_term` refuses in BOTH modes while any intent is pending.
    let sw_discard = store
        .switch_agreed_term("T1".into(), 10, AgreedTermMode::DiscardRows)
        .await
        .unwrap_err();
    assert!(
        matches!(sw_discard, StoreError::InvalidArgument(_)),
        "expected InvalidArgument for DiscardRows with pending intent, got {sw_discard:?}"
    );
    let sw_keep = store
        .switch_agreed_term("T2".into(), 51, AgreedTermMode::KeepRows)
        .await
        .unwrap_err();
    assert!(
        matches!(sw_keep, StoreError::InvalidArgument(_)),
        "expected InvalidArgument for KeepRows with pending intent, got {sw_keep:?}"
    );

    // Finding #4: `apply_scan_batch` refuses while any intent is pending.
    let scan_busy = store
        .apply_scan_batch(vec![sample_file("y.md", 4, false, 10, t)], vec![], true)
        .await
        .unwrap_err();
    assert!(
        matches!(scan_busy, StoreError::InvalidArgument(_)),
        "expected InvalidArgument for apply_scan_batch with pending intent, got {scan_busy:?}"
    );

    assert!(!store.is_poisoned());
    store.clear_intent(id1).await.unwrap();

    // Finding #6 + #8 on `complete_intent`: refuses overlap between upserts &
    // deletes, refuses agreed mutations when intent has `agreed_stamp = None`,
    // and applies `bump_counter` strictly from the stored intent.
    let no_stamp_id = store
        .insert_intent(NewIntent {
            written: None,
            op: IntentOp::Replace,
            path: NfcPath::parse("x.md").unwrap(),
            to_path: None,
            agreed_from: None,
            stage_path: "st-x".into(),
            stage_inode: 5,
            parent_was_ro: false,
            target_was_ro: false,
            expected: None,
            new_entry: Some(EntryKind::File {
                hash: hash_byte(9),
                exec: false,
            }),
            agreed_stamp: None,
            accepted: Some(("o-check".into(), 42)),
            bump_counter: true,
            original: None,
        })
        .await
        .unwrap();
    assert!(matches!(
        store
            .complete_intent(
                no_stamp_id,
                IntentCompletion {
                    path_upserts: vec![sample_file("x.md", 9, false, 10, t)],
                    path_deletes: vec![NfcPath::parse("x.md").unwrap()],
                    ..IntentCompletion::default()
                },
            )
            .await,
        Err(StoreError::InvalidArgument(_))
    ));
    assert!(matches!(
        store
            .complete_intent(
                no_stamp_id,
                IntentCompletion {
                    path_upserts: vec![sample_file("x.md", 9, false, 10, t)],
                    agreed_upserts: vec![AgreedRow {
                        path: NfcPath::parse("x.md").unwrap(),
                        kind: EntryKind::File {
                            hash: hash_byte(9),
                            exec: false,
                        },
                    }],
                    ..IntentCompletion::default()
                },
            )
            .await,
        Err(StoreError::InvalidArgument(_))
    ));
    let c_before = store.meta().await.unwrap().counter;
    let c_after = store
        .complete_intent(
            no_stamp_id,
            IntentCompletion {
                path_upserts: vec![sample_file("x.md", 9, false, 10, t)],
                accepted_keep_last: 10,
                ..IntentCompletion::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(c_after, c_before + 1);
    let acc = store.list_accepted("o-check", &[42]).await.unwrap();
    assert_eq!(acc.len(), 1);
    assert_eq!(acc[0].path.as_str(), "x.md");
    assert_eq!(
        acc[0].kind,
        Some(EntryKind::File {
            hash: hash_byte(9),
            exec: false,
        })
    );

    assert!(!store.is_poisoned());
    store.close().await.unwrap();
}

/// The home takes a file and not its folder. The file cannot be agreed without it, and
/// the other answers count.
#[tokio::test]
async fn a_folder_that_was_refused_does_not_stop_the_other_answers() {
    let (_tmp, root) = temp_root();
    let cancel = CancellationToken::new();
    let store = Store::open(
        &root.join("offers.db"),
        DbBackend::Native,
        Role::Outpost,
        cancel,
    )
    .await
    .unwrap();
    store
        .switch_agreed_term("t".into(), 0, AgreedTermMode::DiscardRows)
        .await
        .unwrap();
    let file = |path: &str| AgreedRow {
        path: NfcPath::parse(path).unwrap(),
        kind: EntryKind::File {
            hash: hash_byte(1),
            exec: false,
        },
    };
    let offers = [folder("d"), file("d/a.md"), file("b.md")];
    let offers = offers.into_iter().zip(1..).map(|(row, op_id)| NotedOffer {
        op_id,
        change: OfferedChange::Put(row),
    });
    store.note_offers(offers.collect()).await.unwrap();
    let stamp = AgreedStamp {
        term: "t".into(),
        counter: 4,
    };
    store
        .settle_offers(vec![2, 3], vec![1], stamp)
        .await
        .unwrap();
    assert_eq!(store.list_agreed().await.unwrap(), [file("b.md")]);
    assert!(store.list_offers().await.unwrap().is_empty());
    store.close().await.unwrap();
}

/// An outpost dies between an offer and its answer. The home answers after the
/// restart, and in any order.
#[tokio::test]
async fn an_answer_after_a_restart_still_means_something() {
    let (_tmp, root) = temp_root();
    let db_path = root.join("offers.db");
    let open = async || {
        let cancel = CancellationToken::new();
        Store::open(&db_path, DbBackend::Native, Role::Outpost, cancel)
            .await
            .unwrap()
    };
    let stamp = |counter| AgreedStamp {
        term: "t".into(),
        counter,
    };
    let path = |path| NfcPath::parse(path).unwrap();
    let file = |path: &str, byte| AgreedRow {
        path: NfcPath::parse(path).unwrap(),
        kind: EntryKind::File {
            hash: hash_byte(byte),
            exec: false,
        },
    };
    let put = |op_id, row| NotedOffer {
        op_id,
        change: OfferedChange::Put(row),
    };

    let store = open().await;
    let discard = || AgreedTermMode::DiscardRows;
    store
        .switch_agreed_term("t".into(), 0, discard())
        .await
        .unwrap();
    let old = AgreedBatch {
        upserts: vec![file("gone.md", 1), file("note.md", 2), file("same.md", 3)],
        deletes: vec![],
        stamp: stamp(1),
    };
    store.record_agreed_batch(old.clone()).await.unwrap();
    // The folder's id is the highest one.
    let refused = put(7, file("same.md", 9));
    let unanswered = put(6, file("late.md", 5));
    let renamed = OfferedChange::RenameCase {
        from: path("note.md"),
        to: path("Note.md"),
    };
    let offers = vec![
        put(90, folder("d")),
        put(5, file("d/a.md", 4)),
        refused,
        NotedOffer {
            op_id: 8,
            change: OfferedChange::Delete(path("gone.md")),
        },
        NotedOffer {
            op_id: 3,
            change: renamed,
        },
        unanswered.clone(),
    ];
    store.note_offers(offers.clone()).await.unwrap();
    drop(store);

    let store = open().await;
    assert_eq!(store.list_offers().await.unwrap(), offers);
    assert_eq!(store.list_agreed().await.unwrap(), old.upserts);
    // 1000 is no offer of this machine, or one with an answer already.
    for _ in 0..2 {
        store
            .settle_offers(vec![3, 5, 8, 90, 1000], vec![7], stamp(4))
            .await
            .unwrap();
        let agreed = vec![
            file("Note.md", 2),
            folder("d"),
            file("d/a.md", 4),
            file("same.md", 3),
        ];
        assert_eq!(store.list_agreed().await.unwrap(), agreed);
        assert_eq!(
            store.list_offers().await.unwrap(),
            std::slice::from_ref(&unanswered)
        );
        assert_eq!(store.meta().await.unwrap().agreed_counter, 4);
    }
    // Another home does not know this machine's offers.
    store
        .switch_agreed_term("u".into(), 0, discard())
        .await
        .unwrap();
    assert!(store.list_offers().await.unwrap().is_empty());
    store.close().await.unwrap();
}

/// The program ends without a close, and the `-wal` stays: longer than the piece in which
/// the next open writes it again. All of it is still there afterwards.
#[tokio::test]
async fn a_long_wal_is_whole_after_the_next_open() {
    let (_tmp, root) = temp_root();
    let db = root.join("i.db");
    let open = || Store::open(&db, DbBackend::Native, Role::Home, CancellationToken::new());
    let store = open().await.unwrap();
    let row = |i: u32| {
        let path = format!("{i:05}-{}", "x".repeat(80));
        sample_file(&path, i as u8, false, u64::from(i), UNIX_EPOCH)
    };
    let rows: Vec<PathRow> = (0..4_000).map(row).collect();
    store
        .apply_scan_batch(rows.clone(), vec![], true)
        .await
        .unwrap();
    drop(store);
    let wal = std::fs::metadata(root.join("i.db-wal")).unwrap().len();
    assert!(wal > 1 << 20, "{wal} bytes are no long -wal");

    let store = open().await.unwrap();
    assert_eq!(store.damage().await.unwrap(), None);
    assert!(store.list_paths(None).await.unwrap() == rows, "rows differ");
    store.close().await.unwrap();
}

/// The first term of a home can come after one of another engine. That one ends where it
/// begins, and nobody can put it into a chain later.
#[tokio::test]
async fn a_home_can_begin_after_another_engine() {
    let (_tmp, root) = temp_root();
    let db = root.join("home.db");
    let open = || Store::open(&db, DbBackend::Native, Role::Home, CancellationToken::new());
    let store = open().await.unwrap();
    let after = |term: &str| Some(term.to_owned());
    store.begin_term("one".into(), after("go")).await.unwrap();
    store.close().await.unwrap();

    let store = open().await.unwrap();
    store.begin_term("two".into(), after("late")).await.unwrap();
    for (term, counter, is_past) in [("go", 0, true), ("go", 1, false), ("late", 0, false)] {
        let trusted = store.trusts(term, counter).await.unwrap();
        assert_eq!(trusted, is_past, "({term:?}, {counter})");
    }
    let frozen = store
        .freeze(0, Vec::new(), Vec::new())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        frozen.follows[0],
        ("go".to_owned(), 0),
        "the next home knows it"
    );
    store.close().await.unwrap();
}

#[tokio::test]
async fn an_outpost_can_begin_with_what_another_engine_knew() {
    let (_tmp, root) = temp_root();
    let open = |name: &str, role| {
        let db = root.join(name);
        async move { Store::open(&db, DbBackend::Native, role, CancellationToken::new()).await }
    };
    let row = |name: &str| AgreedRow {
        path: NfcPath::parse(name).unwrap(),
        kind: EntryKind::Folder,
    };
    let is_refused = |done| matches!(done, Err(StoreError::InvalidArgument(_)));

    let store = open("outpost.db", Role::Outpost).await.unwrap();
    assert!(is_refused(
        store.begin_agreed(String::new(), vec![row("a")]).await
    ));
    store
        .begin_agreed("go".into(), vec![row("a"), row("b")])
        .await
        .unwrap();
    assert!(is_refused(
        store.begin_agreed("go".into(), vec![row("c")]).await
    ));
    store.close().await.unwrap();

    let store = open("outpost.db", Role::Outpost).await.unwrap();
    let meta = store.meta().await.unwrap();
    assert_eq!((&meta.agreed_term[..], meta.agreed_counter), ("go", 0));
    assert_eq!(store.list_agreed().await.unwrap(), [row("a"), row("b")]);
    store.close().await.unwrap();

    let home = open("home.db", Role::Home).await.unwrap();
    assert!(is_refused(
        home.begin_agreed("go".into(), vec![row("a")]).await
    ));
    home.close().await.unwrap();
}

/// What is only in the `-wal` is read too, and a damaged page is an error although no query
/// comes near it.
#[tokio::test]
async fn a_copy_of_another_database_is_read_and_checked() {
    let (_tmp, root) = temp_root();
    let (db, copy) = (root.join("other.db"), root.join("copy.db"));
    let writer = Connection::open(&db).unwrap();
    writer.pragma_update(None, "journal_mode", "WAL").unwrap();
    let tables = "CREATE TABLE a (x); INSERT INTO a VALUES (7);
                  CREATE TABLE b (x); INSERT INTO b VALUES (zeroblob(9000));";
    writer.execute_batch(tables).unwrap();
    std::fs::copy(&db, &copy).unwrap();
    std::fs::copy(root.join("other.db-wal"), root.join("copy.db-wal")).unwrap();
    let tracker = TaskTracker::new();
    let look = || {
        let read = |db: &Connection| db.query_row("SELECT x FROM a", [], |r| r.get::<_, i64>(0));
        let cancel = CancellationToken::new();
        read_copy(&copy, DbBackend::Native, &tracker, cancel, read)
    };
    assert_eq!(look().await.unwrap(), 7);

    let mut bytes = std::fs::read(&copy).unwrap();
    // The first page of `b`, after the one of the schema and the one of `a`.
    bytes[2 * 4096..3 * 4096].fill(0xff);
    std::fs::write(&copy, bytes).unwrap();
    look().await.unwrap_err();
    tracker.close();
    tracker.wait().await;
}

/// An outpost's list counts for a home if the home has been where it was agreed on.
#[tokio::test]
async fn a_home_trusts_what_is_from_its_own_past() {
    let (_tmp, root) = temp_root();
    let open = |name: &str, role| {
        let db = root.join(name);
        async move { Store::open(&db, DbBackend::Native, role, CancellationToken::new()).await }
    };
    let store = open("home.db", Role::Home).await.unwrap();
    let t = UNIX_EPOCH + Duration::from_secs(1_700_000_000);
    let change = |name: &str| vec![sample_file(name, 1, false, 1, t)];

    store.begin_term("one".into(), None).await.unwrap();
    store
        .apply_scan_batch(change("a"), vec![], true)
        .await
        .unwrap();
    store
        .apply_scan_batch(change("b"), vec![], true)
        .await
        .unwrap();
    store.begin_term("two".into(), None).await.unwrap();
    store
        .apply_scan_batch(change("c"), vec![], true)
        .await
        .unwrap();
    assert_eq!(
        store.meta().await.unwrap().counter,
        3,
        "the counter goes on"
    );
    store.close().await.unwrap();

    let store = open("home.db", Role::Home).await.unwrap();
    for (term, counter, is_past) in [
        ("two", 0, true),
        ("two", 3, true),
        ("two", 4, false),
        ("one", 0, true),
        ("one", 2, true),
        ("one", 3, false),
        ("one", u64::MAX, false),
        ("another", 0, false),
        ("", 0, false),
    ] {
        let trusted = store.trusts(term, counter).await.unwrap();
        assert_eq!(trusted, is_past, "({term:?}, {counter})");
    }

    for wrong in ["", "two"] {
        let refused = store.begin_term(wrong.into(), None).await.unwrap_err();
        assert!(
            matches!(refused, StoreError::InvalidArgument(_)),
            "{refused}"
        );
    }
    store.close().await.unwrap();

    let outpost = open("outpost.db", Role::Outpost).await.unwrap();
    let refused = outpost.begin_term("three".into(), None).await.unwrap_err();
    assert!(
        matches!(refused, StoreError::InvalidArgument(_)),
        "{refused}"
    );
    outpost.close().await.unwrap();
}

/// Each machine has one role. It changes only from the one that fits, and a caller that lost
/// the answer can ask again. What an outpost had agreed on stays while it is the home.
#[tokio::test]
async fn a_role_changes_only_from_the_one_before_it() {
    let (_tmp, root) = temp_root();
    let open = |name: &str, role| {
        let db = root.join(name);
        async move { Store::open(&db, DbBackend::Native, role, CancellationToken::new()).await }
    };
    let is_refused =
        |done: Result<(), StoreError>| matches!(done, Err(StoreError::InvalidArgument(_)));
    let t = UNIX_EPOCH + Duration::from_secs(1_700_000_000);
    let file = |name: &str| sample_file(name, 1, false, 1, t);
    let agreed = |name: &str| AgreedRow {
        path: NfcPath::parse(name).unwrap(),
        kind: file(name).kind,
    };

    // Somebody edited after the next home had said that it has everything.
    let home = open("home.db", Role::Home).await.unwrap();
    for term in ["zero", "one"] {
        home.begin_term(term.into(), None).await.unwrap();
    }
    for name in ["a", "b"] {
        let changed = home.apply_scan_batch(vec![file(name)], vec![], true).await;
        changed.unwrap();
    }
    let both = || vec![agreed("a"), agreed("b")];
    assert_eq!(home.freeze(1, both(), vec![7]).await.unwrap(), None);
    assert_eq!(home.meta().await.unwrap().role, Role::Home);
    assert_eq!(home.frozen().await.unwrap(), None);

    let frozen = home.freeze(2, both(), vec![7]).await.unwrap().unwrap();
    assert_eq!(
        frozen.follows,
        [("zero".to_owned(), 0), ("one".to_owned(), 2)]
    );
    assert_eq!(frozen.proof, [7]);
    assert_eq!(home.frozen().await.unwrap(), Some(frozen.clone()));
    assert_eq!(
        home.list_agreed().await.unwrap(),
        [agreed("a"), agreed("b")]
    );
    assert!(home.freeze(2, both(), vec![7]).await.is_err());
    assert!(is_refused(home.give_back().await));
    assert!(is_refused(home.take_over(frozen.clone()).await));

    let next = open("next.db", Role::Outpost).await.unwrap();
    assert!(is_refused(next.resume_home().await));
    let stamp = |counter| AgreedStamp {
        term: "one".into(),
        counter,
    };
    let discard = AgreedTermMode::DiscardRows;
    let met = next.switch_agreed_term("one".into(), 2, discard).await;
    met.unwrap();
    let batch = AgreedBatch {
        upserts: vec![agreed("a"), agreed("b")],
        deletes: vec![],
        stamp: stamp(2),
    };
    next.record_agreed_batch(batch).await.unwrap();

    // Once it is the home, nothing may write that list. An open intent would.
    let half_done = NewIntent {
        written: None,
        op: IntentOp::Create,
        path: NfcPath::parse("c").unwrap(),
        agreed_from: None,
        to_path: None,
        stage_path: ".attn/stage/c".into(),
        stage_inode: 1,
        parent_was_ro: false,
        target_was_ro: false,
        expected: None,
        new_entry: Some(file("c").kind),
        agreed_stamp: Some(stamp(2)),
        accepted: None,
        bump_counter: false,
        original: None,
    };
    let half_done = next.insert_intent(half_done).await.unwrap();
    assert!(is_refused(next.take_over(frozen.clone()).await));
    let settled = IntentCompletion::default();
    next.complete_intent(half_done, settled).await.unwrap();

    for _ in 0..2 {
        next.take_over(frozen.clone()).await.unwrap();
        assert_eq!(next.meta().await.unwrap().role, Role::Home);
    }
    next.begin_term("two".into(), None).await.unwrap();
    assert!(next.trusts("zero", 0).await.unwrap());
    assert!(next.trusts("one", 2).await.unwrap());
    assert!(!next.trusts("one", 3).await.unwrap());
    let mut of_another_home = frozen.clone();
    of_another_home.follows = vec![("other".to_owned(), 2)];
    assert!(is_refused(next.take_over(of_another_home).await));
    for _ in 0..2 {
        next.give_back().await.unwrap();
        assert_eq!(next.meta().await.unwrap().role, Role::Outpost);
    }

    // What it did as the home was undone, so it is nobody's past if it takes over once more.
    // Its folder was opened twice in that time.
    next.take_over(frozen.clone()).await.unwrap();
    for term in ["two", "three"] {
        next.begin_term(term.into(), None).await.unwrap();
    }
    assert!(next.trusts("two", 0).await.unwrap());
    next.give_back().await.unwrap();
    next.take_over(frozen.clone()).await.unwrap();
    assert!(next.trusts("one", 2).await.unwrap());
    assert!(!next.trusts("two", 0).await.unwrap());
    next.give_back().await.unwrap();
    assert_eq!(
        next.list_agreed().await.unwrap(),
        [agreed("a"), agreed("b")]
    );
    next.close().await.unwrap();

    for _ in 0..2 {
        home.resume_home().await.unwrap();
        assert_eq!(home.meta().await.unwrap().role, Role::Home);
    }
    home.close().await.unwrap();
}
