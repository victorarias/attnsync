use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, UNIX_EPOCH};

use attnsync_disk::Disk;
use attnsync_sim::{Fault, FaultKind, Item, Storage, StorageConfig, block_on};
use attnsync_store::{
    AgreedBatch, AgreedRow, AgreedStamp, AgreedTermMode, DbBackend, EntryKind, Hash,
    IntentCompletion, IntentOp, NewIntent, NfcPath, PathRow, Role, Store, StoreError,
};
use tokio_util::sync::CancellationToken;

fn hash_byte(b: u8) -> Hash {
    Hash([b; 32])
}

fn file_row(path: &str, h: u8, size: u64) -> PathRow {
    let mtime = UNIX_EPOCH + Duration::new(1_700_000_000 + u64::from(h), 500);
    PathRow {
        path: NfcPath::parse(path).unwrap(),
        kind: EntryKind::File {
            hash: hash_byte(h),
            exec: h.is_multiple_of(2),
        },
        size,
        mtime,
        ctime: mtime,
        racy: false,
        inode: u64::from(h) + 10,
        device: 1,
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

/// Triggers a real simulated power loss (`lose_unsynced = true`) on the active
/// life before restarting the machine.
async fn trigger_power_loss(st: &Storage, disk: &attnsync_sim::MemDisk) {
    let before = st.fired().losses;
    st.arm(Fault {
        after: 0,
        kind: FaultKind::CrashBefore {
            lose_unsynced: true,
        },
        under: Some(PathBuf::from("/f")),
    });
    let _ = disk.make_dir(Path::new("/f/__power_loss_trigger")).await;
    assert_eq!(
        st.fired().losses,
        before + 1,
        "power loss fault did not fire"
    );
    st.disarm();
}

#[test]
fn vfs_roundtrip_persists_across_close_reopen_and_replays_same_seed() {
    let run = |seed: u64| -> u64 {
        block_on(seed, async move {
            let st = Storage::new(&StorageConfig::default(), seed);
            st.user_mkdir(Path::new("/f/.attn")).unwrap();
            let db = PathBuf::from("/f/.attn/index.sqlite");
            let disk = st.disk();
            let store = Store::open(&db, disk.db_backend(), Role::Home, CancellationToken::new())
                .await
                .unwrap();

            store
                .apply_scan_batch(
                    vec![
                        file_row("café/a.txt", 1, 100),
                        file_row("café/b.txt", 2, 200),
                    ],
                    vec![],
                    true,
                )
                .await
                .unwrap();
            store
                .switch_agreed_term("term-0".into(), 0, AgreedTermMode::DiscardRows)
                .await
                .unwrap();
            let folder = AgreedRow {
                path: NfcPath::parse("café").unwrap(),
                kind: EntryKind::Folder,
            };
            store
                .record_agreed_batch(AgreedBatch {
                    upserts: vec![folder],
                    deletes: vec![],
                    stamp: AgreedStamp {
                        term: "term-0".into(),
                        counter: 1,
                    },
                })
                .await
                .unwrap();
            let id = store
                .insert_intent(NewIntent {
                    written: None,
                    op: IntentOp::Replace,
                    path: NfcPath::parse("café/a.txt").unwrap(),
                    to_path: None,
                    agreed_from: None,
                    stage_path: "s1".into(),
                    stage_inode: 42,
                    parent_was_ro: false,
                    target_was_ro: false,
                    expected: None,
                    new_entry: Some(EntryKind::File {
                        hash: hash_byte(3),
                        exec: false,
                    }),
                    agreed_stamp: Some(AgreedStamp {
                        term: "term-0".into(),
                        counter: 2,
                    }),
                    accepted: Some(("o1".into(), 1)),
                    bump_counter: true,
                    original: None,
                })
                .await
                .unwrap();
            store
                .complete_intent(
                    id,
                    IntentCompletion {
                        path_upserts: vec![
                            file_row("café/a.txt", 3, 300),
                            PathRow {
                                is_conflict: true,
                                original: Some(NfcPath::parse("café/a.txt").unwrap()),
                                ..file_row("café/a.sync-conflict-m-01010101.txt", 9, 99)
                            },
                        ],
                        path_deletes: vec![],
                        agreed_upserts: vec![AgreedRow {
                            path: NfcPath::parse("café/a.txt").unwrap(),
                            kind: EntryKind::File {
                                hash: hash_byte(3),
                                exec: false,
                            },
                        }],
                        agreed_deletes: vec![],
                        accepted_keep_last: 5,
                    },
                )
                .await
                .unwrap();
            let id = store
                .insert_intent(NewIntent {
                    op: IntentOp::Rename,
                    path: NfcPath::parse("café").unwrap(),
                    to_path: Some(NfcPath::parse("Café").unwrap()),
                    agreed_from: None,
                    stage_path: String::new(),
                    stage_inode: 1,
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
                .unwrap();
            store.complete_rename_intent(id, 5).await.unwrap();
            let extra_id = store
                .insert_intent(NewIntent {
                    op: IntentOp::Delete,
                    path: NfcPath::parse("Café/b.txt").unwrap(),
                    to_path: None,
                    agreed_from: None,
                    stage_path: "s2".into(),
                    stage_inode: 0,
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
            store.clear_intent(extra_id).await.unwrap();
            store.begin_term("term-f".into(), None).await.unwrap();
            store
                .switch_agreed_term("term-f".into(), 3, AgreedTermMode::DiscardRows)
                .await
                .unwrap();
            let (_, rows) = store.snapshot().await.unwrap();
            let upserts = rows
                .into_iter()
                .map(|PathRow { path, kind, .. }| AgreedRow { path, kind })
                .collect();
            store
                .record_agreed_batch(AgreedBatch {
                    upserts,
                    deletes: vec![],
                    stamp: AgreedStamp {
                        term: "term-f".into(),
                        counter: 3,
                    },
                })
                .await
                .unwrap();
            store.close().await.unwrap();

            let disk2 = st.disk();
            let store2 = Store::open(
                &db,
                disk2.db_backend(),
                Role::Outpost,
                CancellationToken::new(),
            )
            .await
            .unwrap();
            let (meta, paths) = store2.snapshot().await.unwrap();
            assert_eq!(meta.role, Role::Home);
            assert_eq!(meta.counter, 3);
            assert_eq!(meta.agreed_term, "term-f");
            assert_eq!(meta.agreed_counter, 3);
            let names: Vec<&str> = paths.iter().map(|r| r.path.as_str()).collect();
            assert_eq!(
                names,
                vec![
                    "Café",
                    "Café/a.sync-conflict-m-01010101.txt",
                    "Café/a.txt",
                    "Café/b.txt"
                ]
            );
            assert_eq!(store2.list_conflicts().await.unwrap().len(), 1);
            assert_eq!(store2.list_agreed().await.unwrap().len(), 4);
            assert_eq!(store2.list_accepted("o1", &[1]).await.unwrap().len(), 1);
            store2.close().await.unwrap();
            st.trace()
        })
    };

    assert_eq!(run(0x5eed_cafe), run(0x5eed_cafe));
}

#[test]
fn vfs_double_open_refused_case_insensitively_and_scoped_per_storage() {
    block_on(1, async {
        let cfg = StorageConfig {
            case_insensitive: true,
            ..StorageConfig::default()
        };
        let st1 = Storage::new(&cfg, 1);
        let st2 = Storage::new(&cfg, 2);
        st1.user_mkdir(Path::new("/f/.attn")).unwrap();
        st2.user_mkdir(Path::new("/f/.attn")).unwrap();
        let db_lower = PathBuf::from("/f/.attn/index.sqlite");
        let db_upper = PathBuf::from("/f/.attn/INDEX.SQLITE");

        let d1 = st1.disk();
        let s1 = Store::open(
            &db_lower,
            d1.db_backend(),
            Role::Home,
            CancellationToken::new(),
        )
        .await
        .unwrap();

        let err = Store::open(
            &db_upper,
            d1.db_backend(),
            Role::Home,
            CancellationToken::new(),
        )
        .await
        .err()
        .expect("double open must fail");
        assert!(matches!(err, StoreError::Locked), "{err:?}");

        let d2 = st2.disk();
        let s2 = Store::open(
            &db_lower,
            d2.db_backend(),
            Role::Home,
            CancellationToken::new(),
        )
        .await
        .unwrap();
        s2.close().await.unwrap();

        let d1_next = st1.restart();
        let s1_reopened = Store::open(
            &db_lower,
            d1_next.db_backend(),
            Role::Home,
            CancellationToken::new(),
        )
        .await
        .expect("reopen after crash must succeed");
        drop(s1);
        s1_reopened.close().await.unwrap();
    });
}

#[test]
fn vfs_opens_committed_schema_v1_fixture_loaded_into_memdisk() {
    let fixture_bytes = include_bytes!("../../store/tests/fixtures/schema_v1.db");
    block_on(7, async move {
        let st = Storage::new(&StorageConfig::default(), 7);
        st.user_mkdir(Path::new("/f/.attn")).unwrap();
        let db = PathBuf::from("/f/.attn/schema_v1.db");
        st.user_write(&db, fixture_bytes, false).unwrap();

        let disk = st.disk();
        let store = Store::open(
            &db,
            disk.db_backend(),
            Role::Outpost,
            CancellationToken::new(),
        )
        .await
        .expect("VFS must open Native-generated schema_v1 fixture");

        let (meta, paths) = store.snapshot().await.unwrap();
        assert_eq!(meta.role, Role::Home);
        assert_eq!(meta.counter, 1);
        assert!(store.trusts("term-zero", 1).await.unwrap());
        assert!(!store.trusts("term-zero", 2).await.unwrap());
        assert_eq!(paths.len(), 4);
        assert_eq!(store.list_agreed().await.unwrap().len(), 2);
        assert_eq!(store.list_offers().await.unwrap().len(), 3);
        let intents = store.list_intents().await.unwrap();
        assert_eq!(intents.len(), 1);
        assert_eq!(intents[0].op, IntentOp::Replace);
        assert!(intents[0].parent_was_ro);
        assert!(!intents[0].target_was_ro);
        assert_eq!(
            store.list_accepted("outpost-a", &[7]).await.unwrap().len(),
            1
        );
        store.close().await.unwrap();
    });
}

#[test]
fn vfs_crash_and_torn_write_at_every_db_write_preserves_atomicity_and_acked_commits() {
    let db_dir = PathBuf::from("/f/.attn");
    let db = db_dir.join("index.sqlite");

    let run_workload = |st: &Storage, acked: Arc<AtomicU64>| {
        let st = st.clone();
        let db = db.clone();
        async move {
            let disk = st.disk();
            let store =
                Store::open(&db, disk.db_backend(), Role::Home, CancellationToken::new()).await?;
            // Tx 1: initial file + meta counter = 1
            let c1 = store
                .apply_scan_batch(vec![file_row("a.txt", 1, 10)], vec![], true)
                .await?;
            acked.store(c1, Ordering::Release);
            store
                .switch_agreed_term("t1".into(), 0, AgreedTermMode::DiscardRows)
                .await?;
            // Tx 2: insert intent
            let id = store
                .insert_intent(NewIntent {
                    written: None,
                    op: IntentOp::Replace,
                    path: NfcPath::parse("a.txt").unwrap(),
                    to_path: None,
                    agreed_from: None,
                    stage_path: "st1".into(),
                    stage_inode: 99,
                    parent_was_ro: false,
                    target_was_ro: false,
                    expected: Some(EntryKind::File {
                        hash: hash_byte(1),
                        exec: false,
                    }),
                    new_entry: Some(EntryKind::File {
                        hash: hash_byte(2),
                        exec: true,
                    }),
                    agreed_stamp: Some(AgreedStamp {
                        term: "t1".into(),
                        counter: 2,
                    }),
                    accepted: Some(("o1".into(), 1)),
                    bump_counter: true,
                    original: None,
                })
                .await?;
            // Tx 3: atomic complete_intent (deletes intent + updates paths, agreed, accepted, counter=2)
            let c2 = store
                .complete_intent(
                    id,
                    IntentCompletion {
                        path_upserts: vec![file_row("a.txt", 2, 20)],
                        path_deletes: vec![],
                        agreed_upserts: vec![AgreedRow {
                            path: NfcPath::parse("a.txt").unwrap(),
                            kind: EntryKind::File {
                                hash: hash_byte(2),
                                exec: true,
                            },
                        }],
                        agreed_deletes: vec![],
                        accepted_keep_last: 10,
                    },
                )
                .await?;
            acked.store(c2, Ordering::Release);
            store.close().await?;
            Ok::<(), StoreError>(())
        }
    };

    let total_writes = block_on(100, async {
        let mut count = 0u64;
        for after in 0..200u64 {
            let st = Storage::new(&StorageConfig::default(), 100);
            st.user_mkdir(&db_dir).unwrap();
            st.arm(Fault {
                after,
                kind: FaultKind::CrashBefore {
                    lose_unsynced: false,
                },
                under: Some(db_dir.clone()),
            });
            let _ = run_workload(&st, Arc::new(AtomicU64::new(0))).await;
            if st.fired().crashes == 0 {
                count = after;
                break;
            }
        }
        assert!(count >= 5, "expected multiple DB writes, got {count}");
        count
    });

    let fault_kinds = [
        FaultKind::CrashBefore {
            lose_unsynced: true,
        },
        FaultKind::CrashAfter {
            lose_unsynced: true,
        },
        FaultKind::CrashAfter {
            lose_unsynced: false,
        },
        FaultKind::Torn {
            lose_unsynced: true,
        },
    ];

    for kind in fault_kinds {
        for after in 0..total_writes {
            block_on(200 + after, async {
                let st = Storage::new(&StorageConfig::default(), 200 + after);
                st.user_mkdir(&db_dir).unwrap();
                st.arm(Fault {
                    after,
                    kind,
                    under: Some(db_dir.clone()),
                });
                let acked = Arc::new(AtomicU64::new(0));
                let _ = run_workload(&st, acked.clone()).await;
                assert!(
                    st.fired().crashes > 0,
                    "fault {kind:?} at write {after} did not fire"
                );
                st.disarm();

                let min_expected = acked.load(Ordering::Acquire);
                let disk = st.restart();
                let reopened =
                    Store::open(&db, disk.db_backend(), Role::Home, CancellationToken::new())
                        .await
                        .unwrap_or_else(|e| {
                            panic!("reopen failed after {kind:?} at write {after}: {e:?}")
                        });

                let (meta, paths) = reopened.snapshot().await.unwrap();
                let intents = reopened.list_intents().await.unwrap();
                let agreed = reopened.list_agreed().await.unwrap();
                let accepted = reopened.list_accepted("o1", &[1]).await.unwrap();

                assert!(
                    meta.counter >= min_expected,
                    "lost acknowledged commit after {kind:?} at write {after}: got counter {}, acked {}",
                    meta.counter,
                    min_expected
                );

                let valid = match meta.counter {
                    0 => {
                        paths.is_empty()
                            && intents.is_empty()
                            && agreed.is_empty()
                            && accepted.is_empty()
                    }
                    1 => {
                        paths.len() == 1
                            && paths[0].kind
                                == EntryKind::File {
                                    hash: hash_byte(1),
                                    exec: false,
                                }
                            && intents.len() <= 1
                            && agreed.is_empty()
                            && accepted.is_empty()
                    }
                    2 => {
                        paths.len() == 1
                            && paths[0].kind
                                == EntryKind::File {
                                    hash: hash_byte(2),
                                    exec: true,
                                }
                            && intents.is_empty()
                            && agreed.len() == 1
                            && accepted.len() == 1
                    }
                    _ => false,
                };
                assert!(
                    valid,
                    "non-atomic state after {kind:?} at write {after}: meta={meta:?} paths={paths:?} intents={intents:?} agreed={agreed:?} accepted={accepted:?}"
                );
                reopened.close().await.unwrap();
            });
        }
    }
}

#[test]
fn vfs_checked_wal_checkpoint_failure_poisons_store_and_returns_error() {
    // Regression test for Finding 2: with `wal_autocheckpoint = 0` and our
    // explicit checked checkpoint at WAL_CHECKPOINT_PAGES (512), a write
    // failure on the main DB during checkpoint MUST fail the call and poison
    // the store instead of being swallowed silently by SQLite.
    block_on(5, async {
        let st = Storage::new(&StorageConfig::default(), 5);
        st.user_mkdir(Path::new("/f/.attn")).unwrap();
        let db = PathBuf::from("/f/.attn/index.sqlite");
        let disk = st.disk();
        let store = Store::open(&db, disk.db_backend(), Role::Home, CancellationToken::new())
            .await
            .unwrap();

        st.arm(Fault {
            after: 0,
            kind: FaultKind::Fail,
            under: Some(db.clone()),
        });
        let mut saw_ckpt_err = false;
        // Each batch of 60 rows writes multiple WAL pages, reaching 512 pages quickly.
        for batch_idx in 0..100usize {
            let batch: Vec<PathRow> = (0..60usize)
                .map(|j| {
                    file_row(
                        &format!("b{batch_idx:03}/file-{j:03}-{}", "x".repeat(60)),
                        (j % 251) as u8,
                        j as u64,
                    )
                })
                .collect();
            match store.apply_scan_batch(batch, vec![], true).await {
                Ok(_) => {
                    assert_eq!(
                        st.fired().failed_writes,
                        0,
                        "main-DB checkpoint failure was silently swallowed!"
                    );
                }
                Err(err) => {
                    assert!(
                        matches!(err, StoreError::Io(_) | StoreError::Sqlite(_)),
                        "unexpected error: {err:?}"
                    );
                    assert!(st.fired().failed_writes > 0);
                    assert!(store.is_poisoned(), "failed checkpoint must poison store");
                    saw_ckpt_err = true;
                    break;
                }
            }
        }
        assert!(
            saw_ckpt_err,
            "expected checked WAL checkpoint to fire and fail"
        );
        st.disarm();
        store.close().await.unwrap();

        // All committed batches before the checkpoint failure survive cleanly.
        let disk2 = st.restart();
        let reopened = Store::open(
            &db,
            disk2.db_backend(),
            Role::Home,
            CancellationToken::new(),
        )
        .await
        .unwrap();
        assert!(reopened.meta().await.unwrap().counter >= 1);
        reopened.close().await.unwrap();
    });
}

#[test]
fn vfs_wal_size_matches_native_powersafe_overwrite() {
    // Regression test for Finding 7: VFS reports `SQLITE_IOCAP_POWERSAFE_OVERWRITE`,
    // so WAL file growth matches Native byte-for-byte (no extra sector padding).
    let tmp = tempfile::TempDir::new().unwrap();
    #[expect(clippy::disallowed_methods, reason = "test canonicalizes TempDir")]
    let root = std::fs::canonicalize(tmp.path()).unwrap();
    let native_db = root.join("w.db");
    let native_wal = root.join("w.db-wal");

    let native_sizes: Vec<u64> = block_on(6, async {
        let s = Store::open(
            &native_db,
            DbBackend::Native,
            Role::Home,
            CancellationToken::new(),
        )
        .await
        .unwrap();
        let mut sizes = Vec::new();
        for i in 0..4u8 {
            s.apply_scan_batch(vec![file_row(&format!("p{i}"), i, 1)], vec![], true)
                .await
                .unwrap();
            #[expect(clippy::disallowed_methods, reason = "test inspects WAL size")]
            let len = std::fs::metadata(&native_wal).unwrap().len();
            sizes.push(len);
        }
        s.close().await.unwrap();
        sizes
    });

    let vfs_sizes: Vec<u64> = block_on(6, async {
        let st = Storage::new(&StorageConfig::default(), 6);
        st.user_mkdir(Path::new("/f/.attn")).unwrap();
        let db = PathBuf::from("/f/.attn/w.db");
        let s = Store::open(
            &db,
            st.disk().db_backend(),
            Role::Home,
            CancellationToken::new(),
        )
        .await
        .unwrap();
        let mut sizes = Vec::new();
        for i in 0..4u8 {
            s.apply_scan_batch(vec![file_row(&format!("p{i}"), i, 1)], vec![], true)
                .await
                .unwrap();
            let wal_len = st
                .tree(Path::new("/f/.attn"), &[])
                .into_iter()
                .find(|(k, _)| k.ends_with("-wal"))
                .and_then(|(_, it)| match it {
                    Item::File { content, .. } => Some(content.len() as u64),
                    _ => None,
                })
                .expect("wal file present");
            sizes.push(wal_len);
        }
        s.close().await.unwrap();
        sizes
    });

    assert_eq!(vfs_sizes, native_sizes, "VFS WAL sizes must match Native");
}

#[test]
fn vfs_dropped_mutating_future_exercises_both_committed_and_uncommitted_from_seed() {
    // Regression test for Finding 4: dropping a mutating `Store` future mid-delay
    // on `Vfs` commits ~50% of the time (drawn from the seed), matching `Native`.
    let mut committed = 0usize;
    let mut dropped_clean = 0usize;
    for seed in 0..50u64 {
        block_on(seed, async {
            let st = Storage::new(&StorageConfig::default(), seed);
            st.user_mkdir(Path::new("/f/.attn")).unwrap();
            let s = Store::open(
                Path::new("/f/.attn/d.db"),
                st.disk().db_backend(),
                Role::Home,
                CancellationToken::new(),
            )
            .await
            .unwrap();
            let done = poll_once_drop(s.insert_intent(NewIntent {
                op: IntentOp::Create,
                path: NfcPath::parse("x").unwrap(),
                to_path: None,
                agreed_from: None,
                stage_path: "s".into(),
                stage_inode: 1,
                parent_was_ro: false,
                target_was_ro: false,
                expected: None,
                new_entry: None,
                written: None,
                agreed_stamp: None,
                accepted: None,
                bump_counter: false,
                original: None,
            }))
            .await;
            if !done {
                if s.list_intents().await.unwrap().is_empty() {
                    dropped_clean += 1;
                } else {
                    committed += 1;
                }
            }
            s.close().await.unwrap();
        });
    }
    assert!(
        committed > 0 && dropped_clean > 0,
        "expected both outcomes across 50 seeds: committed={committed} dropped_clean={dropped_clean}"
    );
}

#[test]
fn vfs_failed_db_write_poisons_releases_lock_and_survives_subsequent_power_loss() {
    let db_dir = PathBuf::from("/f/.attn");
    let db = db_dir.join("index.sqlite");

    let mut total_failed = 0u64;
    for after in 0..12u64 {
        block_on(500 + after, async {
            let st = Storage::new(&StorageConfig::default(), 500 + after);
            st.user_mkdir(&db_dir).unwrap();
            let disk = st.disk();
            let store = Store::open(&db, disk.db_backend(), Role::Home, CancellationToken::new())
                .await
                .unwrap();

            store
                .apply_scan_batch(vec![file_row("keep.txt", 1, 50)], vec![], true)
                .await
                .unwrap();

            st.arm(Fault {
                after,
                kind: FaultKind::Fail,
                under: Some(db_dir.clone()),
            });
            let res = store
                .apply_scan_batch(vec![file_row("fail.txt", 2, 60)], vec![], true)
                .await;

            if st.fired().failed_writes == 0 {
                assert!(res.is_ok());
                st.disarm();
                store.close().await.unwrap();
                return;
            }
            total_failed += 1;

            let err = res.expect_err("failed DB write must return error");
            assert!(
                matches!(err, StoreError::Io(_) | StoreError::Sqlite(_)),
                "unexpected error: {err:?}"
            );
            assert!(store.is_poisoned(), "failed write must poison store");
            assert!(matches!(store.meta().await, Err(StoreError::Poisoned)));
            assert!(matches!(
                store
                    .record_agreed_batch(AgreedBatch {
                        upserts: vec![],
                        deletes: vec![],
                        stamp: AgreedStamp {
                            term: "t".into(),
                            counter: 0,
                        },
                    })
                    .await,
                Err(StoreError::Poisoned)
            ));
            assert!(matches!(
                store.list_accepted("o1", &[]).await,
                Err(StoreError::Poisoned)
            ));

            st.disarm();

            let store2 = Store::open(&db, disk.db_backend(), Role::Home, CancellationToken::new())
                .await
                .expect("reopen after poison must succeed immediately");
            store.close().await.unwrap();

            let tx3_counter = store2
                .apply_scan_batch(vec![file_row("tx3.txt", 3, 70)], vec![], true)
                .await
                .unwrap();
            assert!(tx3_counter >= 2);

            trigger_power_loss(&st, &disk).await;
            drop(store2);

            let disk3 = st.restart();
            let reopened = Store::open(
                &db,
                disk3.db_backend(),
                Role::Home,
                CancellationToken::new(),
            )
            .await
            .unwrap();
            let (meta, paths) = reopened.snapshot().await.unwrap();
            assert_eq!(
                meta.counter, tx3_counter,
                "acknowledged Tx 3 lost after writeback_lost + power loss (after={after})"
            );
            assert!(paths.iter().any(|p| p.path.as_str() == "keep.txt"));
            assert!(paths.iter().any(|p| p.path.as_str() == "tx3.txt"));
            reopened.close().await.unwrap();
        });
    }
    assert!(total_failed > 0, "expected at least one failed write");
}

#[test]
fn vfs_failed_fresh_open_fsync_retry_then_power_loss_does_not_wipe_db() {
    let db_dir = PathBuf::from("/f/.attn");
    let db = db_dir.join("index.sqlite");

    for after in 0..20u64 {
        block_on(700 + after, async {
            let st = Storage::new(&StorageConfig::default(), 700 + after);
            st.user_mkdir(&db_dir).unwrap();
            let disk = st.disk();
            st.arm(Fault {
                after,
                kind: FaultKind::Fail,
                under: Some(db_dir.clone()),
            });
            let first =
                Store::open(&db, disk.db_backend(), Role::Home, CancellationToken::new()).await;
            let fired = st.fired().failed_writes;
            st.disarm();
            if fired == 0 {
                first.unwrap().close().await.unwrap();
                return;
            }

            let first_was_ok = first.is_ok();
            let store = match first {
                Ok(s) => s,
                Err(_) => Store::open(&db, disk.db_backend(), Role::Home, CancellationToken::new())
                    .await
                    .unwrap_or_else(|e| panic!("retry open failed (after={after}): {e:?}")),
            };
            store
                .apply_scan_batch(vec![file_row("survive.txt", 7, 77)], vec![], true)
                .await
                .unwrap();

            trigger_power_loss(&st, &disk).await;
            drop(store);

            let disk2 = st.restart();
            let reopened = Store::open(
                &db,
                disk2.db_backend(),
                Role::Home,
                CancellationToken::new(),
            )
            .await
            .unwrap();
            assert_eq!(
                reopened.meta().await.unwrap().counter,
                1,
                "DB wiped after init fail (after={after}, first_was_ok={first_was_ok})"
            );
            assert!(
                reopened
                    .get_path(&NfcPath::parse("survive.txt").unwrap())
                    .await
                    .unwrap()
                    .is_some(),
                "DB wiped after init fsync fail + retry + power loss (after={after})"
            );
            reopened.close().await.unwrap();
        });
    }
}

#[test]
fn vfs_double_crash_on_fresh_open_sync_then_torn_write_never_corrupts() {
    let db_dir = PathBuf::from("/f/.attn");
    let db = db_dir.join("index.sqlite");

    for life1_after in 0..10u64 {
        for life2_after in 0..8u64 {
            block_on(800 + life1_after * 10 + life2_after, async {
                let st = Storage::new(
                    &StorageConfig::default(),
                    800 + life1_after * 10 + life2_after,
                );
                st.user_mkdir(&db_dir).unwrap();
                st.arm(Fault {
                    after: life1_after,
                    kind: FaultKind::CrashBefore {
                        lose_unsynced: true,
                    },
                    under: Some(db_dir.clone()),
                });
                let d1 = st.disk();
                let _ =
                    Store::open(&db, d1.db_backend(), Role::Home, CancellationToken::new()).await;
                st.disarm();

                let d2 = st.restart();
                st.arm(Fault {
                    after: life2_after,
                    kind: FaultKind::Torn {
                        lose_unsynced: true,
                    },
                    under: Some(db_dir.clone()),
                });
                let _ =
                    Store::open(&db, d2.db_backend(), Role::Home, CancellationToken::new()).await;
                st.disarm();

                let d3 = st.restart();
                let reopened = Store::open(
                    &db,
                    d3.db_backend(),
                    Role::Home,
                    CancellationToken::new(),
                )
                .await
                .unwrap_or_else(|e| {
                    panic!(
                        "Life 3 reopen corrupted after life1={life1_after} life2={life2_after}: {e:?}"
                    )
                });
                assert_eq!(reopened.meta().await.unwrap().counter, 0);
                reopened.close().await.unwrap();
            });
        }
    }
}

#[test]
fn vfs_storage_full_returns_io_storage_full_and_preserves_prior_commits() {
    block_on(999, async {
        let cfg = StorageConfig {
            capacity: 256 * 1024,
            ..StorageConfig::default()
        };
        let st = Storage::new(&cfg, 999);
        st.user_mkdir(Path::new("/f/.attn")).unwrap();
        let filler = PathBuf::from("/f/filler.bin");
        st.user_write(&filler, &vec![0u8; 32 * 1024], false)
            .unwrap();
        let db = PathBuf::from("/f/.attn/index.sqlite");
        let disk = st.disk();
        let store = Store::open(&db, disk.db_backend(), Role::Home, CancellationToken::new())
            .await
            .unwrap();

        store
            .apply_scan_batch(vec![file_row("baseline.txt", 1, 10)], vec![], true)
            .await
            .unwrap();

        let mut saw_full = false;
        for i in 0..500usize {
            let batch: Vec<PathRow> = (0..10)
                .map(|j| PathRow {
                    path: NfcPath::parse(format!("dir-{i:04}/file-{j:04}-{}", "x".repeat(80)))
                        .unwrap(),
                    kind: EntryKind::Symlink {
                        target: "t".repeat(200),
                    },
                    size: 0,
                    mtime: UNIX_EPOCH,
                    ctime: UNIX_EPOCH,
                    racy: false,
                    inode: (i * 10 + j) as u64,
                    device: 1,
                    is_conflict: false,
                    original: None,
                })
                .collect();
            match store.apply_scan_batch(batch, vec![], true).await {
                Ok(_) => {}
                Err(StoreError::Io(e)) if e.kind() == ErrorKind::StorageFull => {
                    saw_full = true;
                    break;
                }
                Err(other) => panic!("expected StorageFull, got {other:?}"),
            }
        }
        assert!(saw_full, "expected to hit StorageFull on 256 KiB disk");
        assert!(store.is_poisoned());
        store.close().await.unwrap();

        st.user_remove(&filler).unwrap();
        let disk2 = st.disk();
        let reopened = Store::open(
            &db,
            disk2.db_backend(),
            Role::Home,
            CancellationToken::new(),
        )
        .await
        .unwrap();
        assert!(
            reopened
                .get_path(&NfcPath::parse("baseline.txt").unwrap())
                .await
                .unwrap()
                .is_some()
        );
        assert!(reopened.meta().await.unwrap().counter >= 1);
        reopened.close().await.unwrap();
    });
}

#[test]
fn vfs_terms_and_drop_without_close_survive_power_loss() {
    block_on(42, async {
        let db_dir = PathBuf::from("/f/.attn");
        let st = Storage::new(&StorageConfig::default(), 42);
        st.user_mkdir(&db_dir).unwrap();
        let db = db_dir.join("index.sqlite");
        let disk = st.disk();
        let store = Store::open(&db, disk.db_backend(), Role::Home, CancellationToken::new())
            .await
            .unwrap();

        store.begin_term("term-8".into(), None).await.unwrap();
        store
            .apply_scan_batch(vec![file_row("a", 1, 1)], vec![], true)
            .await
            .unwrap();
        store.begin_term("term-9".into(), None).await.unwrap();
        let expected_meta = store.meta().await.unwrap();

        st.arm(Fault {
            after: 0,
            kind: FaultKind::Fail,
            under: Some(db_dir.clone()),
        });
        drop(store);
        assert_eq!(
            st.fired().failed_writes,
            0,
            "unclosed Store::drop must not perform WAL checkpoint writes"
        );
        st.disarm();

        trigger_power_loss(&st, &disk).await;

        let disk2 = st.restart();
        let reopened = Store::open(
            &db,
            disk2.db_backend(),
            Role::Home,
            CancellationToken::new(),
        )
        .await
        .unwrap();
        assert_eq!(reopened.meta().await.unwrap(), expected_meta);
        assert_eq!(expected_meta.term, "term-9");
        assert!(reopened.trusts("term-8", 1).await.unwrap());
        assert!(!reopened.trusts("term-8", 2).await.unwrap());
        reopened.close().await.unwrap();
    });
}

#[test]
fn vfs_failed_close_checkpoint_returns_error_and_survives_power_loss() {
    let db_dir = PathBuf::from("/f/.attn");
    let db = db_dir.join("index.sqlite");

    for after in 0..6u64 {
        block_on(77 + after, async {
            let st = Storage::new(&StorageConfig::default(), 77 + after);
            st.user_mkdir(&db_dir).unwrap();
            let disk = st.disk();
            let store = Store::open(&db, disk.db_backend(), Role::Home, CancellationToken::new())
                .await
                .unwrap();
            store
                .apply_scan_batch(vec![file_row("persisted.txt", 9, 90)], vec![], true)
                .await
                .unwrap();

            st.arm(Fault {
                after,
                kind: FaultKind::Fail,
                under: Some(db_dir.clone()),
            });
            let res = store.close().await;
            let fired = st.fired().failed_writes;
            st.disarm();

            if fired == 0 {
                assert!(res.is_ok());
            } else {
                let err = res.expect_err("close must surface checkpoint failure");
                assert!(
                    matches!(err, StoreError::Io(_) | StoreError::Sqlite(_)),
                    "{err:?}"
                );
            }

            trigger_power_loss(&st, &disk).await;

            let disk2 = st.restart();
            let reopened = Store::open(
                &db,
                disk2.db_backend(),
                Role::Home,
                CancellationToken::new(),
            )
            .await
            .unwrap();
            assert!(
                reopened
                    .get_path(&NfcPath::parse("persisted.txt").unwrap())
                    .await
                    .unwrap()
                    .is_some()
            );
            reopened.close().await.unwrap();
        });
    }
}

#[test]
fn vfs_parity_symlink_readonly_cancel_and_relative_path_rejection() {
    block_on(123, async {
        let st = Storage::new(&StorageConfig::default(), 123);
        st.user_mkdir(Path::new("/f/.attn")).unwrap();
        let disk = st.disk();

        assert!(matches!(
            Store::open(
                Path::new("rel/index.sqlite"),
                disk.db_backend(),
                Role::Home,
                CancellationToken::new()
            )
            .await,
            Err(StoreError::InvalidArgument(_))
        ));

        let real_db = PathBuf::from("/f/.attn/real.sqlite");
        let link_db = PathBuf::from("/f/.attn/link.sqlite");
        disk.make_symlink(&real_db, &link_db).await.unwrap();
        assert!(matches!(
            Store::open(
                &link_db,
                disk.db_backend(),
                Role::Home,
                CancellationToken::new()
            )
            .await,
            Err(StoreError::Io(_) | StoreError::Sqlite(_))
        ));

        let ro_dir = PathBuf::from("/f/ro_attn");
        st.user_mkdir(&ro_dir).unwrap();
        st.user_set_mode(&ro_dir, 0o555).unwrap();
        assert!(matches!(
            Store::open(
                &ro_dir.join("index.sqlite"),
                disk.db_backend(),
                Role::Home,
                CancellationToken::new()
            )
            .await,
            Err(StoreError::Io(_) | StoreError::Sqlite(_))
        ));

        let cancel = CancellationToken::new();
        let store = Store::open(&real_db, disk.db_backend(), Role::Home, cancel.clone())
            .await
            .unwrap();
        cancel.cancel();
        assert!(matches!(store.meta().await, Err(StoreError::Cancelled)));
        assert!(!store.is_poisoned());
        store.close().await.unwrap();

        // Pre-existing leftover `.init-*` files on Vfs are skipped and swept on open.
        let sweep_db = PathBuf::from("/f/.attn/sweep.sqlite");
        st.user_write(Path::new("/f/.attn/.sweep.sqlite.init-1"), b"stale", false)
            .unwrap();
        let swept = Store::open(
            &sweep_db,
            disk.db_backend(),
            Role::Home,
            CancellationToken::new(),
        )
        .await
        .expect("VFS open must skip colliding .init-1 and sweep leftovers");
        swept.close().await.unwrap();
        assert!(
            !st.tree(Path::new("/f/.attn"), &[])
                .keys()
                .any(|k| k.contains(".sweep.sqlite.init-")),
            "leftover .init-* file was not swept on Vfs"
        );
    });
}

#[test]
fn vfs_seeded_checkpoint_cancel_keeps_committed_ok_and_survives_power_loss() {
    // Exercises VfsDisk::checkpoint_should_cancel() across seeds: even when the
    // post-commit checkpoint is cancelled, every commit returns Ok and survives
    // subsequent power loss.
    let mut cancelled_seeds = 0usize;
    for seed in 0..60u64 {
        let mut hit_cancel = false;
        block_on(seed, async {
            let st = Storage::new(&StorageConfig::default(), seed);
            st.user_mkdir(Path::new("/f/.attn")).unwrap();
            let db = PathBuf::from("/f/.attn/ckpt_cancel.sqlite");
            let disk = st.disk();
            let store = Store::open(&db, disk.db_backend(), Role::Home, CancellationToken::new())
                .await
                .unwrap();

            // Each batch writes ~60 KiB of rows (~25+ WAL pages), so 30 batches
            // cross `WAL_CHECKPOINT_PAGES` (512) cleanly in a few milliseconds.
            let target_payload = "y".repeat(400);
            for batch_idx in 0..30usize {
                let batch: Vec<PathRow> = (0..120usize)
                    .map(|j| PathRow {
                        path: NfcPath::parse(format!("b{batch_idx:02}/f-{j:03}")).unwrap(),
                        kind: EntryKind::Symlink {
                            target: target_payload.clone(),
                        },
                        size: 0,
                        mtime: UNIX_EPOCH,
                        ctime: UNIX_EPOCH,
                        racy: false,
                        inode: (batch_idx * 120 + j) as u64,
                        device: 1,
                        is_conflict: false,
                        original: None,
                    })
                    .collect();
                let c = store
                    .apply_scan_batch(batch, vec![], true)
                    .await
                    .expect("checkpoint cancel must never fail a committed batch");
                assert_eq!(c, (batch_idx + 1) as u64);
                let wal_len = st
                    .tree(Path::new("/f/.attn"), &[])
                    .into_iter()
                    .find(|(k, _)| k.ends_with("-wal"))
                    .and_then(|(_, it)| match it {
                        Item::File { content, .. } => Some(content.len()),
                        _ => None,
                    })
                    .unwrap_or(0);
                // If WAL exceeded 512 * 4096 bytes after a commit, that commit's
                // post-commit checkpoint was cancelled from the seed.
                if wal_len > 512 * 4096 {
                    hit_cancel = true;
                }
            }

            trigger_power_loss(&st, &disk).await;
            drop(store);

            let disk2 = st.restart();
            let reopened = Store::open(
                &db,
                disk2.db_backend(),
                Role::Home,
                CancellationToken::new(),
            )
            .await
            .unwrap();
            assert_eq!(reopened.meta().await.unwrap().counter, 30);
            reopened.close().await.unwrap();
        });
        if hit_cancel {
            cancelled_seeds += 1;
            if cancelled_seeds >= 2 {
                break;
            }
        }
    }
    assert!(
        cancelled_seeds >= 2,
        "expected seeded checkpoint cancellation to fire across seeds, got {cancelled_seeds}"
    );
}

/// After a failed fsync, a system reads the new bytes and takes them for written, though
/// they are not on the disk. The next fsync says that all is well. Or it reads the old bytes
/// again. Then the power goes, or another step fails, at any step of what comes after. The
/// table is whole each time, and has each commit that was confirmed.
#[test]
fn vfs_failed_sync_then_power_loss_at_any_later_step_keeps_the_table_whole() {
    let dir = PathBuf::from("/f/.attn");
    let db = dir.join("i.db");
    // Long names, and more of them each time: a commit changes many pages and adds some.
    let rows = |hash: u8| -> Vec<PathRow> {
        let name = |i| format!("{:04}-{}", (i * 37) % 1000, "x".repeat(60));
        let many = 40 + 10 * u64::from(hash);
        (0..many).map(|i| file_row(&name(i), hash, i)).collect()
    };
    let open = async |st: &Storage| {
        Store::open(
            &db,
            st.disk().db_backend(),
            Role::Home,
            CancellationToken::new(),
        )
        .await
    };
    // Two commits and a close. Says after each what a power loss must not take.
    let work = async |st: &Storage, first: u8, acked: &AtomicU64| -> Result<(), StoreError> {
        let store = open(st).await?;
        for hash in [first, first + 1] {
            store.apply_scan_batch(rows(hash), vec![], true).await?;
            acked.store(u64::from(hash), Ordering::Relaxed);
        }
        store.close().await
    };
    let fault = |after, kind| Fault {
        after,
        kind,
        under: Some(dir.clone()),
    };
    let run = async |seed, failed, kind, stop| {
        // Another one for each case: it draws which bytes the system reads again.
        let seed = (seed << 32) + (failed << 16) + stop;
        let st = Storage::new(&StorageConfig::default(), seed);
        st.user_mkdir(&dir).expect("a folder");
        let acked = AtomicU64::new(0);
        work(&st, 1, &acked).await.expect("no fault yet");
        st.arm(fault(failed, FaultKind::Fail));
        let _ = work(&st, 3, &acked).await;
        if st.fired().failed_syncs == 0 {
            return (st.fired(), true);
        }
        st.arm(fault(stop, kind));
        let done = work(&st, 5, &acked).await;
        let fired = st.fired();
        st.disarm();
        let what = format!("seed {seed:#x}, failed at {failed}, then {kind:?} at {stop}");
        let is_over = fired.crashes == 0 && fired.failed_writes == 1;
        if is_over {
            done.unwrap_or_else(|e| panic!("{what}: a sync that failed before: {e}"));
        }
        st.restart();

        let store = open(&st).await.unwrap_or_else(|e| panic!("{what}: {e}"));
        assert_eq!(store.damage().await.expect("a check"), None, "{what}");
        let (_, paths, _) = store.full_snapshot().await.expect("rows");
        let has = match paths.first().map(|row| &row.kind) {
            Some(EntryKind::File { hash, .. }) => hash.0[0],
            other => panic!("{what}: {other:?}"),
        };
        let mut whole = rows(has);
        whole.sort_by(|a, b| a.path.cmp(&b.path));
        assert_eq!(paths, whole, "{what}: half a commit");
        let acked = acked.load(Ordering::Relaxed);
        assert!(u64::from(has) >= acked, "{what}: {has} lost {acked}");
        store.close().await.expect("a close");
        (fired, is_over)
    };
    // Of the write that tears, a part gets to the disk, and nothing else that was not synced.
    let lose_unsynced = true;
    let kinds = [FaultKind::Torn { lose_unsynced }, FaultKind::Fail];
    // Each count goes on until there is no such step any more.
    let mut cases = 0;
    'failed: for failed in 0.. {
        for (seed, kind) in [(0_u64, kinds[0]), (1, kinds[0]), (2, kinds[1])] {
            for stop in 0.. {
                let (fired, is_over) = block_on(0, run(seed, failed, kind, stop));
                if fired.failed_writes == 0 {
                    break 'failed;
                }
                if is_over {
                    break;
                }
                cases += 1;
            }
        }
    }
    assert!(cases > 500, "{cases}");
}

/// A home that has begun very many terms still knows the newest 10,000 that have ended.
/// Older ones go, so that the table does not grow for ever.
#[test]
fn a_home_forgets_only_its_oldest_terms() {
    block_on(0, async {
        let st = Storage::new(&StorageConfig::default(), 0);
        st.user_mkdir(Path::new("/f/.attn")).unwrap();
        let db = PathBuf::from("/f/.attn/index.sqlite");
        let backend = st.disk().db_backend();
        let store = Store::open(&db, backend, Role::Home, CancellationToken::new());
        let store = store.await.unwrap();
        // The last one has not ended.
        for n in 0..10_002 {
            store.begin_term(format!("term {n}"), None).await.unwrap();
        }
        for (n, is_known) in [(0, false), (1, true), (5_000, true), (10_001, true)] {
            let trusted = store.trusts(&format!("term {n}"), 0).await.unwrap();
            assert_eq!(trusted, is_known, "term {n}");
        }
        store.close().await.unwrap();
    });
}
