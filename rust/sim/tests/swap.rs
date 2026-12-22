use std::collections::BTreeMap;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::time::{Duration, UNIX_EPOCH};

use attnsync_clock::Clock;
use attnsync_disk::{
    ApplyMeta, CrashPoint, DEFAULT_TRASH_MAX_AGE, Disk, IgnoreList, IgnoreRule, RACY_WINDOW,
    ScanError, ScanOptions, StageAllocator, StageWriter, StagedContent, SwapContext, SwapError,
    SwapHook, SwapOutcome, apply_create, apply_create_dir, apply_delete, apply_delete_dir,
    apply_rename_case, apply_replace, move_to_trash, prune_trash, recover_intents, scan_full,
};
use attnsync_kernel::{MachineTag, RelPath, conflict_copy_path};
use attnsync_sim::{Fault, FaultKind, Item, Storage, StorageConfig, block_on};
use attnsync_store::{
    AgreedRow, AgreedStamp, AgreedTermMode, EntryKind, Hash, IntentOp, NewIntent, NfcPath, Role,
    Store, StoreError,
};
use tokio_util::sync::CancellationToken;

const FOLDER: &str = "/folder";
const STAGE: &str = "/folder/.attn/stage";
const MARKER: &str = "/folder/.attn/marker";
const TRASH: &str = "/trash";
const DB_DIR: &str = "/data";
const DB_PATH: &str = "/data/index.sqlite";

fn blake3_hash(bytes: &[u8]) -> Hash {
    Hash(*blake3::hash(bytes).as_bytes())
}

fn setup_env(st: &Storage) {
    st.user_mkdir(Path::new("/folder/.attn/stage")).unwrap();
    st.user_write(Path::new(MARKER), b"marker", false).unwrap();
    st.user_mkdir(Path::new(TRASH)).unwrap();
    st.user_mkdir(Path::new(DB_DIR)).unwrap();
}

async fn adv(clock: &attnsync_sim::SimClock, d: Duration) {
    clock.sleep_until(clock.instant() + d).await;
}

fn attn_ignores() -> IgnoreList {
    IgnoreList::new(vec![
        IgnoreRule::new(".DS_Store", true),
        IgnoreRule::new(".seed-transfer-*", true),
        IgnoreRule::new(".*.tmp.*", true),
    ])
}

fn machine_tag() -> MachineTag {
    MachineTag::parse("mac").unwrap()
}

fn make_ctx<'a>(
    beh: attnsync_disk::FsBehavior,
    ignores: &'a IgnoreList,
    machine: &'a MachineTag,
    stage_alloc: &'a StageAllocator,
    hook: Option<&'a dyn SwapHook>,
) -> SwapContext<'a> {
    SwapContext {
        root: Path::new(FOLDER),
        stage_dir: Path::new(STAGE),
        marker_abs: Path::new(MARKER),
        trash_dir: Path::new(TRASH),
        fs_behavior: beh,
        ignores,
        machine,
        stage_alloc,
        accepted_keep_last: 16,
        hook,
    }
}

struct FnHook {
    target_point: CrashPoint,
    action: Box<dyn Fn() + Send + Sync>,
}

impl SwapHook for FnHook {
    fn on_point(&self, point: CrashPoint) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        if point == self.target_point {
            (self.action)();
        }
        Box::pin(async {})
    }
}

fn tree_contains_file_bytes(tree: &BTreeMap<String, Item>, expected: &[u8]) -> bool {
    tree.values()
        .any(|it| matches!(it, Item::File { content, .. } if content.as_slice() == expected))
}

async fn assert_store_matches_disk(
    st: &Storage,
    store: &Store,
    ignores: &IgnoreList,
    beh: attnsync_disk::FsBehavior,
) {
    let (_, rows) = store.snapshot().await.unwrap();
    let mut db: BTreeMap<String, String> = BTreeMap::new();
    for r in rows {
        let d = match r.kind {
            EntryKind::File { hash, exec } => format!("F {} {}", hash, exec),
            EntryKind::Folder => "D".into(),
            EntryKind::Symlink { target } => format!("L {target}"),
        };
        db.insert(r.path.into_string(), d);
    }
    let mut disk: BTreeMap<String, String> = BTreeMap::new();
    for (p, it) in st.tree(Path::new(FOLDER), &[".attn"]) {
        use unicode_normalization::UnicodeNormalization;
        let p_nfc: String = p.nfc().collect();
        if ignores.is_ignored_path(&p_nfc, beh) {
            continue;
        }
        let d = match it {
            Item::File { content, exec } => format!("F {} {}", blake3_hash(&content), exec),
            Item::Dir => "D".into(),
            Item::Symlink(t) => format!("L {}", t.display()),
        };
        disk.insert(p_nfc, d);
    }
    assert_eq!(
        db, disk,
        "store table diverged from disk after recovery + scan"
    );
}

#[test]
fn trash_same_fs_cross_fs_symlink_retention_ancestor_collision_and_prune() {
    for cross_fs in [false, true] {
        block_on(if cross_fs { 502 } else { 501 }, async move {
            let cfg = StorageConfig {
                second_fs: cross_fs.then(|| PathBuf::from(TRASH)),
                ..StorageConfig::default()
            };
            let st = Storage::new(&cfg, if cross_fs { 502 } else { 501 });
            setup_env(&st);
            let clock = st.clock();
            let disk = st.disk();

            // 1. Old file (year 2020 mtime) moved to trash MUST get `mtime = now`
            //    so it keeps its full 30-day retention window.
            let ancient = UNIX_EPOCH + Duration::from_secs(1_577_836_800);
            st.user_write(Path::new("/folder/notes"), b"v1", false)
                .unwrap();
            st.user_set_mode(Path::new("/folder/notes"), 0o755).unwrap();
            st.user_set_mtime(Path::new("/folder/notes"), ancient)
                .unwrap();

            let now1 = clock.now();
            let p1 = move_to_trash(
                &disk,
                Path::new("/folder/notes"),
                &NfcPath::parse("notes").unwrap(),
                Path::new(TRASH),
                now1,
            )
            .await
            .unwrap();
            assert_eq!(p1, Path::new("/trash/notes"));
            let m1 = disk.lstat(&p1).await.unwrap();
            assert_eq!(m1.mtime, now1, "trashed file must have mtime = now");
            assert!(m1.exec, "trashed file must preserve exec bit");
            assert!(disk.lstat(Path::new("/folder/notes")).await.is_err());

            // 2. Collision at `/trash/notes` disambiguates without overwriting.
            st.user_write(Path::new("/folder/notes"), b"v2", false)
                .unwrap();
            let p2 = move_to_trash(
                &disk,
                Path::new("/folder/notes"),
                &NfcPath::parse("notes").unwrap(),
                Path::new(TRASH),
                now1,
            )
            .await
            .unwrap();
            assert_ne!(p2, p1);
            assert!(disk.lstat(&p1).await.is_ok());

            // 3. Ancestor type collision: trashing `notes/page.md` moves aside
            //    blocking file `/trash/notes`, creates dir `/trash/notes/`, and
            //    places `/trash/notes/page.md`!
            st.user_mkdir(Path::new("/folder/notes")).unwrap();
            st.user_write(Path::new("/folder/notes/page.md"), b"nested", false)
                .unwrap();
            let p3 = move_to_trash(
                &disk,
                Path::new("/folder/notes/page.md"),
                &NfcPath::parse("notes/page.md").unwrap(),
                Path::new(TRASH),
                now1,
            )
            .await
            .unwrap();
            assert_eq!(p3, Path::new("/trash/notes/page.md"));
            // All three trashed payloads survive!
            let trash_tree = st.tree(Path::new(TRASH), &[]);
            assert!(tree_contains_file_bytes(&trash_tree, b"v1"));
            assert!(tree_contains_file_bytes(&trash_tree, b"v2"));
            assert!(tree_contains_file_bytes(&trash_tree, b"nested"));

            // 4. Symlink moved to trash is recreated with `mtime = now` (both
            //    same-FS and cross-FS) and never followed.
            disk.make_symlink(Path::new("target.md"), Path::new("/folder/link"))
                .await
                .unwrap();
            let p_link = move_to_trash(
                &disk,
                Path::new("/folder/link"),
                &NfcPath::parse("link").unwrap(),
                Path::new(TRASH),
                now1,
            )
            .await
            .unwrap();
            let lm = disk.lstat(&p_link).await.unwrap();
            assert_eq!(lm.file_type, attnsync_disk::FileType::Symlink);
            assert_eq!(
                disk.read_link(&p_link).await.unwrap(),
                Path::new("target.md")
            );

            // 5. Orphan `.attnsync-trash-tmp-99` swept by `prune_trash`; 29-day items
            //    kept; 31-day items deleted along with empty subdirs; trash root
            //    itself stays.
            st.user_write(Path::new("/trash/.attnsync-trash-tmp-99"), b"orphan", false)
                .unwrap();
            let day29 = now1 + Duration::from_secs(29 * 24 * 3600);
            let pruned_29 = prune_trash(&disk, Path::new(TRASH), day29, DEFAULT_TRASH_MAX_AGE)
                .await
                .unwrap();
            assert_eq!(pruned_29, 0, "29-day items must be kept");
            assert!(
                disk.lstat(Path::new("/trash/.attnsync-trash-tmp-99"))
                    .await
                    .is_err(),
                "orphan .attnsync-trash-tmp-* must be swept"
            );

            let day31 = now1 + Duration::from_secs(31 * 24 * 3600);
            let pruned_31 = prune_trash(&disk, Path::new(TRASH), day31, DEFAULT_TRASH_MAX_AGE)
                .await
                .unwrap();
            assert_eq!(pruned_31, 4, "all 4 expired trash items must be pruned");
            assert!(
                st.tree(Path::new(TRASH), &[]).is_empty(),
                "empty subdirs must be removed"
            );
            assert!(
                disk.lstat(Path::new(TRASH)).await.is_ok(),
                "trash root dir itself must never be deleted"
            );
        });
    }
}

#[test]
fn swap_replace_create_delete_dirs_rename_case_and_races() {
    block_on(510, async {
        let st = Storage::new(&StorageConfig::default(), 510);
        setup_env(&st);
        let clock = st.clock();
        let disk = st.disk();
        let beh = disk.fs_behavior(Path::new("/folder/.attn")).await.unwrap();
        let ignores = attn_ignores();
        let machine = machine_tag();
        let cancel = CancellationToken::new();

        let store = Store::open(
            Path::new(DB_PATH),
            disk.db_backend(),
            Role::Outpost,
            cancel.clone(),
        )
        .await
        .unwrap();
        store
            .switch_agreed_term("T1".into(), 0, AgreedTermMode::DiscardRows)
            .await
            .unwrap();

        let alloc = StageAllocator::new();
        let ctx = make_ctx(beh, &ignores, &machine, &alloc, None);
        let t_old = clock.now();

        // 1. Streaming `StageWriter`: hash mismatch cleans up stage & fails;
        //    valid stream produces `StagedFile`.
        let mut bad_w = StageWriter::begin(disk.clone(), PathBuf::from(STAGE), &alloc, 4)
            .await
            .unwrap();
        bad_w.write_chunk(b"abcd").await.unwrap();
        let mismatch = bad_w
            .finish(blake3_hash(b"wrong"), false, t_old)
            .await
            .unwrap_err();
        assert!(matches!(mismatch, SwapError::HashMismatch { .. }));
        assert!(st.tree(Path::new(STAGE), &[]).is_empty());

        // 2. `apply_create_dir` + `apply_create` inside RO parent.
        let r_dir = apply_create_dir(
            &disk,
            &clock,
            &store,
            &ctx,
            NfcPath::parse("sub").unwrap(),
            ApplyMeta {
                agreed: Some(AgreedStamp {
                    term: "T1".into(),
                    counter: 1,
                }),
                accepted: None,
                bump_counter: true,
            },
        )
        .await
        .unwrap();
        assert!(matches!(r_dir, SwapOutcome::Applied { counter: 1, .. }));

        st.user_set_mode(Path::new("/folder/sub"), 0o555).unwrap();
        let mut w = StageWriter::begin(disk.clone(), PathBuf::from(STAGE), &alloc, 5)
            .await
            .unwrap();
        w.write_chunk(b"he").await.unwrap();
        w.write_chunk(b"llo").await.unwrap();
        let staged = w.finish(blake3_hash(b"hello"), true, t_old).await.unwrap();
        let r_create = apply_create(
            &disk,
            &clock,
            &store,
            &ctx,
            NfcPath::parse("sub/a.txt").unwrap(),
            StagedContent::StagedFile(staged),
            ApplyMeta {
                agreed: Some(AgreedStamp {
                    term: "T1".into(),
                    counter: 2,
                }),
                accepted: None,
                bump_counter: true,
            },
        )
        .await
        .unwrap();
        assert!(matches!(
            r_create,
            SwapOutcome::Applied {
                counter: 2,
                row: Some(_)
            }
        ));
        assert!(
            !disk
                .lstat(Path::new("/folder/sub"))
                .await
                .unwrap()
                .owner_writable,
            "RO parent must be restored after apply_create"
        );

        // 3. Concurrent file at free name (`BeforeCreateRename` hook) returns
        //    `AlreadyExists` without overwriting!
        let st_hook = st.clone();
        let create_race_hook = FnHook {
            target_point: CrashPoint::BeforeCreateRename,
            action: Box::new(move || {
                st_hook
                    .user_write(Path::new("/folder/sub/free.txt"), b"user-won", false)
                    .unwrap();
            }),
        };
        let ctx_create_race = make_ctx(beh, &ignores, &machine, &alloc, Some(&create_race_hook));
        let r_exists = apply_create(
            &disk,
            &clock,
            &store,
            &ctx_create_race,
            NfcPath::parse("sub/free.txt").unwrap(),
            StagedContent::Bytes {
                bytes: b"remote".to_vec(),
                hash: blake3_hash(b"remote"),
                exec: false,
                mtime: t_old,
            },
            ApplyMeta::default(),
        )
        .await
        .unwrap();
        assert_eq!(r_exists, SwapOutcome::AlreadyExists);
        assert!(
            matches!(
                st.tree(Path::new("/folder/sub"), &[]).get("free.txt"),
                Some(Item::File { content, .. }) if content == b"user-won"
            ),
            "existing file at free name must never be overwritten"
        );
        assert!(
            !disk
                .lstat(Path::new("/folder/sub"))
                .await
                .unwrap()
                .owner_writable
        );

        // 4. `apply_replace` with concurrent edit (`BeforeSwap` hook) keeps
        //    concurrent edit as a conflict copy and commits ONLY target to `agreed`.
        let st_hook2 = st.clone();
        let replace_race_hook = FnHook {
            target_point: CrashPoint::BeforeSwap,
            action: Box::new(move || {
                st_hook2
                    .user_write(Path::new("/folder/sub/a.txt"), b"local-edit", false)
                    .unwrap();
            }),
        };
        let ctx_rep_race = make_ctx(beh, &ignores, &machine, &alloc, Some(&replace_race_hook));
        let r_conf = apply_replace(
            &disk,
            &clock,
            &store,
            &ctx_rep_race,
            NfcPath::parse("sub/a.txt").unwrap(),
            Some(EntryKind::File {
                hash: blake3_hash(b"hello"),
                exec: true,
            }),
            StagedContent::Bytes {
                bytes: b"remote-v2".to_vec(),
                hash: blake3_hash(b"remote-v2"),
                exec: false,
                mtime: t_old,
            },
            ApplyMeta {
                agreed: Some(AgreedStamp {
                    term: "T1".into(),
                    counter: 3,
                }),
                accepted: None,
                bump_counter: true,
            },
        )
        .await
        .unwrap();
        let conflict_path = match r_conf {
            SwapOutcome::ReplacedWithConflict {
                conflict_row: Some(conflict_row),
                ..
            } => {
                assert!(conflict_row.is_conflict);
                assert_eq!(
                    conflict_row.original.as_ref().map(NfcPath::as_str),
                    Some("sub/a.txt")
                );
                conflict_row.path
            }
            other => panic!("expected ReplacedWithConflict with conflict_row, got {other:?}"),
        };
        assert!(
            !store
                .list_agreed()
                .await
                .unwrap()
                .iter()
                .any(|r| r.path == conflict_path),
            "conflict copy must NEVER enter agreed"
        );

        // 5. `apply_replace` when unexpected directory appears (`BeforeSwap` hook)
        //    swaps it back untouched and returns `UnexpectedDir`.
        st.user_write(Path::new("/folder/dir_race.txt"), b"old", false)
            .unwrap();
        let st_hook3 = st.clone();
        let dir_hook = FnHook {
            target_point: CrashPoint::BeforeSwap,
            action: Box::new(move || {
                st_hook3
                    .user_remove(Path::new("/folder/dir_race.txt"))
                    .unwrap();
                st_hook3
                    .user_mkdir(Path::new("/folder/dir_race.txt"))
                    .unwrap();
                st_hook3
                    .user_write(
                        Path::new("/folder/dir_race.txt/precious.md"),
                        b"inside-dir",
                        false,
                    )
                    .unwrap();
            }),
        };
        let ctx_dir_race = make_ctx(beh, &ignores, &machine, &alloc, Some(&dir_hook));
        let r_udir = apply_replace(
            &disk,
            &clock,
            &store,
            &ctx_dir_race,
            NfcPath::parse("dir_race.txt").unwrap(),
            Some(EntryKind::File {
                hash: blake3_hash(b"old"),
                exec: false,
            }),
            StagedContent::Bytes {
                bytes: b"new".to_vec(),
                hash: blake3_hash(b"new"),
                exec: false,
                mtime: t_old,
            },
            ApplyMeta::default(),
        )
        .await
        .unwrap();
        assert_eq!(r_udir, SwapOutcome::UnexpectedDir);
        assert!(matches!(
            st.tree(Path::new("/folder"), &[".attn"])
                .get("dir_race.txt/precious.md"),
            Some(Item::File { content, .. }) if content == b"inside-dir"
        ));

        // 6. `apply_delete` with concurrent edit puts the file back untouched;
        //    with matching content moves it to trash.
        st.user_write(Path::new("/folder/del.txt"), b"v1", false)
            .unwrap();
        let st_hook4 = st.clone();
        let del_hook = FnHook {
            target_point: CrashPoint::BeforeDeleteRename,
            action: Box::new(move || {
                st_hook4
                    .user_write(Path::new("/folder/del.txt"), b"edited", false)
                    .unwrap();
            }),
        };
        let ctx_del_race = make_ctx(beh, &ignores, &machine, &alloc, Some(&del_hook));
        let r_del_ch = apply_delete(
            &disk,
            &clock,
            &store,
            &ctx_del_race,
            NfcPath::parse("del.txt").unwrap(),
            EntryKind::File {
                hash: blake3_hash(b"v1"),
                exec: false,
            },
            ApplyMeta::default(),
        )
        .await
        .unwrap();
        assert_eq!(
            r_del_ch,
            SwapOutcome::TargetChanged {
                restored_as_conflict: None
            }
        );
        assert!(matches!(
            st.tree(Path::new("/folder"), &[".attn"]).get("del.txt"),
            Some(Item::File { content, .. }) if content == b"edited"
        ));

        // 7. `apply_delete_dir`: refuses non-junk dir untouched; deletes `(?d)` junk dir.
        st.user_mkdir(Path::new("/folder/junkdir")).unwrap();
        st.user_write(Path::new("/folder/junkdir/.DS_Store"), b"j", false)
            .unwrap();
        st.user_write(Path::new("/folder/junkdir/real.txt"), b"keep", false)
            .unwrap();
        let r_nonempty = apply_delete_dir(
            &disk,
            &store,
            &ctx,
            NfcPath::parse("junkdir").unwrap(),
            ApplyMeta::default(),
        )
        .await
        .unwrap();
        assert_eq!(r_nonempty, SwapOutcome::DirNotEmpty);
        assert!(
            disk.lstat(Path::new("/folder/junkdir/.DS_Store"))
                .await
                .is_ok(),
            "scan-first must not delete junk when non-junk file is present"
        );
        st.user_remove(Path::new("/folder/junkdir/real.txt"))
            .unwrap();
        let r_deldir = apply_delete_dir(
            &disk,
            &store,
            &ctx,
            NfcPath::parse("junkdir").unwrap(),
            ApplyMeta::default(),
        )
        .await
        .unwrap();
        assert!(matches!(r_deldir, SwapOutcome::Applied { .. }));
        assert!(disk.lstat(Path::new("/folder/junkdir")).await.is_err());

        store.close().await.unwrap();
    });

    // 8. `swap_unsupported` returns `SwapError::SwapUnsupported`, restores RO
    //    parent, cleans stage & intent, and NEVER falls back.
    block_on(511, async {
        let cfg = StorageConfig {
            swap_supported: false,
            ..StorageConfig::default()
        };
        let st = Storage::new(&cfg, 511);
        setup_env(&st);
        let clock = st.clock();
        let disk = st.disk();
        let beh = disk.fs_behavior(Path::new("/folder/.attn")).await.unwrap();
        let ignores = attn_ignores();
        let machine = machine_tag();
        let store = Store::open(
            Path::new(DB_PATH),
            disk.db_backend(),
            Role::Home,
            CancellationToken::new(),
        )
        .await
        .unwrap();
        let alloc = StageAllocator::new();
        let ctx = make_ctx(beh, &ignores, &machine, &alloc, None);
        st.user_mkdir(Path::new("/folder/ro")).unwrap();
        st.user_write(Path::new("/folder/ro/a.txt"), b"orig", false)
            .unwrap();
        st.user_set_mode(Path::new("/folder/ro"), 0o555).unwrap();

        let err = apply_replace(
            &disk,
            &clock,
            &store,
            &ctx,
            NfcPath::parse("ro/a.txt").unwrap(),
            Some(EntryKind::File {
                hash: blake3_hash(b"orig"),
                exec: false,
            }),
            StagedContent::Bytes {
                bytes: b"new".to_vec(),
                hash: blake3_hash(b"new"),
                exec: false,
                mtime: clock.now(),
            },
            ApplyMeta::default(),
        )
        .await
        .unwrap_err();
        assert!(matches!(err, SwapError::SwapUnsupported), "{err:?}");
        assert!(store.list_intents().await.unwrap().is_empty());
        assert!(st.tree(Path::new(STAGE), &[]).is_empty());
        assert!(
            !disk
                .lstat(Path::new("/folder/ro"))
                .await
                .unwrap()
                .owner_writable
        );
        assert!(matches!(
            st.tree(Path::new("/folder/ro"), &[]).get("a.txt"),
            Some(Item::File { content, .. }) if content == b"orig"
        ));
        store.close().await.unwrap();
    });

    // 9. Low disk space (1% floor) fails cleanly without touching target.
    block_on(512, async {
        let cfg = StorageConfig {
            capacity: 100 * 1024,
            ..StorageConfig::default()
        };
        let st = Storage::new(&cfg, 512);
        setup_env(&st);
        let disk = st.disk();
        // Fill 99.5% of disk so remaining space is < 1% of total.
        st.user_write(Path::new("/folder/fill.bin"), &vec![0u8; 99 * 1024], false)
            .unwrap();
        let alloc = StageAllocator::new();
        let err = StageWriter::begin(disk.clone(), PathBuf::from(STAGE), &alloc, 512)
            .await
            .err()
            .expect("expected LowDiskSpace");
        assert!(matches!(err, SwapError::LowDiskSpace { .. }), "{err:?}");
    });
}

#[derive(Clone, Copy, Debug)]
enum SwapScenario {
    ReplaceMatchRo,
    ReplaceConflict,
    ReplaceUnexpectedDir,
    ReplaceFileWithFolder,
    ReplaceFileWithSymlink,
    CreateRo,
    CreateDir,
    DeleteMatchRo,
    DeleteChangedTarget,
    DeleteDirWithJunk,
    RenameCaseApfs3WayRo,
    ReplaceCrossFsTrash,
}

const ALL_SCENARIOS: [SwapScenario; 12] = [
    SwapScenario::ReplaceMatchRo,
    SwapScenario::ReplaceConflict,
    SwapScenario::ReplaceUnexpectedDir,
    SwapScenario::ReplaceFileWithFolder,
    SwapScenario::ReplaceFileWithSymlink,
    SwapScenario::CreateRo,
    SwapScenario::CreateDir,
    SwapScenario::DeleteMatchRo,
    SwapScenario::DeleteChangedTarget,
    SwapScenario::DeleteDirWithJunk,
    SwapScenario::RenameCaseApfs3WayRo,
    SwapScenario::ReplaceCrossFsTrash,
];

#[test]
fn c421_crash_at_every_disk_write_of_every_swap_kind_preserves_ledger_and_recovers_idempotently() {
    let fault_kinds = [
        FaultKind::CrashBefore {
            lose_unsynced: false,
        },
        FaultKind::CrashBefore {
            lose_unsynced: true,
        },
        FaultKind::CrashAfter {
            lose_unsynced: false,
        },
        FaultKind::CrashAfter {
            lose_unsynced: true,
        },
        FaultKind::Torn {
            lose_unsynced: true,
        },
    ];

    for scenario in ALL_SCENARIOS {
        let mut total_crashes = 0u64;
        for kind in fault_kinds {
            for after in 0u64.. {
                let mut crashed = false;
                let seed = 1000 + after;
                block_on(seed, async {
                    let cfg = match scenario {
                        SwapScenario::RenameCaseApfs3WayRo => StorageConfig {
                            case_insensitive: true,
                            normalization_insensitive: true,
                            ..StorageConfig::default()
                        },
                        SwapScenario::ReplaceCrossFsTrash => StorageConfig {
                            second_fs: Some(PathBuf::from(TRASH)),
                            ..StorageConfig::default()
                        },
                        _ => StorageConfig::default(),
                    };
                    let st = Storage::new(&cfg, seed);
                    setup_env(&st);
                    let clock = st.clock();
                    let disk = st.disk();
                    let beh = disk.fs_behavior(Path::new("/folder/.attn")).await.unwrap();
                    let ignores = attn_ignores();
                    let machine = machine_tag();
                    let cancel = CancellationToken::new();

                    // Initial fixture per scenario.
                    let mut expect_ro_parent: Option<&str> = None;
                    match scenario {
                        SwapScenario::ReplaceMatchRo => {
                            st.user_mkdir(Path::new("/folder/ro")).unwrap();
                            st.user_write(Path::new("/folder/ro/doc.md"), b"OLD-V1", false)
                                .unwrap();
                            st.user_set_mode(Path::new("/folder/ro"), 0o555).unwrap();
                            expect_ro_parent = Some("/folder/ro");
                        }
                        SwapScenario::ReplaceConflict
                        | SwapScenario::ReplaceUnexpectedDir
                        | SwapScenario::ReplaceFileWithFolder
                        | SwapScenario::ReplaceFileWithSymlink
                        | SwapScenario::ReplaceCrossFsTrash => {
                            st.user_write(Path::new("/folder/doc.md"), b"OLD-V1", false)
                                .unwrap();
                        }
                        SwapScenario::CreateRo => {
                            st.user_mkdir(Path::new("/folder/ro")).unwrap();
                            st.user_set_mode(Path::new("/folder/ro"), 0o555).unwrap();
                            expect_ro_parent = Some("/folder/ro");
                        }
                        SwapScenario::CreateDir => {}
                        SwapScenario::DeleteMatchRo => {
                            st.user_mkdir(Path::new("/folder/ro")).unwrap();
                            st.user_write(Path::new("/folder/ro/doc.md"), b"OLD-V1", false)
                                .unwrap();
                            st.user_set_mode(Path::new("/folder/ro"), 0o555).unwrap();
                            expect_ro_parent = Some("/folder/ro");
                        }
                        SwapScenario::DeleteChangedTarget => {
                            st.user_write(Path::new("/folder/doc.md"), b"USER-EDITED", false)
                                .unwrap();
                        }
                        SwapScenario::DeleteDirWithJunk => {
                            st.user_mkdir(Path::new("/folder/olddir")).unwrap();
                            st.user_write(Path::new("/folder/olddir/.DS_Store"), b"j", false)
                                .unwrap();
                        }
                        SwapScenario::RenameCaseApfs3WayRo => {
                            st.user_mkdir(Path::new("/folder/ro")).unwrap();
                            st.user_write(Path::new("/folder/ro/Notes.md"), b"CASE-BODY", false)
                                .unwrap();
                            st.user_set_mode(Path::new("/folder/ro"), 0o555).unwrap();
                            expect_ro_parent = Some("/folder/ro");
                        }
                    }

                    adv(&clock, RACY_WINDOW + Duration::from_secs(2)).await;
                    let store = Store::open(
                        Path::new(DB_PATH),
                        disk.db_backend(),
                        Role::Outpost,
                        cancel.clone(),
                    )
                    .await
                    .unwrap();
                    let scan_opts = ScanOptions {
                        root: Path::new(FOLDER),
                        marker_abs: Path::new(MARKER),
                        fs_behavior: beh,
                        ignores: &ignores,
                        cancel: &cancel,
                    };
                    scan_full(&disk, &clock, &store, &scan_opts).await.unwrap();
                    store
                        .switch_agreed_term("T1".into(), 0, AgreedTermMode::DiscardRows)
                        .await
                        .unwrap();
                    if matches!(scenario, SwapScenario::RenameCaseApfs3WayRo) {
                        store
                            .record_agreed_batch(attnsync_store::AgreedBatch {
                                upserts: vec![AgreedRow {
                                    path: NfcPath::parse("ro/notes.md").unwrap(),
                                    kind: EntryKind::File {
                                        hash: blake3_hash(b"CASE-BODY"),
                                        exec: false,
                                    },
                                }],
                                deletes: vec![],
                                stamp: AgreedStamp {
                                    term: "T1".into(),
                                    counter: 1,
                                },
                            })
                            .await
                            .unwrap();
                    }

                    // For ReplaceUnexpectedDir, swap the target for a directory
                    // right before `disk.swap` via SwapHook.
                    let dir_hook = FnHook {
                        target_point: CrashPoint::BeforeSwap,
                        action: Box::new({
                            let st = st.clone();
                            move || {
                                let _ = st.user_remove(Path::new("/folder/doc.md"));
                                let _ = st.user_mkdir(Path::new("/folder/doc.md"));
                                let _ = st.user_write(
                                    Path::new("/folder/doc.md/keep.txt"),
                                    b"KEEP-DIR-CHILD",
                                    false,
                                );
                            }
                        }),
                    };
                    let hook_ref: Option<&dyn SwapHook> =
                        matches!(scenario, SwapScenario::ReplaceUnexpectedDir)
                            .then_some(&dir_hook as &dyn SwapHook);
                    let alloc = StageAllocator::new();
                    let ctx = make_ctx(beh, &ignores, &machine, &alloc, hook_ref);
                    let now = clock.now();
                    let meta = ApplyMeta {
                        agreed: Some(AgreedStamp {
                            term: "T1".into(),
                            counter: 2,
                        }),
                        accepted: Some(("outpost-1".into(), 7)),
                        bump_counter: true,
                    };

                    // Arm the crash fault at write `after`.
                    st.arm(Fault {
                        after,
                        kind,
                        under: None,
                    });

                    let res = match scenario {
                        SwapScenario::ReplaceMatchRo => {
                            apply_replace(
                                &disk,
                                &clock,
                                &store,
                                &ctx,
                                NfcPath::parse("ro/doc.md").unwrap(),
                                Some(EntryKind::File {
                                    hash: blake3_hash(b"OLD-V1"),
                                    exec: false,
                                }),
                                StagedContent::Bytes {
                                    bytes: b"NEW-V2".to_vec(),
                                    hash: blake3_hash(b"NEW-V2"),
                                    exec: true,
                                    mtime: now,
                                },
                                meta,
                            )
                            .await
                        }
                        SwapScenario::ReplaceConflict => {
                            apply_replace(
                                &disk,
                                &clock,
                                &store,
                                &ctx,
                                NfcPath::parse("doc.md").unwrap(),
                                Some(EntryKind::File {
                                    hash: blake3_hash(b"DIFFERENT-EXPECTED"),
                                    exec: false,
                                }),
                                StagedContent::Bytes {
                                    bytes: b"NEW-V2".to_vec(),
                                    hash: blake3_hash(b"NEW-V2"),
                                    exec: false,
                                    mtime: now,
                                },
                                meta,
                            )
                            .await
                        }
                        SwapScenario::ReplaceUnexpectedDir => {
                            apply_replace(
                                &disk,
                                &clock,
                                &store,
                                &ctx,
                                NfcPath::parse("doc.md").unwrap(),
                                Some(EntryKind::File {
                                    hash: blake3_hash(b"OLD-V1"),
                                    exec: false,
                                }),
                                StagedContent::Bytes {
                                    bytes: b"NEW-V2".to_vec(),
                                    hash: blake3_hash(b"NEW-V2"),
                                    exec: false,
                                    mtime: now,
                                },
                                meta,
                            )
                            .await
                        }
                        SwapScenario::ReplaceFileWithFolder => {
                            apply_replace(
                                &disk,
                                &clock,
                                &store,
                                &ctx,
                                NfcPath::parse("doc.md").unwrap(),
                                Some(EntryKind::File {
                                    hash: blake3_hash(b"OLD-V1"),
                                    exec: false,
                                }),
                                StagedContent::Folder,
                                meta,
                            )
                            .await
                        }
                        SwapScenario::ReplaceFileWithSymlink => {
                            apply_replace(
                                &disk,
                                &clock,
                                &store,
                                &ctx,
                                NfcPath::parse("doc.md").unwrap(),
                                Some(EntryKind::File {
                                    hash: blake3_hash(b"OLD-V1"),
                                    exec: false,
                                }),
                                StagedContent::Symlink {
                                    target: "other.md".into(),
                                },
                                meta,
                            )
                            .await
                        }
                        SwapScenario::CreateRo => {
                            apply_create(
                                &disk,
                                &clock,
                                &store,
                                &ctx,
                                NfcPath::parse("ro/new.md").unwrap(),
                                StagedContent::Bytes {
                                    bytes: b"CREATED".to_vec(),
                                    hash: blake3_hash(b"CREATED"),
                                    exec: false,
                                    mtime: now,
                                },
                                meta,
                            )
                            .await
                        }
                        SwapScenario::CreateDir => {
                            apply_create_dir(
                                &disk,
                                &clock,
                                &store,
                                &ctx,
                                NfcPath::parse("newdir").unwrap(),
                                meta,
                            )
                            .await
                        }
                        SwapScenario::DeleteMatchRo => {
                            apply_delete(
                                &disk,
                                &clock,
                                &store,
                                &ctx,
                                NfcPath::parse("ro/doc.md").unwrap(),
                                EntryKind::File {
                                    hash: blake3_hash(b"OLD-V1"),
                                    exec: false,
                                },
                                meta,
                            )
                            .await
                        }
                        SwapScenario::DeleteChangedTarget => {
                            apply_delete(
                                &disk,
                                &clock,
                                &store,
                                &ctx,
                                NfcPath::parse("doc.md").unwrap(),
                                EntryKind::File {
                                    hash: blake3_hash(b"STALE-EXPECTED"),
                                    exec: false,
                                },
                                meta,
                            )
                            .await
                        }
                        SwapScenario::DeleteDirWithJunk => {
                            apply_delete_dir(
                                &disk,
                                &store,
                                &ctx,
                                NfcPath::parse("olddir").unwrap(),
                                meta,
                            )
                            .await
                        }
                        SwapScenario::RenameCaseApfs3WayRo => {
                            apply_rename_case(
                                &disk,
                                &store,
                                &ctx,
                                NfcPath::parse("ro/Notes.md").unwrap(),
                                NfcPath::parse("ro/NOTES.md").unwrap(),
                                Some(NfcPath::parse("ro/notes.md").unwrap()),
                                meta,
                            )
                            .await
                        }
                        SwapScenario::ReplaceCrossFsTrash => {
                            apply_replace(
                                &disk,
                                &clock,
                                &store,
                                &ctx,
                                NfcPath::parse("doc.md").unwrap(),
                                Some(EntryKind::File {
                                    hash: blake3_hash(b"OLD-V1"),
                                    exec: false,
                                }),
                                StagedContent::Bytes {
                                    bytes: b"NEW-V2".to_vec(),
                                    hash: blake3_hash(b"NEW-V2"),
                                    exec: false,
                                    mtime: now,
                                },
                                meta,
                            )
                            .await
                        }
                    };

                    crashed = st.fired().crashes > 0;
                    st.disarm();
                    if !crashed {
                        assert!(
                            res.is_ok(),
                            "scenario {scenario:?} failed without crash ({kind:?}, after={after}): {res:?}"
                        );
                        store.close().await.unwrap();
                        return;
                    }
                    drop(store);

                    // Restart, reopen, run `recover_intents` TWICE (idempotency!),
                    // then run `scan_full` and verify EVERY invariant!
                    let disk2 = st.restart();
                    let clock2 = st.clock();
                    let cancel2 = CancellationToken::new();
                    let store2 = Store::open(
                        Path::new(DB_PATH),
                        disk2.db_backend(),
                        Role::Outpost,
                        cancel2.clone(),
                    )
                    .await
                    .unwrap_or_else(|e| {
                        panic!("reopen failed ({scenario:?}, {kind:?}, after={after}): {e:?}")
                    });
                    let alloc2 = StageAllocator::new();
                    let ctx2 = make_ctx(beh, &ignores, &machine, &alloc2, None);
                    recover_intents(&disk2, &clock2, &store2, &ctx2)
                        .await
                        .unwrap_or_else(|e| {
                            panic!(
                                "recover_intents #1 failed ({scenario:?}, {kind:?}, after={after}): {e:?}"
                            )
                        });
                    let rep2 = recover_intents(&disk2, &clock2, &store2, &ctx2)
                        .await
                        .expect("recover_intents must be idempotent");
                    assert_eq!(rep2.intents_completed, 0);
                    assert_eq!(rep2.intents_cleared, 0);
                    assert_eq!(rep2.orphans_removed, 0);

                    assert!(store2.list_intents().await.unwrap().is_empty());
                    assert!(
                        st.tree(Path::new(STAGE), &[]).is_empty(),
                        "stage dir not empty after recovery ({scenario:?}, {kind:?}, after={after})"
                    );
                    if let Some(ro_p) = expect_ro_parent {
                        assert!(
                            !disk2.lstat(Path::new(ro_p)).await.unwrap().owner_writable,
                            "RO parent {ro_p} left writable after recovery ({scenario:?}, {kind:?}, after={after})"
                        );
                    }

                    // Ledger check: ZERO user data loss across folder + trash!
                    let folder_tree = st.tree(Path::new(FOLDER), &[".attn"]);
                    let trash_tree = st.tree(Path::new(TRASH), &[]);
                    match scenario {
                        SwapScenario::ReplaceMatchRo
                        | SwapScenario::ReplaceFileWithFolder
                        | SwapScenario::ReplaceFileWithSymlink
                        | SwapScenario::ReplaceCrossFsTrash => {
                            assert!(
                                tree_contains_file_bytes(&folder_tree, b"OLD-V1")
                                    || tree_contains_file_bytes(&trash_tree, b"OLD-V1"),
                                "LOST OLD-V1 ({scenario:?}, {kind:?}, after={after}) folder={folder_tree:?} trash={trash_tree:?}"
                            );
                        }
                        SwapScenario::ReplaceConflict => {
                            // Unmatched OLD-V1 must remain in folder (either at target or as conflict copy!).
                            assert!(
                                tree_contains_file_bytes(&folder_tree, b"OLD-V1"),
                                "LOST conflicted OLD-V1 ({scenario:?}, {kind:?}, after={after}) folder={folder_tree:?}"
                            );
                        }
                        SwapScenario::ReplaceUnexpectedDir => {
                            // Either pre-hook OLD-V1 or post-hook KEEP-DIR-CHILD MUST be intact!
                            assert!(
                                tree_contains_file_bytes(&folder_tree, b"OLD-V1")
                                    || tree_contains_file_bytes(&folder_tree, b"KEEP-DIR-CHILD"),
                                "LOST unexpected dir ({scenario:?}, {kind:?}, after={after}) folder={folder_tree:?}"
                            );
                        }
                        SwapScenario::DeleteMatchRo => {
                            assert!(
                                tree_contains_file_bytes(&folder_tree, b"OLD-V1")
                                    || tree_contains_file_bytes(&trash_tree, b"OLD-V1"),
                                "LOST deleted OLD-V1 ({scenario:?}, {kind:?}, after={after})"
                            );
                        }
                        SwapScenario::DeleteChangedTarget => {
                            assert!(
                                tree_contains_file_bytes(&folder_tree, b"USER-EDITED"),
                                "LOST changed delete target ({scenario:?}, {kind:?}, after={after})"
                            );
                        }
                        SwapScenario::RenameCaseApfs3WayRo => {
                            assert!(
                                tree_contains_file_bytes(&folder_tree, b"CASE-BODY"),
                                "LOST renamed file ({scenario:?}, {kind:?}, after={after})"
                            );
                        }
                        SwapScenario::CreateRo
                        | SwapScenario::CreateDir
                        | SwapScenario::DeleteDirWithJunk => {}
                    }

                    // Agreed + accepted + counter consistency check across EVERY
                    // scenario and EVERY crash point (including `lose_unsynced`
                    // shared-inode and `UnexpectedDir` swap-back crashes).
                    let agreed_rows = store2.list_agreed().await.unwrap();
                    let accepted_rows = store2.list_accepted("outpost-1", &[7]).await.unwrap();
                    let accepted_committed = accepted_rows
                        .iter()
                        .any(|r| r.outpost == "outpost-1" && r.op_id == 7);
                    match scenario {
                        SwapScenario::ReplaceUnexpectedDir | SwapScenario::DeleteChangedTarget => {
                            assert!(
                                agreed_rows.is_empty(),
                                "aborted scenario {scenario:?} MUST NOT commit agreed ({kind:?}, after={after}): {agreed_rows:?}"
                            );
                            assert!(
                                !accepted_committed,
                                "aborted scenario {scenario:?} MUST NOT commit accepted ({kind:?}, after={after})"
                            );
                        }
                        SwapScenario::ReplaceMatchRo => {
                            let has_new_disk = matches!(
                                folder_tree.get("ro/doc.md"),
                                Some(Item::File { content, exec: true }) if content == b"NEW-V2"
                            );
                            let has_agreed =
                                agreed_rows.iter().any(|r| r.path.as_str() == "ro/doc.md");
                            assert_eq!(has_agreed, accepted_committed);
                            if has_agreed {
                                assert!(
                                    has_new_disk,
                                    "agreed committed without NEW-V2 on disk ({kind:?}, after={after})"
                                );
                            }
                        }
                        SwapScenario::ReplaceConflict => {
                            assert!(
                                agreed_rows.iter().all(|r| r.path.as_str() == "doc.md"),
                                "conflict copy MUST NOT enter agreed ({kind:?}, after={after}): {agreed_rows:?}"
                            );
                            let has_agreed =
                                agreed_rows.iter().any(|r| r.path.as_str() == "doc.md");
                            assert_eq!(has_agreed, accepted_committed);
                            if has_agreed {
                                assert!(matches!(
                                    folder_tree.get("doc.md"),
                                    Some(Item::File { content, .. }) if content == b"NEW-V2"
                                ));
                            }
                        }
                        SwapScenario::ReplaceFileWithFolder => {
                            let has_agreed =
                                agreed_rows.iter().any(|r| r.path.as_str() == "doc.md");
                            assert_eq!(has_agreed, accepted_committed);
                            if has_agreed {
                                assert!(matches!(folder_tree.get("doc.md"), Some(Item::Dir)));
                            }
                        }
                        SwapScenario::ReplaceFileWithSymlink => {
                            let has_agreed =
                                agreed_rows.iter().any(|r| r.path.as_str() == "doc.md");
                            assert_eq!(has_agreed, accepted_committed);
                            if has_agreed {
                                assert!(matches!(
                                    folder_tree.get("doc.md"),
                                    Some(Item::Symlink(t)) if t == Path::new("other.md")
                                ));
                            }
                        }
                        SwapScenario::ReplaceCrossFsTrash => {
                            let has_agreed =
                                agreed_rows.iter().any(|r| r.path.as_str() == "doc.md");
                            assert_eq!(has_agreed, accepted_committed);
                            if has_agreed {
                                assert!(matches!(
                                    folder_tree.get("doc.md"),
                                    Some(Item::File { content, .. }) if content == b"NEW-V2"
                                ));
                            }
                        }
                        SwapScenario::CreateRo => {
                            let has_agreed =
                                agreed_rows.iter().any(|r| r.path.as_str() == "ro/new.md");
                            assert_eq!(has_agreed, accepted_committed);
                            if has_agreed {
                                assert!(matches!(
                                    folder_tree.get("ro/new.md"),
                                    Some(Item::File { content, .. }) if content == b"CREATED"
                                ));
                            }
                        }
                        SwapScenario::CreateDir => {
                            let has_agreed =
                                agreed_rows.iter().any(|r| r.path.as_str() == "newdir");
                            assert_eq!(has_agreed, accepted_committed);
                            if has_agreed {
                                assert!(matches!(folder_tree.get("newdir"), Some(Item::Dir)));
                            }
                        }
                        SwapScenario::DeleteMatchRo => {
                            if accepted_committed {
                                assert!(
                                    !folder_tree.contains_key("ro/doc.md"),
                                    "delete accepted committed while file still on disk ({kind:?}, after={after})"
                                );
                            }
                        }
                        SwapScenario::DeleteDirWithJunk => {
                            if accepted_committed {
                                assert!(!folder_tree.contains_key("olddir"));
                            }
                        }
                        SwapScenario::RenameCaseApfs3WayRo => {
                            let on_disk_upper = folder_tree.contains_key("ro/NOTES.md");
                            let on_disk_orig = folder_tree.contains_key("ro/Notes.md");
                            assert!(on_disk_upper ^ on_disk_orig);
                            if on_disk_upper {
                                assert!(
                                    agreed_rows.iter().any(|r| r.path.as_str() == "ro/NOTES.md")
                                        && !agreed_rows
                                            .iter()
                                            .any(|r| r.path.as_str() == "ro/notes.md"),
                                    "completed rename must update agreed ({kind:?}, after={after}): {agreed_rows:?}"
                                );
                                assert!(accepted_committed);
                            } else {
                                assert!(
                                    agreed_rows.iter().any(|r| r.path.as_str() == "ro/notes.md")
                                        && !agreed_rows
                                            .iter()
                                            .any(|r| r.path.as_str() == "ro/NOTES.md"),
                                    "uncommitted rename must keep old agreed ({kind:?}, after={after}): {agreed_rows:?}"
                                );
                                assert!(!accepted_committed);
                            }
                        }
                    }

                    // Initial scan after recovery must match disk 100%.
                    let scan_opts2 = ScanOptions {
                        root: Path::new(FOLDER),
                        marker_abs: Path::new(MARKER),
                        fs_behavior: beh,
                        ignores: &ignores,
                        cancel: &cancel2,
                    };
                    scan_full(&disk2, &clock2, &store2, &scan_opts2)
                        .await
                        .unwrap();
                    assert_store_matches_disk(&st, &store2, &ignores, beh).await;
                    store2.close().await.unwrap();
                });

                if !crashed {
                    break;
                }
                total_crashes += 1;
            }
        }
        assert!(
            total_crashes >= 10,
            "expected exhaustive crashes across {scenario:?}, got only {total_crashes}"
        );
    }
}

#[test]
fn c421_db_write_failures_during_swap_poison_store_and_recover_cleanly() {
    #[derive(Clone, Copy, Debug)]
    enum DbFailOp {
        ReplaceMatch,
        ReplaceConflict,
        ReplaceExpectedNone,
        Create,
        Delete,
        RenameCase,
    }
    let ops = [
        DbFailOp::ReplaceMatch,
        DbFailOp::ReplaceConflict,
        DbFailOp::ReplaceExpectedNone,
        DbFailOp::Create,
        DbFailOp::Delete,
        DbFailOp::RenameCase,
    ];

    for (op_idx, op) in ops.into_iter().enumerate() {
        for after in 0u64.. {
            let mut failed = false;
            let seed = 2000 + (op_idx as u64) * 100 + after;
            block_on(seed, async {
                let st = Storage::new(&StorageConfig::default(), seed);
                setup_env(&st);
                let clock = st.clock();
                let disk = st.disk();
                let beh = disk.fs_behavior(Path::new("/folder/.attn")).await.unwrap();
                let ignores = attn_ignores();
                let machine = machine_tag();
                let cancel = CancellationToken::new();

                match op {
                    DbFailOp::Create => {}
                    DbFailOp::RenameCase => {
                        st.user_write(Path::new("/folder/Doc.md"), b"OLD-DB-FAIL", false)
                            .unwrap();
                    }
                    _ => {
                        st.user_write(Path::new("/folder/doc.md"), b"OLD-DB-FAIL", false)
                            .unwrap();
                    }
                }
                adv(&clock, RACY_WINDOW + Duration::from_secs(2)).await;

                let store = Store::open(
                    Path::new(DB_PATH),
                    disk.db_backend(),
                    Role::Home,
                    cancel.clone(),
                )
                .await
                .unwrap();
                let scan_opts = ScanOptions {
                    root: Path::new(FOLDER),
                    marker_abs: Path::new(MARKER),
                    fs_behavior: beh,
                    ignores: &ignores,
                    cancel: &cancel,
                };
                scan_full(&disk, &clock, &store, &scan_opts).await.unwrap();

                st.arm(Fault {
                    after,
                    kind: FaultKind::Fail,
                    under: Some(PathBuf::from(DB_DIR)),
                });
                let alloc = StageAllocator::new();
                let ctx = make_ctx(beh, &ignores, &machine, &alloc, None);
                let meta = ApplyMeta {
                    agreed: None,
                    accepted: Some(("o1".into(), 1)),
                    bump_counter: true,
                };
                let res = match op {
                    DbFailOp::ReplaceMatch => {
                        apply_replace(
                            &disk,
                            &clock,
                            &store,
                            &ctx,
                            NfcPath::parse("doc.md").unwrap(),
                            Some(EntryKind::File {
                                hash: blake3_hash(b"OLD-DB-FAIL"),
                                exec: false,
                            }),
                            StagedContent::Bytes {
                                bytes: b"NEW-DB-FAIL".to_vec(),
                                hash: blake3_hash(b"NEW-DB-FAIL"),
                                exec: false,
                                mtime: clock.now(),
                            },
                            meta,
                        )
                        .await
                    }
                    DbFailOp::ReplaceConflict => {
                        apply_replace(
                            &disk,
                            &clock,
                            &store,
                            &ctx,
                            NfcPath::parse("doc.md").unwrap(),
                            Some(EntryKind::File {
                                hash: blake3_hash(b"OTHER-EXPECTED"),
                                exec: false,
                            }),
                            StagedContent::Bytes {
                                bytes: b"NEW-DB-FAIL".to_vec(),
                                hash: blake3_hash(b"NEW-DB-FAIL"),
                                exec: false,
                                mtime: clock.now(),
                            },
                            meta,
                        )
                        .await
                    }
                    DbFailOp::ReplaceExpectedNone => {
                        apply_replace(
                            &disk,
                            &clock,
                            &store,
                            &ctx,
                            NfcPath::parse("doc.md").unwrap(),
                            None,
                            StagedContent::Bytes {
                                bytes: b"NEW-DB-FAIL".to_vec(),
                                hash: blake3_hash(b"NEW-DB-FAIL"),
                                exec: false,
                                mtime: clock.now(),
                            },
                            meta,
                        )
                        .await
                    }
                    DbFailOp::Create => {
                        apply_create(
                            &disk,
                            &clock,
                            &store,
                            &ctx,
                            NfcPath::parse("created.md").unwrap(),
                            StagedContent::Bytes {
                                bytes: b"NEW-DB-FAIL".to_vec(),
                                hash: blake3_hash(b"NEW-DB-FAIL"),
                                exec: false,
                                mtime: clock.now(),
                            },
                            meta,
                        )
                        .await
                    }
                    DbFailOp::Delete => {
                        apply_delete(
                            &disk,
                            &clock,
                            &store,
                            &ctx,
                            NfcPath::parse("doc.md").unwrap(),
                            EntryKind::File {
                                hash: blake3_hash(b"OLD-DB-FAIL"),
                                exec: false,
                            },
                            meta,
                        )
                        .await
                    }
                    DbFailOp::RenameCase => {
                        apply_rename_case(
                            &disk,
                            &store,
                            &ctx,
                            NfcPath::parse("Doc.md").unwrap(),
                            NfcPath::parse("DOC.md").unwrap(),
                            None,
                            meta,
                        )
                        .await
                    }
                };
                failed = st.fired().failed_writes > 0;
                st.disarm();

                if !failed {
                    assert!(
                        res.is_ok(),
                        "unexpected error without DB fault ({op:?}, after={after}): {res:?}"
                    );
                    store.close().await.unwrap();
                    return;
                }
                let err = res.expect_err("DB write failure must fail swap op");
                assert!(
                    matches!(
                        err,
                        SwapError::Store(StoreError::Io(_) | StoreError::Sqlite(_))
                    ),
                    "unexpected error ({op:?}, after={after}): {err:?}"
                );
                assert!(store.is_poisoned());
                store.close().await.unwrap();

                // Reopen, recover, scan: zero data loss and consistent DB!
                let store2 = Store::open(
                    Path::new(DB_PATH),
                    disk.db_backend(),
                    Role::Home,
                    CancellationToken::new(),
                )
                .await
                .unwrap();
                recover_intents(&disk, &clock, &store2, &ctx).await.unwrap();
                scan_full(&disk, &clock, &store2, &scan_opts).await.unwrap();
                let folder_tree = st.tree(Path::new(FOLDER), &[".attn"]);
                let trash_tree = st.tree(Path::new(TRASH), &[]);
                match op {
                    DbFailOp::ReplaceMatch | DbFailOp::Delete => {
                        assert!(
                            tree_contains_file_bytes(&folder_tree, b"OLD-DB-FAIL")
                                || tree_contains_file_bytes(&trash_tree, b"OLD-DB-FAIL"),
                            "OLD-DB-FAIL lost after DB failure ({op:?}, after={after})"
                        );
                    }
                    DbFailOp::ReplaceConflict | DbFailOp::ReplaceExpectedNone => {
                        assert!(
                            tree_contains_file_bytes(&folder_tree, b"OLD-DB-FAIL"),
                            "conflicted OLD-DB-FAIL lost after DB failure ({op:?}, after={after})"
                        );
                    }
                    DbFailOp::RenameCase => {
                        assert!(
                            tree_contains_file_bytes(&folder_tree, b"OLD-DB-FAIL"),
                            "renamed OLD-DB-FAIL lost after DB failure ({op:?}, after={after})"
                        );
                    }
                    DbFailOp::Create => {}
                }
                assert_store_matches_disk(&st, &store2, &ignores, beh).await;
                store2.close().await.unwrap();
            });
            if !failed {
                break;
            }
        }
    }
}

#[test]
fn c421_crash_inside_recover_intents() {
    #[derive(Clone, Copy, Debug)]
    enum RecCase {
        ReplaceMatchRo,
        ReplaceConflict,
        ReplaceUnexpectedDir,
        CreateRo,
        DeleteMatchRo,
        DeleteChangedTarget,
        RenameCaseApfs3WayRo,
    }
    let cases = [
        RecCase::ReplaceMatchRo,
        RecCase::ReplaceConflict,
        RecCase::ReplaceUnexpectedDir,
        RecCase::CreateRo,
        RecCase::DeleteMatchRo,
        RecCase::DeleteChangedTarget,
        RecCase::RenameCaseApfs3WayRo,
    ];
    let rec_faults = [
        FaultKind::CrashBefore {
            lose_unsynced: false,
        },
        FaultKind::CrashBefore {
            lose_unsynced: true,
        },
        FaultKind::CrashAfter {
            lose_unsynced: true,
        },
    ];

    for (ci, case) in cases.into_iter().enumerate() {
        let mut total_rec_crashes = 0u64;
        for kind2 in rec_faults {
            for after2 in 0u64.. {
                let mut crashed2 = false;
                let seed = 4000 + (ci as u64) * 200 + after2;
                block_on(seed, async {
                    let cfg = match case {
                        RecCase::RenameCaseApfs3WayRo => StorageConfig {
                            case_insensitive: true,
                            normalization_insensitive: true,
                            ..StorageConfig::default()
                        },
                        _ => StorageConfig::default(),
                    };
                    let st = Storage::new(&cfg, seed);
                    setup_env(&st);
                    let clock = st.clock();
                    let disk = st.disk();
                    let beh = disk.fs_behavior(Path::new("/folder/.attn")).await.unwrap();
                    let ignores = attn_ignores();
                    let machine = machine_tag();
                    let cancel = CancellationToken::new();

                    let mut expect_ro_parent: Option<&str> = None;
                    match case {
                        RecCase::ReplaceMatchRo | RecCase::DeleteMatchRo => {
                            st.user_mkdir(Path::new("/folder/ro")).unwrap();
                            st.user_write(Path::new("/folder/ro/doc.md"), b"OLD-V1", false)
                                .unwrap();
                            st.user_set_mode(Path::new("/folder/ro"), 0o555).unwrap();
                            expect_ro_parent = Some("/folder/ro");
                        }
                        RecCase::ReplaceConflict | RecCase::ReplaceUnexpectedDir => {
                            st.user_write(Path::new("/folder/doc.md"), b"OLD-V1", false)
                                .unwrap();
                        }
                        RecCase::CreateRo => {
                            st.user_mkdir(Path::new("/folder/ro")).unwrap();
                            st.user_set_mode(Path::new("/folder/ro"), 0o555).unwrap();
                            expect_ro_parent = Some("/folder/ro");
                        }
                        RecCase::DeleteChangedTarget => {
                            st.user_write(Path::new("/folder/doc.md"), b"USER-EDITED", false)
                                .unwrap();
                        }
                        RecCase::RenameCaseApfs3WayRo => {
                            st.user_mkdir(Path::new("/folder/ro")).unwrap();
                            st.user_write(Path::new("/folder/ro/Notes.md"), b"CASE-BODY", false)
                                .unwrap();
                            st.user_set_mode(Path::new("/folder/ro"), 0o555).unwrap();
                            expect_ro_parent = Some("/folder/ro");
                        }
                    }

                    adv(&clock, RACY_WINDOW + Duration::from_secs(2)).await;
                    let store = Store::open(
                        Path::new(DB_PATH),
                        disk.db_backend(),
                        Role::Outpost,
                        cancel.clone(),
                    )
                    .await
                    .unwrap();
                    let scan_opts = ScanOptions {
                        root: Path::new(FOLDER),
                        marker_abs: Path::new(MARKER),
                        fs_behavior: beh,
                        ignores: &ignores,
                        cancel: &cancel,
                    };
                    scan_full(&disk, &clock, &store, &scan_opts).await.unwrap();
                    store
                        .switch_agreed_term("T1".into(), 0, AgreedTermMode::DiscardRows)
                        .await
                        .unwrap();
                    if matches!(case, RecCase::RenameCaseApfs3WayRo) {
                        store
                            .record_agreed_batch(attnsync_store::AgreedBatch {
                                upserts: vec![AgreedRow {
                                    path: NfcPath::parse("ro/notes.md").unwrap(),
                                    kind: EntryKind::File {
                                        hash: blake3_hash(b"CASE-BODY"),
                                        exec: false,
                                    },
                                }],
                                deletes: vec![],
                                stamp: AgreedStamp {
                                    term: "T1".into(),
                                    counter: 1,
                                },
                            })
                            .await
                            .unwrap();
                    }

                    // First crash: deterministically drop into recovery right
                    // after the primary disk mutation (so `recover_intents` does
                    // real multi-step recovery work!).
                    struct CrashAtHook {
                        st: Storage,
                        dir_swap: bool,
                        crash_at: CrashPoint,
                    }
                    impl SwapHook for CrashAtHook {
                        fn on_point(
                            &self,
                            point: CrashPoint,
                        ) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
                            if self.dir_swap && point == CrashPoint::BeforeSwap {
                                let _ = self.st.user_remove(Path::new("/folder/doc.md"));
                                let _ = self.st.user_mkdir(Path::new("/folder/doc.md"));
                                let _ = self.st.user_write(
                                    Path::new("/folder/doc.md/keep.txt"),
                                    b"KEEP-DIR-CHILD",
                                    false,
                                );
                            }
                            if point == self.crash_at {
                                self.st.arm(Fault {
                                    after: 0,
                                    kind: FaultKind::CrashBefore {
                                        lose_unsynced: false,
                                    },
                                    under: None,
                                });
                            }
                            Box::pin(async {})
                        }
                    }

                    let crash_at = match case {
                        RecCase::ReplaceMatchRo | RecCase::ReplaceConflict => {
                            CrashPoint::AfterSwapBeforeDispose
                        }
                        RecCase::ReplaceUnexpectedDir => CrashPoint::AfterSwapBeforeSwapBack,
                        RecCase::CreateRo => CrashPoint::AfterCreateRenameBeforeComplete,
                        RecCase::DeleteMatchRo | RecCase::DeleteChangedTarget => {
                            CrashPoint::AfterDeleteRenameBeforeDispose
                        }
                        RecCase::RenameCaseApfs3WayRo => CrashPoint::AfterRenameCaseBeforeComplete,
                    };
                    let hook = CrashAtHook {
                        st: st.clone(),
                        dir_swap: matches!(case, RecCase::ReplaceUnexpectedDir),
                        crash_at,
                    };
                    let alloc = StageAllocator::new();
                    let ctx = make_ctx(beh, &ignores, &machine, &alloc, Some(&hook));
                    let meta = ApplyMeta {
                        agreed: Some(AgreedStamp {
                            term: "T1".into(),
                            counter: 2,
                        }),
                        accepted: Some(("outpost-1".into(), 9)),
                        bump_counter: true,
                    };
                    let now = clock.now();
                    let _ = match case {
                        RecCase::ReplaceMatchRo => {
                            apply_replace(
                                &disk,
                                &clock,
                                &store,
                                &ctx,
                                NfcPath::parse("ro/doc.md").unwrap(),
                                Some(EntryKind::File {
                                    hash: blake3_hash(b"OLD-V1"),
                                    exec: false,
                                }),
                                StagedContent::Bytes {
                                    bytes: b"NEW-V2".to_vec(),
                                    hash: blake3_hash(b"NEW-V2"),
                                    exec: false,
                                    mtime: now,
                                },
                                meta,
                            )
                            .await
                        }
                        RecCase::ReplaceConflict => {
                            apply_replace(
                                &disk,
                                &clock,
                                &store,
                                &ctx,
                                NfcPath::parse("doc.md").unwrap(),
                                Some(EntryKind::File {
                                    hash: blake3_hash(b"DIFFERENT"),
                                    exec: false,
                                }),
                                StagedContent::Bytes {
                                    bytes: b"NEW-V2".to_vec(),
                                    hash: blake3_hash(b"NEW-V2"),
                                    exec: false,
                                    mtime: now,
                                },
                                meta,
                            )
                            .await
                        }
                        RecCase::ReplaceUnexpectedDir => {
                            apply_replace(
                                &disk,
                                &clock,
                                &store,
                                &ctx,
                                NfcPath::parse("doc.md").unwrap(),
                                Some(EntryKind::File {
                                    hash: blake3_hash(b"OLD-V1"),
                                    exec: false,
                                }),
                                StagedContent::Bytes {
                                    bytes: b"NEW-V2".to_vec(),
                                    hash: blake3_hash(b"NEW-V2"),
                                    exec: false,
                                    mtime: now,
                                },
                                meta,
                            )
                            .await
                        }
                        RecCase::CreateRo => {
                            apply_create(
                                &disk,
                                &clock,
                                &store,
                                &ctx,
                                NfcPath::parse("ro/new.md").unwrap(),
                                StagedContent::Bytes {
                                    bytes: b"CREATED".to_vec(),
                                    hash: blake3_hash(b"CREATED"),
                                    exec: false,
                                    mtime: now,
                                },
                                meta,
                            )
                            .await
                        }
                        RecCase::DeleteMatchRo => {
                            apply_delete(
                                &disk,
                                &clock,
                                &store,
                                &ctx,
                                NfcPath::parse("ro/doc.md").unwrap(),
                                EntryKind::File {
                                    hash: blake3_hash(b"OLD-V1"),
                                    exec: false,
                                },
                                meta,
                            )
                            .await
                        }
                        RecCase::DeleteChangedTarget => {
                            apply_delete(
                                &disk,
                                &clock,
                                &store,
                                &ctx,
                                NfcPath::parse("doc.md").unwrap(),
                                EntryKind::File {
                                    hash: blake3_hash(b"STALE"),
                                    exec: false,
                                },
                                meta,
                            )
                            .await
                        }
                        RecCase::RenameCaseApfs3WayRo => {
                            apply_rename_case(
                                &disk,
                                &store,
                                &ctx,
                                NfcPath::parse("ro/Notes.md").unwrap(),
                                NfcPath::parse("ro/NOTES.md").unwrap(),
                                Some(NfcPath::parse("ro/notes.md").unwrap()),
                                meta,
                            )
                            .await
                        }
                    };
                    assert!(st.fired().crashes > 0, "first crash must fire for {case:?}");
                    st.disarm();
                    drop(store);

                    // Restart #1: arm SECOND crash at write `after2` INSIDE `recover_intents`!
                    let disk2 = st.restart();
                    let clock2 = st.clock();
                    let store2 = Store::open(
                        Path::new(DB_PATH),
                        disk2.db_backend(),
                        Role::Outpost,
                        CancellationToken::new(),
                    )
                    .await
                    .unwrap();
                    assert!(
                        !store2.list_intents().await.unwrap().is_empty(),
                        "expected pending intent before recovery ({case:?})"
                    );
                    let alloc2 = StageAllocator::new();
                    let ctx2 = make_ctx(beh, &ignores, &machine, &alloc2, None);
                    let prev_crashes = st.fired().crashes;
                    st.arm(Fault {
                        after: after2,
                        kind: kind2,
                        under: None,
                    });
                    let rec1 = recover_intents(&disk2, &clock2, &store2, &ctx2).await;
                    crashed2 = st.fired().crashes > prev_crashes;
                    st.disarm();
                    if !crashed2 {
                        assert!(
                            rec1.is_ok(),
                            "recover_intents failed without crash ({case:?}, {kind2:?}, after2={after2}): {rec1:?}"
                        );
                        store2.close().await.unwrap();
                        return;
                    }
                    drop(store2);

                    // Restart #2: final recovery MUST succeed cleanly, leave zero
                    // intents/stage files, restore RO parent, preserve ledger, and
                    // keep `agreed`/`accepted` consistent with disk!
                    let disk3 = st.restart();
                    let clock3 = st.clock();
                    let cancel3 = CancellationToken::new();
                    let store3 = Store::open(
                        Path::new(DB_PATH),
                        disk3.db_backend(),
                        Role::Outpost,
                        cancel3.clone(),
                    )
                    .await
                    .unwrap();
                    let alloc3 = StageAllocator::new();
                    let ctx3 = make_ctx(beh, &ignores, &machine, &alloc3, None);
                    recover_intents(&disk3, &clock3, &store3, &ctx3)
                        .await
                        .unwrap_or_else(|e| {
                            panic!("second recover_intents failed ({case:?}, {kind2:?}, after2={after2}): {e:?}")
                        });
                    assert!(store3.list_intents().await.unwrap().is_empty());
                    assert!(st.tree(Path::new(STAGE), &[]).is_empty());
                    if let Some(ro_p) = expect_ro_parent {
                        assert!(!disk3.lstat(Path::new(ro_p)).await.unwrap().owner_writable);
                    }

                    let folder_tree = st.tree(Path::new(FOLDER), &[".attn"]);
                    let trash_tree = st.tree(Path::new(TRASH), &[]);
                    let agreed = store3.list_agreed().await.unwrap();
                    let accepted = !store3
                        .list_accepted("outpost-1", &[9])
                        .await
                        .unwrap()
                        .is_empty();
                    match case {
                        RecCase::ReplaceMatchRo => {
                            assert!(
                                tree_contains_file_bytes(&folder_tree, b"OLD-V1")
                                    || tree_contains_file_bytes(&trash_tree, b"OLD-V1")
                            );
                            if accepted {
                                assert!(matches!(
                                    folder_tree.get("ro/doc.md"),
                                    Some(Item::File { content, .. }) if content == b"NEW-V2"
                                ));
                            }
                        }
                        RecCase::ReplaceConflict => {
                            assert!(tree_contains_file_bytes(&folder_tree, b"OLD-V1"));
                            assert!(agreed.iter().all(|r| r.path.as_str() == "doc.md"));
                        }
                        RecCase::ReplaceUnexpectedDir => {
                            assert!(tree_contains_file_bytes(&folder_tree, b"KEEP-DIR-CHILD"));
                            assert!(agreed.is_empty(), "UnexpectedDir must NEVER commit agreed");
                            assert!(!accepted, "UnexpectedDir must NEVER commit accepted");
                        }
                        RecCase::CreateRo => {
                            if accepted {
                                assert!(folder_tree.contains_key("ro/new.md"));
                            }
                        }
                        RecCase::DeleteMatchRo => {
                            assert!(
                                tree_contains_file_bytes(&folder_tree, b"OLD-V1")
                                    || tree_contains_file_bytes(&trash_tree, b"OLD-V1")
                            );
                        }
                        RecCase::DeleteChangedTarget => {
                            assert!(tree_contains_file_bytes(&folder_tree, b"USER-EDITED"));
                            assert!(agreed.is_empty());
                            assert!(!accepted);
                        }
                        RecCase::RenameCaseApfs3WayRo => {
                            assert!(tree_contains_file_bytes(&folder_tree, b"CASE-BODY"));
                            let upper = folder_tree.contains_key("ro/NOTES.md");
                            assert_eq!(upper, accepted);
                        }
                    }

                    let scan_opts3 = ScanOptions {
                        root: Path::new(FOLDER),
                        marker_abs: Path::new(MARKER),
                        fs_behavior: beh,
                        ignores: &ignores,
                        cancel: &cancel3,
                    };
                    scan_full(&disk3, &clock3, &store3, &scan_opts3)
                        .await
                        .unwrap();
                    assert_store_matches_disk(&st, &store3, &ignores, beh).await;
                    store3.close().await.unwrap();
                });
                if !crashed2 {
                    break;
                }
                total_rec_crashes += 1;
            }
        }
        assert!(
            total_rec_crashes >= 3,
            "expected crashes inside recover_intents for {case:?}, got {total_rec_crashes}"
        );
    }
}

#[test]
fn recover_trash_warm_sigkill_then_power_loss_preserves_trashed_file() {
    for is_delete in [false, true] {
        for after in 0u64.. {
            let mut crashed = false;
            let seed = 6000 + if is_delete { 500 } else { 0 } + after;
            block_on(seed, async {
                let st = Storage::new(&StorageConfig::default(), seed);
                setup_env(&st);
                let clock = st.clock();
                let disk = st.disk();
                let beh = disk.fs_behavior(Path::new("/folder/.attn")).await.unwrap();
                let ignores = attn_ignores();
                let machine = machine_tag();
                let cancel = CancellationToken::new();

                st.user_write(Path::new("/folder/sub/doc.md"), b"TRASH-ME", false)
                    .unwrap();
                adv(&clock, RACY_WINDOW + Duration::from_secs(2)).await;

                let store = Store::open(
                    Path::new(DB_PATH),
                    disk.db_backend(),
                    Role::Home,
                    cancel.clone(),
                )
                .await
                .unwrap();
                let alloc = StageAllocator::new();
                let ctx = make_ctx(beh, &ignores, &machine, &alloc, None);

                // Warm-cache SIGKILL (`lose_unsynced = false`) at every write:
                // catches the exact window after `rename(stage, trash)` removed
                // `stage_abs` before `sync_dir(trash_parent)`.
                st.arm(Fault {
                    after,
                    kind: FaultKind::CrashAfter {
                        lose_unsynced: false,
                    },
                    under: None,
                });
                let _ = if is_delete {
                    apply_delete(
                        &disk,
                        &clock,
                        &store,
                        &ctx,
                        NfcPath::parse("sub/doc.md").unwrap(),
                        EntryKind::File {
                            hash: blake3_hash(b"TRASH-ME"),
                            exec: false,
                        },
                        ApplyMeta::default(),
                    )
                    .await
                } else {
                    apply_replace(
                        &disk,
                        &clock,
                        &store,
                        &ctx,
                        NfcPath::parse("sub/doc.md").unwrap(),
                        Some(EntryKind::File {
                            hash: blake3_hash(b"TRASH-ME"),
                            exec: false,
                        }),
                        StagedContent::Bytes {
                            bytes: b"NEW-CONTENT".to_vec(),
                            hash: blake3_hash(b"NEW-CONTENT"),
                            exec: false,
                            mtime: clock.now(),
                        },
                        ApplyMeta::default(),
                    )
                    .await
                };
                crashed = st.fired().crashes > 0;
                st.disarm();
                if !crashed {
                    store.close().await.unwrap();
                    return;
                }
                drop(store);

                // Restart after warm SIGKILL, run `recover_intents` (which MUST
                // sync `trash_parent` + `stage_dir` even when `stage_abs` is
                // gone!), then simulate immediate power loss (`lose_unsynced = true`)!
                let disk2 = st.restart();
                let clock2 = st.clock();
                let store2 = Store::open(
                    Path::new(DB_PATH),
                    disk2.db_backend(),
                    Role::Home,
                    CancellationToken::new(),
                )
                .await
                .unwrap();
                recover_intents(&disk2, &clock2, &store2, &ctx)
                    .await
                    .unwrap();
                store2.close().await.unwrap();

                // Trigger power loss right after recovery completes.
                st.arm(Fault {
                    after: 0,
                    kind: FaultKind::CrashBefore {
                        lose_unsynced: true,
                    },
                    under: None,
                });
                let _ = disk2.make_dir(Path::new("/folder/.attn/probe")).await;
                st.disarm();
                let _disk3 = st.restart();

                let folder_tree = st.tree(Path::new(FOLDER), &[".attn"]);
                let trash_tree = st.tree(Path::new(TRASH), &[]);
                assert!(
                    tree_contains_file_bytes(&folder_tree, b"TRASH-ME")
                        || tree_contains_file_bytes(&trash_tree, b"TRASH-ME"),
                    "trashed file lost on power loss after warm-SIGKILL recovery (is_delete={is_delete}, after={after})"
                );
            });
            if !crashed {
                break;
            }
        }
    }
}

#[test]
fn swap_concurrent_stage_writer_and_user_races() {
    // 1. Concurrent `StageWriter::begin` during `apply_replace` gets a unique
    //    stage filename and is never deleted by `apply_replace`.
    block_on(7001, async {
        let st = Storage::new(&StorageConfig::default(), 7001);
        setup_env(&st);
        let clock = st.clock();
        let disk = st.disk();
        let beh = disk.fs_behavior(Path::new("/folder/.attn")).await.unwrap();
        let ignores = attn_ignores();
        let machine = machine_tag();
        let alloc = StageAllocator::new();
        let store = Store::open(
            Path::new(DB_PATH),
            disk.db_backend(),
            Role::Home,
            CancellationToken::new(),
        )
        .await
        .unwrap();
        st.user_write(Path::new("/folder/a.txt"), b"v1", false)
            .unwrap();

        let mut concurrent_writer =
            StageWriter::begin(disk.clone(), PathBuf::from(STAGE), &alloc, 6)
                .await
                .unwrap();
        concurrent_writer.write_chunk(b"stream").await.unwrap();

        let ctx = make_ctx(beh, &ignores, &machine, &alloc, None);
        let r = apply_replace(
            &disk,
            &clock,
            &store,
            &ctx,
            NfcPath::parse("a.txt").unwrap(),
            Some(EntryKind::File {
                hash: blake3_hash(b"v1"),
                exec: false,
            }),
            StagedContent::Bytes {
                bytes: b"v2".to_vec(),
                hash: blake3_hash(b"v2"),
                exec: false,
                mtime: clock.now(),
            },
            ApplyMeta::default(),
        )
        .await
        .unwrap();
        assert!(matches!(r, SwapOutcome::Applied { .. }));

        // Concurrent writer's staged file MUST still be intact and finish cleanly!
        let staged = concurrent_writer
            .finish(blake3_hash(b"stream"), false, clock.now())
            .await
            .unwrap();
        let r2 = apply_create(
            &disk,
            &clock,
            &store,
            &ctx,
            NfcPath::parse("b.txt").unwrap(),
            StagedContent::StagedFile(staged),
            ApplyMeta::default(),
        )
        .await
        .unwrap();
        assert!(matches!(r2, SwapOutcome::Applied { .. }));
        store.close().await.unwrap();
    });

    // 2. Concurrent user file created at `AfterSwapBeforeSwapBack` survives
    //    BOTH normal execution AND `lose_unsynced = true` crash during swap-back!
    for after in 0u64.. {
        let mut crashed = false;
        block_on(7100 + after, async {
            let st = Storage::new(&StorageConfig::default(), 7100 + after);
            setup_env(&st);
            let clock = st.clock();
            let disk = st.disk();
            let beh = disk.fs_behavior(Path::new("/folder/.attn")).await.unwrap();
            let ignores = attn_ignores();
            let machine = machine_tag();
            let alloc = StageAllocator::new();
            let store = Store::open(
                Path::new(DB_PATH),
                disk.db_backend(),
                Role::Home,
                CancellationToken::new(),
            )
            .await
            .unwrap();
            st.user_write(Path::new("/folder/doc.md"), b"orig", false)
                .unwrap();

            struct SwapBackRaceHook {
                st: Storage,
                after: u64,
            }
            impl SwapHook for SwapBackRaceHook {
                fn on_point(
                    &self,
                    point: CrashPoint,
                ) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
                    if point == CrashPoint::BeforeSwap {
                        let _ = self.st.user_remove(Path::new("/folder/doc.md"));
                        let _ = self.st.user_mkdir(Path::new("/folder/doc.md"));
                        let _ = self.st.user_write(
                            Path::new("/folder/doc.md/keep.txt"),
                            b"KEEP-DIR-CHILD",
                            false,
                        );
                    } else if point == CrashPoint::AfterSwapBeforeSwapBack {
                        // User removes the newly swapped file and creates their
                        // own new file at `doc.md` BEFORE swap-back runs!
                        let _ = self.st.user_remove(Path::new("/folder/doc.md"));
                        let _ = self.st.user_write(
                            Path::new("/folder/doc.md"),
                            b"USER-NEW-FILE",
                            false,
                        );
                        self.st.arm(Fault {
                            after: self.after,
                            kind: FaultKind::CrashBefore {
                                lose_unsynced: true,
                            },
                            under: None,
                        });
                    }
                    Box::pin(async {})
                }
            }
            let hook = SwapBackRaceHook {
                st: st.clone(),
                after,
            };
            let ctx = make_ctx(beh, &ignores, &machine, &alloc, Some(&hook));
            let res = apply_replace(
                &disk,
                &clock,
                &store,
                &ctx,
                NfcPath::parse("doc.md").unwrap(),
                Some(EntryKind::File {
                    hash: blake3_hash(b"orig"),
                    exec: false,
                }),
                StagedContent::Bytes {
                    bytes: b"remote".to_vec(),
                    hash: blake3_hash(b"remote"),
                    exec: false,
                    mtime: clock.now(),
                },
                ApplyMeta::default(),
            )
            .await;
            crashed = st.fired().crashes > 0;
            st.disarm();
            if !crashed {
                assert_eq!(res.unwrap(), SwapOutcome::UnexpectedDir);
                let tree = st.tree(Path::new(FOLDER), &[".attn"]);
                assert!(tree_contains_file_bytes(&tree, b"KEEP-DIR-CHILD"));
                assert!(tree_contains_file_bytes(&tree, b"USER-NEW-FILE"));
                store.close().await.unwrap();
                return;
            }
            drop(store);
            let disk2 = st.restart();
            let clock2 = st.clock();
            let store2 = Store::open(
                Path::new(DB_PATH),
                disk2.db_backend(),
                Role::Home,
                CancellationToken::new(),
            )
            .await
            .unwrap();
            let alloc2 = StageAllocator::new();
            let ctx2 = make_ctx(beh, &ignores, &machine, &alloc2, None);
            recover_intents(&disk2, &clock2, &store2, &ctx2)
                .await
                .unwrap();
            let tree = st.tree(Path::new(FOLDER), &[".attn"]);
            assert!(
                tree_contains_file_bytes(&tree, b"KEEP-DIR-CHILD"),
                "lost KEEP-DIR-CHILD on swap-back crash (after={after})"
            );
            assert!(
                tree_contains_file_bytes(&tree, b"USER-NEW-FILE"),
                "lost USER-NEW-FILE on swap-back crash (after={after}): {tree:?}"
            );
            store2.close().await.unwrap();
        });
        if !crashed {
            break;
        }
    }

    // 3. Concurrent user create at `AfterDeleteRenameBeforeDispose` AND
    //    concurrent user edit at `AfterSwapBeforeDispose`.
    block_on(7200, async {
        let st = Storage::new(&StorageConfig::default(), 7200);
        setup_env(&st);
        let clock = st.clock();
        let disk = st.disk();
        let beh = disk.fs_behavior(Path::new("/folder/.attn")).await.unwrap();
        let ignores = attn_ignores();
        let machine = machine_tag();
        let alloc = StageAllocator::new();
        let store = Store::open(
            Path::new(DB_PATH),
            disk.db_backend(),
            Role::Home,
            CancellationToken::new(),
        )
        .await
        .unwrap();

        // 3a. Concurrent user create at `AfterDeleteRenameBeforeDispose` ->
        //     `TargetChanged { restored_as_conflict: Some(_) }`, both survive!
        st.user_write(Path::new("/folder/delrace.md"), b"USER-EDITED-OLD", false)
            .unwrap();
        let st_h = st.clone();
        let del_create_hook = FnHook {
            target_point: CrashPoint::AfterDeleteRenameBeforeDispose,
            action: Box::new(move || {
                st_h.user_write(Path::new("/folder/delrace.md"), b"USER-BRAND-NEW", false)
                    .unwrap();
            }),
        };
        let ctx_dc = make_ctx(beh, &ignores, &machine, &alloc, Some(&del_create_hook));
        let r_dc = apply_delete(
            &disk,
            &clock,
            &store,
            &ctx_dc,
            NfcPath::parse("delrace.md").unwrap(),
            EntryKind::File {
                hash: blake3_hash(b"STALE-EXPECTED"),
                exec: false,
            },
            ApplyMeta::default(),
        )
        .await
        .unwrap();
        assert!(matches!(
            r_dc,
            SwapOutcome::TargetChanged {
                restored_as_conflict: Some(_)
            }
        ));
        let tree = st.tree(Path::new(FOLDER), &[".attn"]);
        assert!(tree_contains_file_bytes(&tree, b"USER-EDITED-OLD"));
        assert!(tree_contains_file_bytes(&tree, b"USER-BRAND-NEW"));

        // 3b. Concurrent user edit at `AfterSwapBeforeDispose` -> `Applied { row: None, .. }`.
        st.user_write(Path::new("/folder/editrace.md"), b"old", false)
            .unwrap();
        let st_h2 = st.clone();
        let edit_hook = FnHook {
            target_point: CrashPoint::AfterSwapBeforeDispose,
            action: Box::new(move || {
                st_h2
                    .user_write(Path::new("/folder/editrace.md"), b"USER-FAST-EDIT", false)
                    .unwrap();
            }),
        };
        let ctx_ed = make_ctx(beh, &ignores, &machine, &alloc, Some(&edit_hook));
        let r_ed = apply_replace(
            &disk,
            &clock,
            &store,
            &ctx_ed,
            NfcPath::parse("editrace.md").unwrap(),
            Some(EntryKind::File {
                hash: blake3_hash(b"old"),
                exec: false,
            }),
            StagedContent::Bytes {
                bytes: b"remote-v2".to_vec(),
                hash: blake3_hash(b"remote-v2"),
                exec: false,
                mtime: clock.now(),
            },
            ApplyMeta::default(),
        )
        .await
        .unwrap();
        assert!(matches!(r_ed, SwapOutcome::Applied { row: None, .. }));
        assert!(matches!(
            st.tree(Path::new(FOLDER), &[".attn"]).get("editrace.md"),
            Some(Item::File { content, .. }) if content == b"USER-FAST-EDIT"
        ));
        store.close().await.unwrap();
    });
}

#[test]
fn swap_hostile_disk_permissions_guards_and_unmounted_recovery() {
    block_on(8001, async {
        let st = Storage::new(&StorageConfig::default(), 8001);
        setup_env(&st);
        let clock = st.clock();
        let disk = st.disk();
        let beh = disk.fs_behavior(Path::new("/folder/.attn")).await.unwrap();
        let ignores = attn_ignores();
        let machine = machine_tag();
        let alloc = StageAllocator::new();
        let cancel = CancellationToken::new();
        let store = Store::open(
            Path::new(DB_PATH),
            disk.db_backend(),
            Role::Outpost,
            cancel.clone(),
        )
        .await
        .unwrap();
        store
            .switch_agreed_term("T1".into(), 0, AgreedTermMode::DiscardRows)
            .await
            .unwrap();
        let ctx = make_ctx(beh, &ignores, &machine, &alloc, None);

        // 1. `0o000` unreadable file displaced by `apply_replace` and `apply_delete`
        //    and recovered after crash NEVER bricks the folder!
        st.user_write(Path::new("/folder/secret.md"), b"000-data", false)
            .unwrap();
        st.user_set_mode(Path::new("/folder/secret.md"), 0o000)
            .unwrap();
        let r_del_000 = apply_delete(
            &disk,
            &clock,
            &store,
            &ctx,
            NfcPath::parse("secret.md").unwrap(),
            EntryKind::File {
                hash: blake3_hash(b"000-data"),
                exec: false,
            },
            ApplyMeta::default(),
        )
        .await
        .unwrap();
        assert_eq!(
            r_del_000,
            SwapOutcome::TargetChanged {
                restored_as_conflict: None
            }
        );
        let r_rep_000 = apply_replace(
            &disk,
            &clock,
            &store,
            &ctx,
            NfcPath::parse("secret.md").unwrap(),
            Some(EntryKind::File {
                hash: blake3_hash(b"000-data"),
                exec: false,
            }),
            StagedContent::Bytes {
                bytes: b"replacement".to_vec(),
                hash: blake3_hash(b"replacement"),
                exec: false,
                mtime: clock.now(),
            },
            ApplyMeta::default(),
        )
        .await
        .unwrap();
        assert!(matches!(
            r_rep_000,
            SwapOutcome::ReplacedWithConflict {
                conflict_row: None,
                ..
            }
        ));
        assert!(tree_contains_file_bytes(
            &st.tree(Path::new(FOLDER), &[".attn"]),
            b"000-data"
        ));

        // 2. `0o444` regular file & symlink at `parent_abs` return
        //    `TargetMissing` cleanly without mutating `parent_file`'s mode or
        //    leaving a stuck intent!
        st.user_write(Path::new("/folder/ro_file"), b"not-a-dir", false)
            .unwrap();
        st.user_set_mode(Path::new("/folder/ro_file"), 0o444)
            .unwrap();
        assert_eq!(
            apply_create(
                &disk,
                &clock,
                &store,
                &ctx,
                NfcPath::parse("ro_file/child.txt").unwrap(),
                StagedContent::Bytes {
                    bytes: b"x".to_vec(),
                    hash: blake3_hash(b"x"),
                    exec: false,
                    mtime: clock.now(),
                },
                ApplyMeta::default(),
            )
            .await
            .unwrap(),
            SwapOutcome::TargetMissing
        );
        assert!(
            !disk
                .lstat(Path::new("/folder/ro_file"))
                .await
                .unwrap()
                .owner_writable,
            "0o444 regular file at parent_abs must NEVER be chmodded!"
        );
        assert!(store.list_intents().await.unwrap().is_empty());

        st.user_mkdir(Path::new("/folder/real_target_dir")).unwrap();
        disk.make_symlink(
            Path::new("real_target_dir"),
            Path::new("/folder/sym_parent"),
        )
        .await
        .unwrap();
        assert_eq!(
            apply_create(
                &disk,
                &clock,
                &store,
                &ctx,
                NfcPath::parse("sym_parent/child.txt").unwrap(),
                StagedContent::Bytes {
                    bytes: b"x".to_vec(),
                    hash: blake3_hash(b"x"),
                    exec: false,
                    mtime: clock.now(),
                },
                ApplyMeta::default(),
            )
            .await
            .unwrap(),
            SwapOutcome::TargetMissing
        );
        assert!(
            st.tree(Path::new("/folder/real_target_dir"), &[])
                .is_empty()
        );
        assert!(store.list_intents().await.unwrap().is_empty());

        // 3. `0o555` target dir in `apply_delete_dir`:
        //    - Non-empty 0o555 dir refused (`DirNotEmpty`) and stays 0o555.
        //    - 0o555 dir with 0o555 nested `(?d)` junk subdir deletes cleanly.
        //    - Empty 0o555 dir deletes cleanly.
        st.user_mkdir(Path::new("/folder/rodir/.seed-transfer-sub"))
            .unwrap();
        st.user_write(
            Path::new("/folder/rodir/.seed-transfer-sub/.DS_Store"),
            b"j",
            false,
        )
        .unwrap();
        st.user_write(Path::new("/folder/rodir/keep.txt"), b"k", false)
            .unwrap();
        st.user_set_mode(Path::new("/folder/rodir/.seed-transfer-sub"), 0o555)
            .unwrap();
        st.user_set_mode(Path::new("/folder/rodir"), 0o555).unwrap();
        assert_eq!(
            apply_delete_dir(
                &disk,
                &store,
                &ctx,
                NfcPath::parse("rodir").unwrap(),
                ApplyMeta::default(),
            )
            .await
            .unwrap(),
            SwapOutcome::DirNotEmpty
        );
        assert!(
            !disk
                .lstat(Path::new("/folder/rodir"))
                .await
                .unwrap()
                .owner_writable
        );
        st.user_set_mode(Path::new("/folder/rodir"), 0o755).unwrap();
        st.user_remove(Path::new("/folder/rodir/keep.txt")).unwrap();
        st.user_set_mode(Path::new("/folder/rodir"), 0o555).unwrap();
        assert!(matches!(
            apply_delete_dir(
                &disk,
                &store,
                &ctx,
                NfcPath::parse("rodir").unwrap(),
                ApplyMeta::default(),
            )
            .await
            .unwrap(),
            SwapOutcome::Applied { .. }
        ));
        assert!(disk.lstat(Path::new("/folder/rodir")).await.is_err());

        st.user_mkdir(Path::new("/folder/roempty")).unwrap();
        st.user_set_mode(Path::new("/folder/roempty"), 0o555)
            .unwrap();
        assert!(matches!(
            apply_delete_dir(
                &disk,
                &store,
                &ctx,
                NfcPath::parse("roempty").unwrap(),
                ApplyMeta::default(),
            )
            .await
            .unwrap(),
            SwapOutcome::Applied { .. }
        ));
        assert!(disk.lstat(Path::new("/folder/roempty")).await.is_err());

        // 4. Reserved `.attn` and `.ATTN` rejected across ALL 6 `apply_*`.
        for reserved in [".attn", ".ATTN", ".attn/marker", ".ATTN/sub"] {
            let p = NfcPath::parse(reserved).unwrap();
            assert!(matches!(
                apply_create_dir(&disk, &clock, &store, &ctx, p.clone(), ApplyMeta::default())
                    .await,
                Err(SwapError::InvalidArgument(_))
            ));
            assert!(matches!(
                apply_delete_dir(&disk, &store, &ctx, p.clone(), ApplyMeta::default()).await,
                Err(SwapError::InvalidArgument(_))
            ));
            assert!(matches!(
                apply_create(
                    &disk,
                    &clock,
                    &store,
                    &ctx,
                    p.clone(),
                    StagedContent::Folder,
                    ApplyMeta::default()
                )
                .await,
                Err(SwapError::InvalidArgument(_))
            ));
            assert!(matches!(
                apply_replace(
                    &disk,
                    &clock,
                    &store,
                    &ctx,
                    p.clone(),
                    None,
                    StagedContent::Folder,
                    ApplyMeta::default()
                )
                .await,
                Err(SwapError::InvalidArgument(_))
            ));
            assert!(matches!(
                apply_delete(
                    &disk,
                    &clock,
                    &store,
                    &ctx,
                    p.clone(),
                    EntryKind::Folder,
                    ApplyMeta::default()
                )
                .await,
                Err(SwapError::InvalidArgument(_))
            ));
            assert!(matches!(
                apply_rename_case(
                    &disk,
                    &store,
                    &ctx,
                    p.clone(),
                    NfcPath::parse("ok").unwrap(),
                    None,
                    ApplyMeta::default()
                )
                .await,
                Err(SwapError::InvalidArgument(_))
            ));
        }

        // 5. Stale `agreed_term` rejected by `insert_intent` BEFORE touching disk!
        st.user_write(Path::new("/folder/term.md"), b"untouched", false)
            .unwrap();
        let term_err = apply_replace(
            &disk,
            &clock,
            &store,
            &ctx,
            NfcPath::parse("term.md").unwrap(),
            Some(EntryKind::File {
                hash: blake3_hash(b"untouched"),
                exec: false,
            }),
            StagedContent::Bytes {
                bytes: b"should-not-write".to_vec(),
                hash: blake3_hash(b"should-not-write"),
                exec: false,
                mtime: clock.now(),
            },
            ApplyMeta {
                agreed: Some(AgreedStamp {
                    term: "WRONG-TERM".into(),
                    counter: 5,
                }),
                accepted: None,
                bump_counter: true,
            },
        )
        .await
        .unwrap_err();
        assert!(matches!(
            term_err,
            SwapError::Store(StoreError::InvalidArgument(_))
        ));
        assert!(matches!(
            st.tree(Path::new(FOLDER), &[".attn"]).get("term.md"),
            Some(Item::File { content, .. }) if content == b"untouched"
        ));
        assert!(store.list_intents().await.unwrap().is_empty());

        // 6. 0-diff `scan_full` refuses while an intent is pending!
        let scan_opts = ScanOptions {
            root: Path::new(FOLDER),
            marker_abs: Path::new(MARKER),
            fs_behavior: beh,
            ignores: &ignores,
            cancel: &cancel,
        };
        adv(&clock, RACY_WINDOW + Duration::from_secs(2)).await;
        scan_full(&disk, &clock, &store, &scan_opts).await.unwrap();
        let intent_id = store
            .insert_intent(NewIntent {
                op: IntentOp::Delete,
                path: NfcPath::parse("term.md").unwrap(),
                to_path: None,
                stage_path: "dummy-stage".into(),
                stage_inode: 999,
                parent_was_ro: false,
                expected: None,
                new_entry: None,
                agreed_from: None,
                agreed_stamp: None,
                accepted: None,
                bump_counter: true,
            })
            .await
            .unwrap();
        let scan_err = scan_full(&disk, &clock, &store, &scan_opts)
            .await
            .unwrap_err();
        assert!(
            matches!(scan_err, ScanError::Store(StoreError::InvalidArgument(_))),
            "0-diff scan must refuse while intent is pending: {scan_err:?}"
        );

        // 7. `recover_intents` with missing marker refuses (`MarkerMissing`)
        //    WITHOUT deleting any `paths` or `intents` rows!
        st.user_remove(Path::new(MARKER)).unwrap();
        let rec_err = recover_intents(&disk, &clock, &store, &ctx)
            .await
            .unwrap_err();
        assert!(
            matches!(rec_err, SwapError::MarkerMissing(_)),
            "{rec_err:?}"
        );
        assert_eq!(store.list_intents().await.unwrap().len(), 1);
        assert!(
            store
                .get_path(&NfcPath::parse("term.md").unwrap())
                .await
                .unwrap()
                .is_some()
        );
        // Restore marker and clean intent.
        st.user_write(Path::new(MARKER), b"marker", false).unwrap();
        store.clear_intent(intent_id).await.unwrap();
        store.close().await.unwrap();
    });
}

#[test]
fn swap_apfs_case_dedup_nfd_linux_rename_and_pre1970_trash() {
    // 1. APFS: leaf CaseConflict on `apply_create`, NFD on `apply_rename_case`,
    //    and differently-cased conflict-copy dedup (no ghost wrong-case row!).
    block_on(9001, async {
        let cfg = StorageConfig {
            case_insensitive: true,
            normalization_insensitive: true,
            ..StorageConfig::default()
        };
        let st = Storage::new(&cfg, 9001);
        setup_env(&st);
        let clock = st.clock();
        let disk = st.disk();
        let beh = disk.fs_behavior(Path::new("/folder/.attn")).await.unwrap();
        let ignores = attn_ignores();
        let machine = machine_tag();
        let alloc = StageAllocator::new();
        let store = Store::open(
            Path::new(DB_PATH),
            disk.db_backend(),
            Role::Outpost,
            CancellationToken::new(),
        )
        .await
        .unwrap();
        let ctx = make_ctx(beh, &ignores, &machine, &alloc, None);

        // 1a. APFS leaf `CaseConflict` on `apply_create`.
        st.user_write(Path::new("/folder/Notes.md"), b"local-notes", false)
            .unwrap();
        let r_cc = apply_create(
            &disk,
            &clock,
            &store,
            &ctx,
            NfcPath::parse("notes.md").unwrap(),
            StagedContent::Bytes {
                bytes: b"remote".to_vec(),
                hash: blake3_hash(b"remote"),
                exec: false,
                mtime: clock.now(),
            },
            ApplyMeta::default(),
        )
        .await
        .unwrap();
        assert_eq!(
            r_cc,
            SwapOutcome::CaseConflict {
                existing: "Notes.md".into(),
            }
        );
        assert!(matches!(
            st.tree(Path::new(FOLDER), &[".attn"]).get("Notes.md"),
            Some(Item::File { content, .. }) if content == b"local-notes"
        ));

        // 1b. APFS NFD-on-disk on `apply_rename_case`.
        st.user_write(Path::new("/folder/cafe\u{0301}.md"), b"coffee", false)
            .unwrap();
        let r_nfd = apply_rename_case(
            &disk,
            &store,
            &ctx,
            NfcPath::parse("caf\u{00e9}.md").unwrap(),
            NfcPath::parse("CAF\u{00c9}.md").unwrap(),
            None,
            ApplyMeta::default(),
        )
        .await
        .unwrap();
        assert!(matches!(r_nfd, SwapOutcome::Applied { .. }));
        assert!(
            st.tree(Path::new(FOLDER), &[".attn"])
                .contains_key("CAF\u{00c9}.md")
        );

        // 1c. APFS conflict-copy dedup with differently-cased existing conflict
        //     copy (same content, different case on disk) MUST advance to `-2`
        //     and NEVER create a ghost row with wrong case!
        st.user_write(Path::new("/folder/doc.md"), b"local-v1", false)
            .unwrap();
        let local_hash = blake3_hash(b"local-v1");
        let short_hash = [
            local_hash.0[0],
            local_hash.0[1],
            local_hash.0[2],
            local_hash.0[3],
        ];
        let base_conflict = conflict_copy_path(
            &RelPath::parse("doc.md").unwrap(),
            &machine,
            short_hash,
            |_| false,
        );
        let upper_conflict = base_conflict.as_str().replacen("doc.", "DOC.", 1);
        assert_ne!(base_conflict.as_str(), upper_conflict);
        st.user_write(&Path::new(FOLDER).join(&upper_conflict), b"local-v1", false)
            .unwrap();
        let r_dedup = apply_replace(
            &disk,
            &clock,
            &store,
            &ctx,
            NfcPath::parse("doc.md").unwrap(),
            Some(EntryKind::File {
                hash: blake3_hash(b"DIFFERENT"),
                exec: false,
            }),
            StagedContent::Bytes {
                bytes: b"remote-v2".to_vec(),
                hash: blake3_hash(b"remote-v2"),
                exec: false,
                mtime: clock.now(),
            },
            ApplyMeta::default(),
        )
        .await
        .unwrap();
        match r_dedup {
            SwapOutcome::ReplacedWithConflict {
                conflict_row: Some(crow),
                ..
            } => {
                assert_ne!(
                    crow.path.as_str(),
                    base_conflict.as_str(),
                    "must advance past differently-cased conflict copy on APFS"
                );
                assert!(
                    st.tree(Path::new(FOLDER), &[".attn"])
                        .contains_key(crow.path.as_str()),
                    "conflict row path must match exact disk spelling"
                );
            }
            other => panic!("expected ReplacedWithConflict, got {other:?}"),
        }

        // 1d. 255-byte filename conflict copy preserves full `original` path.
        let long_name = format!("{}.md", "a".repeat(252));
        assert_eq!(long_name.len(), 255);
        st.user_write(&Path::new(FOLDER).join(&long_name), b"long-local", false)
            .unwrap();
        let r_long = apply_replace(
            &disk,
            &clock,
            &store,
            &ctx,
            NfcPath::parse(&long_name).unwrap(),
            Some(EntryKind::File {
                hash: blake3_hash(b"DIFFERENT"),
                exec: false,
            }),
            StagedContent::Bytes {
                bytes: b"long-remote".to_vec(),
                hash: blake3_hash(b"long-remote"),
                exec: false,
                mtime: clock.now(),
            },
            ApplyMeta::default(),
        )
        .await
        .unwrap();
        match r_long {
            SwapOutcome::ReplacedWithConflict {
                conflict_row: Some(crow),
                ..
            } => {
                assert_eq!(
                    crow.original.as_ref().map(NfcPath::as_str),
                    Some(long_name.as_str())
                );
            }
            other => panic!("expected ReplacedWithConflict for 255-byte name, got {other:?}"),
        }
        store.close().await.unwrap();
    });

    // 2. Linux `recover_rename` when a new `from` file was created alongside
    //    already-renamed `to` (Neon P1 #11): completes rename because `to` has
    //    exact spelling + `stage_inode`!
    //    Plus pre-1970 mtime in `move_to_trash` / `prune_trash`.
    block_on(9002, async {
        let st = Storage::new(&StorageConfig::default(), 9002);
        setup_env(&st);
        let clock = st.clock();
        let disk = st.disk();
        let beh = disk.fs_behavior(Path::new("/folder/.attn")).await.unwrap();
        let ignores = attn_ignores();
        let machine = machine_tag();
        let alloc = StageAllocator::new();
        let store = Store::open(
            Path::new(DB_PATH),
            disk.db_backend(),
            Role::Outpost,
            CancellationToken::new(),
        )
        .await
        .unwrap();
        store
            .switch_agreed_term("T1".into(), 0, AgreedTermMode::DiscardRows)
            .await
            .unwrap();
        store
            .record_agreed_batch(attnsync_store::AgreedBatch {
                upserts: vec![AgreedRow {
                    path: NfcPath::parse("old.md").unwrap(),
                    kind: EntryKind::File {
                        hash: blake3_hash(b"body"),
                        exec: false,
                    },
                }],
                deletes: vec![],
                stamp: AgreedStamp {
                    term: "T1".into(),
                    counter: 1,
                },
            })
            .await
            .unwrap();

        // Simulate rename already moved inode X to `OLD.md`, then user created
        // a brand-new `old.md` (different inode) before recovery runs!
        st.user_write(Path::new("/folder/OLD.md"), b"body", false)
            .unwrap();
        let to_inode = disk.lstat(Path::new("/folder/OLD.md")).await.unwrap().inode;
        st.user_write(Path::new("/folder/old.md"), b"brand-new-user", false)
            .unwrap();
        store
            .insert_intent(NewIntent {
                op: IntentOp::Rename,
                path: NfcPath::parse("old.md").unwrap(),
                to_path: Some(NfcPath::parse("OLD.md").unwrap()),
                stage_path: String::new(),
                stage_inode: to_inode,
                parent_was_ro: false,
                expected: None,
                new_entry: Some(EntryKind::File {
                    hash: blake3_hash(b"body"),
                    exec: false,
                }),
                agreed_from: Some(NfcPath::parse("old.md").unwrap()),
                agreed_stamp: Some(AgreedStamp {
                    term: "T1".into(),
                    counter: 2,
                }),
                accepted: Some(("o1".into(), 5)),
                bump_counter: true,
            })
            .await
            .unwrap();

        let ctx = make_ctx(beh, &ignores, &machine, &alloc, None);
        let rec = recover_intents(&disk, &clock, &store, &ctx).await.unwrap();
        assert_eq!(rec.intents_completed, 1);
        let agreed = store.list_agreed().await.unwrap();
        assert!(agreed.iter().any(|r| r.path.as_str() == "OLD.md"));
        assert!(!agreed.iter().any(|r| r.path.as_str() == "old.md"));

        // Pre-1970 mtime in trash: stamped with `now` and pruned cleanly after 31 days.
        let pre1970 = UNIX_EPOCH - Duration::from_secs(86400);
        st.user_write(Path::new("/folder/ancient.txt"), b"1969", false)
            .unwrap();
        st.user_set_mtime(Path::new("/folder/ancient.txt"), pre1970)
            .unwrap();
        let now = clock.now();
        let trashed = move_to_trash(
            &disk,
            Path::new("/folder/ancient.txt"),
            &NfcPath::parse("ancient.txt").unwrap(),
            Path::new(TRASH),
            now,
        )
        .await
        .unwrap();
        assert_eq!(disk.lstat(&trashed).await.unwrap().mtime, now);
        let pruned = prune_trash(
            &disk,
            Path::new(TRASH),
            now + Duration::from_secs(31 * 24 * 3600),
            DEFAULT_TRASH_MAX_AGE,
        )
        .await
        .unwrap();
        assert_eq!(pruned, 1);
        store.close().await.unwrap();
    });
}
