use std::collections::BTreeMap;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::time::{Duration, UNIX_EPOCH};

use attnsync_clock::Clock;
use attnsync_disk::{
    ApplyMeta, CrashPoint, DEFAULT_TRASH_MAX_AGE, Disk, IgnoreList, IgnoreRule, RACY_WINDOW,
    ScanOptions, StageWriter, StagedContent, SwapContext, SwapError, SwapHook, SwapOutcome,
    apply_create, apply_create_dir, apply_delete, apply_delete_dir, apply_rename_case,
    apply_replace, move_to_trash, prune_trash, recover_intents, scan_full,
};
use attnsync_kernel::MachineTag;
use attnsync_sim::{Fault, FaultKind, Item, Storage, StorageConfig, block_on};
use attnsync_store::{
    AgreedRow, AgreedStamp, AgreedTermMode, EntryKind, Hash, NfcPath, Role, Store, StoreError,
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

            // 5. Orphan `.trash-tmp-99` swept by `prune_trash`; 29-day items
            //    kept; 31-day items deleted along with empty subdirs; trash root
            //    itself stays.
            st.user_write(Path::new("/trash/.trash-tmp-99"), b"orphan", false)
                .unwrap();
            let day29 = now1 + Duration::from_secs(29 * 24 * 3600);
            let pruned_29 = prune_trash(&disk, Path::new(TRASH), day29, DEFAULT_TRASH_MAX_AGE)
                .await
                .unwrap();
            assert_eq!(pruned_29, 0, "29-day items must be kept");
            assert!(
                disk.lstat(Path::new("/trash/.trash-tmp-99")).await.is_err(),
                "orphan .trash-tmp-* must be swept"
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

        let ctx = make_ctx(beh, &ignores, &machine, None);
        let t_old = clock.now();

        // 1. Streaming `StageWriter`: hash mismatch cleans up stage & fails;
        //    valid stream produces `StagedFile`.
        let mut bad_w = StageWriter::begin(disk.clone(), PathBuf::from(STAGE), 4)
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
        let mut w = StageWriter::begin(disk.clone(), PathBuf::from(STAGE), 5)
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
        let ctx_create_race = make_ctx(beh, &ignores, &machine, Some(&create_race_hook));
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
        let ctx_rep_race = make_ctx(beh, &ignores, &machine, Some(&replace_race_hook));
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
            SwapOutcome::ReplacedWithConflict { conflict_row, .. } => {
                assert!(conflict_row.is_conflict);
                assert_eq!(
                    conflict_row.original.as_ref().map(NfcPath::as_str),
                    Some("sub/a.txt")
                );
                conflict_row.path
            }
            other => panic!("expected ReplacedWithConflict, got {other:?}"),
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
        let ctx_dir_race = make_ctx(beh, &ignores, &machine, Some(&dir_hook));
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
        let ctx_del_race = make_ctx(beh, &ignores, &machine, Some(&del_hook));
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
        let ctx = make_ctx(beh, &ignores, &machine, None);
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
        let err = StageWriter::begin(disk.clone(), PathBuf::from(STAGE), 512)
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
                    let ctx = make_ctx(beh, &ignores, &machine, hook_ref);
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
                    let ctx2 = make_ctx(beh, &ignores, &machine, None);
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
    for after in 0u64.. {
        let mut failed = false;
        block_on(2000 + after, async {
            let st = Storage::new(&StorageConfig::default(), 2000 + after);
            setup_env(&st);
            let clock = st.clock();
            let disk = st.disk();
            let beh = disk.fs_behavior(Path::new("/folder/.attn")).await.unwrap();
            let ignores = attn_ignores();
            let machine = machine_tag();
            let cancel = CancellationToken::new();

            st.user_write(Path::new("/folder/doc.md"), b"OLD-DB-FAIL", false)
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
            let ctx = make_ctx(beh, &ignores, &machine, None);
            let res = apply_replace(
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
                ApplyMeta {
                    agreed: None,
                    accepted: Some(("o1".into(), 1)),
                    bump_counter: true,
                },
            )
            .await;
            failed = st.fired().failed_writes > 0;
            st.disarm();

            if !failed {
                assert!(res.is_ok(), "unexpected error without DB fault: {res:?}");
                store.close().await.unwrap();
                return;
            }
            let err = res.expect_err("DB write failure must fail apply_replace");
            assert!(
                matches!(
                    err,
                    SwapError::Store(StoreError::Io(_) | StoreError::Sqlite(_))
                ),
                "unexpected error: {err:?}"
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
            assert!(
                tree_contains_file_bytes(&folder_tree, b"OLD-DB-FAIL")
                    || tree_contains_file_bytes(&trash_tree, b"OLD-DB-FAIL"),
                "OLD-DB-FAIL lost after DB failure + recovery (after={after})"
            );
            assert_store_matches_disk(&st, &store2, &ignores, beh).await;
            store2.close().await.unwrap();
        });
        if !failed {
            break;
        }
    }
}
