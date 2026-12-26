use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock};
use std::time::{Duration, UNIX_EPOCH};

use attnsync_clock::Clock;
use attnsync_disk::{
    ApplyMeta, CrashPoint, DEFAULT_TRASH_MAX_AGE, Disk, IgnoreList, IgnoreRule, RACY_WINDOW,
    ScanError, ScanOptions, ScanReport, StageAllocator, StageWriter, StagedContent, SwapContext,
    SwapError, SwapHook, SwapOutcome, apply_conflict_copy, apply_create, apply_create_dir,
    apply_delete, apply_delete_dir, apply_rename_case, apply_replace, fallback_trash_dir,
    move_to_trash, prune_folder_trash, prune_trash, recover_intents, settle_pending,
};
use attnsync_kernel::{MachineTag, RelPath, conflict_copy_path};
use attnsync_sim::{
    Fault, FaultKind, Item, MemDisk, Rng, Storage, StorageConfig, block_on, for_each_seed,
};
use attnsync_store::{
    AgreedRow, AgreedStamp, AgreedTermMode, EntryKind, Hash, IntentOp, NewIntent, NfcPath, Role,
    Store, StoreError,
};
use tokio_util::sync::CancellationToken;

static NEVER: LazyLock<CancellationToken> = LazyLock::new(CancellationToken::new);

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
        cancel: &NEVER,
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

/// The user saves `path` between the last check and the swap.
fn saves_before_swap(st: &Storage, path: &str, body: &'static [u8]) -> FnHook {
    let (st, path) = (st.clone(), Path::new(FOLDER).join(path));
    FnHook {
        target_point: CrashPoint::BeforeSwap,
        action: Box::new(move || {
            st.user_write(&path, body, false).unwrap();
        }),
    }
}

/// The user saves `path` between the last check and the delete.
fn saves_before_delete(st: &Storage, path: &str, body: &'static [u8]) -> FnHook {
    FnHook {
        target_point: CrashPoint::BeforeDeleteRename,
        ..saves_before_swap(st, path, body)
    }
}

/// The user's save, if there is one, comes first at every point.
struct SaveFirst<H>(Option<FnHook>, H);

impl<H: SwapHook> SwapHook for SaveFirst<H> {
    fn on_point(&self, point: CrashPoint) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        Box::pin(async move {
            if let Some(save) = &self.0 {
                save.on_point(point).await;
            }
            self.1.on_point(point).await;
        })
    }
}

/// The name of a conflict copy of `path` with this content.
fn copy_name(path: &str, body: &[u8]) -> NfcPath {
    let hash = blake3_hash(body).0;
    let short = [hash[0], hash[1], hash[2], hash[3]];
    let path = RelPath::parse(path).unwrap();
    let name = conflict_copy_path(&path, &machine_tag(), short, |_| false);
    NfcPath::parse(name.as_str()).unwrap()
}

/// A path is agreed only in a folder that is.
async fn agree(store: &Store, folders: &[&str], files: &[(&str, &[u8])]) {
    let folders = folders.iter().map(|path| (*path, EntryKind::Folder));
    let files = files.iter().map(|(path, body)| {
        let (hash, exec) = (blake3_hash(body), false);
        (*path, EntryKind::File { hash, exec })
    });
    let rows = folders.chain(files).map(|(path, kind)| AgreedRow {
        path: NfcPath::parse(path).unwrap(),
        kind,
    });
    store
        .record_agreed_batch(attnsync_store::AgreedBatch {
            upserts: rows.collect(),
            deletes: vec![],
            stamp: AgreedStamp {
                term: "T1".into(),
                counter: 1,
            },
        })
        .await
        .unwrap();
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
            //    so it keeps its full 30-day retention window. When `/trash` is
            //    on a second filesystem (`EXDEV`), rename-only trash falls back
            //    to `<root>/.attn/trash`.
            let fb_trash = fallback_trash_dir(Path::new(FOLDER));
            let expected_trash_root = if cross_fs {
                fb_trash.as_path()
            } else {
                Path::new(TRASH)
            };
            let ancient = UNIX_EPOCH + Duration::from_secs(1_577_836_800);
            st.user_write(Path::new("/folder/notes"), b"v1", false)
                .unwrap();
            st.user_set_mode(Path::new("/folder/notes"), 0o755).unwrap();
            st.user_set_mtime(Path::new("/folder/notes"), ancient)
                .unwrap();
            let orig_ino = disk.lstat(Path::new("/folder/notes")).await.unwrap().inode;

            let now1 = clock.now();
            let p1 = move_to_trash(
                &disk,
                Path::new("/folder/notes"),
                &NfcPath::parse("notes").unwrap(),
                Path::new(TRASH),
                Some(&fb_trash),
                now1,
            )
            .await
            .unwrap();
            assert_eq!(p1, expected_trash_root.join("notes"));
            let m1 = disk.lstat(&p1).await.unwrap();
            assert_eq!(m1.mtime, now1, "trashed file must have mtime = now");
            assert_eq!(m1.inode, orig_ino, "rename-only trash must preserve inode");
            assert!(m1.exec, "trashed file must preserve exec bit");
            assert!(disk.lstat(Path::new("/folder/notes")).await.is_err());

            // 2. Collision disambiguates without overwriting.
            st.user_write(Path::new("/folder/notes"), b"v2", false)
                .unwrap();
            let p2 = move_to_trash(
                &disk,
                Path::new("/folder/notes"),
                &NfcPath::parse("notes").unwrap(),
                Path::new(TRASH),
                Some(&fb_trash),
                now1,
            )
            .await
            .unwrap();
            assert_ne!(p2, p1);
            assert!(disk.lstat(&p1).await.is_ok());

            // 3. Ancestor type collision: trashing `notes/page.md` moves aside
            //    blocking file `<trash>/notes`, creates dir `<trash>/notes/`, and
            //    places `<trash>/notes/page.md`!
            st.user_mkdir(Path::new("/folder/notes")).unwrap();
            st.user_write(Path::new("/folder/notes/page.md"), b"nested", false)
                .unwrap();
            let p3 = move_to_trash(
                &disk,
                Path::new("/folder/notes/page.md"),
                &NfcPath::parse("notes/page.md").unwrap(),
                Path::new(TRASH),
                Some(&fb_trash),
                now1,
            )
            .await
            .unwrap();
            assert_eq!(p3, expected_trash_root.join("notes/page.md"));
            let trash_tree = st.tree(expected_trash_root, &[]);
            assert!(tree_contains_file_bytes(&trash_tree, b"v1"));
            assert!(tree_contains_file_bytes(&trash_tree, b"v2"));
            assert!(tree_contains_file_bytes(&trash_tree, b"nested"));

            // 4. Symlink moved to trash by rename preserves target, mtime = now,
            //    and is never followed.
            disk.make_symlink(Path::new("target.md"), Path::new("/folder/link"))
                .await
                .unwrap();
            let p_link = move_to_trash(
                &disk,
                Path::new("/folder/link"),
                &NfcPath::parse("link").unwrap(),
                Path::new(TRASH),
                Some(&fb_trash),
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

            // 5. User file named `.attnsync-trash-tmp-99` keeps its full 30-day
            //    retention (Finding F: rename-only trash has no temp prefix!);
            //    29-day items kept; 31-day items pruned by `prune_folder_trash`
            //    across both primary and fallback trash roots.
            st.user_write(
                &expected_trash_root.join(".attnsync-trash-tmp-99"),
                b"user-file",
                false,
            )
            .unwrap();
            let day29 = now1 + Duration::from_secs(29 * 24 * 3600);
            let pruned_29 = prune_folder_trash(
                &disk,
                Path::new(TRASH),
                Path::new(FOLDER),
                day29,
                DEFAULT_TRASH_MAX_AGE,
                &NEVER,
            )
            .await
            .unwrap();
            assert_eq!(
                pruned_29, 0,
                "29-day items (incl .attnsync-trash-tmp-*) must be kept"
            );
            assert!(
                disk.lstat(&expected_trash_root.join(".attnsync-trash-tmp-99"))
                    .await
                    .is_ok(),
                "user file named .attnsync-trash-tmp-* must NOT be pruned early"
            );

            let day31 = now1 + Duration::from_secs(31 * 24 * 3600);
            let pruned_31 = prune_folder_trash(
                &disk,
                Path::new(TRASH),
                Path::new(FOLDER),
                day31,
                DEFAULT_TRASH_MAX_AGE,
                &NEVER,
            )
            .await
            .unwrap();
            assert_eq!(pruned_31, 5, "all 5 expired trash items must be pruned");
            assert!(
                st.tree(expected_trash_root, &[]).is_empty(),
                "empty subdirs must be removed"
            );
            assert!(
                disk.lstat(expected_trash_root).await.is_ok(),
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

        let alloc = StageAllocator::new(1);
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
                original: None,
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
                original: None,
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
            EntryKind::File {
                hash: blake3_hash(b"hello"),
                exec: true,
            },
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
                original: None,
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
            EntryKind::File {
                hash: blake3_hash(b"old"),
                exec: false,
            },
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
            &clock,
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
            &clock,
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
        let alloc = StageAllocator::new(1);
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
            EntryKind::File {
                hash: blake3_hash(b"orig"),
                exec: false,
            },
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
        let alloc = StageAllocator::new(1);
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
    ConflictCopyRo,
}

const ALL_SCENARIOS: [SwapScenario; 13] = [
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
    SwapScenario::ConflictCopyRo,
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
                        SwapScenario::ReplaceMatchRo | SwapScenario::ConflictCopyRo => {
                            st.user_mkdir(Path::new("/folder/ro")).unwrap();
                            st.user_write(Path::new("/folder/ro/doc.md"), b"OLD-V1", false)
                                .unwrap();
                            st.user_set_mode(Path::new("/folder/ro"), 0o555).unwrap();
                            expect_ro_parent = Some("/folder/ro");
                        }
                        SwapScenario::ReplaceConflict
                        | SwapScenario::DeleteChangedTarget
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
                        deletes: &BTreeSet::new(),
                        root_id: None,
                        follow: None,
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
                    match scenario {
                        SwapScenario::RenameCaseApfs3WayRo => {
                            agree(&store, &["ro"], &[("ro/notes.md", b"CASE-BODY")]).await;
                        }
                        SwapScenario::ConflictCopyRo => {
                            agree(&store, &["ro"], &[("ro/doc.md", b"AGREED")]).await;
                        }
                        SwapScenario::ReplaceMatchRo
                        | SwapScenario::CreateRo
                        | SwapScenario::DeleteMatchRo => {
                            agree(&store, &["ro"], &[]).await;
                        }
                        _ => {}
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
                    let edit_hook = saves_before_swap(&st, "doc.md", b"EDITED");
                    let delete_hook = saves_before_delete(&st, "doc.md", b"EDITED");
                    let hook_ref: Option<&dyn SwapHook> = match scenario {
                        SwapScenario::ReplaceUnexpectedDir => Some(&dir_hook),
                        SwapScenario::ReplaceConflict => Some(&edit_hook),
                        SwapScenario::DeleteChangedTarget => Some(&delete_hook),
                        _ => None,
                    };
                    let alloc = StageAllocator::new(1);
                    let ctx = make_ctx(beh, &ignores, &machine, &alloc, hook_ref);
                    let now = clock.now();
                    let meta = ApplyMeta {
                        agreed: Some(AgreedStamp {
                            term: "T1".into(),
                            counter: 2,
                        }),
                        accepted: Some(("outpost-1".into(), 7)),
                        bump_counter: true,
                        original: None,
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
                                EntryKind::File {
                                    hash: blake3_hash(b"OLD-V1"),
                                    exec: false,
                                },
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
                                EntryKind::File {
                                    hash: blake3_hash(b"OLD-V1"),
                                    exec: false,
                                },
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
                                EntryKind::File {
                                    hash: blake3_hash(b"OLD-V1"),
                                    exec: false,
                                },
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
                                EntryKind::File {
                                    hash: blake3_hash(b"OLD-V1"),
                                    exec: false,
                                },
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
                                EntryKind::File {
                                    hash: blake3_hash(b"OLD-V1"),
                                    exec: false,
                                },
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
                                    hash: blake3_hash(b"OLD-V1"),
                                    exec: false,
                                },
                                meta,
                            )
                            .await
                        }
                        SwapScenario::DeleteDirWithJunk => {
                            apply_delete_dir(
                                &disk,
                                &clock,
                                &store,
                                &ctx,
                                NfcPath::parse("olddir").unwrap(),
                                meta,
                            )
                            .await
                        }
                        SwapScenario::ConflictCopyRo => {
                            apply_conflict_copy(
                                &disk,
                                &clock,
                                &store,
                                &ctx,
                                NfcPath::parse("ro/doc.md").unwrap(),
                                copy_name("ro/doc.md", b"OLD-V1"),
                                EntryKind::File {
                                    hash: blake3_hash(b"OLD-V1"),
                                    exec: false,
                                },
                                meta,
                            )
                            .await
                        }
                        SwapScenario::RenameCaseApfs3WayRo => {
                            apply_rename_case(
                                &disk,
                                &clock,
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
                                EntryKind::File {
                                    hash: blake3_hash(b"OLD-V1"),
                                    exec: false,
                                },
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

                    if let Ok(res) = &res {
                        let conflict = matches!(res, SwapOutcome::ReplacedWithConflict { .. });
                        assert_eq!(conflict, matches!(scenario, SwapScenario::ReplaceConflict));
                    }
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
                    let alloc2 = StageAllocator::new(1);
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

                    // Ledger check: ZERO user data loss across folder + trash
                    // (including fallback `<root>/.attn/trash` on EXDEV)!
                    let folder_tree = st.tree(Path::new(FOLDER), &[".attn"]);
                    let trash_tree = st.tree(Path::new(TRASH), &[]);
                    let fb_trash_tree = st.tree(&fallback_trash_dir(Path::new(FOLDER)), &[]);
                    match scenario {
                        SwapScenario::ReplaceMatchRo
                        | SwapScenario::ReplaceFileWithFolder
                        | SwapScenario::ReplaceFileWithSymlink
                        | SwapScenario::ReplaceCrossFsTrash => {
                            assert!(
                                tree_contains_file_bytes(&folder_tree, b"OLD-V1")
                                    || tree_contains_file_bytes(&trash_tree, b"OLD-V1")
                                    || tree_contains_file_bytes(&fb_trash_tree, b"OLD-V1"),
                                "LOST OLD-V1 ({scenario:?}, {kind:?}, after={after}) folder={folder_tree:?} trash={trash_tree:?} fb={fb_trash_tree:?}"
                            );
                        }
                        SwapScenario::ReplaceConflict => {
                            // The edit stays in the folder, if the user got to make it.
                            let edited = tree_contains_file_bytes(&folder_tree, b"EDITED");
                            let unchanged = matches!(
                                folder_tree.get("doc.md"),
                                Some(Item::File { content, .. }) if content == b"OLD-V1"
                            );
                            assert!(
                                edited || unchanged,
                                "LOST the edit ({scenario:?}, {kind:?}, after={after}) folder={folder_tree:?}"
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
                                // The user saves only if the crash has not come first.
                                tree_contains_file_bytes(&folder_tree, b"EDITED")
                                    || tree_contains_file_bytes(&folder_tree, b"OLD-V1"),
                                "LOST changed delete target ({scenario:?}, {kind:?}, after={after})"
                            );
                        }
                        SwapScenario::RenameCaseApfs3WayRo => {
                            assert!(
                                tree_contains_file_bytes(&folder_tree, b"CASE-BODY"),
                                "LOST renamed file ({scenario:?}, {kind:?}, after={after})"
                            );
                        }
                        SwapScenario::ConflictCopyRo => {
                            let copy = copy_name("ro/doc.md", b"OLD-V1");
                            let names = ["ro/doc.md", copy.as_str()];
                            let held = names.map(|name| folder_tree.contains_key(name));
                            assert!(
                                held[0] ^ held[1]
                                    && tree_contains_file_bytes(&folder_tree, b"OLD-V1"),
                                "not under one name ({kind:?}, after={after}): {folder_tree:?}"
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
                        SwapScenario::ConflictCopyRo => {
                            // The name is free for the home's version only with the move.
                            let moved = !folder_tree.contains_key("ro/doc.md");
                            let agreed: Vec<_> =
                                agreed_rows.iter().map(|r| r.path.as_str()).collect();
                            let expected: &[&str] =
                                if moved { &["ro"] } else { &["ro", "ro/doc.md"] };
                            assert_eq!(agreed, expected, "{kind:?}, after={after}");
                            assert_eq!(moved, accepted_committed);
                            if moved {
                                let copy = copy_name("ro/doc.md", b"OLD-V1");
                                let row = store2.get_path(&copy).await.unwrap().unwrap();
                                assert_eq!(row.original.unwrap().as_str(), "ro/doc.md");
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
                        deletes: &BTreeSet::new(),
                        root_id: None,
                        follow: None,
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
        Create,
        Delete,
        RenameCase,
        ConflictCopy,
    }
    let ops = [
        DbFailOp::ReplaceMatch,
        DbFailOp::ReplaceConflict,
        DbFailOp::Create,
        DbFailOp::Delete,
        DbFailOp::RenameCase,
        DbFailOp::ConflictCopy,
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
                    deletes: &BTreeSet::new(),
                    root_id: None,
                    follow: None,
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
                let alloc = StageAllocator::new(1);
                let edit = saves_before_swap(&st, "doc.md", b"EDIT-DB-FAIL");
                let hook: Option<&dyn SwapHook> =
                    matches!(op, DbFailOp::ReplaceConflict).then_some(&edit);
                let ctx = make_ctx(beh, &ignores, &machine, &alloc, hook);
                let meta = ApplyMeta {
                    agreed: None,
                    accepted: Some(("o1".into(), 1)),
                    bump_counter: true,
                    original: None,
                };
                let res = match op {
                    DbFailOp::ReplaceMatch => {
                        apply_replace(
                            &disk,
                            &clock,
                            &store,
                            &ctx,
                            NfcPath::parse("doc.md").unwrap(),
                            EntryKind::File {
                                hash: blake3_hash(b"OLD-DB-FAIL"),
                                exec: false,
                            },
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
                            EntryKind::File {
                                hash: blake3_hash(b"OLD-DB-FAIL"),
                                exec: false,
                            },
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
                    DbFailOp::ConflictCopy => {
                        apply_conflict_copy(
                            &disk,
                            &clock,
                            &store,
                            &ctx,
                            NfcPath::parse("doc.md").unwrap(),
                            copy_name("doc.md", b"OLD-DB-FAIL"),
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
                            &clock,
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
                    DbFailOp::ReplaceConflict => {
                        // The user saves only if the op gets that far.
                        assert!(
                            tree_contains_file_bytes(&folder_tree, b"EDIT-DB-FAIL")
                                || matches!(
                                    folder_tree.get("doc.md"),
                                    Some(Item::File { content, .. }) if content == b"OLD-DB-FAIL"
                                ),
                            "the edit is lost after DB failure ({op:?}, after={after})"
                        );
                    }
                    DbFailOp::RenameCase | DbFailOp::ConflictCopy => {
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
        ConflictCopyRo,
    }
    let cases = [
        RecCase::ReplaceMatchRo,
        RecCase::ReplaceConflict,
        RecCase::ReplaceUnexpectedDir,
        RecCase::CreateRo,
        RecCase::DeleteMatchRo,
        RecCase::DeleteChangedTarget,
        RecCase::RenameCaseApfs3WayRo,
        RecCase::ConflictCopyRo,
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
                        RecCase::ReplaceMatchRo
                        | RecCase::DeleteMatchRo
                        | RecCase::ConflictCopyRo => {
                            st.user_mkdir(Path::new("/folder/ro")).unwrap();
                            st.user_write(Path::new("/folder/ro/doc.md"), b"OLD-V1", false)
                                .unwrap();
                            st.user_set_mode(Path::new("/folder/ro"), 0o555).unwrap();
                            expect_ro_parent = Some("/folder/ro");
                        }
                        RecCase::ReplaceConflict
                        | RecCase::DeleteChangedTarget
                        | RecCase::ReplaceUnexpectedDir => {
                            st.user_write(Path::new("/folder/doc.md"), b"OLD-V1", false)
                                .unwrap();
                        }
                        RecCase::CreateRo => {
                            st.user_mkdir(Path::new("/folder/ro")).unwrap();
                            st.user_set_mode(Path::new("/folder/ro"), 0o555).unwrap();
                            expect_ro_parent = Some("/folder/ro");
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
                        deletes: &BTreeSet::new(),
                        root_id: None,
                        follow: None,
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
                    match case {
                        RecCase::RenameCaseApfs3WayRo => {
                            agree(&store, &["ro"], &[("ro/notes.md", b"CASE-BODY")]).await;
                        }
                        RecCase::ConflictCopyRo => {
                            agree(&store, &["ro"], &[("ro/doc.md", b"AGREED")]).await;
                        }
                        RecCase::ReplaceMatchRo | RecCase::CreateRo | RecCase::DeleteMatchRo => {
                            agree(&store, &["ro"], &[]).await;
                        }
                        _ => {}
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
                        RecCase::ConflictCopyRo => CrashPoint::AfterConflictCopyBeforeComplete,
                    };
                    let hook = CrashAtHook {
                        st: st.clone(),
                        dir_swap: matches!(case, RecCase::ReplaceUnexpectedDir),
                        crash_at,
                    };
                    let alloc = StageAllocator::new(1);
                    let edit = match case {
                        RecCase::ReplaceConflict => {
                            Some(saves_before_swap(&st, "doc.md", b"EDITED"))
                        }
                        RecCase::DeleteChangedTarget => {
                            Some(saves_before_delete(&st, "doc.md", b"EDITED"))
                        }
                        _ => None,
                    };
                    let hook = SaveFirst(edit, hook);
                    let ctx = make_ctx(beh, &ignores, &machine, &alloc, Some(&hook));
                    let meta = ApplyMeta {
                        agreed: Some(AgreedStamp {
                            term: "T1".into(),
                            counter: 2,
                        }),
                        accepted: Some(("outpost-1".into(), 9)),
                        bump_counter: true,
                        original: None,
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
                                EntryKind::File {
                                    hash: blake3_hash(b"OLD-V1"),
                                    exec: false,
                                },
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
                                EntryKind::File {
                                    hash: blake3_hash(b"OLD-V1"),
                                    exec: false,
                                },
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
                                EntryKind::File {
                                    hash: blake3_hash(b"OLD-V1"),
                                    exec: false,
                                },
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
                                    hash: blake3_hash(b"OLD-V1"),
                                    exec: false,
                                },
                                meta,
                            )
                            .await
                        }
                        RecCase::ConflictCopyRo => {
                            apply_conflict_copy(
                                &disk,
                                &clock,
                                &store,
                                &ctx,
                                NfcPath::parse("ro/doc.md").unwrap(),
                                copy_name("ro/doc.md", b"OLD-V1"),
                                EntryKind::File {
                                    hash: blake3_hash(b"OLD-V1"),
                                    exec: false,
                                },
                                meta,
                            )
                            .await
                        }
                        RecCase::RenameCaseApfs3WayRo => {
                            apply_rename_case(
                                &disk,
                                &clock,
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
                    let alloc2 = StageAllocator::new(1);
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
                    let alloc3 = StageAllocator::new(1);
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
                            assert!(tree_contains_file_bytes(&folder_tree, b"EDITED"));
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
                            assert!(tree_contains_file_bytes(&folder_tree, b"EDITED"));
                            assert!(agreed.is_empty());
                            assert!(!accepted);
                        }
                        RecCase::ConflictCopyRo => {
                            assert!(tree_contains_file_bytes(&folder_tree, b"OLD-V1"));
                            let moved = !folder_tree.contains_key("ro/doc.md");
                            assert_eq!(moved, accepted);
                            assert_eq!(moved, agreed.iter().all(|r| r.path.as_str() == "ro"));
                        }
                        RecCase::RenameCaseApfs3WayRo => {
                            assert!(tree_contains_file_bytes(&folder_tree, b"CASE-BODY"));
                            let upper = folder_tree.contains_key("ro/NOTES.md");
                            assert_eq!(upper, accepted);
                        }
                    }

                    let scan_opts3 = ScanOptions {
                        deletes: &BTreeSet::new(),
                        root_id: None,
                        follow: None,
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
                let alloc = StageAllocator::new(1);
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
                        EntryKind::File {
                            hash: blake3_hash(b"TRASH-ME"),
                            exec: false,
                        },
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
        let alloc = StageAllocator::new(1);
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
            EntryKind::File {
                hash: blake3_hash(b"v1"),
                exec: false,
            },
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
            let alloc = StageAllocator::new(1);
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
                EntryKind::File {
                    hash: blake3_hash(b"orig"),
                    exec: false,
                },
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
            let alloc2 = StageAllocator::new(1);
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
        let alloc = StageAllocator::new(1);
        let store = Store::open(
            Path::new(DB_PATH),
            disk.db_backend(),
            Role::Home,
            CancellationToken::new(),
        )
        .await
        .unwrap();

        // 3a. Edit before the delete, and create at `AfterDeleteRenameBeforeDispose` ->
        //     `TargetChanged { restored_as_conflict: Some(_) }`, both survive!
        st.user_write(Path::new("/folder/delrace.md"), b"OLD", false)
            .unwrap();
        let st_h = st.clone();
        let del_create_hook = FnHook {
            target_point: CrashPoint::AfterDeleteRenameBeforeDispose,
            action: Box::new(move || {
                st_h.user_write(Path::new("/folder/delrace.md"), b"USER-BRAND-NEW", false)
                    .unwrap();
            }),
        };
        let edit = saves_before_delete(&st, "delrace.md", b"USER-EDITED-OLD");
        let hook = SaveFirst(Some(edit), del_create_hook);
        let ctx_dc = make_ctx(beh, &ignores, &machine, &alloc, Some(&hook));
        let r_dc = apply_delete(
            &disk,
            &clock,
            &store,
            &ctx_dc,
            NfcPath::parse("delrace.md").unwrap(),
            EntryKind::File {
                hash: blake3_hash(b"OLD"),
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
            EntryKind::File {
                hash: blake3_hash(b"old"),
                exec: false,
            },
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
        let alloc = StageAllocator::new(1);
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
            EntryKind::File {
                hash: blake3_hash(b"000-data"),
                exec: false,
            },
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
        assert_eq!(r_rep_000, r_del_000);
        assert!(tree_contains_file_bytes(
            &st.tree(Path::new(FOLDER), &[".attn"]),
            b"000-data"
        ));

        // 2. A missing parent, and a `0o444` regular file & symlink there, return
        //    `TargetMissing` cleanly without mutating `parent_file`'s mode or
        //    leaving a stuck intent!
        assert_eq!(
            apply_create(
                &disk,
                &clock,
                &store,
                &ctx,
                NfcPath::parse("gone/child.txt").unwrap(),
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
        assert!(disk.lstat(Path::new("/folder/gone")).await.is_err());
        assert!(store.list_intents().await.unwrap().is_empty());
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
                &clock,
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
                &clock,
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
                &clock,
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
                apply_delete_dir(&disk, &clock, &store, &ctx, p.clone(), ApplyMeta::default())
                    .await,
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
                    EntryKind::Folder,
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
                    &clock,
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
            EntryKind::File {
                hash: blake3_hash(b"untouched"),
                exec: false,
            },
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
                original: None,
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
            deletes: &BTreeSet::new(),
            root_id: None,
            follow: None,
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
                target_was_ro: false,
                expected: None,
                new_entry: None,
                written: None,
                agreed_from: None,
                agreed_stamp: None,
                accepted: None,
                bump_counter: true,
                original: None,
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
        let alloc = StageAllocator::new(1);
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
            &clock,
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
        st.user_write(Path::new("/folder/doc.md"), b"SEEN", false)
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
        let edit = saves_before_swap(&st, "doc.md", b"local-v1");
        let ctx = make_ctx(beh, &ignores, &machine, &alloc, Some(&edit));
        let r_dedup = apply_replace(
            &disk,
            &clock,
            &store,
            &ctx,
            NfcPath::parse("doc.md").unwrap(),
            EntryKind::File {
                hash: blake3_hash(b"SEEN"),
                exec: false,
            },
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
        st.user_write(&Path::new(FOLDER).join(&long_name), b"SEEN", false)
            .unwrap();
        let edit = saves_before_swap(&st, &long_name, b"long-local");
        let ctx = make_ctx(beh, &ignores, &machine, &alloc, Some(&edit));
        let r_long = apply_replace(
            &disk,
            &clock,
            &store,
            &ctx,
            NfcPath::parse(&long_name).unwrap(),
            EntryKind::File {
                hash: blake3_hash(b"SEEN"),
                exec: false,
            },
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
        let alloc = StageAllocator::new(1);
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
                written: None,
                op: IntentOp::Rename,
                path: NfcPath::parse("old.md").unwrap(),
                to_path: Some(NfcPath::parse("OLD.md").unwrap()),
                stage_path: String::new(),
                stage_inode: to_inode,
                parent_was_ro: false,
                target_was_ro: false,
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
                original: None,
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
            None,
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
            &NEVER,
        )
        .await
        .unwrap();
        assert_eq!(pruned, 1);
        store.close().await.unwrap();
    });
}

fn content_survives_anywhere(st: &Storage, expected: &[u8]) -> bool {
    let folder = st.tree(Path::new(FOLDER), &[".attn"]);
    let trash = st.tree(Path::new(TRASH), &[]);
    let fb_trash = st.tree(&fallback_trash_dir(Path::new(FOLDER)), &[]);
    tree_contains_file_bytes(&folder, expected)
        || tree_contains_file_bytes(&trash, expected)
        || tree_contains_file_bytes(&fb_trash, expected)
}

#[test]
fn probes_a_through_k_and_conflict_dedupe_content_check() {
    // --- Probe A (live + crash/recovery, folder-child + file-inplace, WITH inode reuse!) ---
    for variant in ["folder-child", "file-inplace"] {
        for crash_in_window in [false, true] {
            block_on(10_001, async move {
                let cfg = StorageConfig {
                    reuse_inodes: true,
                    ..StorageConfig::default()
                };
                let st = Storage::new(&cfg, 10_001);
                setup_env(&st);
                let clock = st.clock();
                let disk = st.disk();
                let beh = disk.fs_behavior(Path::new("/folder/.attn")).await.unwrap();
                let ignores = attn_ignores();
                let machine = machine_tag();
                let alloc = StageAllocator::new(1);
                st.user_write(Path::new("/folder/doc.md"), b"OLD", false)
                    .unwrap();
                let store = Store::open(
                    Path::new(DB_PATH),
                    disk.db_backend(),
                    Role::Home,
                    CancellationToken::new(),
                )
                .await
                .unwrap();

                struct ProbeAHook {
                    st: Storage,
                    variant: &'static str,
                    crash_in_window: bool,
                }
                impl SwapHook for ProbeAHook {
                    fn on_point(
                        &self,
                        point: CrashPoint,
                    ) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
                        match point {
                            CrashPoint::BeforeSwap => {
                                let _ = self.st.user_remove(Path::new("/folder/doc.md"));
                                let _ = self.st.user_mkdir(Path::new("/folder/doc.md"));
                                let _ = self.st.user_write(
                                    Path::new("/folder/doc.md/keep.txt"),
                                    b"KEEP",
                                    false,
                                );
                            }
                            CrashPoint::AfterSwapBeforeSwapBack => {
                                if self.crash_in_window {
                                    self.st.arm(Fault {
                                        after: 0,
                                        kind: FaultKind::CrashBefore {
                                            lose_unsynced: false,
                                        },
                                        under: None,
                                    });
                                } else if self.variant == "folder-child" {
                                    let _ = self.st.user_write(
                                        Path::new("/folder/doc.md/new.txt"),
                                        b"USER-NEW-CHILD",
                                        false,
                                    );
                                } else {
                                    let _ = self.st.user_write(
                                        Path::new("/folder/doc.md"),
                                        b"USER-INPLACE",
                                        false,
                                    );
                                }
                            }
                            _ => {}
                        }
                        Box::pin(async {})
                    }
                }
                let hook = ProbeAHook {
                    st: st.clone(),
                    variant,
                    crash_in_window,
                };
                let ctx = make_ctx(beh, &ignores, &machine, &alloc, Some(&hook));
                let content = if variant == "folder-child" {
                    StagedContent::Folder
                } else {
                    StagedContent::Bytes {
                        bytes: b"NEW".to_vec(),
                        hash: blake3_hash(b"NEW"),
                        exec: false,
                        mtime: clock.now(),
                    }
                };
                let r = apply_replace(
                    &disk,
                    &clock,
                    &store,
                    &ctx,
                    NfcPath::parse("doc.md").unwrap(),
                    EntryKind::File {
                        hash: blake3_hash(b"OLD"),
                        exec: false,
                    },
                    content,
                    ApplyMeta::default(),
                )
                .await;
                let needle: &[u8] = if variant == "folder-child" {
                    b"USER-NEW-CHILD"
                } else {
                    b"USER-INPLACE"
                };
                if crash_in_window {
                    assert!(st.fired().crashes > 0);
                    st.disarm();
                    drop(store);
                    let disk2 = st.restart();
                    // User works at `doc.md` while engine is down!
                    if variant == "folder-child" {
                        st.user_write(Path::new("/folder/doc.md/new.txt"), needle, false)
                            .unwrap();
                    } else {
                        st.user_write(Path::new("/folder/doc.md"), needle, false)
                            .unwrap();
                    }
                    let store2 = Store::open(
                        Path::new(DB_PATH),
                        disk2.db_backend(),
                        Role::Home,
                        CancellationToken::new(),
                    )
                    .await
                    .unwrap();
                    let alloc2 = StageAllocator::new(1);
                    let ctx2 = make_ctx(beh, &ignores, &machine, &alloc2, None);
                    recover_intents(&disk2, &st.clock(), &store2, &ctx2)
                        .await
                        .unwrap();
                    assert!(store2.list_intents().await.unwrap().is_empty());
                    store2.close().await.unwrap();
                } else {
                    assert_eq!(r.unwrap(), SwapOutcome::UnexpectedDir);
                    assert!(store.list_intents().await.unwrap().is_empty());
                    store.close().await.unwrap();
                }
                let folder_tree = st.tree(Path::new(FOLDER), &[".attn"]);
                assert!(
                    tree_contains_file_bytes(&folder_tree, b"KEEP"),
                    "Probe A[{variant}, crash={crash_in_window}]: lost KEEP"
                );
                assert!(
                    tree_contains_file_bytes(&folder_tree, needle),
                    "Probe A[{variant}, crash={crash_in_window}]: lost user work!"
                );
            });
        }
    }

    // --- Probe B: warm crash right after Delete put-back -> recover -> power loss ---
    for after in 0u64.. {
        let mut crashed = false;
        block_on(10_100 + after, async {
            let st = Storage::new(&StorageConfig::default(), 10_100 + after);
            setup_env(&st);
            let clock = st.clock();
            let disk = st.disk();
            let beh = disk.fs_behavior(Path::new("/folder/.attn")).await.unwrap();
            let ignores = attn_ignores();
            let machine = machine_tag();
            let alloc = StageAllocator::new(1);
            st.user_write(Path::new("/folder/keep.md"), b"OLD", false)
                .unwrap();
            let store = Store::open(
                Path::new(DB_PATH),
                disk.db_backend(),
                Role::Home,
                CancellationToken::new(),
            )
            .await
            .unwrap();
            let edit = saves_before_delete(&st, "keep.md", b"USER-EDITED");
            let ctx = make_ctx(beh, &ignores, &machine, &alloc, Some(&edit));
            st.arm(Fault {
                after,
                kind: FaultKind::CrashAfter {
                    lose_unsynced: false,
                },
                under: None,
            });
            let _ = apply_delete(
                &disk,
                &clock,
                &store,
                &ctx,
                NfcPath::parse("keep.md").unwrap(),
                EntryKind::File {
                    hash: blake3_hash(b"OLD"),
                    exec: false,
                },
                ApplyMeta::default(),
            )
            .await;
            crashed = st.fired().crashes > 0;
            st.disarm();
            if !crashed {
                store.close().await.unwrap();
                return;
            }
            drop(store);
            let disk2 = st.restart();
            let store2 = Store::open(
                Path::new(DB_PATH),
                disk2.db_backend(),
                Role::Home,
                CancellationToken::new(),
            )
            .await
            .unwrap();
            let alloc2 = StageAllocator::new(1);
            let ctx2 = make_ctx(beh, &ignores, &machine, &alloc2, None);
            recover_intents(&disk2, &st.clock(), &store2, &ctx2)
                .await
                .unwrap();
            store2.close().await.unwrap();

            // Immediate power loss AFTER clean recovery!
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
            assert!(
                // The user saves only if the crash has not come first.
                content_survives_anywhere(&st, b"USER-EDITED")
                    || content_survives_anywhere(&st, b"OLD"),
                "Probe B: lost USER-EDITED on power cut after recovery (after={after})"
            );
        });
        if !crashed {
            break;
        }
    }

    // --- Probe C: parent renamed, deleted, replaced by file, or replaced by symlink while down ---
    for parent_mutation in ["renamed", "deleted", "to_file", "to_symlink"] {
        for is_conflict in [false, true] {
            block_on(10_200, async move {
                let st = Storage::new(&StorageConfig::default(), 10_200);
                setup_env(&st);
                let clock = st.clock();
                let disk = st.disk();
                let beh = disk.fs_behavior(Path::new("/folder/.attn")).await.unwrap();
                let ignores = attn_ignores();
                let machine = machine_tag();
                let alloc = StageAllocator::new(1);
                let before: &[u8] = if is_conflict {
                    b"BEFORE-C"
                } else {
                    b"PRECIOUS-C"
                };
                st.user_write(Path::new("/folder/a/b/doc.md"), before, false)
                    .unwrap();
                let store = Store::open(
                    Path::new(DB_PATH),
                    disk.db_backend(),
                    Role::Home,
                    CancellationToken::new(),
                )
                .await
                .unwrap();
                let st_h = st.clone();
                let hook = FnHook {
                    target_point: CrashPoint::AfterSwapBeforeDispose,
                    action: Box::new(move || {
                        st_h.arm(Fault {
                            after: 0,
                            kind: FaultKind::CrashBefore {
                                lose_unsynced: false,
                            },
                            under: None,
                        });
                    }),
                };
                let edit = is_conflict.then(|| saves_before_swap(&st, "a/b/doc.md", b"PRECIOUS-C"));
                let hook = SaveFirst(edit, hook);
                let ctx = make_ctx(beh, &ignores, &machine, &alloc, Some(&hook));
                let _ = apply_replace(
                    &disk,
                    &clock,
                    &store,
                    &ctx,
                    NfcPath::parse("a/b/doc.md").unwrap(),
                    EntryKind::File {
                        hash: blake3_hash(before),
                        exec: false,
                    },
                    StagedContent::Bytes {
                        bytes: b"NEW-C".to_vec(),
                        hash: blake3_hash(b"NEW-C"),
                        exec: false,
                        mtime: clock.now(),
                    },
                    ApplyMeta::default(),
                )
                .await;
                st.disarm();
                drop(store);

                let disk2 = st.restart();
                match parent_mutation {
                    "renamed" => {
                        disk2
                            .rename_noreplace(Path::new("/folder/a/b"), Path::new("/folder/a/b2"))
                            .await
                            .unwrap();
                        disk2.sync_dir(Path::new("/folder/a")).await.unwrap();
                    }
                    "deleted" => {
                        st.user_remove(Path::new("/folder/a/b/doc.md")).unwrap();
                        disk2
                            .remove_empty_dir(Path::new("/folder/a/b"))
                            .await
                            .unwrap();
                        disk2.sync_dir(Path::new("/folder/a")).await.unwrap();
                    }
                    "to_file" => {
                        st.user_remove(Path::new("/folder/a/b/doc.md")).unwrap();
                        disk2
                            .remove_empty_dir(Path::new("/folder/a/b"))
                            .await
                            .unwrap();
                        st.user_write(Path::new("/folder/a/b"), b"NOW-A-FILE", false)
                            .unwrap();
                    }
                    "to_symlink" => {
                        st.user_remove(Path::new("/folder/a/b/doc.md")).unwrap();
                        disk2
                            .remove_empty_dir(Path::new("/folder/a/b"))
                            .await
                            .unwrap();
                        disk2
                            .make_symlink(Path::new("elsewhere"), Path::new("/folder/a/b"))
                            .await
                            .unwrap();
                        disk2.sync_dir(Path::new("/folder/a")).await.unwrap();
                    }
                    _ => unreachable!(),
                }

                let store2 = Store::open(
                    Path::new(DB_PATH),
                    disk2.db_backend(),
                    Role::Home,
                    CancellationToken::new(),
                )
                .await
                .unwrap();
                let alloc2 = StageAllocator::new(1);
                let ctx2 = make_ctx(beh, &ignores, &machine, &alloc2, None);
                recover_intents(&disk2, &st.clock(), &store2, &ctx2)
                    .await
                    .unwrap_or_else(|e| {
                        panic!("Probe C[{parent_mutation}, conflict={is_conflict}] recovery wedged: {e:?}")
                    });
                assert!(store2.list_intents().await.unwrap().is_empty());
                assert!(st.tree(Path::new(STAGE), &[]).is_empty());
                assert!(
                    content_survives_anywhere(&st, b"PRECIOUS-C"),
                    "Probe C[{parent_mutation}, conflict={is_conflict}] lost PRECIOUS-C"
                );
                if is_conflict {
                    // Conflict copy must live in nearest existing ancestor (`a/`), not trash!
                    assert!(
                        tree_contains_file_bytes(
                            &st.tree(Path::new(FOLDER), &[".attn"]),
                            b"PRECIOUS-C"
                        ),
                        "Probe C[{parent_mutation}] conflict copy must be placed in nearest ancestor"
                    );
                }
                store2.close().await.unwrap();
            });
        }
    }

    // --- Probe D: folder restored from a copy (different inodes) before swap -> NEVER accepted! ---
    for stage_copied in [true, false] {
        block_on(10_300, async move {
            let st = Storage::new(&StorageConfig::default(), 10_300);
            setup_env(&st);
            let clock = st.clock();
            let disk = st.disk();
            let beh = disk.fs_behavior(Path::new("/folder/.attn")).await.unwrap();
            let ignores = attn_ignores();
            let machine = machine_tag();
            let alloc = StageAllocator::new(1);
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

            // Simulate backup restore: `doc.md` holds OLD with a NEW inode (different
            // from intent's `stage_inode = 9999`), and `stage-1` optionally holds NEW
            // with ANOTHER new inode (also != 9999).
            st.user_write(Path::new("/folder/doc.md"), b"OLD-BACKUP", false)
                .unwrap();
            if stage_copied {
                st.user_write(
                    Path::new("/folder/.attn/stage/stage-1"),
                    b"NEW-REMOTE",
                    false,
                )
                .unwrap();
            }
            store
                .insert_intent(NewIntent {
                    written: None,
                    op: IntentOp::Replace,
                    path: NfcPath::parse("doc.md").unwrap(),
                    to_path: None,
                    agreed_from: None,
                    stage_path: "stage-1".into(),
                    stage_inode: 9999,
                    parent_was_ro: false,
                    target_was_ro: false,
                    expected: Some(EntryKind::File {
                        hash: blake3_hash(b"OLD-BACKUP"),
                        exec: false,
                    }),
                    new_entry: Some(EntryKind::File {
                        hash: blake3_hash(b"NEW-REMOTE"),
                        exec: false,
                    }),
                    agreed_stamp: Some(AgreedStamp {
                        term: "T1".into(),
                        counter: 3,
                    }),
                    accepted: Some(("outpost-1".into(), 55)),
                    bump_counter: true,
                    original: None,
                })
                .await
                .unwrap();

            let ctx = make_ctx(beh, &ignores, &machine, &alloc, None);
            let rep = recover_intents(&disk, &clock, &store, &ctx).await.unwrap();
            assert_eq!(
                rep.intents_cleared, 1,
                "Probe D[stage_copied={stage_copied}]: must clear"
            );
            assert_eq!(
                rep.intents_completed, 0,
                "Probe D: must NOT complete unswapped copy"
            );
            assert!(store.list_agreed().await.unwrap().is_empty());
            assert!(
                store
                    .list_accepted("outpost-1", &[55])
                    .await
                    .unwrap()
                    .is_empty()
            );
            assert!(matches!(
                st.tree(Path::new(FOLDER), &[".attn"]).get("doc.md"),
                Some(Item::File { content, .. }) if content == b"OLD-BACKUP"
            ));
            store.close().await.unwrap();
        });
    }

    // --- Probe E: crash at EVERY write during trash of 90-day-old file -> prune never deletes it ---
    for after in 0u64.. {
        let mut crashed = false;
        block_on(10_400 + after, async {
            let st = Storage::new(&StorageConfig::default(), 10_400 + after);
            setup_env(&st);
            let clock = st.clock();
            let disk = st.disk();
            let beh = disk.fs_behavior(Path::new("/folder/.attn")).await.unwrap();
            let ignores = attn_ignores();
            let machine = machine_tag();
            let alloc = StageAllocator::new(1);
            st.user_write(Path::new("/folder/old.md"), b"OLD-90D", false)
                .unwrap();
            st.user_set_mtime(
                Path::new("/folder/old.md"),
                clock.now() - Duration::from_secs(90 * 86400),
            )
            .unwrap();
            let store = Store::open(
                Path::new(DB_PATH),
                disk.db_backend(),
                Role::Home,
                CancellationToken::new(),
            )
            .await
            .unwrap();
            let ctx = make_ctx(beh, &ignores, &machine, &alloc, None);
            st.arm(Fault {
                after,
                kind: FaultKind::CrashBefore {
                    lose_unsynced: false,
                },
                under: Some(PathBuf::from(TRASH)),
            });
            let _ = apply_delete(
                &disk,
                &clock,
                &store,
                &ctx,
                NfcPath::parse("old.md").unwrap(),
                EntryKind::File {
                    hash: blake3_hash(b"OLD-90D"),
                    exec: false,
                },
                ApplyMeta::default(),
            )
            .await;
            crashed = st.fired().crashes > 0;
            st.disarm();
            drop(store);
            let disk2 = st.restart();
            let store2 = Store::open(
                Path::new(DB_PATH),
                disk2.db_backend(),
                Role::Home,
                CancellationToken::new(),
            )
            .await
            .unwrap();
            let alloc2 = StageAllocator::new(1);
            let ctx2 = make_ctx(beh, &ignores, &machine, &alloc2, None);
            recover_intents(&disk2, &st.clock(), &store2, &ctx2)
                .await
                .unwrap();
            let pruned = prune_folder_trash(
                &disk2,
                Path::new(TRASH),
                Path::new(FOLDER),
                st.clock().now(),
                DEFAULT_TRASH_MAX_AGE,
                &NEVER,
            )
            .await
            .unwrap();
            assert_eq!(
                pruned, 0,
                "Probe E: trashed file pruned immediately (after={after})"
            );
            assert!(
                content_survives_anywhere(&st, b"OLD-90D"),
                "Probe E: lost OLD-90D (after={after})"
            );
            store2.close().await.unwrap();
        });
        if !crashed {
            break;
        }
    }

    // --- Probe F: user file named `.attnsync-trash-tmp-*` deleted via apply_delete keeps 30d ---
    block_on(10_500, async {
        let st = Storage::new(&StorageConfig::default(), 10_500);
        setup_env(&st);
        let clock = st.clock();
        let disk = st.disk();
        let beh = disk.fs_behavior(Path::new("/folder/.attn")).await.unwrap();
        let ignores = attn_ignores();
        let machine = machine_tag();
        let alloc = StageAllocator::new(1);
        st.user_write(
            Path::new("/folder/.attnsync-trash-tmp-notes.md"),
            b"PRECIOUS-F",
            false,
        )
        .unwrap();
        let store = Store::open(
            Path::new(DB_PATH),
            disk.db_backend(),
            Role::Home,
            CancellationToken::new(),
        )
        .await
        .unwrap();
        let ctx = make_ctx(beh, &ignores, &machine, &alloc, None);
        apply_delete(
            &disk,
            &clock,
            &store,
            &ctx,
            NfcPath::parse(".attnsync-trash-tmp-notes.md").unwrap(),
            EntryKind::File {
                hash: blake3_hash(b"PRECIOUS-F"),
                exec: false,
            },
            ApplyMeta::default(),
        )
        .await
        .unwrap();
        let pruned = prune_folder_trash(
            &disk,
            Path::new(TRASH),
            Path::new(FOLDER),
            clock.now(),
            DEFAULT_TRASH_MAX_AGE,
            &NEVER,
        )
        .await
        .unwrap();
        assert_eq!(pruned, 0);
        assert!(content_survives_anywhere(&st, b"PRECIOUS-F"));
        store.close().await.unwrap();
    });

    // --- Probe G: concurrent edit after swap commits racy `new_entry` row (NOT stale OLD!) ---
    block_on(10_600, async {
        let st = Storage::new(&StorageConfig::default(), 10_600);
        setup_env(&st);
        let clock = st.clock();
        let disk = st.disk();
        let beh = disk.fs_behavior(Path::new("/folder/.attn")).await.unwrap();
        let ignores = attn_ignores();
        let machine = machine_tag();
        let alloc = StageAllocator::new(1);
        let cancel = CancellationToken::new();
        st.user_write(Path::new("/folder/doc.md"), b"OLD-G", false)
            .unwrap();
        adv(&clock, RACY_WINDOW + Duration::from_secs(2)).await;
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
        let scan_opts = ScanOptions {
            deletes: &BTreeSet::new(),
            root_id: None,
            follow: None,
            root: Path::new(FOLDER),
            marker_abs: Path::new(MARKER),
            fs_behavior: beh,
            ignores: &ignores,
            cancel: &cancel,
        };
        scan_full(&disk, &clock, &store, &scan_opts).await.unwrap();
        let st_h = st.clone();
        let hook = FnHook {
            target_point: CrashPoint::AfterSwapBeforeDispose,
            action: Box::new(move || {
                st_h.user_write(Path::new("/folder/doc.md"), b"USER-G", true)
                    .unwrap();
            }),
        };
        let ctx = make_ctx(beh, &ignores, &machine, &alloc, Some(&hook));
        let landed = clock.now() - Duration::from_secs(1_000);
        let r = apply_replace(
            &disk,
            &clock,
            &store,
            &ctx,
            NfcPath::parse("doc.md").unwrap(),
            EntryKind::File {
                hash: blake3_hash(b"OLD-G"),
                exec: false,
            },
            StagedContent::Bytes {
                bytes: b"NEW-G".to_vec(),
                hash: blake3_hash(b"NEW-G"),
                exec: false,
                mtime: landed,
            },
            ApplyMeta {
                agreed: Some(AgreedStamp {
                    term: "T1".into(),
                    counter: 1,
                }),
                accepted: None,
                bump_counter: true,
                original: None,
            },
        )
        .await
        .unwrap();
        assert!(matches!(r, SwapOutcome::Applied { row: None, .. }));
        // The row is of what landed, not of the old file. No stat can match it, so the next
        // scan reads the file.
        let row = store
            .get_path(&NfcPath::parse("doc.md").unwrap())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            row.kind,
            EntryKind::File {
                hash: blake3_hash(b"NEW-G"),
                exec: false,
            }
        );
        assert!(row.racy);
        assert_eq!(row.inode, 0);
        assert_eq!((row.size, row.mtime), (5, landed));
        // Next scan immediately discovers `USER-G`!
        scan_full(&disk, &clock, &store, &scan_opts).await.unwrap();
        let row2 = store
            .get_path(&NfcPath::parse("doc.md").unwrap())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            row2.kind,
            EntryKind::File {
                hash: blake3_hash(b"USER-G"),
                exec: false,
            }
        );
        store.close().await.unwrap();
    });

    // --- Probe H: full cross-FS trash falls back to `<root>/.attn/trash` cleanly ---
    block_on(10_700, async {
        let cfg = StorageConfig {
            second_fs: Some(PathBuf::from(TRASH)),
            capacity: 1_000_000,
            ..StorageConfig::default()
        };
        let st = Storage::new(&cfg, 10_700);
        setup_env(&st);
        let clock = st.clock();
        let disk = st.disk();
        let beh = disk.fs_behavior(Path::new("/folder/.attn")).await.unwrap();
        let ignores = attn_ignores();
        let machine = machine_tag();
        let alloc = StageAllocator::new(1);
        let big = vec![b'x'; 300_000];
        st.user_write(Path::new("/folder/ro/big.bin"), &big, false)
            .unwrap();
        st.user_set_mode(Path::new("/folder/ro"), 0o555).unwrap();
        st.user_write(Path::new("/trash/filler"), &vec![b'f'; 850_000], false)
            .unwrap();
        let store = Store::open(
            Path::new(DB_PATH),
            disk.db_backend(),
            Role::Home,
            CancellationToken::new(),
        )
        .await
        .unwrap();
        let ctx = make_ctx(beh, &ignores, &machine, &alloc, None);
        let r = apply_replace(
            &disk,
            &clock,
            &store,
            &ctx,
            NfcPath::parse("ro/big.bin").unwrap(),
            EntryKind::File {
                hash: blake3_hash(&big),
                exec: false,
            },
            StagedContent::Bytes {
                bytes: b"small".to_vec(),
                hash: blake3_hash(b"small"),
                exec: false,
                mtime: clock.now(),
            },
            ApplyMeta::default(),
        )
        .await
        .unwrap();
        assert!(matches!(r, SwapOutcome::Applied { .. }));
        assert!(
            !disk
                .lstat(Path::new("/folder/ro"))
                .await
                .unwrap()
                .owner_writable,
            "Probe H: RO parent must be restored"
        );
        assert!(store.list_intents().await.unwrap().is_empty());
        assert!(tree_contains_file_bytes(
            &st.tree(&fallback_trash_dir(Path::new(FOLDER)), &[]),
            &big
        ));
        store.close().await.unwrap();
    });

    // --- Probe I: crash inside `apply_delete_dir` on `0o555` dir with junk restores `0o555` ---
    for after in 0u64.. {
        let mut crashed = false;
        block_on(10_800 + after, async {
            let st = Storage::new(&StorageConfig::default(), 10_800 + after);
            setup_env(&st);
            let disk = st.disk();
            let beh = disk.fs_behavior(Path::new("/folder/.attn")).await.unwrap();
            let ignores = attn_ignores();
            let machine = machine_tag();
            let alloc = StageAllocator::new(1);
            st.user_mkdir(Path::new("/folder/jr")).unwrap();
            st.user_write(Path::new("/folder/jr/.DS_Store"), b"j1", false)
                .unwrap();
            st.user_set_mode(Path::new("/folder/jr"), 0o555).unwrap();
            let store = Store::open(
                Path::new(DB_PATH),
                disk.db_backend(),
                Role::Home,
                CancellationToken::new(),
            )
            .await
            .unwrap();
            let ctx = make_ctx(beh, &ignores, &machine, &alloc, None);
            st.arm(Fault {
                after,
                kind: FaultKind::CrashBefore {
                    lose_unsynced: false,
                },
                under: None,
            });
            let _ = apply_delete_dir(
                &disk,
                &st.clock(),
                &store,
                &ctx,
                NfcPath::parse("jr").unwrap(),
                ApplyMeta::default(),
            )
            .await;
            crashed = st.fired().crashes > 0;
            st.disarm();
            drop(store);
            let disk2 = st.restart();
            let store2 = Store::open(
                Path::new(DB_PATH),
                disk2.db_backend(),
                Role::Home,
                CancellationToken::new(),
            )
            .await
            .unwrap();
            let alloc2 = StageAllocator::new(1);
            let ctx2 = make_ctx(beh, &ignores, &machine, &alloc2, None);
            recover_intents(&disk2, &st.clock(), &store2, &ctx2)
                .await
                .unwrap();
            if let Ok(m) = disk2.lstat(Path::new("/folder/jr")).await {
                assert!(
                    !m.owner_writable,
                    "Probe I: surviving 0o555 folder left writable after crash (after={after})"
                );
            }
            store2.close().await.unwrap();
        });
        if !crashed {
            break;
        }
    }

    // --- Probe J: after case rename, racing save changes inode -> recovery STILL completes! ---
    block_on(10_900, async {
        let cfg = StorageConfig {
            case_insensitive: true,
            normalization_insensitive: true,
            ..StorageConfig::default()
        };
        let st = Storage::new(&cfg, 10_900);
        setup_env(&st);
        let disk = st.disk();
        let beh = disk.fs_behavior(Path::new("/folder/.attn")).await.unwrap();
        let ignores = attn_ignores();
        let machine = machine_tag();
        let alloc = StageAllocator::new(1);
        st.user_write(Path::new("/folder/notes.md"), b"orig", false)
            .unwrap();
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
                    path: NfcPath::parse("notes.md").unwrap(),
                    kind: EntryKind::File {
                        hash: blake3_hash(b"orig"),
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
        let st_h = st.clone();
        let hook = FnHook {
            target_point: CrashPoint::AfterRenameCaseBeforeComplete,
            action: Box::new(move || {
                st_h.arm(Fault {
                    after: 0,
                    kind: FaultKind::CrashBefore {
                        lose_unsynced: false,
                    },
                    under: None,
                });
            }),
        };
        let ctx = make_ctx(beh, &ignores, &machine, &alloc, Some(&hook));
        let _ = apply_rename_case(
            &disk,
            &st.clock(),
            &store,
            &ctx,
            NfcPath::parse("notes.md").unwrap(),
            NfcPath::parse("NOTES.md").unwrap(),
            None,
            ApplyMeta {
                agreed: Some(AgreedStamp {
                    term: "T1".into(),
                    counter: 2,
                }),
                accepted: Some(("o1".into(), 12)),
                bump_counter: true,
                original: None,
            },
        )
        .await;
        st.disarm();
        drop(store);

        let disk2 = st.restart();
        // Racing atomic save-by-rename on `NOTES.md` changes its inode!
        st.user_write(Path::new("/folder/NOTES.md"), b"user-resaved", true)
            .unwrap();
        let store2 = Store::open(
            Path::new(DB_PATH),
            disk2.db_backend(),
            Role::Outpost,
            CancellationToken::new(),
        )
        .await
        .unwrap();
        let alloc2 = StageAllocator::new(1);
        let ctx2 = make_ctx(beh, &ignores, &machine, &alloc2, None);
        let rep = recover_intents(&disk2, &st.clock(), &store2, &ctx2)
            .await
            .unwrap();
        assert_eq!(
            rep.intents_completed, 1,
            "Probe J: rename must complete despite new inode"
        );
        let agreed = store2.list_agreed().await.unwrap();
        assert!(agreed.iter().any(|r| r.path.as_str() == "NOTES.md"));
        assert!(!agreed.iter().any(|r| r.path.as_str() == "notes.md"));
        assert!(!store2.list_accepted("o1", &[12]).await.unwrap().is_empty());
        store2.close().await.unwrap();
    });

    // --- Probe K: failed trash sync leaves intent pending -> second apply refused until settled ---
    block_on(11_000, async {
        let st = Storage::new(&StorageConfig::default(), 11_000);
        setup_env(&st);
        let clock = st.clock();
        let disk = st.disk();
        let beh = disk.fs_behavior(Path::new("/folder/.attn")).await.unwrap();
        let ignores = attn_ignores();
        let machine = machine_tag();
        let alloc = StageAllocator::new(1);
        st.user_write(Path::new("/folder/a.md"), b"OLD-A", false)
            .unwrap();
        st.user_write(Path::new("/folder/b.md"), b"OLD-B", false)
            .unwrap();
        let store = Store::open(
            Path::new(DB_PATH),
            disk.db_backend(),
            Role::Home,
            CancellationToken::new(),
        )
        .await
        .unwrap();
        let ctx = make_ctx(beh, &ignores, &machine, &alloc, None);
        // Fail the trash write so intent remains pending!
        st.arm(Fault {
            after: 0,
            kind: FaultKind::Fail,
            under: Some(PathBuf::from(TRASH)),
        });
        let err1 = apply_replace(
            &disk,
            &clock,
            &store,
            &ctx,
            NfcPath::parse("a.md").unwrap(),
            EntryKind::File {
                hash: blake3_hash(b"OLD-A"),
                exec: false,
            },
            StagedContent::Bytes {
                bytes: b"NEW-A".to_vec(),
                hash: blake3_hash(b"NEW-A"),
                exec: false,
                mtime: clock.now(),
            },
            ApplyMeta::default(),
        )
        .await
        .unwrap_err();
        assert!(matches!(err1, SwapError::Io(_)));
        st.disarm();
        assert_eq!(store.list_intents().await.unwrap().len(), 1);

        // Second apply on unrelated `b.md` MUST be refused while intent is pending!
        let err2 = apply_replace(
            &disk,
            &clock,
            &store,
            &ctx,
            NfcPath::parse("b.md").unwrap(),
            EntryKind::File {
                hash: blake3_hash(b"OLD-B"),
                exec: false,
            },
            StagedContent::Bytes {
                bytes: b"NEW-B".to_vec(),
                hash: blake3_hash(b"NEW-B"),
                exec: false,
                mtime: clock.now(),
            },
            ApplyMeta::default(),
        )
        .await
        .unwrap_err();
        assert!(matches!(
            err2,
            SwapError::Store(StoreError::InvalidArgument(_))
        ));

        // Running `recover_intents` settles `a.md` cleanly and survives power loss!
        recover_intents(&disk, &clock, &store, &ctx).await.unwrap();
        assert!(store.list_intents().await.unwrap().is_empty());
        store.close().await.unwrap();
        st.arm(Fault {
            after: 0,
            kind: FaultKind::CrashBefore {
                lose_unsynced: true,
            },
            under: None,
        });
        let _ = disk.make_dir(Path::new("/folder/.attn/probe")).await;
        st.disarm();
        let _ = st.restart();
        assert!(content_survives_anywhere(&st, b"OLD-A"));
    });

    // --- Conflict dedupe MUST compare content, not just filename (Item 11) ---
    block_on(11_100, async {
        let st = Storage::new(&StorageConfig::default(), 11_100);
        setup_env(&st);
        let clock = st.clock();
        let disk = st.disk();
        let beh = disk.fs_behavior(Path::new("/folder/.attn")).await.unwrap();
        let ignores = attn_ignores();
        let machine = machine_tag();
        let alloc = StageAllocator::new(1);
        let store = Store::open(
            Path::new(DB_PATH),
            disk.db_backend(),
            Role::Home,
            CancellationToken::new(),
        )
        .await
        .unwrap();

        // Pre-populate the EXACT candidate-1 conflict filename for `OLD-ORIG`
        // with DIFFERENT content (`EDITED-CONFLICT`)!
        let h_old = blake3_hash(b"OLD-ORIG");
        let short = [h_old.0[0], h_old.0[1], h_old.0[2], h_old.0[3]];
        let cand1 =
            conflict_copy_path(&RelPath::parse("note.md").unwrap(), &machine, short, |_| {
                false
            });
        st.user_write(Path::new("/folder/note.md"), b"SEEN", false)
            .unwrap();
        st.user_write(
            &Path::new(FOLDER).join(cand1.as_str()),
            b"EDITED-CONFLICT",
            false,
        )
        .unwrap();

        let edit = saves_before_swap(&st, "note.md", b"OLD-ORIG");
        let ctx = make_ctx(beh, &ignores, &machine, &alloc, Some(&edit));
        let r = apply_replace(
            &disk,
            &clock,
            &store,
            &ctx,
            NfcPath::parse("note.md").unwrap(),
            EntryKind::File {
                hash: blake3_hash(b"SEEN"),
                exec: false,
            },
            StagedContent::Bytes {
                bytes: b"REMOTE-NEW".to_vec(),
                hash: blake3_hash(b"REMOTE-NEW"),
                exec: false,
                mtime: clock.now(),
            },
            ApplyMeta::default(),
        )
        .await
        .unwrap();
        match r {
            SwapOutcome::ReplacedWithConflict {
                conflict_row: Some(crow),
                ..
            } => {
                assert_ne!(
                    crow.path.as_str(),
                    cand1.as_str(),
                    "must NOT deduplicate when existing conflict copy has different content!"
                );
            }
            other => panic!("expected ReplacedWithConflict, got {other:?}"),
        }
        let tree = st.tree(Path::new(FOLDER), &[".attn"]);
        assert!(tree_contains_file_bytes(&tree, b"OLD-ORIG"));
        assert!(tree_contains_file_bytes(&tree, b"EDITED-CONFLICT"));
        assert!(tree_contains_file_bytes(&tree, b"REMOTE-NEW"));

        // Now repeat when an identical conflict copy DOES exist: deduplicates
        // to the existing conflict path AND moves the duplicate to trash (never unlinking!).
        st.user_write(Path::new("/folder/note2.md"), b"SEEN", false)
            .unwrap();
        let cand2 = conflict_copy_path(
            &RelPath::parse("note2.md").unwrap(),
            &machine,
            short,
            |_| false,
        );
        st.user_write(&Path::new(FOLDER).join(cand2.as_str()), b"OLD-ORIG", false)
            .unwrap();
        let edit = saves_before_swap(&st, "note2.md", b"OLD-ORIG");
        let ctx = make_ctx(beh, &ignores, &machine, &alloc, Some(&edit));
        let r2 = apply_replace(
            &disk,
            &clock,
            &store,
            &ctx,
            NfcPath::parse("note2.md").unwrap(),
            EntryKind::File {
                hash: blake3_hash(b"SEEN"),
                exec: false,
            },
            StagedContent::Bytes {
                bytes: b"REMOTE-NEW2".to_vec(),
                hash: blake3_hash(b"REMOTE-NEW2"),
                exec: false,
                mtime: clock.now(),
            },
            ApplyMeta::default(),
        )
        .await
        .unwrap();
        match r2 {
            SwapOutcome::ReplacedWithConflict {
                conflict_row: Some(crow),
                ..
            } => {
                assert_eq!(crow.path.as_str(), cand2.as_str());
            }
            other => panic!("expected deduped ReplacedWithConflict, got {other:?}"),
        }
        assert!(
            tree_contains_file_bytes(&st.tree(Path::new(TRASH), &[]), b"OLD-ORIG"),
            "deduped duplicate must move to trash rather than unlink"
        );
        store.close().await.unwrap();
    });
}

/// A download that ends at every crash point of the apply beside it, or another program
/// that saves there: each of these folders is synced.
struct OthersSync(MemDisk, Vec<PathBuf>);

impl SwapHook for OthersSync {
    fn on_point(&self, _: CrashPoint) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        Box::pin(async {
            for dir in &self.1 {
                let _ = self.0.sync_dir(dir).await;
            }
        })
    }
}

/// What the runs of the sweep are about.
#[derive(Clone, Copy, PartialEq)]
enum Aim {
    Any,
    /// An entry moves aside as a conflict copy.
    MovesAside,
    /// The power goes when a file is durable under its new name only, and somebody moves it
    /// or its folder before the engine is back.
    TwoNames,
}

#[test]
fn c421_randomized_crash_downtime_user_action_recovery_fault_power_loss_sweep() {
    // Item 11: random apply -> crash at random write -> random user action while
    // down -> crash or failing write inside recovery -> clean recovery ->
    // immediate power loss -> verify ledger + store/disk + RO invariants!
    for_each_seed("swap", 500, |seed| crash_and_recover(seed, Aim::Any));
    for_each_seed("conflict-copy", 200, |seed| {
        crash_and_recover(seed, Aim::MovesAside);
    });
    for_each_seed("two-names", 500, |seed| {
        crash_and_recover(seed, Aim::TwoNames);
    });
}

fn crash_and_recover(seed: u64, aim: Aim) {
    {
        let round = seed;
        block_on(seed, async move {
            let mut rng = Rng::new(seed);
            let apfs = rng.chance(30);
            let cross_fs = rng.chance(40);
            let reuse_inodes = rng.chance(60);
            let cfg = StorageConfig {
                case_insensitive: apfs,
                normalization_insensitive: apfs,
                second_fs: cross_fs.then(|| PathBuf::from(TRASH)),
                reuse_inodes,
                ..StorageConfig::default()
            };
            let st = Storage::new(&cfg, seed);
            setup_env(&st);
            let clock = st.clock();
            let disk = st.disk();
            let beh = disk.fs_behavior(Path::new("/folder/.attn")).await.unwrap();
            let ignores = attn_ignores();
            let machine = machine_tag();
            let cancel = CancellationToken::new();

            // Seed multi-dir tree with normal files, RO dir, and junk dir.
            let mut ledger: BTreeSet<Vec<u8>> = BTreeSet::new();
            let initial_files: [(&str, &[u8]); 5] = [
                ("a.md", b"U-a"),
                ("d/c1.md", b"U-c1"),
                ("d/e/f.md", b"U-f"),
                ("ro/r1.md", b"U-r1"),
                ("ro/Notes.md", b"U-notes"),
            ];
            for (rel, body) in initial_files {
                st.user_write(&Path::new(FOLDER).join(rel), body, false)
                    .unwrap();
                ledger.insert(body.to_vec());
            }
            st.user_write(Path::new("/folder/jd/.DS_Store"), b"J-junk", false)
                .unwrap();
            st.user_set_mode(Path::new("/folder/jd"), 0o555).unwrap();
            st.user_set_mode(Path::new("/folder/ro"), 0o555).unwrap();
            let mut ro_dirs: BTreeSet<String> = BTreeSet::from(["ro".to_owned(), "jd".to_owned()]);

            adv(&clock, RACY_WINDOW + Duration::from_secs(2)).await;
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
            let scan_opts = ScanOptions {
                deletes: &BTreeSet::new(),
                root_id: None,
                follow: None,
                root: Path::new(FOLDER),
                marker_abs: Path::new(MARKER),
                fs_behavior: beh,
                ignores: &ignores,
                cancel: &cancel,
            };
            scan_full(&disk, &clock, &store, &scan_opts).await.unwrap();
            agree(&store, &["d", "d/e", "jd", "ro"], &[]).await;

            // Pick a random apply op + crash fault at a random write.
            let op_choice = match aim {
                Aim::Any => rng.below(8),
                Aim::MovesAside => 8,
                Aim::TwoNames => [0, 3, 5, 8][rng.index(4)],
            };
            let target_rel = match op_choice {
                8 => ["a.md", "d/c1.md", "d/e/f.md", "ro/r1.md", "d/e", "ro"][rng.index(6)],
                0..=2 => ["a.md", "d/c1.md", "d/e/f.md", "ro/r1.md"][rng.index(4)],
                3 if aim == Aim::TwoNames => ["d/new.md", "ro/new.md"][rng.index(2)],
                3 => "ro/new.md",
                4 => "d/newdir",
                5 => ["a.md", "d/e/f.md", "ro/r1.md"][rng.index(3)],
                6 => "jd",
                _ => "ro/Notes.md",
            };
            let crash_after = rng.below(18);
            // A write that fails without a crash is settled live, on the same store.
            let crash_kind = match rng.below(6) {
                5 => FaultKind::Fail,
                0 => FaultKind::CrashBefore {
                    lose_unsynced: false,
                },
                1 => FaultKind::CrashBefore {
                    lose_unsynced: true,
                },
                2 => FaultKind::CrashAfter {
                    lose_unsynced: false,
                },
                3 => FaultKind::CrashAfter {
                    lose_unsynced: true,
                },
                _ => FaultKind::Torn {
                    lose_unsynced: true,
                },
            };
            let alloc = StageAllocator::new(1);
            let meta = ApplyMeta {
                agreed: Some(AgreedStamp {
                    term: "T1".into(),
                    counter: 2,
                }),
                accepted: Some(("o1".into(), 1)),
                bump_counter: true,
                original: None,
            };

            let target_expected = |rel: &str| {
                let body: &[u8] = initial_files
                    .iter()
                    .find(|(p, _)| *p == rel)
                    .map_or(b"STALE", |(_, b)| *b);
                EntryKind::File {
                    hash: blake3_hash(body),
                    exec: false,
                }
            };
            let stale = rng.chance(35);
            // An apply finds what it expects. Then the user saves.
            let raced = Arc::new(AtomicBool::new(false));
            let saves = stale && matches!(op_choice, 0..=2 | 5 | 8);
            let is_dir = matches!(target_rel, "d/e" | "ro");
            let raced_abs = Path::new(FOLDER).join(target_rel);
            let raced_abs = if is_dir {
                raced_abs.join("raced.md")
            } else {
                raced_abs
            };
            let save = saves.then(|| {
                let (st, raced) = (st.clone(), raced.clone());
                FnHook {
                    target_point: match op_choice {
                        5 => CrashPoint::BeforeDeleteRename,
                        8 => CrashPoint::BeforeConflictCopy,
                        _ => CrashPoint::BeforeSwap,
                    },
                    action: Box::new(move || {
                        let saved = st.user_write(&raced_abs, b"U-RACED", false).is_ok();
                        raced.store(saved, Ordering::Relaxed);
                    }),
                }
            });
            // Not drawn from `rng`, which would change what the corpus seeds do.
            let mut syncs = Vec::new();
            if Rng::new(!seed).chance(40) {
                syncs.push(PathBuf::from(STAGE));
            }
            if aim == Aim::TwoNames {
                let to = match op_choice {
                    5 => PathBuf::from(STAGE),
                    _ => (Path::new(FOLDER).join(target_rel).parent().unwrap()).to_path_buf(),
                };
                syncs = vec![to];
            }
            let hook = SaveFirst(save, OthersSync(disk.clone(), syncs));
            let ctx = make_ctx(beh, &ignores, &machine, &alloc, Some(&hook));

            st.arm(Fault {
                after: crash_after,
                kind: crash_kind,
                under: None,
            });
            let done = match op_choice {
                0 => {
                    apply_replace(
                        &disk,
                        &clock,
                        &store,
                        &ctx,
                        NfcPath::parse(target_rel).unwrap(),
                        target_expected(target_rel),
                        StagedContent::Bytes {
                            bytes: b"R-NEW".to_vec(),
                            hash: blake3_hash(b"R-NEW"),
                            exec: false,
                            mtime: clock.now(),
                        },
                        meta,
                    )
                    .await
                }
                1 => {
                    apply_replace(
                        &disk,
                        &clock,
                        &store,
                        &ctx,
                        NfcPath::parse(target_rel).unwrap(),
                        target_expected(target_rel),
                        StagedContent::Folder,
                        meta,
                    )
                    .await
                }
                2 => {
                    apply_replace(
                        &disk,
                        &clock,
                        &store,
                        &ctx,
                        NfcPath::parse(target_rel).unwrap(),
                        target_expected(target_rel),
                        StagedContent::Symlink {
                            target: "sym-t".into(),
                        },
                        meta,
                    )
                    .await
                }
                3 => {
                    apply_create(
                        &disk,
                        &clock,
                        &store,
                        &ctx,
                        NfcPath::parse(target_rel).unwrap(),
                        StagedContent::Bytes {
                            bytes: b"R-CREATED".to_vec(),
                            hash: blake3_hash(b"R-CREATED"),
                            exec: false,
                            mtime: clock.now(),
                        },
                        meta,
                    )
                    .await
                }
                4 => {
                    apply_create_dir(
                        &disk,
                        &clock,
                        &store,
                        &ctx,
                        NfcPath::parse(target_rel).unwrap(),
                        meta,
                    )
                    .await
                }
                5 => {
                    apply_delete(
                        &disk,
                        &clock,
                        &store,
                        &ctx,
                        NfcPath::parse(target_rel).unwrap(),
                        target_expected(target_rel),
                        meta,
                    )
                    .await
                }
                6 => {
                    apply_delete_dir(
                        &disk,
                        &clock,
                        &store,
                        &ctx,
                        NfcPath::parse(target_rel).unwrap(),
                        meta,
                    )
                    .await
                }
                8 => {
                    let body = target_expected(target_rel);
                    let copy = copy_name(target_rel, b"U-ASIDE");
                    let expected = if is_dir { EntryKind::Folder } else { body };
                    let from = NfcPath::parse(target_rel).unwrap();
                    apply_conflict_copy(&disk, &clock, &store, &ctx, from, copy, expected, meta)
                        .await
                }
                _ => {
                    apply_rename_case(
                        &disk,
                        &clock,
                        &store,
                        &ctx,
                        NfcPath::parse("ro/Notes.md").unwrap(),
                        NfcPath::parse("ro/NOTES.md").unwrap(),
                        None,
                        meta,
                    )
                    .await
                }
            };
            st.disarm();
            // No op here is one that the store or the disk code refuses.
            assert!(!matches!(
                done,
                Err(SwapError::InvalidArgument(_)
                    | SwapError::Store(StoreError::InvalidArgument(_)))
            ));
            if raced.load(Ordering::Relaxed) {
                if let Some((_, old)) = initial_files.iter().find(|(p, _)| *p == target_rel) {
                    ledger.remove(*old);
                }
                ledger.insert(b"U-RACED".to_vec());
            }
            if st.death().is_none() && !store.is_poisoned() {
                settle_pending(&disk, &clock, &store, &ctx)
                    .await
                    .unwrap_or_else(|e| panic!("seed {seed:#x}: live settle failed: {e}"));
                assert!(store.list_intents().await.unwrap().is_empty());
            }
            drop(store);

            // Restart #1: perform a random user action WHILE DOWN, updating ledger!
            let disk2 = st.restart();
            let target_abs = Path::new(FOLDER).join(target_rel);
            let parent_rel_opt = NfcPath::parse(target_rel).unwrap().parent();
            let parent_writable = match &parent_rel_opt {
                Some(p) => disk2
                    .lstat(&Path::new(FOLDER).join(p.as_str()))
                    .await
                    .is_ok_and(|m| m.file_type == attnsync_disk::FileType::Dir && m.owner_writable),
                None => true,
            };
            let user_action = match aim {
                Aim::TwoNames => [5, 8, 9, 11][rng.index(4)],
                _ => rng.below(12),
            };
            let user_payload = format!("U-DOWN-{round}").into_bytes();
            let drop_from_ledger =
                |ledger: &mut BTreeSet<Vec<u8>>, tree: &BTreeMap<String, Item>, key: &str| {
                    if let Some(Item::File { content, .. }) = tree.get(key) {
                        ledger.remove(content);
                    }
                };
            let cur_tree = st.tree(Path::new(FOLDER), &[".attn"]);
            // The name the target has now: a case-insensitive disk finds it under
            // the old spelling after a case rename.
            let seen_rel = cur_tree
                .keys()
                .find(|k| *k == target_rel || (apfs && k.eq_ignore_ascii_case(target_rel)))
                .cloned()
                .unwrap_or_else(|| target_rel.to_owned());
            match user_action {
                0 if matches!(cur_tree.get(&seen_rel), Some(Item::File { .. })) => {
                    // Edit in-place (works even in RO parent if file itself is writable).
                    if st.user_write(&target_abs, &user_payload, false).is_ok() {
                        drop_from_ledger(&mut ledger, &cur_tree, &seen_rel);
                        ledger.insert(user_payload.clone());
                    }
                }
                1 if parent_writable && !matches!(cur_tree.get(&seen_rel), Some(Item::Dir)) => {
                    // Atomic save-by-rename.
                    if st.user_write(&target_abs, &user_payload, true).is_ok() {
                        drop_from_ledger(&mut ledger, &cur_tree, &seen_rel);
                        ledger.insert(user_payload.clone());
                    }
                }
                2 if parent_writable
                    && matches!(cur_tree.get(&seen_rel), Some(Item::File { .. })) =>
                {
                    // User deletes file while down.
                    if st.user_remove(&target_abs).is_ok() {
                        drop_from_ledger(&mut ledger, &cur_tree, &seen_rel);
                    }
                }
                3 if parent_writable && matches!(cur_tree.get(&seen_rel), Some(Item::Dir)) => {
                    // User writes child inside directory at target path!
                    if st
                        .user_write(&target_abs.join("child.txt"), &user_payload, false)
                        .is_ok()
                    {
                        ledger.insert(user_payload.clone());
                    }
                }
                4 if parent_writable && !matches!(cur_tree.get(&seen_rel), Some(Item::Dir)) => {
                    // Replace file with folder + child!
                    if cur_tree.contains_key(&seen_rel) && st.user_remove(&target_abs).is_ok() {
                        drop_from_ledger(&mut ledger, &cur_tree, &seen_rel);
                    }
                    if !cur_tree.contains_key(&seen_rel) {
                        // The op deleted the folder; this one is the user's.
                        ro_dirs.remove(target_rel);
                    }
                    if st.user_mkdir(&target_abs).is_ok()
                        && st
                            .user_write(&target_abs.join("in_dir.txt"), &user_payload, false)
                            .is_ok()
                    {
                        ledger.insert(user_payload.clone());
                    }
                }
                5 if parent_rel_opt.is_some() => {
                    // Rename parent directory while down!
                    let prel = parent_rel_opt.as_ref().unwrap();
                    let pabs = Path::new(FOLDER).join(prel.as_str());
                    let moved_abs = Path::new(FOLDER).join(format!("{}-moved", prel.as_str()));
                    if let Some(gp) = pabs.parent()
                        && disk2.lstat(gp).await.is_ok_and(|m| m.owner_writable)
                        && disk2.rename_noreplace(&pabs, &moved_abs).await.is_ok()
                    {
                        let _ = disk2.sync_dir(gp).await;
                        ro_dirs.remove(prel.as_str());
                    }
                }
                6 => {
                    // User chmods file to 0o000 while down.
                    if matches!(cur_tree.get(&seen_rel), Some(Item::File { .. })) {
                        let _ = st.user_set_mode(&target_abs, 0o000);
                    }
                }
                7 if parent_writable && parent_rel_opt.is_some() => {
                    // User marks parent RO while down.
                    let prel = parent_rel_opt.as_ref().unwrap();
                    let pabs = Path::new(FOLDER).join(prel.as_str());
                    if st.user_set_mode(&pabs, 0o555).is_ok() {
                        ro_dirs.insert(prel.as_str().to_owned());
                    }
                }
                8 if parent_rel_opt.is_some() => {
                    // Replace parent dir with a regular file (after moving children aside).
                    let prel = parent_rel_opt.as_ref().unwrap();
                    let pabs = Path::new(FOLDER).join(prel.as_str());
                    let aside = Path::new(FOLDER).join(format!("{}-aside", prel.as_str()));
                    if let Some(gp) = pabs.parent()
                        && disk2.lstat(gp).await.is_ok_and(|m| m.owner_writable)
                        && disk2.rename_noreplace(&pabs, &aside).await.is_ok()
                    {
                        let _ = disk2.sync_dir(gp).await;
                        let _ = st.user_write(&pabs, b"PARENT-IS-FILE", false);
                        ro_dirs.remove(prel.as_str());
                    }
                }
                9 if parent_rel_opt.is_some() => {
                    // Replace parent dir with a symlink (after moving children aside).
                    let prel = parent_rel_opt.as_ref().unwrap();
                    let pabs = Path::new(FOLDER).join(prel.as_str());
                    let aside = Path::new(FOLDER).join(format!("{}-aside", prel.as_str()));
                    if let Some(gp) = pabs.parent()
                        && disk2.lstat(gp).await.is_ok_and(|m| m.owner_writable)
                        && disk2.rename_noreplace(&pabs, &aside).await.is_ok()
                    {
                        let _ = disk2.make_symlink(Path::new("elsewhere"), &pabs).await;
                        let _ = disk2.sync_dir(gp).await;
                        ro_dirs.remove(prel.as_str());
                    }
                }
                10 if disk2.remove_empty_dir(Path::new(STAGE)).await.is_ok() => {
                    // Remove stage dir if empty while down.
                    let _ = disk2.sync_dir(Path::new("/folder/.attn")).await;
                }
                _ => {} // No downtime action.
            }

            // The file itself goes to another folder, or went with its parent, and is edited in
            // place there. Draws of its own, so that the seeds in the corpus stay what they are.
            let mut later = Rng::new(seed.rotate_left(32));
            let now_tree = st.tree(Path::new(FOLDER), &[".attn"]);
            let is_file = |rel: &&String| matches!(now_tree.get(*rel), Some(Item::File { .. }));
            let name = Path::new(&seen_rel).file_name().unwrap().to_str().unwrap();
            let mut there = now_tree
                .keys()
                .filter(is_file)
                .find(|rel| **rel == seen_rel || rel.contains(".sync-conflict-"))
                .cloned();
            match user_action {
                5 | 8 | 9 => {
                    let mut files = now_tree.keys().filter(is_file);
                    there = files
                        .find(|rel| {
                            (rel.contains("-moved/") || rel.contains("-aside/"))
                                && rel.ends_with(name)
                        })
                        .cloned();
                }
                11 if parent_writable => {
                    if let Some(rel) = &mut there {
                        let to = Path::new(FOLDER).join("elsewhere/here.md");
                        st.user_mkdir(to.parent().unwrap()).unwrap();
                        // Not out of a read-only folder.
                        if st.user_rename(&Path::new(FOLDER).join(&*rel), &to).is_ok() {
                            "elsewhere/here.md".clone_into(rel);
                        }
                    }
                }
                _ => there = None,
            }
            if let Some(rel) = there.filter(|_| later.chance(50)) {
                let tree = st.tree(Path::new(FOLDER), &[".attn"]);
                let edited = format!("U-LATER-{round}").into_bytes();
                if st
                    .user_write(&Path::new(FOLDER).join(&rel), &edited, false)
                    .is_ok()
                {
                    drop_from_ledger(&mut ledger, &tree, &rel);
                    ledger.insert(edited);
                }
            }

            // Recovery attempt #1: inject a random crash OR failing write INSIDE recovery!
            if let Ok(store2) = Store::open(
                Path::new(DB_PATH),
                disk2.db_backend(),
                Role::Outpost,
                CancellationToken::new(),
            )
            .await
            {
                let alloc2 = StageAllocator::new(1);
                let ctx2 = make_ctx(beh, &ignores, &machine, &alloc2, None);
                let rec_fault = match rng.below(5) {
                    0 => FaultKind::Fail,
                    1 => FaultKind::CrashBefore {
                        lose_unsynced: false,
                    },
                    2 => FaultKind::CrashBefore {
                        lose_unsynced: true,
                    },
                    3 => FaultKind::CrashAfter {
                        lose_unsynced: false,
                    },
                    _ => FaultKind::CrashAfter {
                        lose_unsynced: true,
                    },
                };
                st.arm(Fault {
                    after: rng.below(8),
                    kind: rec_fault,
                    under: None,
                });
                let _ = recover_intents(&disk2, &st.clock(), &store2, &ctx2).await;
                st.disarm();
                drop(store2);
            }

            // Restart #2: CLEAN recovery (twice for idempotency)!
            let disk3 = st.restart();
            let store3 = Store::open(
                Path::new(DB_PATH),
                disk3.db_backend(),
                Role::Outpost,
                CancellationToken::new(),
            )
            .await
            .unwrap_or_else(|e| panic!("round {round} (seed {seed}): reopen failed: {e:?}"));
            let alloc3 = StageAllocator::new(1);
            let ctx3 = make_ctx(beh, &ignores, &machine, &alloc3, None);
            recover_intents(&disk3, &st.clock(), &store3, &ctx3)
                .await
                .unwrap_or_else(|e| {
                    panic!("round {round} (seed {seed}): clean recovery failed: {e:?}")
                });
            let rep_idem = recover_intents(&disk3, &st.clock(), &store3, &ctx3)
                .await
                .unwrap();
            assert_eq!(rep_idem.intents_completed, 0);
            assert_eq!(rep_idem.intents_cleared, 0);
            assert_eq!(rep_idem.orphans_removed, 0);
            store3.close().await.unwrap();

            // Immediate POWER LOSS right after clean recovery!
            st.arm(Fault {
                after: 0,
                kind: FaultKind::CrashBefore {
                    lose_unsynced: true,
                },
                under: None,
            });
            let _ = disk3.make_dir(Path::new("/folder/.attn/probe")).await;
            st.disarm();

            // Restart #3: verify EVERY invariant!
            let disk4 = st.restart();
            let clock4 = st.clock();
            let cancel4 = CancellationToken::new();
            let store4 = Store::open(
                Path::new(DB_PATH),
                disk4.db_backend(),
                Role::Outpost,
                cancel4.clone(),
            )
            .await
            .unwrap();
            assert!(
                store4.list_intents().await.unwrap().is_empty(),
                "round {round}: intents left after recovery + power loss"
            );
            assert!(
                st.tree(Path::new(STAGE), &[]).is_empty(),
                "round {round}: stage not empty after recovery + power loss"
            );
            for ro in &ro_dirs {
                let p = Path::new(FOLDER).join(ro);
                if let Ok(m) = disk4.lstat(&p).await
                    && m.file_type == attnsync_disk::FileType::Dir
                {
                    assert!(
                        !m.owner_writable,
                        "seed {seed:#x} (op={op_choice}, ua={user_action}, crash={crash_kind:?} after {crash_after}, apfs={apfs}): RO dir {ro} left writable!"
                    );
                }
            }
            // Also if the user moved the parent, or the file itself, while the engine
            // was down.
            let twice = st.files_with_two_names();
            assert!(
                twice.is_empty(),
                "round {round} (seed {seed:#x}, op={op_choice}, ua={user_action}): one file under two names: {twice:?}"
            );
            let folder_tree = st.tree(Path::new(FOLDER), &[".attn"]);
            for body in &ledger {
                assert!(
                    content_survives_anywhere(&st, body),
                    "round {round} (seed {seed}, op={op_choice}, ua={user_action}, apfs={apfs}, cross={cross_fs}, reuse={reuse_inodes}): LOST {:?}",
                    String::from_utf8_lossy(body)
                );
                // Only the content the op expected may be in the trash alone.
                // Anything else is a change the user made: it stays in the folder.
                let op_expected = (op_choice <= 2 || op_choice == 5)
                    && !stale
                    && initial_files
                        .iter()
                        .any(|(p, b)| *p == target_rel && *b == body.as_slice());
                assert!(
                    op_expected || tree_contains_file_bytes(&folder_tree, body),
                    "round {round} (seed {seed}, op={op_choice}, ua={user_action}, stale={stale}): {:?} is only in the trash",
                    String::from_utf8_lossy(body)
                );
            }

            // Scan after recovery + power loss matches disk 100% (except 0o000 unreadable files).
            let scan_opts4 = ScanOptions {
                deletes: &BTreeSet::new(),
                root_id: None,
                follow: None,
                root: Path::new(FOLDER),
                marker_abs: Path::new(MARKER),
                fs_behavior: beh,
                ignores: &ignores,
                cancel: &cancel4,
            };
            let srep = scan_full(&disk4, &clock4, &store4, &scan_opts4)
                .await
                .unwrap();
            // Unreadable files and names that differ only by case are errors the
            // scan reports, and it leaves their rows alone.
            if srep.unreadable_paths.is_empty() && srep.name_errors.is_empty() {
                assert_store_matches_disk(&st, &store4, &ignores, beh).await;
            }
            store4.close().await.unwrap();
        });
    }
}
