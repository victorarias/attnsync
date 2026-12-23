//! What [`recover_intents`] promises for states a crash can leave: an op is
//! accepted only if it happened, what the user wrote stays in the folder, and
//! no state of the trash directory keeps a folder from opening.

use std::future::Future;
use std::path::Path;
use std::pin::Pin;
use std::sync::LazyLock;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use attnsync_clock::Clock;
use attnsync_disk::{
    ApplyMeta, CrashPoint, Disk, FsBehavior, IgnoreList, IgnoreRule, RecoveryReport,
    StageAllocator, StagedContent, SwapContext, SwapError, SwapHook, SwapOutcome, apply_create,
    apply_delete, apply_delete_dir, apply_replace, fallback_trash_dir, recover_intents,
};
use attnsync_kernel::MachineTag;
use attnsync_sim::{Fault, FaultKind, Item, MemDisk, Storage, StorageConfig, block_on};
use attnsync_store::{
    AgreedBatch, AgreedRow, AgreedStamp, AgreedTermMode, EntryKind, Hash, IntentOp, NewIntent,
    NfcPath, Role, Store,
};
use tokio_util::sync::CancellationToken;

static NEVER: LazyLock<CancellationToken> = LazyLock::new(CancellationToken::new);

const FOLDER: &str = "/folder";
const STAGE: &str = "/folder/.attn/stage";
const MARKER: &str = "/folder/.attn/marker";
const TRASH: &str = "/trash";

fn file_kind(body: &[u8]) -> EntryKind {
    EntryKind::File {
        hash: Hash(*blake3::hash(body).as_bytes()),
        exec: false,
    }
}

/// One folder and its table.
struct Rig {
    st: Storage,
    disk: MemDisk,
    store: Store,
    beh: FsBehavior,
}

impl Rig {
    async fn with_pending_replace(seed: u64) -> Self {
        Self::with_pending_replace_of("doc.md", &StorageConfig::default(), seed).await
    }

    async fn with_pending_replace_of(rel: &str, cfg: &StorageConfig, seed: u64) -> Self {
        let rig = Self::new(cfg, seed).await;
        let path = NfcPath::parse(rel).unwrap();
        // A path is agreed only in a folder that is.
        let folders = std::iter::successors(path.parent(), NfcPath::parent);
        let mut folders: Vec<_> = folders
            .map(|path| AgreedRow {
                path,
                kind: EntryKind::Folder,
            })
            .collect();
        folders.reverse();
        rig.store
            .record_agreed_batch(AgreedBatch {
                upserts: folders,
                deletes: vec![],
                stamp: AgreedStamp {
                    term: "T1".into(),
                    counter: 1,
                },
            })
            .await
            .unwrap();
        rig.store
            .insert_intent(NewIntent {
                op: IntentOp::Replace,
                path,
                to_path: None,
                agreed_from: None,
                stage_path: "stage-1".into(),
                stage_inode: 9_999,
                parent_was_ro: false,
                target_was_ro: false,
                expected: Some(file_kind(b"OLD")),
                new_entry: Some(file_kind(b"NEW")),
                written: None,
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
        rig
    }

    async fn new(cfg: &StorageConfig, seed: u64) -> Self {
        let st = Storage::new(cfg, seed);
        st.user_mkdir(Path::new(STAGE)).unwrap();
        st.user_write(Path::new(MARKER), b"marker", false).unwrap();
        st.user_mkdir(Path::new(TRASH)).unwrap();
        st.user_mkdir(Path::new("/data")).unwrap();
        let disk = st.disk();
        let beh = disk.fs_behavior(Path::new("/folder/.attn")).await.unwrap();
        let store = Store::open(
            Path::new("/data/index.sqlite"),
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
        Self {
            st,
            disk,
            store,
            beh,
        }
    }

    fn write(&self, path: &str, body: &[u8]) {
        self.st.user_write(Path::new(path), body, false).unwrap();
    }

    fn context<'a>(
        &self,
        (ignores, machine): &'a (IgnoreList, MachineTag),
        stage_alloc: &'a StageAllocator,
        hook: Option<&'a dyn SwapHook>,
    ) -> SwapContext<'a> {
        SwapContext {
            root: Path::new(FOLDER),
            stage_dir: Path::new(STAGE),
            marker_abs: Path::new(MARKER),
            trash_dir: Path::new(TRASH),
            fs_behavior: self.beh,
            ignores,
            machine,
            stage_alloc,
            accepted_keep_last: 16,
            hook,
            cancel: &NEVER,
        }
    }

    /// The next life of the machine, before recovery.
    async fn restart(self) -> Self {
        drop(self.store);
        let disk = self.st.restart();
        let store = Store::open(
            Path::new("/data/index.sqlite"),
            disk.db_backend(),
            Role::Outpost,
            CancellationToken::new(),
        )
        .await
        .unwrap();
        Self {
            disk,
            store,
            st: self.st,
            beh: self.beh,
        }
    }

    async fn recover(&self) -> Result<RecoveryReport, SwapError> {
        let ctx = SwapContext {
            root: Path::new(FOLDER),
            stage_dir: Path::new(STAGE),
            marker_abs: Path::new(MARKER),
            trash_dir: Path::new(TRASH),
            fs_behavior: self.beh,
            ignores: &IgnoreList::new(vec![]),
            machine: &MachineTag::parse("mac").unwrap(),
            stage_alloc: &StageAllocator::new(1),
            accepted_keep_last: 16,
            hook: None,
            cancel: &NEVER,
        };
        recover_intents(&self.disk, &self.st.clock(), &self.store, &ctx).await
    }

    fn holds(&self, root: &Path, body: &[u8]) -> bool {
        let skip: &[&str] = if root == Path::new(FOLDER) {
            &[".attn"]
        } else {
            &[]
        };
        self.st
            .tree(root, skip)
            .values()
            .any(|i| matches!(i, Item::File { content, .. } if content == body))
    }

    async fn assert_nothing_accepted(&self) {
        assert!(self.store.list_intents().await.unwrap().is_empty());
        assert!(self.store.list_agreed().await.unwrap().is_empty());
        assert!(
            self.store
                .list_accepted("outpost-1", &[55])
                .await
                .unwrap()
                .is_empty()
        );
    }
}

/// The crash came before the swap and the staged file cannot be read. The
/// target still holds OLD, so accepting NEW would make the next comparison
/// send OLD over the home's NEW.
#[test]
fn an_unreadable_stage_does_not_complete_a_replace_that_never_happened() {
    block_on(20_001, async {
        let rig = Rig::with_pending_replace(20_001).await;
        rig.write("/folder/doc.md", b"OLD");
        rig.write("/folder/.attn/stage/stage-1", b"NEW");
        rig.st
            .user_set_mode(Path::new("/folder/.attn/stage/stage-1"), 0o000)
            .unwrap();
        rig.recover().await.unwrap();
        rig.assert_nothing_accepted().await;
        assert!(rig.holds(Path::new(FOLDER), b"OLD"));
    });
}

/// The swap brought a folder out, the engine swapped it back, and that second
/// swap took out a file the user had just saved. The crash came there.
#[test]
fn a_save_taken_out_by_a_swap_back_is_a_conflict_copy_and_nothing_is_accepted() {
    block_on(20_002, async {
        let rig = Rig::with_pending_replace(20_002).await;
        rig.write("/folder/doc.md/child.md", b"CHILD");
        rig.write("/folder/.attn/stage/stage-1", b"USER-SAVE");
        rig.recover().await.unwrap();
        rig.assert_nothing_accepted().await;
        assert!(rig.holds(Path::new(FOLDER), b"CHILD"));
        assert!(rig.holds(Path::new(FOLDER), b"USER-SAVE"));
    });
}

/// Whatever is wrong with the trash directory, the old file goes to the
/// folder's own trash and the folder opens.
#[test]
fn a_trash_directory_that_cannot_be_used_does_not_stop_recovery() {
    for case in ["is a file", "is a symlink"] {
        block_on(20_003, async {
            let rig = Rig::with_pending_replace(20_003).await;
            rig.write("/folder/doc.md", b"NEW");
            rig.write("/folder/.attn/stage/stage-1", b"OLD");
            rig.disk.remove_empty_dir(Path::new(TRASH)).await.unwrap();
            match case {
                "is a file" => rig.write(TRASH, b"not a folder"),
                _ => rig
                    .disk
                    .make_symlink(Path::new("/elsewhere"), Path::new(TRASH))
                    .await
                    .unwrap(),
            }
            let report = rig
                .recover()
                .await
                .unwrap_or_else(|e| panic!("trash {case}: recovery failed: {e}"));
            assert_eq!(report.intents_completed, 1, "trash {case}");
            assert!(
                rig.holds(&fallback_trash_dir(Path::new(FOLDER)), b"OLD"),
                "trash {case}: OLD is not in the folder's own trash"
            );
        });
    }
}

/// Puts a folder at `doc.md` just before the engine's swap, and saves a file
/// over the engine's just before it swaps that folder back.
struct TwoRaces {
    st: Storage,
    by_rename: bool,
    saved: AtomicBool,
}

impl SwapHook for TwoRaces {
    fn on_point(&self, point: CrashPoint) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        let doc = Path::new("/folder/doc.md");
        match point {
            CrashPoint::BeforeSwap => {
                self.st.user_remove(doc).unwrap();
                self.st
                    .user_write(&doc.join("child.md"), b"CHILD", false)
                    .unwrap();
            }
            CrashPoint::BeforeSwapBack if !self.saved.swap(true, Ordering::Relaxed) => {
                self.st
                    .user_write(doc, b"USER-SAVE", self.by_rename)
                    .unwrap();
            }
            _ => {}
        }
        Box::pin(async {})
    }
}

/// The engine checked that the target still holds its own file, and the user
/// saved there before the swap back. The save has the engine's inode if the
/// editor writes in place.
#[test]
fn a_save_between_the_check_and_the_swap_back_is_kept() {
    for by_rename in [false, true] {
        block_on(20_004, async {
            let rig = Rig::with_pending_replace(20_004).await;
            rig.write("/folder/doc.md", b"OLD");
            rig.recover().await.unwrap();
            let hook = TwoRaces {
                st: rig.st.clone(),
                by_rename,
                saved: AtomicBool::new(false),
            };
            let ctx = SwapContext {
                root: Path::new(FOLDER),
                stage_dir: Path::new(STAGE),
                marker_abs: Path::new(MARKER),
                trash_dir: Path::new(TRASH),
                fs_behavior: rig.beh,
                ignores: &IgnoreList::new(vec![]),
                machine: &MachineTag::parse("mac").unwrap(),
                stage_alloc: &StageAllocator::new(1),
                accepted_keep_last: 16,
                hook: Some(&hook),
                cancel: &NEVER,
            };
            let clock = rig.st.clock();
            let outcome = apply_replace(
                &rig.disk,
                &clock,
                &rig.store,
                &ctx,
                NfcPath::parse("doc.md").unwrap(),
                file_kind(b"OLD"),
                StagedContent::Bytes {
                    bytes: b"NEW".to_vec(),
                    hash: Hash(*blake3::hash(b"NEW").as_bytes()),
                    exec: false,
                    mtime: clock.now(),
                },
                ApplyMeta::default(),
            )
            .await
            .unwrap();
            assert_eq!(outcome, SwapOutcome::UnexpectedDir);
            assert!(hook.saved.load(Ordering::Relaxed));
            assert!(rig.holds(Path::new(FOLDER), b"CHILD"));
            assert!(
                rig.holds(Path::new(FOLDER), b"USER-SAVE"),
                "by_rename={by_rename}: the save is gone"
            );
            rig.assert_nothing_accepted().await;
        });
    }
}

/// A file from another machine lands in a folder, and a person deletes that folder
/// before the engine has noted the file. It did land. An engine that says it did not
/// is sent the file again, and the deleted folder comes back.
#[test]
fn a_file_that_landed_in_a_folder_just_deleted_was_accepted() {
    struct DeleteFolder(Storage);
    impl SwapHook for DeleteFolder {
        fn on_point(&self, point: CrashPoint) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
            if point == CrashPoint::AfterCreateRenameBeforeComplete {
                self.0.user_remove(Path::new("/folder/d/new.md")).unwrap();
                self.0.user_remove_dir(Path::new("/folder/d")).unwrap();
            }
            Box::pin(async {})
        }
    }
    block_on(20_005, async {
        let rig = Rig::new(&StorageConfig::default(), 20_005).await;
        rig.st.user_mkdir(Path::new("/folder/d")).unwrap();
        let hook = DeleteFolder(rig.st.clone());
        let parts = (IgnoreList::new(vec![]), MachineTag::parse("mac").unwrap());
        let alloc = StageAllocator::new(2);
        let done = apply_create(
            &rig.disk,
            &rig.st.clock(),
            &rig.store,
            &rig.context(&parts, &alloc, Some(&hook)),
            NfcPath::parse("d/new.md").unwrap(),
            StagedContent::Bytes {
                bytes: b"NEW".to_vec(),
                hash: Hash(*blake3::hash(b"NEW").as_bytes()),
                exec: false,
                mtime: rig.st.clock().now(),
            },
            ApplyMeta {
                accepted: Some(("outpost-1".into(), 55)),
                bump_counter: true,
                ..ApplyMeta::default()
            },
        )
        .await
        .unwrap();
        assert!(matches!(done, SwapOutcome::Applied { .. }), "{done:?}");
        let accepted = rig.store.list_accepted("outpost-1", &[55]).await.unwrap();
        assert_eq!(accepted.len(), 1);
    });
}

/// A file from another machine lands, and a person renames it before the engine has noted
/// it. The table then says what landed, with its size and its time. Other machines hear of
/// that, and once had a file from 1970.
#[test]
fn a_file_that_is_renamed_as_it_lands_keeps_its_time() {
    struct Rename(Storage);
    impl SwapHook for Rename {
        fn on_point(&self, point: CrashPoint) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
            if point == CrashPoint::AfterCreateRenameBeforeComplete {
                let (from, to) = (Path::new("/folder/new.md"), Path::new("/folder/NEW.md"));
                self.0.user_rename(from, to).unwrap();
            }
            Box::pin(async {})
        }
    }
    block_on(20_010, async {
        let rig = Rig::new(&StorageConfig::default(), 20_010).await;
        let hook = Rename(rig.st.clone());
        let parts = (IgnoreList::new(vec![]), MachineTag::parse("mac").unwrap());
        let alloc = StageAllocator::new(2);
        let path = NfcPath::parse("new.md").unwrap();
        let mtime = rig.st.clock().now() - Duration::from_secs(1_000);
        apply_create(
            &rig.disk,
            &rig.st.clock(),
            &rig.store,
            &rig.context(&parts, &alloc, Some(&hook)),
            path.clone(),
            StagedContent::Bytes {
                bytes: b"NEW".to_vec(),
                hash: Hash(*blake3::hash(b"NEW").as_bytes()),
                exec: false,
                mtime,
            },
            ApplyMeta {
                bump_counter: true,
                ..ApplyMeta::default()
            },
        )
        .await
        .unwrap();
        let row = rig.store.get_path(&path).await.unwrap().expect("it landed");
        assert_eq!((row.size, row.mtime), (3, mtime));
    });
}

/// The power went before the engine moved a file aside, and a person made a file with
/// the name that the copy was to get.
#[test]
fn a_conflict_copy_that_was_never_made_changes_no_table() {
    block_on(20_002, async {
        let rig = Rig::new(&StorageConfig::default(), 20_002).await;
        rig.write("/folder/doc.md", b"OLD");
        let doc = NfcPath::parse("doc.md").unwrap();
        let agreed = AgreedRow {
            path: doc.clone(),
            kind: file_kind(b"OLD"),
        };
        let stamp = |counter| AgreedStamp {
            term: "T1".into(),
            counter,
        };
        let batch = AgreedBatch {
            upserts: vec![agreed.clone()],
            deletes: vec![],
            stamp: stamp(1),
        };
        rig.store.record_agreed_batch(batch).await.unwrap();
        let found = rig.disk.lstat(Path::new("/folder/doc.md")).await.unwrap();
        let copy = "doc.sync-conflict-mac-00000000.md";
        let intent = NewIntent {
            op: IntentOp::ConflictCopy,
            path: doc.clone(),
            to_path: Some(NfcPath::parse(copy).unwrap()),
            agreed_from: None,
            stage_path: String::new(),
            stage_inode: found.inode,
            parent_was_ro: false,
            target_was_ro: false,
            expected: Some(agreed.kind.clone()),
            new_entry: None,
            written: None,
            agreed_stamp: Some(stamp(3)),
            accepted: None,
            bump_counter: true,
            original: Some(doc),
        };
        rig.store.insert_intent(intent).await.unwrap();
        rig.write(&format!("/folder/{copy}"), b"A PERSON'S");
        rig.recover().await.unwrap();
        assert!(rig.store.list_intents().await.unwrap().is_empty());
        assert_eq!(rig.store.list_agreed().await.unwrap(), [agreed]);
    });
}

/// The rename of a delete reached the stage, a download beside it synced the
/// stage, and the power went. btrfs then has the file under both names.
#[test]
fn a_file_left_under_two_names_is_one_file_again() {
    /// Syncs the stage, and lets the machine die at the next write.
    struct PowerCut(Storage);
    impl SwapHook for PowerCut {
        fn on_point(&self, point: CrashPoint) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
            Box::pin(async move {
                if point == CrashPoint::AfterDeleteRenameBeforeDispose {
                    self.0.disk().sync_dir(Path::new(STAGE)).await.unwrap();
                    self.0.arm(Fault {
                        after: 0,
                        kind: FaultKind::CrashBefore {
                            lose_unsynced: true,
                        },
                        under: None,
                    });
                }
            })
        }
    }
    let mut both = 0;
    for seed in 20_100..20_120 {
        block_on(seed, async {
            let rig = Rig::new(&StorageConfig::default(), seed).await;
            rig.write("/folder/p/doc.md", b"OLD");
            let cut = PowerCut(rig.st.clone());
            let ctx_parts = (IgnoreList::new(vec![]), MachineTag::parse("mac").unwrap());
            let alloc = StageAllocator::new(1);
            let ctx = rig.context(&ctx_parts, &alloc, Some(&cut));
            let died = apply_delete(
                &rig.disk,
                &rig.st.clock(),
                &rig.store,
                &ctx,
                NfcPath::parse("p/doc.md").unwrap(),
                file_kind(b"OLD"),
                ApplyMeta {
                    agreed: None,
                    accepted: Some(("outpost-1".into(), 55)),
                    bump_counter: true,
                    original: None,
                },
            )
            .await;
            assert!(died.is_err());
            let rig = rig.restart().await;
            let kept = !rig.st.files_with_two_names().is_empty();
            both += usize::from(kept);
            rig.recover().await.unwrap();
            assert_eq!(rig.st.files_with_two_names(), vec![], "seed {seed}");
            if kept {
                // The delete is not recorded, and the file is there.
                assert!(rig.holds(Path::new(FOLDER), b"OLD"));
                rig.assert_nothing_accepted().await;
            }
        });
    }
    assert!(both > 0, "no seed left the file under both names");
}

/// A save that belongs in `doc.md` whose own folder cannot take it goes to the
/// nearest one that can.
#[test]
fn a_folder_that_cannot_be_reached_does_not_stop_recovery() {
    // Closed to everyone, two levels up.
    block_on(20_200, async {
        let rig =
            Rig::with_pending_replace_of("g/p/doc.md", &StorageConfig::default(), 20_200).await;
        rig.write("/folder/g/p/doc.md", b"NEW");
        rig.write("/folder/.attn/stage/stage-1", b"USER-SAVE");
        rig.st.user_set_mode(Path::new("/folder/g"), 0o000).unwrap();
        rig.recover().await.unwrap();
        assert!(rig.holds(Path::new(FOLDER), b"USER-SAVE"));
    });
    // Another filesystem is mounted on the parent.
    block_on(20_201, async {
        let cfg = StorageConfig {
            second_fs: Some("/folder/m".into()),
            ..StorageConfig::default()
        };
        let rig = Rig::with_pending_replace_of("m/doc.md", &cfg, 20_201).await;
        rig.write("/folder/.attn/stage/stage-1", b"USER-SAVE");
        rig.recover().await.unwrap();
        assert!(rig.holds(Path::new(FOLDER), b"USER-SAVE"));
    });
}

/// The delete of a read-only folder finished, the engine died, and the user made
/// a folder of that name.
#[test]
fn a_folder_made_after_its_delete_keeps_its_own_mode() {
    let mut recreated = 0;
    for after in 0..12 {
        block_on(20_300, async {
            let rig = Rig::new(&StorageConfig::default(), 20_300).await;
            let dir = Path::new("/folder/d");
            rig.write("/folder/d/.DS_Store", b"junk");
            rig.st.user_set_mode(dir, 0o555).unwrap();
            let parts = (
                IgnoreList::new(vec![IgnoreRule::new(".DS_Store", true)]),
                MachineTag::parse("mac").unwrap(),
            );
            let alloc = StageAllocator::new(1);
            let ctx = rig.context(&parts, &alloc, None);
            rig.st.arm(Fault {
                after,
                kind: FaultKind::CrashAfter {
                    lose_unsynced: false,
                },
                under: None,
            });
            let _ = apply_delete_dir(
                &rig.disk,
                &rig.st.clock(),
                &rig.store,
                &ctx,
                NfcPath::parse("d").unwrap(),
                ApplyMeta::default(),
            )
            .await;
            rig.st.disarm();
            let rig = rig.restart().await;
            let deleted = rig.disk.lstat(dir).await.is_err();
            if deleted {
                rig.st.user_mkdir(dir).unwrap();
                recreated += 1;
            }
            rig.recover().await.unwrap();
            assert_eq!(
                rig.disk.lstat(dir).await.unwrap().owner_writable,
                deleted,
                "after={after}"
            );
        });
    }
    assert!(recreated > 0, "no crash came after the delete");
}

/// The root is the last place for a conflict copy, so recovery lifts its
/// read-only bit, and puts it back.
#[test]
fn a_read_only_root_takes_the_conflict_copy_and_stays_read_only() {
    block_on(20_400, async {
        let rig = Rig::with_pending_replace(20_400).await;
        rig.write("/folder/doc.md", b"NEW");
        rig.write("/folder/.attn/stage/stage-1", b"USER-SAVE");
        rig.st.user_set_mode(Path::new(FOLDER), 0o555).unwrap();
        rig.recover().await.unwrap();
        assert!(rig.holds(Path::new(FOLDER), b"USER-SAVE"));
        let root = rig.disk.lstat(Path::new(FOLDER)).await.unwrap();
        assert!(!root.owner_writable, "the root stayed writable");
    });
}
