//! What [`recover_intents`] promises for states a crash can leave: an op is
//! accepted only if it happened, what the user wrote stays in the folder, and
//! no state of the trash directory keeps a folder from opening.

use std::collections::{BTreeMap, VecDeque};
use std::future::Future;
use std::path::Path;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use attnsync_clock::{Clock, Random};
use attnsync_disk::{
    ApplyMeta, CrashPoint, Disk, DiskFile, FolderConfig, FsBehavior, IgnoreList, IgnoreRule,
    LocalFolder, NewFile, RESCAN_EVERY, RecoveryReport, StageAllocator, StagedContent, SwapContext,
    SwapError, SwapHook, SwapOutcome, TrashConfig, WriteItem, apply_create, apply_delete,
    apply_delete_dir, apply_replace, apply_writes, fallback_trash_dir, prune_trash,
    recover_intents,
};
use attnsync_kernel::MachineTag;
use attnsync_sim::{Fault, FaultKind, Item, MemDisk, Storage, StorageConfig, block_on};
use attnsync_store::{
    AgreedBatch, AgreedRow, AgreedStamp, AgreedTermMode, EntryKind, Hash, Intent, IntentOp,
    NewIntent, NfcPath, Role, Store,
};
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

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

/// The power goes when only the folder that a file moved into is durable, so btrfs has the
/// file under both names. Before the engine is back, a person moves it and edits it in
/// place. It stays one file, where the person put it.
#[test]
fn a_file_left_under_two_names_stays_where_a_person_moved_it() {
    let doc = Path::new("/folder/doc.md");
    let moved = Path::new("/folder/d/e/moved.md");
    let edit = b"EDITED WHERE IT IS NOW";
    let bytes = |body: &[u8]| StagedContent::Bytes {
        bytes: body.to_vec(),
        hash: Hash(*blake3::hash(body).as_bytes()),
        exec: false,
        mtime: std::time::UNIX_EPOCH,
    };
    for op in [IntentOp::Create, IntentOp::Delete, IntentOp::Replace] {
        let mut both = 0;
        // The engine dies after each of its calls once, and the seed says whether the old
        // name stays. The power goes a second time after each call of the recovery once.
        let runs = (0..12).flat_map(|after| (20_400..20_404).map(move |seed| (after, seed)));
        for (again, (after, seed)) in (0..12).flat_map(|n| runs.clone().map(move |run| (n, run))) {
            block_on(seed, async {
                let rig = match op {
                    IntentOp::Replace => Rig::with_pending_replace(seed).await,
                    _ => Rig::new(&StorageConfig::default(), seed).await,
                };
                let parts = (IgnoreList::new(vec![]), MachineTag::parse("mac").unwrap());
                let alloc = StageAllocator::new(1);
                let ctx = rig.context(&parts, &alloc, None);
                let path = NfcPath::parse("doc.md").unwrap();
                let meta = ApplyMeta {
                    accepted: Some(("outpost-1".into(), 55)),
                    bump_counter: true,
                    ..ApplyMeta::default()
                };
                match op {
                    // A save of a person came out of the swap and is on its way to its copy.
                    IntentOp::Replace => {
                        rig.write("/folder/doc.md", b"NEW");
                        rig.write("/folder/.attn/stage/stage-1", b"A SAVE");
                    }
                    IntentOp::Delete => rig.write("/folder/doc.md", b"OLD"),
                    _ => {}
                }
                rig.st.arm(Fault {
                    after,
                    kind: FaultKind::CrashAfter {
                        lose_unsynced: false,
                    },
                    under: None,
                });
                let (disk, clock) = (&rig.disk, rig.st.clock());
                let _ = match op {
                    IntentOp::Create => {
                        apply_create(disk, &clock, &rig.store, &ctx, path, bytes(b"NEW"), meta)
                            .await
                    }
                    IntentOp::Delete => {
                        let old = file_kind(b"OLD");
                        apply_delete(disk, &clock, &rig.store, &ctx, path, old, meta).await
                    }
                    _ => rig.recover().await.map(|_| SwapOutcome::TargetMissing),
                };
                rig.st.disarm();
                // Another program syncs the folder that the file went to, and the power goes.
                let to = if op == IntentOp::Delete {
                    STAGE
                } else {
                    FOLDER
                };
                let disk = rig.st.restart();
                disk.sync_dir(Path::new(to)).await.unwrap();
                rig.st.arm(Fault {
                    after: 0,
                    kind: FaultKind::CrashBefore {
                        lose_unsynced: true,
                    },
                    under: None,
                });
                let _ = disk.make_dir(Path::new("/probe")).await;
                rig.st.disarm();
                let rig = rig.restart().await;
                if rig.st.files_with_two_names().is_empty() {
                    return;
                }
                both += 1;
                let from = match op {
                    IntentOp::Replace => {
                        let tree = rig.st.tree(Path::new(FOLDER), &[".attn"]);
                        let copy = tree.keys().find(|path| path.contains(".sync-conflict-"));
                        Path::new(FOLDER).join(copy.expect("the save is in its copy"))
                    }
                    _ => doc.to_path_buf(),
                };
                rig.st.user_mkdir(moved.parent().unwrap()).unwrap();
                rig.st.user_rename(&from, moved).unwrap();
                rig.st.user_write(moved, edit, false).unwrap();

                rig.st.arm(Fault {
                    after: again,
                    kind: FaultKind::CrashAfter {
                        lose_unsynced: true,
                    },
                    under: None,
                });
                let _ = rig.recover().await;
                rig.st.disarm();
                let rig = rig.restart().await;
                rig.recover().await.unwrap();
                let at = format!("{op:?}, after {after}, seed {seed}, again after {again}");
                assert_eq!(rig.st.files_with_two_names(), vec![], "{at}");
                let tree = rig.st.tree(Path::new(FOLDER), &[".attn"]);
                let with_edit = tree.iter().filter(
                    |(_, item)| matches!(item, Item::File { content, .. } if content == edit),
                );
                let with_edit: Vec<&String> = with_edit.map(|(path, _)| path).collect();
                assert_eq!(with_edit, ["d/e/moved.md"], "{at}");
                assert!(rig.store.list_intents().await.unwrap().is_empty(), "{at}");
                // A delete took the file out of its place, or it would not be in the stage. A
                // file that is somewhere else does not say that it was ever put at its path.
                let accepted = rig.store.list_accepted("outpost-1", &[55]).await.unwrap();
                match op {
                    IntentOp::Create => assert!(accepted.is_empty(), "{at}"),
                    _ => assert_eq!(accepted.len(), 1, "{at}"),
                }
            });
        }
        assert!(both > 0, "{op:?}: no seed left the file under both names");
    }
}

/// On a disk that does not tell case apart, the engine's own folder can be spelled in
/// another way. What is in the stage has no second name because of that.
#[test]
fn the_stage_is_no_second_name_however_its_folder_is_spelled() {
    for spelled in [".attn", ".Attn", ".ATTN"] {
        block_on(20_450, async {
            let cfg = StorageConfig {
                case_insensitive: true,
                ..StorageConfig::default()
            };
            let rig = Rig::with_pending_replace_of("doc.md", &cfg, 20_450).await;
            if spelled != ".attn" {
                let (from, to) = (Path::new("/folder/.attn"), Path::new(FOLDER).join(spelled));
                rig.st.user_rename(from, &to).unwrap();
            }
            // A swap took the save of a person out, and the engine died.
            rig.write("/folder/doc.md", b"NEW");
            rig.write("/folder/.attn/stage/stage-1", b"USER-SAVE");
            rig.recover().await.unwrap();
            let tree = rig.st.tree(Path::new(FOLDER), &[spelled]);
            let is_save =
                |item: &Item| matches!(item, Item::File { content, .. } if content == b"USER-SAVE");
            assert!(tree.values().any(is_save), "{spelled}: {tree:?}");
        });
    }
}

/// A save that something else took the place of stands beside it. Only if a person has renamed
/// the folder meanwhile, also by case alone, it is in the next folder above.
#[test]
fn a_conflict_copy_is_beside_its_file_unless_the_folder_went() {
    for (renamed, beside) in [(None, "g/p"), (Some("/folder/g/P"), "g")] {
        block_on(20_210, async {
            let rig =
                Rig::with_pending_replace_of("g/p/doc.md", &StorageConfig::default(), 20_210).await;
            rig.write("/folder/g/p/doc.md", b"NEW");
            rig.write("/folder/.attn/stage/stage-1", b"USER-SAVE");
            if let Some(name) = renamed {
                (rig.st)
                    .user_rename(Path::new("/folder/g/p"), Path::new(name))
                    .unwrap();
            }
            rig.recover().await.unwrap();
            let tree = rig.st.tree(Path::new(FOLDER), &[".attn"]);
            let is_save =
                |item: &Item| matches!(item, Item::File { content, .. } if content == b"USER-SAVE");
            let at: Vec<&String> = (tree.iter())
                .filter(|(_, item)| is_save(item))
                .map(|(path, _)| path)
                .collect();
            let copy = format!("{beside}/doc.sync-conflict-");
            assert!(
                matches!(at[..], [path] if path.starts_with(&copy)),
                "{at:?} is not {copy}… (renamed: {renamed:?})"
            );
        });
    }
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

/// New files that go to their paths together.
const TOGETHER: [&str; 4] = ["a.md", "d/b.md", "d/c.md", "e.md"];

type Answers = Vec<Result<SwapOutcome, SwapError>>;

/// Each file holds its own path, and the table notes its number once it is recorded.
fn new_files(paths: &[&str]) -> Vec<NewFile> {
    let file = |(i, path): (usize, &&str)| NewFile {
        path: NfcPath::parse(*path).unwrap(),
        content: StagedContent::Bytes {
            bytes: path.as_bytes().to_vec(),
            hash: Hash(*blake3::hash(path.as_bytes()).as_bytes()),
            exec: false,
            mtime: std::time::UNIX_EPOCH,
        },
        meta: ApplyMeta {
            accepted: Some(("outpost-1".into(), i as u64 + 1)),
            bump_counter: true,
            ..ApplyMeta::default()
        },
    };
    paths.iter().enumerate().map(file).collect()
}

impl Rig {
    async fn create_together(&self, files: Vec<NewFile>, hook: Option<&dyn SwapHook>) -> Answers {
        let items = files.into_iter().map(WriteItem::Create).collect();
        self.write_together(items, hook).await
    }

    /// Whether the file is at its path. The table says the same.
    async fn has_arrived(&self, i: usize, path: &str, at: &str) -> bool {
        let tree = self.st.tree(Path::new(FOLDER), &[".attn"]);
        let is_there = matches!(
            tree.get(path),
            Some(Item::File { content, .. }) if content == path.as_bytes()
        );
        let number = [i as u64 + 1];
        let accepted = self.store.list_accepted("outpost-1", &number).await;
        let is_noted = !accepted.unwrap().is_empty();
        assert_eq!(is_there, is_noted, "{path}, {at}");
        is_there
    }
}

/// The engine or the machine dies at each write of a batch once. Each file is then at its path
/// and in the table, or in neither, whatever became of the others, and a file that was said to
/// be there is there. The power goes once more while the next engine recovers.
#[test]
fn a_batch_of_new_files_can_end_at_any_write() {
    let kinds = [false, true].map(|lose_unsynced| {
        [
            FaultKind::CrashBefore { lose_unsynced },
            FaultKind::CrashAfter { lose_unsynced },
        ]
    });
    let (mut in_part, mut both) = (0, 0);
    for (n, kind) in kinds.into_iter().flatten().enumerate() {
        for is_beside in [false, true] {
            for after in 0.. {
                let seed = 30_000 + 1_000 * n as u64 + after;
                let has_died = block_on(seed, async {
                    let at = format!("{kind:?} after {after}, beside: {is_beside}");
                    let rig = Rig::new(&StorageConfig::default(), seed).await;
                    rig.st.user_mkdir(Path::new("/folder/d")).unwrap();
                    // Other programs make it durable that the files are in the stage, and then
                    // that the first of them is in the folder too.
                    let renamed = CrashPoint::AfterCreateRenameBeforeComplete;
                    let beside = Both(
                        SyncAt::new(&rig.st, CrashPoint::BeforeCreateRename, 1, STAGE),
                        SyncAt::new(&rig.st, renamed, 1, FOLDER),
                    );
                    let hook = is_beside.then_some(&beside as &dyn SwapHook);
                    rig.st.arm(Fault {
                        after,
                        kind,
                        under: None,
                    });
                    let answers = rig.create_together(new_files(&TOGETHER), hook).await;
                    let has_died = rig.st.death().is_some();
                    rig.st.disarm();
                    let rig = rig.restart().await;
                    both = both.max(rig.st.files_with_two_names().len());
                    rig.st.arm(Fault {
                        after: (after + n as u64) % 12,
                        kind: FaultKind::CrashAfter {
                            lose_unsynced: true,
                        },
                        under: None,
                    });
                    let _ = rig.recover().await;
                    rig.st.disarm();
                    let rig = rig.restart().await;
                    rig.recover().await.unwrap();

                    assert!(rig.store.list_intents().await.unwrap().is_empty(), "{at}");
                    assert_eq!(rig.st.files_with_two_names(), vec![], "{at}");
                    assert!(rig.st.tree(Path::new(STAGE), &[]).is_empty(), "{at}");
                    let mut there = 0;
                    for (i, path) in TOGETHER.into_iter().enumerate() {
                        let is_there = rig.has_arrived(i, path, &at).await;
                        there += usize::from(is_there);
                        assert!(is_there || answers[i].is_err(), "{path} is gone, {at}");
                    }
                    in_part += usize::from(there > 0 && there < TOGETHER.len());
                    has_died
                });
                if !has_died {
                    break;
                }
            }
        }
    }
    assert!(in_part > 0, "no run ended with some of the files");
    assert!(both > 0, "no run left a file under both names");
}

/// Does something at the last of a number of calls for one point.
struct AtCall<F> {
    point: CrashPoint,
    left: AtomicUsize,
    act: F,
}

impl<F: Fn() + Send + Sync> AtCall<F> {
    fn new(point: CrashPoint, call: usize, act: F) -> Self {
        let left = AtomicUsize::new(call);
        Self { point, left, act }
    }
}

impl<F: Fn() + Send + Sync + 'static> SwapHook for AtCall<F> {
    fn on_point(&self, point: CrashPoint) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        if point == self.point && self.left.fetch_sub(1, Ordering::Relaxed) == 1 {
            (self.act)();
        }
        Box::pin(async {})
    }
}

/// What stops one file of a batch does not stop the others.
#[test]
fn one_file_of_a_batch_does_not_stop_the_others() {
    let is_applied = |answer: &Result<_, _>| matches!(answer, Ok(SwapOutcome::Applied { .. }));
    let applied = |answers: &Answers| answers.iter().map(is_applied).collect::<Vec<_>>();
    let start = async |seed| {
        let rig = Rig::new(&StorageConfig::default(), seed).await;
        rig.st.user_mkdir(Path::new("/folder/d")).unwrap();
        rig
    };
    let fails_under = |st: &Storage, path: &str| {
        st.arm(Fault {
            after: 0,
            kind: FaultKind::Fail,
            under: Some(path.into()),
        });
    };
    let renamed = CrashPoint::AfterCreateRenameBeforeComplete;

    // A person saves a file at one of the paths, just before the first file goes to its own.
    block_on(20_600, async {
        let rig = start(20_600).await;
        let st = rig.st.clone();
        let save = AtCall::new(CrashPoint::BeforeCreateRename, 1, move || {
            let path = Path::new("/folder/d/b.md");
            st.user_write(path, b"A PERSON'S", false).unwrap();
        });
        let answers = rig.create_together(new_files(&TOGETHER), Some(&save)).await;
        assert_eq!(applied(&answers), [true, false, true, true]);
        assert!(matches!(answers[1], Ok(SwapOutcome::AlreadyExists)));
        assert!(rig.holds(Path::new(FOLDER), b"A PERSON'S"));
        assert!(rig.store.list_intents().await.unwrap().is_empty());
        for (i, path) in TOGETHER.into_iter().enumerate() {
            assert_eq!(rig.has_arrived(i, path, "a save").await, i != 1);
        }
    });

    // The table refuses the note of one of them.
    block_on(20_601, async {
        let rig = start(20_601).await;
        let mut files = new_files(&TOGETHER);
        files[2].meta.agreed = Some(AgreedStamp {
            term: String::new(),
            counter: 1,
        });
        let answers = rig.create_together(files, None).await;
        assert_eq!(applied(&answers), [true, true, false, true]);
        for (i, path) in TOGETHER.into_iter().enumerate() {
            assert_eq!(rig.has_arrived(i, path, "a refused note").await, i != 2);
        }
    });

    // The disk fails to sync one folder. Its files are noted until it can.
    block_on(20_602, async {
        let rig = start(20_602).await;
        fails_under(&rig.st, "/folder/d");
        let answers = rig.create_together(new_files(&TOGETHER), None).await;
        assert_eq!(applied(&answers), [true, false, false, true]);
        assert_eq!(rig.store.list_intents().await.unwrap().len(), 2);
        rig.recover().await.unwrap();
        for (i, path) in TOGETHER.into_iter().enumerate() {
            assert!(rig.has_arrived(i, path, "a folder that fails").await);
        }
    });

    // The disk fails to sync the stage, where all of them came from.
    block_on(20_603, async {
        let rig = start(20_603).await;
        let st = rig.st.clone();
        let fail = AtCall::new(renamed, TOGETHER.len(), move || fails_under(&st, STAGE));
        let answers = rig.create_together(new_files(&TOGETHER), Some(&fail)).await;
        assert_eq!(applied(&answers), [false; 4]);
        assert_eq!(rig.store.list_intents().await.unwrap().len(), 4);
        rig.recover().await.unwrap();
        for (i, path) in TOGETHER.into_iter().enumerate() {
            assert!(rig.has_arrived(i, path, "a stage that fails").await);
        }
    });

    // A person moves a folder away once the files are in it. Nothing waits for it.
    block_on(20_604, async {
        let rig = start(20_604).await;
        let st = rig.st.clone();
        let away = AtCall::new(renamed, TOGETHER.len(), move || {
            let (from, to) = (Path::new("/folder/d"), Path::new("/folder/away"));
            st.user_rename(from, to).unwrap();
        });
        let answers = rig.create_together(new_files(&TOGETHER), Some(&away)).await;
        assert_eq!(applied(&answers), [true; 4]);
        assert!(rig.store.list_intents().await.unwrap().is_empty());
        assert!(rig.holds(Path::new(FOLDER), b"d/b.md"));
    });
}

/// The power leaves the files of a batch under both names, and a person moves them before the
/// engine is back. It looks through the folder once for all of them.
#[test]
fn recovery_looks_for_all_files_of_a_batch_at_once() {
    const FOLDERS: u64 = 200;
    let names: Vec<String> = (0..8).map(|i| format!("{i}.md")).collect();
    let paths: Vec<&str> = names.iter().map(String::as_str).collect();
    let mut most = 0;
    for seed in 20_700..20_710 {
        block_on(seed, async {
            let rig = Rig::new(&StorageConfig::default(), seed).await;
            for i in 0..FOLDERS {
                let folder = format!("/folder/other/{i}");
                rig.st.user_mkdir(Path::new(&folder)).unwrap();
            }
            let power = |st: &Storage, lose_unsynced| {
                st.arm(Fault {
                    after: 0,
                    kind: FaultKind::CrashBefore { lose_unsynced },
                    under: None,
                });
            };
            // The names in the stage are durable, and the engine dies after the last rename.
            let beside = SyncAt::new(&rig.st, CrashPoint::BeforeCreateRename, 1, STAGE);
            let st = rig.st.clone();
            let renamed = CrashPoint::AfterCreateRenameBeforeComplete;
            let die = AtCall::new(renamed, paths.len(), move || power(&st, false));
            let hook = Both(beside, die);
            let answers = rig.create_together(new_files(&paths), Some(&hook)).await;
            assert!(answers.iter().all(Result::is_err));
            // Another program syncs the folder that they went to, and the power goes.
            let disk = rig.st.restart();
            disk.sync_dir(Path::new(FOLDER)).await.unwrap();
            power(&rig.st, true);
            let _ = disk.make_dir(Path::new("/probe")).await;
            rig.st.disarm();
            let rig = rig.restart().await;
            let both = rig.st.files_with_two_names().len();
            most = most.max(both);
            for path in &paths {
                let (from, to) = (format!("/folder/{path}"), format!("/folder/other/{path}"));
                rig.st
                    .user_rename(Path::new(&from), Path::new(&to))
                    .unwrap();
            }
            let before = rig.st.syncs();
            rig.recover().await.unwrap();
            let syncs = rig.st.syncs() - before;
            assert!(syncs < 2 * FOLDERS, "{syncs} syncs for {both} files");
            assert_eq!(rig.st.files_with_two_names(), vec![]);
            for path in &paths {
                assert!(rig.holds(Path::new("/folder/other"), path.as_bytes()));
            }
        });
    }
    assert!(most > 3, "at most {most} files were under both names");
}

/// Another program syncs a folder at one of the calls for a point.
struct SyncAt {
    st: Storage,
    point: CrashPoint,
    left: AtomicUsize,
    dir: &'static str,
}

impl SyncAt {
    fn new(st: &Storage, point: CrashPoint, call: usize, dir: &'static str) -> Self {
        Self {
            st: st.clone(),
            point,
            left: AtomicUsize::new(call),
            dir,
        }
    }
}

impl SwapHook for SyncAt {
    fn on_point(&self, point: CrashPoint) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        Box::pin(async move {
            if point == self.point && self.left.fetch_sub(1, Ordering::Relaxed) == 1 {
                // The machine may be dead by then.
                let _ = self.st.disk().sync_dir(Path::new(self.dir)).await;
            }
        })
    }
}

struct Both<A, B>(A, B);

impl<A: SwapHook, B: SwapHook> SwapHook for Both<A, B> {
    fn on_point(&self, point: CrashPoint) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        Box::pin(async move {
            self.0.on_point(point).await;
            self.1.on_point(point).await;
        })
    }
}

/// How files come to their paths.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Way {
    Create,
    Replace,
    Together,
    ReplaceTogether,
}

const WAYS: [Way; 4] = [
    Way::Create,
    Way::Replace,
    Way::Together,
    Way::ReplaceTogether,
];
/// Comes in each way, and is in the middle of those that come together.
const ONE: &str = "d/b.md";

type Noted = BTreeMap<String, u64>;

impl Way {
    fn paths(self) -> &'static [&'static str] {
        match self {
            Way::Create | Way::Replace => &[ONE],
            Way::Together | Way::ReplaceTogether => &TOGETHER,
        }
    }
}

impl Rig {
    /// The files of `way` come, each with its own path as its content, and `fault` hits.
    async fn bring(&self, way: Way, fault: Fault) -> Answers {
        self.st.user_mkdir(Path::new("/folder/d")).unwrap();
        if matches!(way, Way::Replace | Way::ReplaceTogether) {
            for path in way.paths() {
                self.write(&format!("{FOLDER}/{path}"), b"OLD");
            }
        }
        self.st.arm(fault);
        let mut files = new_files(way.paths());
        let answers = match way {
            Way::Replace => {
                let NewFile {
                    path,
                    content,
                    meta,
                } = files.remove(0);
                let parts = (IgnoreList::new(vec![]), MachineTag::parse("mac").unwrap());
                let alloc = StageAllocator::new(1);
                let ctx = self.context(&parts, &alloc, None);
                let (disk, clock, store) = (&self.disk, self.st.clock(), &self.store);
                let old = file_kind(b"OLD");
                vec![apply_replace(disk, &clock, store, &ctx, path, old, content, meta).await]
            }
            Way::ReplaceTogether => {
                let old = file_kind(b"OLD");
                let items: Vec<WriteItem> = files
                    .into_iter()
                    .map(|f| WriteItem::Replace {
                        path: f.path,
                        expected: old.clone(),
                        content: f.content,
                        meta: f.meta,
                    })
                    .collect();
                self.write_together(items, None).await
            }
            Way::Create | Way::Together => self.create_together(files, None).await,
        };
        self.st.disarm();
        answers
    }

    /// The engine or the machine dies at a write while the files of `way` come. Returns the
    /// next engine before it recovers, and the numbers that are noted, by path. `None` if there
    /// are not so many writes.
    async fn die_at(self, way: Way, after: u64, kind: FaultKind) -> Option<(Self, Noted)> {
        let fault = Fault {
            after,
            kind,
            under: None,
        };
        let _ = self.bring(way, fault).await;
        self.st.death()?;
        let rig = self.restart().await;
        let intents = rig.store.list_intents().await.unwrap();
        let number = |intent: &Intent| (intent.path.as_str().to_owned(), intent.stage_inode);
        Some((rig, intents.iter().map(number).collect()))
    }

    async fn recover_all(&self, way: Way) -> bool {
        self.recover().await.unwrap();
        assert!(self.store.list_intents().await.unwrap().is_empty());
        for (i, path) in way.paths().iter().enumerate() {
            if *path != ONE {
                self.has_arrived(i, path, "beside another").await;
            }
        }
        let i = way.paths().iter().position(|path| *path == ONE).unwrap();
        let accepted = self.store.list_accepted("outpost-1", &[i as u64 + 1]).await;
        !accepted.unwrap().is_empty()
    }

    /// The files in the folder, but for the others that come with [`ONE`].
    fn beside_the_others(&self) -> Vec<(String, Item)> {
        let tree = self.st.tree(Path::new(FOLDER), &[".attn"]);
        let is_other = |path: &str| path != ONE && TOGETHER.contains(&path);
        tree.into_iter()
            .filter(|(path, item)| !is_other(path) && !matches!(item, Item::Dir))
            .collect()
    }
}

/// The engine dies after a file went to its path. Before it is back, a person edits the file
/// where it is, or only makes it executable. The file came, and the edit is one of it: no
/// other machine has a version against which it would have to be a conflict.
#[test]
fn an_edit_before_recovery_is_an_edit_of_the_file_that_came() {
    let one = Path::new("/folder/d/b.md");
    for way in WAYS {
        for lose_unsynced in [false, true] {
            for only_mode in [false, true] {
                let mut edited = 0;
                for after in 0.. {
                    let has_died = block_on(20_600, async {
                        let rig = Rig::new(&StorageConfig::default(), 20_600).await;
                        let kind = FaultKind::CrashAfter { lose_unsynced };
                        let Some((rig, noted)) = rig.die_at(way, after, kind).await else {
                            return false;
                        };
                        let there = rig.st.disk().lstat(one).await.ok().map(|m| m.inode);
                        if !noted.contains_key(ONE) || noted.get(ONE).copied() != there {
                            return true;
                        }
                        let kept = if only_mode {
                            rig.st.user_set_mode(one, 0o755).unwrap();
                            ONE.as_bytes()
                        } else {
                            rig.st.user_write(one, b"MINE", false).unwrap();
                            b"MINE"
                        };
                        edited += 1;
                        let left = rig.beside_the_others();
                        assert!(rig.recover_all(way).await, "{way:?}: it did not come");
                        assert!(rig.holds(Path::new(FOLDER), kept));
                        assert_eq!(rig.beside_the_others(), left, "{way:?}: not where it was");
                        true
                    });
                    if !has_died {
                        break;
                    }
                }
                assert!(edited > 0, "{way:?}: nothing was there to edit");
            }
        }
    }
}

/// The power goes before a file that is noted is at its path, and a person makes another file
/// there before the engine is back. It never has the number that is noted, also on a disk that
/// gives a free number away at once, and it is not an edit of the file that did not come.
#[test]
fn a_new_file_never_has_the_number_of_a_noted_one() {
    let one = Path::new("/folder/d/b.md");
    for way in WAYS {
        let mut made = 0;
        for after in 0.. {
            let has_died = block_on(20_700, async {
                let cfg = StorageConfig {
                    reuse_inodes: true,
                    ..StorageConfig::default()
                };
                let rig = Rig::new(&cfg, 20_700).await;
                let kind = FaultKind::CrashAfter {
                    lose_unsynced: true,
                };
                let Some((rig, noted)) = rig.die_at(way, after, kind).await else {
                    return false;
                };
                let there = rig.st.disk().lstat(one).await.ok().map(|m| m.inode);
                if !noted.contains_key(ONE) || noted.get(ONE).copied() == there {
                    return true;
                }
                rig.st.user_write(one, b"MINE", true).unwrap();
                let mine = rig.st.disk().lstat(one).await.unwrap().inode;
                let is_new = !noted.values().any(|number| *number == mine);
                assert!(is_new, "{way:?} after {after}: a noted number");
                made += 1;
                let left = rig.beside_the_others();
                assert!(!rig.recover_all(way).await, "{way:?}: it came");
                assert!(rig.holds(Path::new(FOLDER), b"MINE"));
                assert_eq!(rig.beside_the_others(), left, "{way:?}: not where it was");
                true
            });
            if !has_died {
                break;
            }
        }
        assert!(made > 0, "{way:?}: no file was noted and not there");
    }
}

/// The last thing before the note is a sync of the stage. If it fails, nothing is noted, no
/// file is at its path, and none stays in the stage.
#[test]
fn a_stage_that_cannot_be_synced_stops_files_before_their_note() {
    for way in WAYS {
        let mut last = None;
        for after in 0..40 {
            block_on(20_800, async {
                let rig = Rig::new(&StorageConfig::default(), 20_800).await;
                let fault = Fault {
                    after,
                    kind: FaultKind::Fail,
                    under: Some(STAGE.into()),
                };
                let answers = rig.bring(way, fault).await;
                let is_noted = !rig.store.list_intents().await.unwrap().is_empty();
                if answers.iter().all(Result::is_err) && !is_noted {
                    for path in way.paths() {
                        assert!(!rig.holds(Path::new(FOLDER), path.as_bytes()), "{way:?}");
                    }
                    last = Some(rig.st.tree(Path::new(STAGE), &[]).is_empty());
                }
            });
        }
        assert_eq!(last, Some(true), "{way:?}: a file stayed in the stage");
    }
}

fn old_bytes(path: &str) -> Vec<u8> {
    format!("OLD:{path}").into_bytes()
}

fn replace_items(paths: &[&str]) -> Vec<WriteItem> {
    new_files(paths)
        .into_iter()
        .zip(paths)
        .map(|(f, path)| WriteItem::Replace {
            path: f.path,
            expected: file_kind(&old_bytes(path)),
            content: f.content,
            meta: f.meta,
        })
        .collect()
}

fn delete_items(paths: &[&str]) -> Vec<WriteItem> {
    paths
        .iter()
        .enumerate()
        .map(|(i, path)| WriteItem::Delete {
            path: NfcPath::parse(*path).unwrap(),
            expected: file_kind(&old_bytes(path)),
            meta: ApplyMeta {
                accepted: Some(("outpost-1".into(), i as u64 + 1)),
                bump_counter: true,
                ..ApplyMeta::default()
            },
        })
        .collect()
}

impl Rig {
    async fn write_together(&self, items: Vec<WriteItem>, hook: Option<&dyn SwapHook>) -> Answers {
        let parts = (IgnoreList::new(vec![]), MachineTag::parse("mac").unwrap());
        let alloc = StageAllocator::new(1);
        let ctx = self.context(&parts, &alloc, hook);
        let mut items = VecDeque::from(items);
        let clock = self.st.clock();
        let answers = apply_writes(&self.disk, &clock, &self.store, &ctx, &mut items).await;
        assert!(items.is_empty(), "they did not go together");
        answers
    }

    async fn is_accepted(&self, i: usize) -> bool {
        let number = [i as u64 + 1];
        !self
            .store
            .list_accepted("outpost-1", &number)
            .await
            .unwrap()
            .is_empty()
    }
}

/// The engine or the machine dies at each write of a group of edits once, with and without
/// another program syncing folders and with a person's edit in the middle. Every path ends with
/// the old or the new content matching the table, old content of applied edits is in trash, and
/// a person's mid-group edit is never lost.
#[test]
fn a_group_of_edits_can_end_at_any_write() {
    let kinds = [false, true].map(|lose_unsynced| {
        [
            FaultKind::CrashBefore { lose_unsynced },
            FaultKind::CrashAfter { lose_unsynced },
        ]
    });
    let mut in_part = 0usize;
    for (n, kind) in kinds.into_iter().flatten().enumerate() {
        for mode in [0u8, 1, 2] {
            // 0 = plain, 1 = external folder syncs beside, 2 = person edits d/b.md mid-group
            for after in 0.. {
                let seed = 40_000 + 1_000 * n as u64 + 100 * u64::from(mode) + after;
                let has_died = block_on(seed, async {
                    let at = format!("{kind:?} after {after}, mode {mode}");
                    let rig = Rig::new(&StorageConfig::default(), seed).await;
                    rig.st.user_mkdir(Path::new("/folder/d")).unwrap();
                    for path in TOGETHER {
                        rig.write(&format!("{FOLDER}/{path}"), &old_bytes(path));
                    }
                    let beside = Both(
                        SyncAt::new(&rig.st, CrashPoint::BeforeSwap, 1, STAGE),
                        SyncAt::new(&rig.st, CrashPoint::AfterSwapBeforeDispose, 1, FOLDER),
                    );
                    let st = rig.st.clone();
                    let mid_edit = AtCall::new(CrashPoint::BeforeSwap, 2, move || {
                        st.user_write(Path::new("/folder/d/b.md"), b"A PERSON'S EDIT", false)
                            .unwrap();
                    });
                    let hook: Option<&dyn SwapHook> = match mode {
                        1 => Some(&beside),
                        2 => Some(&mid_edit),
                        _ => None,
                    };
                    rig.st.arm(Fault {
                        after,
                        kind,
                        under: None,
                    });
                    let answers = rig.write_together(replace_items(&TOGETHER), hook).await;
                    let has_died = rig.st.death().is_some();
                    rig.st.disarm();
                    let rig = rig.restart().await;
                    // Power goes once more while recovery runs.
                    rig.st.arm(Fault {
                        after: (after + n as u64) % 14,
                        kind: FaultKind::CrashAfter {
                            lose_unsynced: true,
                        },
                        under: None,
                    });
                    let _ = rig.recover().await;
                    rig.st.disarm();
                    let rig = rig.restart().await;
                    rig.recover().await.unwrap();

                    assert!(rig.store.list_intents().await.unwrap().is_empty(), "{at}");
                    assert_eq!(rig.st.files_with_two_names(), vec![], "{at}");
                    assert!(rig.st.tree(Path::new(STAGE), &[]).is_empty(), "{at}");
                    let tree = rig.st.tree(Path::new(FOLDER), &[".attn"]);
                    let mut applied_count = 0usize;
                    for (i, path) in TOGETHER.into_iter().enumerate() {
                        let accepted = rig.is_accepted(i).await;
                        applied_count += usize::from(accepted);
                        if mode == 2 && path == ONE {
                            // Mid-group edit: either the person's edit stays at the path or is
                            // preserved as a conflict copy; never lost.
                            let saw_person = rig.holds(Path::new(FOLDER), b"A PERSON'S EDIT");
                            let has_old_or_new = matches!(
                                tree.get(path),
                                Some(Item::File { content, .. })
                                    if *content == old_bytes(path) || *content == path.as_bytes()
                            );
                            assert!(saw_person || has_old_or_new, "{path} lost, {at}");
                            if accepted {
                                assert!(
                                    matches!(
                                        tree.get(path),
                                        Some(Item::File { content, .. }) if *content == path.as_bytes()
                                    ),
                                    "{path} accepted without new content, {at}"
                                );
                            }
                            continue;
                        }
                        if accepted {
                            assert!(
                                matches!(
                                    tree.get(path),
                                    Some(Item::File { content, .. }) if *content == path.as_bytes()
                                ),
                                "{path} accepted without new content, {at}"
                            );
                            assert!(
                                rig.holds(Path::new(TRASH), &old_bytes(path)),
                                "{path} old content missing from trash, {at}"
                            );
                        } else {
                            assert!(
                                matches!(
                                    tree.get(path),
                                    Some(Item::File { content, .. }) if *content == old_bytes(path)
                                ),
                                "{path} not accepted without old content, {at}"
                            );
                            assert!(answers[i].is_err(), "{path} answered Ok but reverted, {at}");
                        }
                    }
                    in_part += usize::from(applied_count > 0 && applied_count < TOGETHER.len());
                    has_died
                });
                if !has_died {
                    break;
                }
            }
        }
    }
    assert!(in_part > 0, "no run ended with some of the edits");
}

/// The engine or the machine dies at each write of a group of deletes once, with and without
/// another program syncing folders and with a person's edit in the middle. Every unmodified
/// file is either still at its path or deleted with its content in trash; a person's mid-group
/// edit is put back or kept as a conflict copy and never lost.
#[test]
fn a_group_of_deletes_can_end_at_any_write() {
    let kinds = [false, true].map(|lose_unsynced| {
        [
            FaultKind::CrashBefore { lose_unsynced },
            FaultKind::CrashAfter { lose_unsynced },
        ]
    });
    let (mut in_part, mut both) = (0usize, 0usize);
    for (n, kind) in kinds.into_iter().flatten().enumerate() {
        for mode in [0u8, 1, 2] {
            // 0 = plain, 1 = external folder syncs beside, 2 = person edits d/b.md mid-group
            for after in 0.. {
                let seed = 50_000 + 1_000 * n as u64 + 100 * u64::from(mode) + after;
                let has_died = block_on(seed, async {
                    let at = format!("{kind:?} after {after}, mode {mode}");
                    let rig = Rig::new(&StorageConfig::default(), seed).await;
                    rig.st.user_mkdir(Path::new("/folder/d")).unwrap();
                    for path in TOGETHER {
                        rig.write(&format!("{FOLDER}/{path}"), &old_bytes(path));
                    }
                    let beside = Both(
                        SyncAt::new(
                            &rig.st,
                            CrashPoint::AfterDeleteRenameBeforeDispose,
                            1,
                            STAGE,
                        ),
                        SyncAt::new(
                            &rig.st,
                            CrashPoint::AfterDeleteRenameBeforeDispose,
                            2,
                            TRASH,
                        ),
                    );
                    let st = rig.st.clone();
                    let mid_edit = AtCall::new(CrashPoint::BeforeDeleteRename, 2, move || {
                        st.user_write(Path::new("/folder/d/b.md"), b"A PERSON'S EDIT", false)
                            .unwrap();
                    });
                    let hook: Option<&dyn SwapHook> = match mode {
                        1 => Some(&beside),
                        2 => Some(&mid_edit),
                        _ => None,
                    };
                    rig.st.arm(Fault {
                        after,
                        kind,
                        under: None,
                    });
                    let answers = rig.write_together(delete_items(&TOGETHER), hook).await;
                    let has_died = rig.st.death().is_some();
                    rig.st.disarm();
                    let rig = rig.restart().await;
                    both = both.max(rig.st.files_with_two_names().len());
                    // Power goes once more while recovery runs.
                    rig.st.arm(Fault {
                        after: (after + n as u64) % 14,
                        kind: FaultKind::CrashAfter {
                            lose_unsynced: true,
                        },
                        under: None,
                    });
                    let _ = rig.recover().await;
                    rig.st.disarm();
                    let rig = rig.restart().await;
                    rig.recover().await.unwrap();

                    assert!(rig.store.list_intents().await.unwrap().is_empty(), "{at}");
                    assert_eq!(rig.st.files_with_two_names(), vec![], "{at}");
                    assert!(rig.st.tree(Path::new(STAGE), &[]).is_empty(), "{at}");
                    let tree = rig.st.tree(Path::new(FOLDER), &[".attn"]);
                    let mut applied_count = 0usize;
                    for (i, path) in TOGETHER.into_iter().enumerate() {
                        let accepted = rig.is_accepted(i).await;
                        applied_count += usize::from(accepted);
                        if mode == 2 && path == ONE {
                            let saw_person = rig.holds(Path::new(FOLDER), b"A PERSON'S EDIT");
                            if saw_person {
                                assert!(!accepted, "{path} deleted a person's edit, {at}");
                            } else if accepted {
                                assert!(!tree.contains_key(path), "{path} still there, {at}");
                                assert!(
                                    rig.holds(Path::new(TRASH), &old_bytes(path)),
                                    "{path} old content missing from trash, {at}"
                                );
                            } else {
                                assert!(
                                    matches!(
                                        tree.get(path),
                                        Some(Item::File { content, .. }) if *content == old_bytes(path)
                                    ),
                                    "{path} lost, {at}"
                                );
                            }
                            continue;
                        }
                        if accepted {
                            assert!(!tree.contains_key(path), "{path} still there, {at}");
                            assert!(
                                rig.holds(Path::new(TRASH), &old_bytes(path)),
                                "{path} old content missing from trash, {at}"
                            );
                        } else {
                            assert!(
                                matches!(
                                    tree.get(path),
                                    Some(Item::File { content, .. }) if *content == old_bytes(path)
                                ),
                                "{path} gone without being accepted, {at}"
                            );
                            assert!(answers[i].is_err(), "{path} answered Ok but stayed, {at}");
                        }
                    }
                    in_part += usize::from(applied_count > 0 && applied_count < TOGETHER.len());
                    has_died
                });
                if !has_died {
                    break;
                }
            }
        }
    }
    assert!(in_part > 0, "no run ended with some of the deletes");
    assert!(both > 0, "no run left a deleted file under both names");
}

/// A mixed queue of creates, edits, and deletes submitted together to `LocalFolder` splits into
/// homogeneous groups by kind and survives crashes and power loss at every disk write, including
/// a person editing a file in the middle.
#[test]
fn a_mixed_queue_splits_by_kind_and_survives_any_crash() {
    let kinds = [
        FaultKind::CrashBefore {
            lose_unsynced: false,
        },
        FaultKind::CrashAfter {
            lose_unsynced: true,
        },
    ];
    for (n, kind) in kinds.into_iter().enumerate() {
        for after in 0.. {
            let seed = 60_000 + 1_000 * n as u64 + after;
            let has_died = block_on(seed, async {
                let at = format!("{kind:?} after {after}");
                let st = Storage::new(&StorageConfig::default(), seed);
                st.user_mkdir(Path::new(STAGE)).unwrap();
                st.user_write(Path::new(MARKER), b"marker", false).unwrap();
                st.user_mkdir(Path::new(TRASH)).unwrap();
                st.user_mkdir(Path::new("/data")).unwrap();
                st.user_mkdir(Path::new("/folder/d")).unwrap();
                for path in ["e1.md", "d/e2.md", "x1.md", "d/x2.md"] {
                    st.user_write(
                        Path::new(&format!("{FOLDER}/{path}")),
                        &old_bytes(path),
                        false,
                    )
                    .unwrap();
                }
                let cfg = |seed| FolderConfig {
                    root: Path::new(FOLDER).to_path_buf(),
                    marker: Path::new(".attn/marker").to_path_buf(),
                    database: Path::new("/data/index.sqlite").to_path_buf(),
                    trash: TrashConfig::new(TRASH),
                    rescan_every: RESCAN_EVERY,
                    ignores: IgnoreList::empty(),
                    machine: MachineTag::parse("mac").unwrap(),
                    role: Role::Home,
                    after: None,
                    random: {
                        let seq = std::sync::atomic::AtomicU64::new(seed);
                        Random::new(move || u128::from(seq.fetch_add(1, Ordering::Relaxed)))
                    },
                };
                let tracker = TaskTracker::new();
                let cancel = CancellationToken::new();
                let st_hook = st.clone();
                let mid_edit: Arc<dyn SwapHook> =
                    Arc::new(AtCall::new(CrashPoint::BeforeSwap, 1, move || {
                        st_hook
                            .user_write(Path::new("/folder/d/e2.md"), b"MIXED PERSON EDIT", false)
                            .unwrap();
                    }));
                let folder = LocalFolder::open_with_hook(
                    st.disk(),
                    st.clock(),
                    cfg(seed),
                    Some(mid_edit),
                    &tracker,
                    cancel.clone(),
                )
                .await
                .unwrap();
                folder.wait_scan_current().await.unwrap();

                st.arm(Fault {
                    after,
                    kind,
                    under: None,
                });
                let bytes = |b: &[u8]| StagedContent::Bytes {
                    bytes: b.to_vec(),
                    hash: Hash(*blake3::hash(b).as_bytes()),
                    exec: false,
                    mtime: std::time::UNIX_EPOCH,
                };
                let meta = |id: u64| ApplyMeta {
                    accepted: Some(("outpost-1".into(), id)),
                    bump_counter: true,
                    ..ApplyMeta::default()
                };
                let (c1, c2, r1, r2, d1, d2) = tokio::join!(
                    folder.apply_create(
                        NfcPath::parse("c1.md").unwrap(),
                        bytes(b"NEW:c1"),
                        meta(1)
                    ),
                    folder.apply_create(
                        NfcPath::parse("d/c2.md").unwrap(),
                        bytes(b"NEW:c2"),
                        meta(2)
                    ),
                    folder.apply_replace(
                        NfcPath::parse("e1.md").unwrap(),
                        file_kind(&old_bytes("e1.md")),
                        bytes(b"NEW:e1"),
                        meta(3),
                    ),
                    folder.apply_replace(
                        NfcPath::parse("d/e2.md").unwrap(),
                        file_kind(&old_bytes("d/e2.md")),
                        bytes(b"NEW:e2"),
                        meta(4),
                    ),
                    folder.apply_delete(
                        NfcPath::parse("x1.md").unwrap(),
                        file_kind(&old_bytes("x1.md")),
                        meta(5),
                    ),
                    folder.apply_delete(
                        NfcPath::parse("d/x2.md").unwrap(),
                        file_kind(&old_bytes("d/x2.md")),
                        meta(6),
                    ),
                );
                let _ = (c1, c2, r1, r2, d1, d2);
                let has_died = st.death().is_some();
                st.disarm();
                cancel.cancel();
                let _ = folder.close().await;
                tracker.close();
                tracker.wait().await;

                // Reopen on restarted disk: runs full `recover_intents` + scan.
                let tracker2 = TaskTracker::new();
                let cancel2 = CancellationToken::new();
                let disk2 = st.restart();
                let folder2 = LocalFolder::open(
                    disk2,
                    st.clock(),
                    cfg(seed + 10_000),
                    &tracker2,
                    cancel2.clone(),
                )
                .await
                .unwrap();
                folder2.wait_scan_current().await.unwrap();

                assert_eq!(st.files_with_two_names(), vec![], "{at}");
                assert!(st.tree(Path::new(STAGE), &[]).is_empty(), "{at}");
                let tree = st.tree(Path::new(FOLDER), &[".attn"]);
                // Creates: absent or NEW.
                for (p, want) in [("c1.md", b"NEW:c1".as_slice()), ("d/c2.md", b"NEW:c2")] {
                    assert!(
                        tree.get(p).is_none_or(
                            |i| matches!(i, Item::File { content, .. } if content == want)
                        ),
                        "{p} corrupt, {at}: {:?}",
                        tree.get(p)
                    );
                }
                // Unmodified replace: OLD or NEW (with OLD in trash if NEW).
                match tree.get("e1.md") {
                    Some(Item::File { content, .. }) if *content == old_bytes("e1.md") => {}
                    Some(Item::File { content, .. }) if content == b"NEW:e1" => {
                        let trash = st.tree(Path::new(TRASH), &[]);
                        assert!(
                            trash.values().any(|i| matches!(i, Item::File { content, .. } if *content == old_bytes("e1.md"))),
                            "e1.md old content lost, {at}"
                        );
                    }
                    other => panic!("e1.md unexpected {other:?}, {at}"),
                }
                // Mid-edit replace: person's edit never lost (either at path or conflict copy),
                // or crash happened before the hook fired (OLD at path).
                let has_person = tree.values().any(
                    |i| matches!(i, Item::File { content, .. } if content == b"MIXED PERSON EDIT"),
                );
                let has_old = matches!(
                    tree.get("d/e2.md"),
                    Some(Item::File { content, .. }) if *content == old_bytes("d/e2.md")
                );
                assert!(has_person || has_old, "d/e2.md person edit lost, {at}");
                // Deletes: OLD still there, or gone with OLD in trash.
                for p in ["x1.md", "d/x2.md"] {
                    match tree.get(p) {
                        Some(Item::File { content, .. }) if *content == old_bytes(p) => {}
                        None => {
                            let trash = st.tree(Path::new(TRASH), &[]);
                            assert!(
                                trash.values().any(|i| matches!(i, Item::File { content, .. } if *content == old_bytes(p))),
                                "{p} deleted content lost from trash, {at}"
                            );
                        }
                        other => panic!("{p} unexpected {other:?}, {at}"),
                    }
                }
                cancel2.cancel();
                folder2.close().await.unwrap();
                tracker2.close();
                tracker2.wait().await;
                has_died
            });
            if !has_died {
                break;
            }
        }
    }
}

/// What stops one edit or delete in a group (person edit, folder collision, refused note,
/// failed parent/trash/stage sync, read-only parent, colliding spelling) does not stop the
/// others; and a 60-day-old file deleted in a group keeps a fresh trash mtime across power loss.
#[test]
fn one_edit_or_delete_in_a_group_does_not_stop_the_others() {
    let is_applied = |answer: &Result<_, _>| matches!(answer, Ok(SwapOutcome::Applied { .. }));
    let applied = |answers: &Answers| answers.iter().map(is_applied).collect::<Vec<_>>();
    let setup = async |seed| {
        let rig = Rig::new(&StorageConfig::default(), seed).await;
        rig.st.user_mkdir(Path::new("/folder/d")).unwrap();
        for path in TOGETHER {
            rig.write(&format!("{FOLDER}/{path}"), &old_bytes(path));
        }
        rig
    };
    let fails_under = |st: &Storage, path: &str| {
        st.arm(Fault {
            after: 0,
            kind: FaultKind::Fail,
            under: Some(path.into()),
        });
    };

    // 1. Replace: person edits one file mid-group -> conflict copy; siblings complete.
    block_on(21_600, async {
        let rig = setup(21_600).await;
        let st = rig.st.clone();
        let save = AtCall::new(CrashPoint::BeforeSwap, 1, move || {
            st.user_write(Path::new("/folder/d/b.md"), b"MINE", false)
                .unwrap();
        });
        let answers = rig
            .write_together(replace_items(&TOGETHER), Some(&save))
            .await;
        assert!(matches!(
            answers[1],
            Ok(SwapOutcome::ReplacedWithConflict { .. })
        ));
        assert_eq!(
            [0, 2, 3].map(|i| is_applied(&answers[i])),
            [true, true, true]
        );
        assert!(rig.holds(Path::new(FOLDER), b"MINE"));
        assert!(rig.store.list_intents().await.unwrap().is_empty());
    });

    // 2. Replace: folder takes one path mid-group -> swapped back (`UnexpectedDir`), siblings ok.
    block_on(21_601, async {
        let rig = setup(21_601).await;
        let st = rig.st.clone();
        let take = AtCall::new(CrashPoint::BeforeSwap, 1, move || {
            st.user_remove(Path::new("/folder/d/b.md")).unwrap();
            st.user_mkdir(Path::new("/folder/d/b.md")).unwrap();
            st.user_write(Path::new("/folder/d/b.md/child.md"), b"CHILD", false)
                .unwrap();
        });
        let answers = rig
            .write_together(replace_items(&TOGETHER), Some(&take))
            .await;
        assert!(matches!(answers[1], Ok(SwapOutcome::UnexpectedDir)));
        assert_eq!(
            [0, 2, 3].map(|i| is_applied(&answers[i])),
            [true, true, true]
        );
        assert!(rig.holds(Path::new(FOLDER), b"CHILD"));
        assert!(rig.store.list_intents().await.unwrap().is_empty());
    });

    // 3. Delete: person edits one file mid-group -> put back (`TargetChanged`), siblings deleted.
    block_on(21_602, async {
        let rig = setup(21_602).await;
        let st = rig.st.clone();
        let save = AtCall::new(CrashPoint::BeforeDeleteRename, 1, move || {
            st.user_write(Path::new("/folder/d/b.md"), b"KEEP ME", false)
                .unwrap();
        });
        let answers = rig
            .write_together(delete_items(&TOGETHER), Some(&save))
            .await;
        assert!(matches!(
            answers[1],
            Ok(SwapOutcome::TargetChanged {
                restored_as_conflict: None
            })
        ));
        assert_eq!(
            [0, 2, 3].map(|i| is_applied(&answers[i])),
            [true, true, true]
        );
        assert!(rig.holds(Path::new(FOLDER), b"KEEP ME"));
        assert!(rig.store.list_intents().await.unwrap().is_empty());
    });

    // 4. Refused note in replace & delete groups falls back so siblings succeed.
    for is_delete in [false, true] {
        block_on(21_603 + u64::from(is_delete), async {
            let rig = setup(21_603 + u64::from(is_delete)).await;
            let mut items = if is_delete {
                delete_items(&TOGETHER)
            } else {
                replace_items(&TOGETHER)
            };
            let bad = Some(AgreedStamp {
                term: String::new(),
                counter: 1,
            });
            match &mut items[2] {
                WriteItem::Replace { meta, .. } | WriteItem::Delete { meta, .. } => {
                    meta.agreed = bad;
                }
                WriteItem::Create(_) => unreachable!(),
            }
            let answers = rig.write_together(items, None).await;
            assert_eq!(applied(&answers), [true, true, false, true]);
            assert!(rig.store.list_intents().await.unwrap().is_empty());
        });
    }

    // 5. Failed parent sync (/folder/d) leaves only d/'s intents unsettled; recovery finishes them.
    for is_delete in [false, true] {
        block_on(21_605 + u64::from(is_delete), async {
            let rig = setup(21_605 + u64::from(is_delete)).await;
            let st = rig.st.clone();
            let point = if is_delete {
                CrashPoint::AfterDeleteRenameBeforeDispose
            } else {
                CrashPoint::AfterSwapBeforeDispose
            };
            let fail = AtCall::new(point, TOGETHER.len(), move || fails_under(&st, "/folder/d"));
            let items = if is_delete {
                delete_items(&TOGETHER)
            } else {
                replace_items(&TOGETHER)
            };
            let answers = rig.write_together(items, Some(&fail)).await;
            assert_eq!(applied(&answers), [true, false, false, true]);
            assert_eq!(rig.store.list_intents().await.unwrap().len(), 2);
            rig.st.disarm();
            rig.recover().await.unwrap();
            assert!(rig.store.list_intents().await.unwrap().is_empty());
            for i in 0..TOGETHER.len() {
                assert!(rig.is_accepted(i).await);
            }
        });
    }

    // 6. Failed trash parent sync (/trash/d) after rename leaves only d/'s intents unsettled;
    //    recovery finishes them. (Write #0 under /trash/d is make_dir in prepare_trash_dir;
    //    rename_noreplace checks its source path in stage; #1 is sync_dir(/trash/d).)
    for is_delete in [false, true] {
        block_on(21_607 + u64::from(is_delete), async {
            let rig = setup(21_607 + u64::from(is_delete)).await;
            rig.st.user_mkdir(Path::new("/trash/d")).unwrap();
            let st = rig.st.clone();
            let point = if is_delete {
                CrashPoint::AfterDeleteRenameBeforeDispose
            } else {
                CrashPoint::AfterSwapBeforeDispose
            };
            let fail = AtCall::new(point, TOGETHER.len(), move || {
                st.arm(Fault {
                    after: 1,
                    kind: FaultKind::Fail,
                    under: Some("/trash/d".into()),
                });
            });
            let items = if is_delete {
                delete_items(&TOGETHER)
            } else {
                replace_items(&TOGETHER)
            };
            let answers = rig.write_together(items, Some(&fail)).await;
            assert_eq!(rig.st.fired().failed_writes, 1);
            assert_eq!(applied(&answers), [true, false, false, true]);
            assert_eq!(rig.store.list_intents().await.unwrap().len(), 2);
            rig.st.disarm();
            rig.recover().await.unwrap();
            assert!(rig.store.list_intents().await.unwrap().is_empty());
            for i in 0..TOGETHER.len() {
                assert!(rig.is_accepted(i).await);
            }
        });
    }

    // 7. Read-only parent splits out and runs alone while siblings batch; RO bit is restored.
    block_on(21_609, async {
        let rig = setup(21_609).await;
        rig.st.user_set_mode(Path::new("/folder/d"), 0o555).unwrap();
        let mut items = VecDeque::from(delete_items(&TOGETHER));
        let parts = (IgnoreList::new(vec![]), MachineTag::parse("mac").unwrap());
        let alloc = StageAllocator::new(1);
        let ctx = rig.context(&parts, &alloc, None);
        let clock = rig.st.clock();
        let mut all = Vec::new();
        while !items.is_empty() {
            all.extend(apply_writes(&rig.disk, &clock, &rig.store, &ctx, &mut items).await);
        }
        assert_eq!(applied(&all), [true; 4]);
        let mode = rig.disk.lstat(Path::new("/folder/d")).await.unwrap().mode;
        assert_eq!(mode & 0o200, 0, "read-only bit was not restored");
    });

    // 8. A 60-day-old file deleted in a group keeps a fresh trash mtime across power loss so
    //    `prune_trash` (30-day retention) does not immediately delete it.
    block_on(21_610, async {
        let rig = setup(21_610).await;
        let old_time = rig.st.clock().now() - Duration::from_secs(60 * 86_400);
        for path in TOGETHER {
            rig.disk
                .set_mtime(Path::new(&format!("{FOLDER}/{path}")), old_time)
                .await
                .unwrap();
            rig.disk
                .open(Path::new(&format!("{FOLDER}/{path}")))
                .await
                .unwrap()
                .sync()
                .await
                .unwrap();
        }
        let answers = rig.write_together(delete_items(&TOGETHER), None).await;
        assert_eq!(applied(&answers), [true; 4]);
        // Simulate sudden power loss right after completion.
        rig.st.arm(Fault {
            after: 0,
            kind: FaultKind::CrashBefore {
                lose_unsynced: true,
            },
            under: None,
        });
        let _ = rig.disk.make_dir(Path::new("/probe")).await;
        rig.st.disarm();
        let rig = rig.restart().await;
        let pruned = prune_trash(
            &rig.disk,
            Path::new(TRASH),
            rig.st.clock().now(),
            Duration::from_secs(30 * 86_400),
            &NEVER,
        )
        .await
        .unwrap();
        assert_eq!(
            pruned, 0,
            "freshly trashed files were pruned after power loss"
        );
        for path in TOGETHER {
            assert!(rig.holds(Path::new(TRASH), &old_bytes(path)));
        }
    });

    // 9. A sibling trash subdirectory created unsynced concurrently (e.g. by another folder
    //    sharing `trash_dir`) between preparing two items in the same group is still synced in
    //    its parent before completion, so neither trashed file vanishes on power loss.
    for step in 0..20u64 {
        block_on(21_611 + step, async {
            let cfg = StorageConfig {
                max_latency_us: 200,
                ..StorageConfig::default()
            };
            let rig = Rig::new(&cfg, 21_611 + step).await;
            rig.st.user_mkdir(Path::new("/folder/a/x")).unwrap();
            rig.st.user_mkdir(Path::new("/folder/a/y")).unwrap();
            rig.st.user_mkdir(Path::new("/trash/a")).unwrap();
            let paths = ["a/x/f1.md", "a/y/f2.md"];
            for path in paths {
                rig.write(&format!("{FOLDER}/{path}"), &old_bytes(path));
            }
            let disk = rig.disk.clone();
            let clock = rig.st.clock();
            let delay = Duration::from_micros(step * 200);
            // Sweep concurrent unsynced `make_dir("/trash/a/y")` across the batch window so it
            // lands between preparing `a/x` and `a/y` on a shared trash root.
            let (answers, _) =
                tokio::join!(rig.write_together(delete_items(&paths), None), async {
                    clock.sleep_until(clock.instant() + delay).await;
                    let _ = disk.make_dir(Path::new("/trash/a/y")).await;
                });
            assert_eq!(applied(&answers), [true, true]);
            // Power loss immediately after completion: both trashed files must survive.
            rig.st.arm(Fault {
                after: 0,
                kind: FaultKind::CrashBefore {
                    lose_unsynced: true,
                },
                under: None,
            });
            let _ = rig.disk.make_dir(Path::new("/probe")).await;
            rig.st.disarm();
            let rig = rig.restart().await;
            for path in paths {
                assert!(
                    rig.holds(Path::new(TRASH), &old_bytes(path)),
                    "step {step}: trashed {path} vanished on power loss"
                );
            }
        });
    }

    // 10. Folder items are rejected by `apply_writes` with `InvalidArgument`.
    block_on(21_640, async {
        let rig = setup(21_640).await;
        let answers = rig
            .write_together(
                vec![WriteItem::Delete {
                    path: NfcPath::parse("d").unwrap(),
                    expected: EntryKind::Folder,
                    meta: ApplyMeta::default(),
                }],
                None,
            )
            .await;
        assert!(matches!(
            answers.as_slice(),
            [Err(SwapError::InvalidArgument(_))]
        ));
    });
}
