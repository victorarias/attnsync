//! What [`recover_intents`] promises for states a crash can leave: an op is
//! accepted only if it happened, what the user wrote stays in the folder, and
//! no state of the trash directory keeps a folder from opening.

use std::future::Future;
use std::path::Path;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};

use attnsync_clock::Clock;
use attnsync_disk::{
    ApplyMeta, CrashPoint, Disk, FsBehavior, IgnoreList, RecoveryReport, StageAllocator,
    StagedContent, SwapContext, SwapError, SwapHook, SwapOutcome, apply_replace,
    fallback_trash_dir, recover_intents,
};
use attnsync_kernel::MachineTag;
use attnsync_sim::{Item, MemDisk, Storage, StorageConfig, block_on};
use attnsync_store::{
    AgreedStamp, AgreedTermMode, EntryKind, Hash, IntentOp, NewIntent, NfcPath, Role, Store,
};
use tokio_util::sync::CancellationToken;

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

/// One folder, with a replace of `doc.md` (OLD to NEW) noted as pending.
struct Rig {
    st: Storage,
    disk: MemDisk,
    store: Store,
    beh: FsBehavior,
}

impl Rig {
    async fn with_pending_replace(seed: u64) -> Self {
        let st = Storage::new(&StorageConfig::default(), seed);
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
        store
            .insert_intent(NewIntent {
                op: IntentOp::Replace,
                path: NfcPath::parse("doc.md").unwrap(),
                to_path: None,
                agreed_from: None,
                stage_path: "stage-1".into(),
                stage_inode: 9_999,
                parent_was_ro: false,
                target_was_ro: false,
                expected: Some(file_kind(b"OLD")),
                new_entry: Some(file_kind(b"NEW")),
                agreed_stamp: Some(AgreedStamp {
                    term: "T1".into(),
                    counter: 3,
                }),
                accepted: Some(("outpost-1".into(), 55)),
                bump_counter: true,
            })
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

    async fn recover(&self) -> Result<RecoveryReport, SwapError> {
        let ctx = SwapContext {
            root: Path::new(FOLDER),
            stage_dir: Path::new(STAGE),
            marker_abs: Path::new(MARKER),
            trash_dir: Path::new(TRASH),
            fs_behavior: self.beh,
            ignores: &IgnoreList::new(vec![]),
            machine: &MachineTag::parse("mac").unwrap(),
            stage_alloc: &StageAllocator::new(),
            accepted_keep_last: 16,
            hook: None,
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
                stage_alloc: &StageAllocator::new(),
                accepted_keep_last: 16,
                hook: Some(&hook),
            };
            let clock = rig.st.clock();
            let outcome = apply_replace(
                &rig.disk,
                &clock,
                &rig.store,
                &ctx,
                NfcPath::parse("doc.md").unwrap(),
                Some(file_kind(b"OLD")),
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
