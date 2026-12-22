#![expect(
    clippy::disallowed_methods,
    clippy::disallowed_types,
    reason = "real-disk swap integration tests use tokio::test, RealClock, and real OS syscalls"
)]

use std::os::unix::fs::{FileExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{Duration, UNIX_EPOCH};

use attnsync_clock::{Clock, RealClock};
use attnsync_disk::{
    ApplyMeta, CrashPoint, DEFAULT_TRASH_MAX_AGE, Disk, IgnoreList, IgnoreRule, RealDisk,
    ScanOptions, StageAllocator, StageWriter, StagedContent, SwapContext, SwapHook, SwapOutcome,
    apply_create, apply_create_dir, apply_delete, apply_delete_dir, apply_rename_case,
    apply_replace, fallback_trash_dir, prune_folder_trash, prune_trash, recover_intents, scan_full,
};
use attnsync_kernel::MachineTag;
use attnsync_store::{
    AgreedStamp, AgreedTermMode, DbBackend, EntryKind, Hash, IntentOp, NewIntent, NfcPath, Role,
    Store,
};
use tempfile::TempDir;
use tokio_util::sync::CancellationToken;

fn temp_root() -> (TempDir, PathBuf) {
    let tmp = TempDir::new().unwrap();
    let canon = std::fs::canonicalize(tmp.path()).unwrap();
    (tmp, canon)
}

fn blake3_hash(bytes: &[u8]) -> Hash {
    Hash(*blake3::hash(bytes).as_bytes())
}

#[tokio::test]
async fn real_disk_swap_trash_ro_parent_fifo_and_non_utf8_symlink_recovery() {
    let (_tmp, base) = temp_root();
    let root = base.join("folder");
    let attn_dir = root.join(".attn");
    let stage_dir = attn_dir.join("stage");
    let marker = attn_dir.join("marker");
    let trash_dir = base.join("trash");
    let db_path = base.join("index.sqlite");

    std::fs::create_dir_all(&stage_dir).unwrap();
    std::fs::create_dir_all(&trash_dir).unwrap();
    std::fs::write(&marker, b"marker").unwrap();

    let disk = RealDisk::new();
    let clock = RealClock;
    let beh = disk.fs_behavior(&attn_dir).await.unwrap();
    let ignores = IgnoreList::new(vec![IgnoreRule::new(".DS_Store", true)]);
    let machine = MachineTag::parse("host").unwrap();
    let alloc = StageAllocator::new();
    let cancel = CancellationToken::new();

    let store = Store::open(&db_path, DbBackend::Native, Role::Outpost, cancel.clone())
        .await
        .unwrap();
    store
        .switch_agreed_term("T1".into(), 0, AgreedTermMode::DiscardRows)
        .await
        .unwrap();

    let ctx = SwapContext {
        root: &root,
        stage_dir: &stage_dir,
        marker_abs: &marker,
        trash_dir: &trash_dir,
        fs_behavior: beh,
        ignores: &ignores,
        machine: &machine,
        stage_alloc: &alloc,
        accepted_keep_last: 16,
        hook: None,
    };

    // 1. Create dir + RO parent + streaming StageWriter + apply_create.
    apply_create_dir(
        &disk,
        &clock,
        &store,
        &ctx,
        NfcPath::parse("ro").unwrap(),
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
    std::fs::set_permissions(root.join("ro"), std::fs::Permissions::from_mode(0o555)).unwrap();

    let old_mtime = UNIX_EPOCH + Duration::from_secs(1_700_000_000);
    let mut w = StageWriter::begin(disk.clone(), stage_dir.clone(), &alloc, 11)
        .await
        .unwrap();
    w.write_chunk(b"hello ").await.unwrap();
    w.write_chunk(b"world").await.unwrap();
    let staged = w
        .finish(blake3_hash(b"hello world"), true, old_mtime)
        .await
        .unwrap();
    let r_create = apply_create(
        &disk,
        &clock,
        &store,
        &ctx,
        NfcPath::parse("ro/a.txt").unwrap(),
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
    assert!(matches!(r_create, SwapOutcome::Applied { .. }));
    assert!(
        !disk.lstat(&root.join("ro")).await.unwrap().owner_writable,
        "RO parent must be restored after apply_create"
    );

    // 2. Replace with matching expected moves old version to trash with fresh mtime.
    let r_rep = apply_replace(
        &disk,
        &clock,
        &store,
        &ctx,
        NfcPath::parse("ro/a.txt").unwrap(),
        Some(EntryKind::File {
            hash: blake3_hash(b"hello world"),
            exec: true,
        }),
        StagedContent::Bytes {
            bytes: b"v2".to_vec(),
            hash: blake3_hash(b"v2"),
            exec: false,
            mtime: old_mtime,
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
    assert!(matches!(r_rep, SwapOutcome::Applied { .. }));
    assert_eq!(std::fs::read(root.join("ro/a.txt")).unwrap(), b"v2");
    assert_eq!(
        std::fs::read(trash_dir.join("ro/a.txt")).unwrap(),
        b"hello world"
    );
    assert!(
        !disk.lstat(&root.join("ro")).await.unwrap().owner_writable,
        "RO parent must be restored after apply_replace"
    );

    // 3. Case-only rename inside RO parent works on both ext4/btrfs and APFS.
    let r_ren = apply_rename_case(
        &disk,
        &clock,
        &store,
        &ctx,
        NfcPath::parse("ro/a.txt").unwrap(),
        NfcPath::parse("ro/A.TXT").unwrap(),
        None,
        ApplyMeta {
            agreed: Some(AgreedStamp {
                term: "T1".into(),
                counter: 4,
            }),
            accepted: None,
            bump_counter: true,
        },
    )
    .await
    .unwrap();
    assert!(matches!(r_ren, SwapOutcome::Applied { .. }));
    assert!(
        !disk.lstat(&root.join("ro")).await.unwrap().owner_writable,
        "RO parent must be restored after apply_rename_case"
    );

    // 4. Real FIFO at target MUST NOT block or wedge `apply_replace`,
    //    `apply_delete`, or `recover_intents`!
    let fifo_path = root.join("pipe.txt");
    let status = Command::new("mkfifo")
        .arg(&fifo_path)
        .status()
        .expect("run mkfifo");
    assert!(status.success(), "mkfifo failed: {status}");

    // 4a. `apply_delete` on a FIFO puts it back untouched (`TargetChanged`).
    let r_del_fifo = apply_delete(
        &disk,
        &clock,
        &store,
        &ctx,
        NfcPath::parse("pipe.txt").unwrap(),
        EntryKind::File {
            hash: blake3_hash(b"expected-regular"),
            exec: false,
        },
        ApplyMeta::default(),
    )
    .await
    .unwrap();
    assert_eq!(
        r_del_fifo,
        SwapOutcome::TargetChanged {
            restored_as_conflict: None
        }
    );
    assert!(std::fs::symlink_metadata(&fifo_path).is_ok());

    // 4b. `apply_replace` displacing a FIFO places it at a conflict path
    //     without blocking and installs the new file cleanly.
    let r_rep_fifo = apply_replace(
        &disk,
        &clock,
        &store,
        &ctx,
        NfcPath::parse("pipe.txt").unwrap(),
        Some(EntryKind::File {
            hash: blake3_hash(b"expected-regular"),
            exec: false,
        }),
        StagedContent::Bytes {
            bytes: b"after-fifo".to_vec(),
            hash: blake3_hash(b"after-fifo"),
            exec: false,
            mtime: old_mtime,
        },
        ApplyMeta::default(),
    )
    .await
    .unwrap();
    assert!(matches!(
        r_rep_fifo,
        SwapOutcome::ReplacedWithConflict {
            conflict_row: None,
            ..
        }
    ));
    assert_eq!(std::fs::read(&fifo_path).unwrap(), b"after-fifo");

    // 4c. Simulated crash recovery with a real FIFO sitting in stage MUST
    //     complete without wedging!
    let stage_fifo_name = "stage-fifo-crash";
    let stage_fifo_abs = stage_dir.join(stage_fifo_name);
    let status2 = Command::new("mkfifo")
        .arg(&stage_fifo_abs)
        .status()
        .expect("run mkfifo");
    assert!(status2.success());
    let target_fifo_abs = root.join("after-crash-fifo.txt");
    std::fs::write(&target_fifo_abs, b"new-body").unwrap();
    let target_meta = disk.lstat(&target_fifo_abs).await.unwrap();
    store
        .insert_intent(NewIntent {
            op: IntentOp::Replace,
            path: NfcPath::parse("after-crash-fifo.txt").unwrap(),
            to_path: None,
            stage_path: stage_fifo_name.into(),
            stage_inode: target_meta.inode,
            expected: Some(EntryKind::File {
                hash: blake3_hash(b"old-regular"),
                exec: false,
            }),
            new_entry: Some(EntryKind::File {
                hash: blake3_hash(b"new-body"),
                exec: false,
            }),
            parent_was_ro: false,
            target_was_ro: false,
            agreed_stamp: None,
            agreed_from: None,
            accepted: None,
            bump_counter: true,
        })
        .await
        .unwrap();
    let rec = recover_intents(&disk, &clock, &store, &ctx).await.unwrap();
    assert_eq!(rec.intents_completed, 1);
    assert!(store.list_intents().await.unwrap().is_empty());

    // 5. On Linux, a symlink with a non-UTF-8 target displaced by `apply_replace`
    //    or `apply_delete` MUST NOT wedge or lose the symlink!
    #[cfg(target_os = "linux")]
    {
        use std::ffi::OsStr;
        use std::os::unix::ffi::OsStrExt;
        let bad_target = OsStr::from_bytes(b"bad\xfftarget");
        let link_path = root.join("badlink");
        std::os::unix::fs::symlink(bad_target, &link_path).unwrap();

        let r_del_bad = apply_delete(
            &disk,
            &clock,
            &store,
            &ctx,
            NfcPath::parse("badlink").unwrap(),
            EntryKind::Symlink {
                target: "good".into(),
            },
            ApplyMeta::default(),
        )
        .await
        .unwrap();
        assert_eq!(
            r_del_bad,
            SwapOutcome::TargetChanged {
                restored_as_conflict: None
            }
        );
        assert_eq!(
            std::fs::read_link(&link_path).unwrap().as_os_str(),
            bad_target
        );

        let r_rep_bad = apply_replace(
            &disk,
            &clock,
            &store,
            &ctx,
            NfcPath::parse("badlink").unwrap(),
            Some(EntryKind::Symlink {
                target: "good".into(),
            }),
            StagedContent::Bytes {
                bytes: b"replaced-badlink".to_vec(),
                hash: blake3_hash(b"replaced-badlink"),
                exec: false,
                mtime: old_mtime,
            },
            ApplyMeta::default(),
        )
        .await
        .unwrap();
        assert!(matches!(
            r_rep_bad,
            SwapOutcome::ReplacedWithConflict {
                conflict_row: None,
                ..
            }
        ));
        assert_eq!(std::fs::read(&link_path).unwrap(), b"replaced-badlink");
    }

    // 6. Delete dir with `(?d)` junk + prune trash after 31 days + full scan.
    std::fs::create_dir(root.join("junkdir")).unwrap();
    std::fs::write(root.join("junkdir/.DS_Store"), b"j").unwrap();
    let r_dd = apply_delete_dir(
        &disk,
        &clock,
        &store,
        &ctx,
        NfcPath::parse("junkdir").unwrap(),
        ApplyMeta::default(),
    )
    .await
    .unwrap();
    assert!(matches!(r_dd, SwapOutcome::Applied { .. }));
    assert!(!root.join("junkdir").exists());

    let pruned = prune_trash(
        &disk,
        &trash_dir,
        clock.now() + Duration::from_secs(31 * 24 * 3600),
        DEFAULT_TRASH_MAX_AGE,
    )
    .await
    .unwrap();
    assert_eq!(pruned, 1);

    let scan_opts = ScanOptions {
        root: &root,
        marker_abs: &marker,
        fs_behavior: beh,
        ignores: &ignores,
        cancel: &cancel,
    };
    scan_full(&disk, &clock, &store, &scan_opts).await.unwrap();
    store.close().await.unwrap();

    // Restore `ro` writable so TempDir cleans up cleanly.
    std::fs::set_permissions(root.join("ro"), std::fs::Permissions::from_mode(0o755)).unwrap();
}

#[tokio::test]
async fn real_disk_swapback_user_child_held_fd_and_cross_fs_fallback_trash() {
    let (_tmp, base) = temp_root();
    let root = base.join("folder");
    let attn_dir = root.join(".attn");
    let stage_dir = attn_dir.join("stage");
    let marker = attn_dir.join("marker");
    let db_path = base.join("index.sqlite");
    std::fs::create_dir_all(&stage_dir).unwrap();
    std::fs::write(&marker, b"marker").unwrap();

    // On Linux, `/dev/shm` is a distinct tmpfs filesystem (`EXDEV` on rename),
    // exercising the `<root>/.attn/trash` fallback + held-fd preservation!
    // On macOS/other hosts, fall back to a same-FS trash dir so the held-fd and
    // swap-back assertions still run everywhere.
    let (_shm_tmp, trash_dir, is_cross_fs) = if Path::new("/dev/shm").is_dir() {
        let t = TempDir::new_in("/dev/shm").unwrap();
        let p = std::fs::canonicalize(t.path()).unwrap().join("trash");
        (Some(t), p, true)
    } else {
        (None, base.join("trash"), false)
    };

    let disk = RealDisk::new();
    let clock = RealClock;
    let beh = disk.fs_behavior(&attn_dir).await.unwrap();
    let ignores = IgnoreList::new(vec![IgnoreRule::new(".DS_Store", true)]);
    let machine = MachineTag::parse("host").unwrap();
    let alloc = StageAllocator::new();
    let store = Store::open(
        &db_path,
        DbBackend::Native,
        Role::Home,
        CancellationToken::new(),
    )
    .await
    .unwrap();

    // 1. Finding A on real disk: user writes child into engine's folder during
    //    unexpected-dir swap-back window -> BOTH `keep.txt` AND `new.txt` survive!
    let doc = root.join("doc.md");
    std::fs::write(&doc, b"OLD").unwrap();
    struct RealSwapBackHook(PathBuf);
    impl SwapHook for RealSwapBackHook {
        fn on_point(
            &self,
            point: CrashPoint,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + '_>> {
            match point {
                CrashPoint::BeforeSwap => {
                    std::fs::remove_file(&self.0).unwrap();
                    std::fs::create_dir(&self.0).unwrap();
                    std::fs::write(self.0.join("keep.txt"), b"KEEP-REAL").unwrap();
                }
                CrashPoint::AfterSwapBeforeSwapBack => {
                    std::fs::write(self.0.join("new.txt"), b"USER-NEW-REAL").unwrap();
                }
                _ => {}
            }
            Box::pin(async {})
        }
    }
    let hook = RealSwapBackHook(doc.clone());
    let ctx_hook = SwapContext {
        root: &root,
        stage_dir: &stage_dir,
        marker_abs: &marker,
        trash_dir: &trash_dir,
        fs_behavior: beh,
        ignores: &ignores,
        machine: &machine,
        stage_alloc: &alloc,
        accepted_keep_last: 16,
        hook: Some(&hook),
    };
    let r = apply_replace(
        &disk,
        &clock,
        &store,
        &ctx_hook,
        NfcPath::parse("doc.md").unwrap(),
        Some(EntryKind::File {
            hash: blake3_hash(b"OLD"),
            exec: false,
        }),
        StagedContent::Folder,
        ApplyMeta::default(),
    )
    .await
    .unwrap();
    assert_eq!(r, SwapOutcome::UnexpectedDir);
    assert_eq!(std::fs::read(doc.join("keep.txt")).unwrap(), b"KEEP-REAL");
    let has_new_child = std::fs::read_dir(&root)
        .unwrap()
        .flatten()
        .filter(|e| {
            e.file_name()
                .to_string_lossy()
                .starts_with("doc.sync-conflict-")
        })
        .any(|e| std::fs::read(e.path().join("new.txt")).ok().as_deref() == Some(b"USER-NEW-REAL"));
    assert!(
        has_new_child,
        "USER-NEW-REAL must be preserved in a conflict folder!"
    );

    // 2. Finding H on real disk: held open write fd + cross-FS trash (`EXDEV`)
    //    renames original inode into `<root>/.attn/trash`, so subsequent writes
    //    through the held fd land directly in the trashed file!
    let held_path = root.join("held.txt");
    std::fs::write(&held_path, b"BEFORE-APPLY").unwrap();
    let held_fd = std::fs::OpenOptions::new()
        .write(true)
        .open(&held_path)
        .unwrap();
    let ctx = SwapContext {
        hook: None,
        ..ctx_hook
    };
    let r2 = apply_replace(
        &disk,
        &clock,
        &store,
        &ctx,
        NfcPath::parse("held.txt").unwrap(),
        Some(EntryKind::File {
            hash: blake3_hash(b"BEFORE-APPLY"),
            exec: false,
        }),
        StagedContent::Bytes {
            bytes: b"REMOTE-REPLACED".to_vec(),
            hash: blake3_hash(b"REMOTE-REPLACED"),
            exec: false,
            mtime: clock.now(),
        },
        ApplyMeta::default(),
    )
    .await
    .unwrap();
    assert!(matches!(r2, SwapOutcome::Applied { .. }));
    held_fd.set_len(0).unwrap();
    held_fd.write_all_at(b"HELD-FD-AFTER-APPLY", 0).unwrap();
    drop(held_fd);

    let expected_trashed = if is_cross_fs {
        fallback_trash_dir(&root).join("held.txt")
    } else {
        trash_dir.join("held.txt")
    };
    assert_eq!(
        std::fs::read(&expected_trashed).unwrap(),
        b"HELD-FD-AFTER-APPLY",
        "rename-only trash (+ .attn/trash fallback on EXDEV) must preserve held-fd writes!"
    );
    let pruned = prune_folder_trash(
        &disk,
        &trash_dir,
        &root,
        clock.now() + Duration::from_secs(31 * 24 * 3600),
        DEFAULT_TRASH_MAX_AGE,
    )
    .await
    .unwrap();
    assert_eq!(pruned, 1);

    store.close().await.unwrap();
}
