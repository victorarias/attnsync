#![expect(
    clippy::disallowed_methods,
    reason = "real-disk swap integration tests use tokio::test, RealClock, and real OS syscalls"
)]

use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::process::Command;
use std::time::{Duration, UNIX_EPOCH};

use attnsync_clock::{Clock, RealClock};
use attnsync_disk::{
    ApplyMeta, DEFAULT_TRASH_MAX_AGE, Disk, IgnoreList, IgnoreRule, RealDisk, ScanOptions,
    StageAllocator, StageWriter, StagedContent, SwapContext, SwapOutcome, apply_create,
    apply_create_dir, apply_delete, apply_delete_dir, apply_rename_case, apply_replace,
    prune_trash, recover_intents, scan_full,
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
