//! The in-memory disk's fault model, stated from outside: what survives a
//! crash and a power loss. Every proof the simulation gives rests on it.

use std::collections::BTreeSet;
use std::io;
use std::path::{Path, PathBuf};

use attnsync_clock::Clock;
use attnsync_disk::{
    Disk, DiskFile, FileType, Watch, WatchEvent, is_swap_unsupported, is_symlink_error,
};
use attnsync_sim::{Fault, FaultKind, Item, MemDisk, Storage, StorageConfig, Tree, block_on};
use proptest::prelude::*;

const PATHS: [&str; 5] = ["/f/a", "/f/b", "/f/d", "/f/d/a", "/f/d/b"];

#[derive(Clone, Debug)]
enum Op {
    Create(usize),
    Write(usize, Vec<u8>),
    Truncate(usize, u64),
    MakeDir(usize),
    Rename(usize, usize),
    Swap(usize, usize),
    Remove(usize),
    RemoveDir(usize),
    Symlink(usize),
    SetExec(usize, bool),
    SyncFile(usize),
    SyncDir(usize),
}

fn op() -> impl Strategy<Value = Op> {
    let p = || 0..PATHS.len();
    prop_oneof![
        p().prop_map(Op::Create),
        (p(), prop::collection::vec(any::<u8>(), 0..8)).prop_map(|(p, b)| Op::Write(p, b)),
        (p(), 0..6u64).prop_map(|(p, n)| Op::Truncate(p, n)),
        p().prop_map(Op::MakeDir),
        (p(), p()).prop_map(|(a, b)| Op::Rename(a, b)),
        (p(), p()).prop_map(|(a, b)| Op::Swap(a, b)),
        p().prop_map(Op::Remove),
        p().prop_map(Op::RemoveDir),
        p().prop_map(Op::Symlink),
        (p(), any::<bool>()).prop_map(|(p, e)| Op::SetExec(p, e)),
        p().prop_map(Op::SyncFile),
        p().prop_map(Op::SyncDir),
    ]
}

fn path(i: usize) -> &'static Path {
    Path::new(PATHS[i])
}

/// Applies an op; most fail on some states, which is fine.
async fn apply(disk: &MemDisk, op: &Op) -> io::Result<()> {
    match op {
        Op::Create(p) => disk.create_new(path(*p)).await.map(drop),
        Op::Write(p, b) => disk.open_rw(path(*p)).await?.write_at(0, b).await,
        Op::Truncate(p, n) => disk.open_rw(path(*p)).await?.set_len(*n).await,
        Op::MakeDir(p) => disk.make_dir(path(*p)).await,
        Op::Rename(a, b) => disk.rename_noreplace(path(*a), path(*b)).await,
        Op::Swap(a, b) => disk.swap(path(*a), path(*b)).await,
        Op::Remove(p) => disk.remove_file(path(*p)).await,
        Op::RemoveDir(p) => disk.remove_empty_dir(path(*p)).await,
        Op::Symlink(p) => disk.make_symlink(Path::new("target"), path(*p)).await,
        Op::SetExec(p, e) => {
            // A folder without x bits would hide what is in it from the test.
            if disk.lstat(path(*p)).await?.file_type == FileType::Dir {
                return Ok(());
            }
            let mode = if *e { 0o755 } else { 0o644 };
            disk.set_mode(path(*p), mode).await
        }
        Op::SyncFile(p) => disk.open(path(*p)).await?.sync().await,
        Op::SyncDir(p) => disk.sync_dir(path(*p)).await,
    }
}

/// Syncs every file and folder under /f, and /f itself.
async fn sync_all(disk: &MemDisk) {
    let mut dirs = vec![PathBuf::from("/f")];
    while let Some(dir) = dirs.pop() {
        for e in disk.read_dir(&dir).await.unwrap() {
            let p = dir.join(&e.name);
            match e.file_type {
                FileType::Dir => dirs.push(p),
                FileType::File => disk.open(&p).await.unwrap().sync().await.unwrap(),
                FileType::Symlink => {}
            }
        }
        disk.sync_dir(&dir).await.unwrap();
    }
}

fn fresh(cfg: &StorageConfig) -> (Storage, MemDisk) {
    let storage = Storage::new(cfg, 0);
    storage.user_mkdir(Path::new("/f")).unwrap();
    let disk = storage.disk();
    (storage, disk)
}

/// Crashes the machine at its next write.
async fn crash(storage: &Storage, disk: &MemDisk, lose_unsynced: bool) {
    storage.arm(Fault {
        after: 0,
        kind: FaultKind::CrashBefore { lose_unsynced },
        under: None,
    });
    assert!(disk.sync_dir(Path::new("/f")).await.is_err());
    assert!(storage.death().is_some());
}

fn tree(storage: &Storage) -> Tree {
    storage.tree(Path::new("/f"), &[])
}

proptest! {
    #[test]
    fn what_is_synced_survives_a_power_loss(ops in prop::collection::vec(op(), 0..40)) {
        block_on(0, async {
            let (storage, disk) = fresh(&StorageConfig::default());
            for op in &ops {
                let _ = apply(&disk, op).await;
            }
            sync_all(&disk).await;
            let before = tree(&storage);
            crash(&storage, &disk, true).await;
            assert_eq!(tree(&storage), before);
        });
    }

    #[test]
    fn what_is_not_synced_is_gone_after_a_power_loss(
        first in prop::collection::vec(op(), 0..30),
        then in prop::collection::vec(op(), 0..30),
    ) {
        block_on(0, async {
            let (storage, disk) = fresh(&StorageConfig::default());
            for op in &first {
                let _ = apply(&disk, op).await;
            }
            sync_all(&disk).await;
            let synced = tree(&storage);
            for op in then.iter().filter(|op| !matches!(op, Op::SyncFile(_) | Op::SyncDir(_))) {
                let _ = apply(&disk, op).await;
            }
            crash(&storage, &disk, true).await;
            assert_eq!(tree(&storage), synced);
        });
    }

    #[test]
    fn a_crash_without_power_loss_keeps_every_write(ops in prop::collection::vec(op(), 0..40)) {
        block_on(0, async {
            let (storage, disk) = fresh(&StorageConfig::default());
            for op in &ops {
                let _ = apply(&disk, op).await;
            }
            let before = tree(&storage);
            crash(&storage, &disk, false).await;
            assert_eq!(tree(&storage), before);
            // The life is over: its handle fails, the next one works.
            assert!(disk.lstat(Path::new("/f")).await.is_err());
            assert!(storage.restart().lstat(Path::new("/f")).await.is_ok());
        });
    }

    #[test]
    fn a_torn_write_keeps_a_prefix_of_its_bytes(
        old in prop::collection::vec(any::<u8>(), 0..16),
        new in prop::collection::vec(any::<u8>(), 1..16),
        lose_unsynced in any::<bool>(),
        seed in any::<u64>(),
    ) {
        block_on(seed, async {
            let storage = Storage::new(&StorageConfig::default(), seed);
            let p = Path::new("/f/x");
            storage.user_write(p, &old, false).unwrap();
            let disk = storage.disk();
            let mut file = disk.open_rw(p).await.unwrap();
            storage.arm(Fault { after: 0, kind: FaultKind::Torn { lose_unsynced }, under: None });
            assert!(file.write_at(0, &new).await.is_err());
            let Some(Item::File { content, .. }) = tree(&storage).get("x").cloned() else { panic!("x is gone") };
            let kept = (0..new.len()).find(|&k| {
                let mut expect = old.clone();
                if expect.len() < k {
                    expect.resize(k, 0);
                }
                expect[..k].copy_from_slice(&new[..k]);
                expect == content
            });
            assert!(kept.is_some(), "{content:?} is not {old:?} overwritten by a strict prefix of {new:?}");
        });
    }
}

#[test]
fn a_folder_cannot_move_into_itself_under_another_case() {
    block_on(0, async {
        let (storage, disk) = fresh(&StorageConfig {
            case_insensitive: true,
            ..StorageConfig::default()
        });
        disk.make_dir(Path::new("/f/d")).await.unwrap();
        let err = disk
            .rename_noreplace(Path::new("/f/d"), Path::new("/f/D/sub"))
            .await
            .err()
            .unwrap();
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
        assert!(tree(&storage).contains_key("d"));
    });
}

#[test]
fn names_that_differ_only_by_case_collide_on_a_case_insensitive_disk() {
    block_on(0, async {
        let (_storage, disk) = fresh(&StorageConfig {
            case_insensitive: true,
            ..StorageConfig::default()
        });
        disk.create_new(Path::new("/f/Notes.md")).await.unwrap();
        let err = disk
            .create_new(Path::new("/f/NOTES.md"))
            .await
            .err()
            .unwrap();
        assert_eq!(err.kind(), io::ErrorKind::AlreadyExists);
        assert!(disk.lstat(Path::new("/f/notes.MD")).await.is_ok());
        let names: Vec<_> = disk
            .read_dir(Path::new("/f"))
            .await
            .unwrap()
            .into_iter()
            .map(|e| e.name)
            .collect();
        assert_eq!(names, ["Notes.md"]);
    });
}

#[test]
fn a_rename_to_the_second_filesystem_fails() {
    block_on(0, async {
        let cfg = StorageConfig {
            second_fs: Some(PathBuf::from("/trash")),
            ..StorageConfig::default()
        };
        let (_storage, disk) = fresh(&cfg);
        disk.create_new(Path::new("/f/a")).await.unwrap();
        let err = disk
            .rename_noreplace(Path::new("/f/a"), Path::new("/trash/a"))
            .await
            .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::CrossesDevices);
        disk.create_new(Path::new("/trash/b")).await.unwrap();
        assert_ne!(
            disk.lstat(Path::new("/f/a")).await.unwrap().device,
            disk.lstat(Path::new("/trash/b")).await.unwrap().device
        );
    });
}

#[test]
fn no_path_goes_through_a_symlink() {
    block_on(0, async {
        let (_storage, disk) = fresh(&StorageConfig::default());
        disk.make_dir(Path::new("/f/real")).await.unwrap();
        disk.make_symlink(Path::new("/f/real"), Path::new("/f/link"))
            .await
            .unwrap();
        assert!(is_symlink_error(
            &disk.create_new(Path::new("/f/link/x")).await.err().unwrap()
        ));
        assert!(is_symlink_error(
            &disk.open(Path::new("/f/link")).await.err().unwrap()
        ));
    });
}

#[test]
fn normalization_insensitive_disk_collides_nfc_and_nfd_and_preserves_spelling() {
    block_on(0, async {
        let (_storage, disk) = fresh(&StorageConfig {
            normalization_insensitive: true,
            ..StorageConfig::default()
        });
        let nfd = Path::new("/f/cafe\u{0301}.md");
        let nfc = Path::new("/f/caf\u{00e9}.md");
        disk.create_new(nfd).await.unwrap();
        let err = disk.create_new(nfc).await.err().unwrap();
        assert_eq!(err.kind(), io::ErrorKind::AlreadyExists);
        assert_eq!(disk.exact_name(nfc).await.unwrap(), "cafe\u{0301}.md");
        assert!(disk.lstat(nfc).await.is_ok());

        // Normalization-only rename updates spelling in place.
        disk.rename_case(nfd, nfc).await.unwrap();
        assert_eq!(disk.exact_name(nfc).await.unwrap(), "caf\u{00e9}.md");
        let beh = disk.fs_behavior(Path::new("/f")).await.unwrap();
        assert!(beh.case_sensitive);
        assert!(!beh.normalization_sensitive);
    });
}

#[test]
fn case_only_rename_works_on_case_insensitive_disk() {
    block_on(0, async {
        let (_storage, disk) = fresh(&StorageConfig {
            case_insensitive: true,
            ..StorageConfig::default()
        });
        let lower = Path::new("/f/notes.md");
        let upper = Path::new("/f/Notes.md");
        disk.create_new(lower).await.unwrap();
        let ino = disk.lstat(lower).await.unwrap().inode;

        disk.rename_case(lower, upper).await.unwrap();
        assert_eq!(disk.lstat(upper).await.unwrap().inode, ino);
        assert_eq!(disk.exact_name(lower).await.unwrap(), "Notes.md");

        // Wrong `from` spelling is refused on case-insensitive disk.
        let err = disk
            .rename_case(lower, Path::new("/f/NOTES.md"))
            .await
            .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::NotFound);
    });
}

#[test]
fn readonly_parent_blocks_writes_and_owner_writable_persists_on_sync() {
    block_on(0, async {
        let (storage, disk) = fresh(&StorageConfig::default());
        let ro = Path::new("/f/ro");
        disk.make_dir(ro).await.unwrap();
        disk.sync_dir(Path::new("/f")).await.unwrap();
        disk.set_writable(ro, false).await.unwrap();
        disk.sync_dir(ro).await.unwrap();

        assert!(!disk.lstat(ro).await.unwrap().owner_writable);
        assert_eq!(
            disk.create_new(Path::new("/f/ro/a"))
                .await
                .err()
                .unwrap()
                .kind(),
            io::ErrorKind::PermissionDenied
        );

        // Lifting without sync_dir reverts on power loss.
        disk.set_writable(ro, true).await.unwrap();
        disk.create_new(Path::new("/f/ro/a")).await.unwrap();
        crash(&storage, &disk, true).await;
        let disk2 = storage.restart();
        assert!(!disk2.lstat(ro).await.unwrap().owner_writable);

        // Read-only file rejects open_rw, permits open and remove_file.
        disk2.set_writable(ro, true).await.unwrap();
        disk2.create_new(Path::new("/f/ro/f")).await.unwrap();
        disk2
            .set_writable(Path::new("/f/ro/f"), false)
            .await
            .unwrap();
        assert_eq!(
            disk2
                .open_rw(Path::new("/f/ro/f"))
                .await
                .err()
                .unwrap()
                .kind(),
            io::ErrorKind::PermissionDenied
        );
        assert!(disk2.open(Path::new("/f/ro/f")).await.is_ok());
        assert!(disk2.remove_file(Path::new("/f/ro/f")).await.is_ok());
    });
}

#[test]
fn free_space_reports_available_and_total() {
    block_on(0, async {
        let (_storage, disk) = fresh(&StorageConfig {
            capacity: 1000,
            ..StorageConfig::default()
        });
        let mut f = disk.create_new(Path::new("/f/a")).await.unwrap();
        f.write_at(0, &[1u8; 250]).await.unwrap();
        let sp = disk.free_space(Path::new("/f")).await.unwrap();
        assert_eq!(sp.total, 1000);
        assert_eq!(sp.available, 750);
    });
}

#[test]
fn symlink_eloop_parity_across_dir_and_space_ops() {
    block_on(0, async {
        let (_storage, disk) = fresh(&StorageConfig::default());
        disk.make_dir(Path::new("/f/real")).await.unwrap();
        disk.make_symlink(Path::new("/f/real"), Path::new("/f/link"))
            .await
            .unwrap();
        assert!(is_symlink_error(
            &disk.free_space(Path::new("/f/link")).await.unwrap_err()
        ));
        assert!(is_symlink_error(
            &disk.sync_dir(Path::new("/f/link")).await.unwrap_err()
        ));
        assert!(is_symlink_error(
            &disk.fs_behavior(Path::new("/f/link")).await.unwrap_err()
        ));
        assert!(is_symlink_error(
            &disk.watch(Path::new("/f/link")).await.err().unwrap()
        ));
        assert_eq!(
            disk.free_space(Path::new("/f/missing"))
                .await
                .unwrap_err()
                .kind(),
            io::ErrorKind::NotFound
        );
    });
}

#[test]
fn resolve_root_follows_symlinks_and_watch_matches_case_insensitively() {
    block_on(0, async {
        let (storage, disk) = fresh(&StorageConfig {
            case_insensitive: true,
            normalization_insensitive: true,
            ..StorageConfig::default()
        });
        disk.make_dir(Path::new("/f/Folder")).await.unwrap();
        disk.make_symlink(Path::new("/f/Folder"), Path::new("/f/link"))
            .await
            .unwrap();
        assert_eq!(
            disk.resolve_root(Path::new("/f/link")).await.unwrap(),
            Path::new("/f/Folder")
        );
        assert_eq!(
            disk.resolve_root(Path::new("/f/folder")).await.unwrap(),
            Path::new("/f/Folder")
        );

        let watch = disk.watch(Path::new("/f/folder")).await.unwrap();
        storage
            .user_write(Path::new("/f/Folder/note.md"), b"hi", false)
            .unwrap();
        // Default StorageConfig has non-zero watch_lag_us, so barrier() is
        // required before trusting pending().
        assert!(!watch.pending());
        watch.barrier().await.unwrap();
        assert!(watch.pending());
        match watch.next().await.unwrap() {
            WatchEvent::Changed(paths) => {
                assert!(paths.iter().any(|p| p == Path::new("/f/Folder/note.md")));
            }
            WatchEvent::Overflow => panic!("unexpected overflow"),
        }
    });
}

#[test]
fn half_insensitive_rename_case_rejects_wrong_from_spelling() {
    block_on(0, async {
        let (_storage, disk) = fresh(&StorageConfig {
            case_insensitive: false,
            normalization_insensitive: true,
            ..StorageConfig::default()
        });
        let nfd = Path::new("/f/cafe\u{0301}.md");
        let nfc = Path::new("/f/caf\u{00e9}.md");
        let upper_nfc = Path::new("/f/Caf\u{00e9}.md");
        disk.create_new(nfd).await.unwrap();
        // `nfc` does not match the on-disk NFD spelling; must return NotFound
        // even though `upper_nfc` is a distinct case key.
        let err = disk.rename_case(nfc, upper_nfc).await.unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::NotFound);
    });
}

#[test]
fn cross_parent_move_or_swap_of_readonly_dir_fails_with_permission_denied() {
    block_on(0, async {
        let (_storage, disk) = fresh(&StorageConfig::default());
        disk.make_dir(Path::new("/f/a")).await.unwrap();
        disk.make_dir(Path::new("/f/b")).await.unwrap();
        disk.make_dir(Path::new("/f/a/ro")).await.unwrap();
        disk.create_new(Path::new("/f/b/file")).await.unwrap();
        disk.set_writable(Path::new("/f/a/ro"), false)
            .await
            .unwrap();

        assert_eq!(
            disk.rename_noreplace(Path::new("/f/a/ro"), Path::new("/f/b/ro"))
                .await
                .unwrap_err()
                .kind(),
            io::ErrorKind::PermissionDenied
        );
        assert_eq!(
            disk.swap(Path::new("/f/a/ro"), Path::new("/f/b/file"))
                .await
                .unwrap_err()
                .kind(),
            io::ErrorKind::PermissionDenied
        );
        // Same-parent rename of a read-only dir succeeds (POSIX).
        disk.rename_noreplace(Path::new("/f/a/ro"), Path::new("/f/a/ro2"))
            .await
            .unwrap();
    });
}

#[test]
fn watch_lag_requires_barrier_before_pending_and_deduplicates_writes() {
    block_on(0, async {
        let cfg = StorageConfig {
            watch_lag_us: 5_000,
            watch_capacity: 64,
            ..StorageConfig::default()
        };
        let (storage, disk) = fresh(&cfg);
        let watch = disk.watch(Path::new("/f")).await.unwrap();

        storage.user_write(Path::new("/f/a"), b"v1", false).unwrap();
        // Before barrier or lag elapses, kernel-queue lag hides the event from pending().
        assert!(!watch.pending());
        watch.barrier().await.unwrap();
        assert!(watch.pending());
        match watch.next().await.unwrap() {
            WatchEvent::Changed(paths) => assert_eq!(paths, [PathBuf::from("/f/a")]),
            WatchEvent::Overflow => panic!("unexpected overflow"),
        }

        // 200 writes to the same path deduplicate well below watch_capacity (64).
        for i in 0..200u32 {
            storage
                .user_write(Path::new("/f/a"), &i.to_le_bytes(), false)
                .unwrap();
        }
        watch.barrier().await.unwrap();
        match watch.next().await.unwrap() {
            WatchEvent::Changed(paths) => assert_eq!(paths, [PathBuf::from("/f/a")]),
            WatchEvent::Overflow => panic!("repeated writes to one path must not overflow"),
        }
    });
}

#[test]
fn a_folder_is_heard_once_followed_until_it_moves_and_degrade_fails_barrier() {
    block_on(0, async {
        let (storage, disk) = fresh(&StorageConfig::default());
        let watch = disk.watch(Path::new("/f")).await.unwrap();
        let heard = async || {
            watch.barrier().await.unwrap();
            match watch.next().await.unwrap() {
                WatchEvent::Changed(paths) => paths,
                WatchEvent::Overflow => panic!("unexpected overflow"),
            }
        };
        let write = |path: &str| {
            storage.user_write(Path::new(path), b"hi", false).unwrap();
        };

        disk.make_dir(Path::new("/f/sub")).await.unwrap();
        write("/f/sub/early.txt");
        assert_eq!(heard().await, [PathBuf::from("/f/sub")]);
        watch.follow(Path::new("/f/sub")).await;
        write("/f/sub/late.txt");
        assert_eq!(heard().await, [PathBuf::from("/f/sub/late.txt")]);

        // Under its new name nobody has followed it yet.
        disk.rename_noreplace(Path::new("/f/sub"), Path::new("/f/moved"))
            .await
            .unwrap();
        assert_eq!(
            heard().await,
            [PathBuf::from("/f/moved"), PathBuf::from("/f/sub")]
        );
        write("/f/moved/unheard.txt");
        write("/f/heard.txt");
        assert_eq!(heard().await, [PathBuf::from("/f/heard.txt")]);

        // Lost barrier cookie hangs until caller's Clock deadline fires.
        storage.lose_next_barrier();
        let clock = storage.clock();
        let deadline = clock.instant() + std::time::Duration::from_secs(5);
        let timed_out = tokio::select! {
            _ = watch.barrier() => false,
            () = clock.sleep_until(deadline) => true,
        };
        assert!(timed_out, "lost barrier cookie should wait until deadline");

        assert!(watch.degraded().is_none());
        storage.degrade_watches("ENOSPC: max_user_watches reached");
        assert!(watch.degraded().is_some());
        assert_eq!(watch.next().await.unwrap(), WatchEvent::Overflow);
        // After next() cleared overflow, barrier() still returns Err at once
        // because degraded() remains set.
        assert!(watch.barrier().await.is_err());
    });
}

#[test]
fn swap_unsupported_is_distinct_from_invalid_input() {
    block_on(0, async {
        let (_storage, disk) = fresh(&StorageConfig {
            swap_supported: false,
            ..StorageConfig::default()
        });
        disk.make_dir(Path::new("/f/d")).await.unwrap();
        disk.create_new(Path::new("/f/d/child")).await.unwrap();
        disk.create_new(Path::new("/f/other")).await.unwrap();

        let err = disk
            .swap(Path::new("/f/d/child"), Path::new("/f/other"))
            .await
            .unwrap_err();
        assert!(is_swap_unsupported(&err));

        let anc = disk
            .swap(Path::new("/f/d"), Path::new("/f/d/child"))
            .await
            .unwrap_err();
        assert_eq!(anc.kind(), io::ErrorKind::InvalidInput);
        assert!(!is_swap_unsupported(&anc));
    });
}

#[test]
fn dropped_write_future_may_still_apply_and_routes_through_fault_and_trace() {
    let mut applied = 0;
    let mut skipped = 0;
    let mut faulted = 0;
    for seed in 0..32u64 {
        block_on(seed, async {
            let storage = Storage::new(&StorageConfig::default(), seed);
            storage.user_mkdir(Path::new("/f")).unwrap();
            let trace_before = storage.trace();
            let disk = storage.disk();
            {
                let fut = disk.create_new(Path::new("/f/raced"));
                tokio::pin!(fut);
                let waker = std::task::Waker::noop();
                let mut cx = std::task::Context::from_waker(waker);
                let _ = fut.as_mut().poll(&mut cx);
            }
            if tree(&storage).contains_key("raced") {
                assert_ne!(storage.trace(), trace_before);
                applied += 1;
            } else {
                skipped += 1;
            }

            // Armed Fail fault must fire on a dropped write too.
            let storage2 = Storage::new(&StorageConfig::default(), seed);
            storage2.user_mkdir(Path::new("/f")).unwrap();
            storage2.arm(Fault {
                after: 0,
                kind: FaultKind::Fail,
                under: None,
            });
            let disk2 = storage2.disk();
            {
                let fut = disk2.create_new(Path::new("/f/raced"));
                tokio::pin!(fut);
                let waker = std::task::Waker::noop();
                let mut cx = std::task::Context::from_waker(waker);
                let _ = fut.as_mut().poll(&mut cx);
            }
            assert!(!tree(&storage2).contains_key("raced"));
            if storage2.fired().failed_writes == 1 {
                faulted += 1;
            }
        });
    }
    assert!(
        applied > 0 && skipped > 0 && faulted == applied,
        "applied={applied}, skipped={skipped}, faulted={faulted}"
    );
}

fn content(storage: &Storage, path: &str) -> Option<Vec<u8>> {
    match tree(storage).get(path) {
        Some(Item::File { content, .. }) => Some(content.clone()),
        _ => None,
    }
}

/// Linux marks the pages of a failed fsync clean, so a later fsync that
/// succeeds does not make their bytes durable; bytes written afterwards are.
#[test]
fn a_failed_sync_loses_its_bytes_even_when_a_later_sync_succeeds() {
    block_on(0, async {
        let (storage, disk) = fresh(&StorageConfig::default());
        let mut f = disk.create_new(Path::new("/f/a")).await.unwrap();
        disk.sync_dir(Path::new("/f")).await.unwrap();
        f.write_at(0, b"lost").await.unwrap();
        storage.arm(Fault {
            after: 0,
            kind: FaultKind::Fail,
            under: None,
        });
        assert!(f.sync().await.is_err());
        f.sync().await.unwrap();
        f.write_at(4, b"kept").await.unwrap();
        f.sync().await.unwrap();
        assert_eq!(content(&storage, "a").as_deref(), Some(&b"lostkept"[..]));
        crash(&storage, &disk, true).await;
        assert_eq!(
            content(&storage, "a").as_deref(),
            Some(&b"\0\0\0\0kept"[..])
        );
    });
}

/// A rename is one transaction on a real filesystem: when the two folders
/// were synced apart, a power loss leaves the name in the folder synced last,
/// never both.
#[test]
fn a_power_loss_leaves_a_moved_folder_under_one_name() {
    block_on(0, async {
        let (storage, disk) = fresh(&StorageConfig::default());
        for dir in ["/f/s", "/f/t", "/f/s/x"] {
            disk.make_dir(Path::new(dir)).await.unwrap();
        }
        disk.create_new(Path::new("/f/s/x/a")).await.unwrap();
        sync_all(&disk).await;
        disk.rename_noreplace(Path::new("/f/s/x"), Path::new("/f/t/x"))
            .await
            .unwrap();
        disk.sync_dir(Path::new("/f/t")).await.unwrap();
        crash(&storage, &disk, true).await;
        let after = tree(&storage);
        assert!(after.contains_key("t/x/a"), "{after:?}");
        assert!(!after.contains_key("s/x"), "{after:?}");
    });
}

/// A power loss never keeps a later change and drops an earlier one. A person's rename
/// stays, so what an engine did inside that folder before stays too.
#[test]
fn a_folder_that_a_person_renames_keeps_what_was_done_in_it() {
    block_on(0, async {
        let (storage, disk) = fresh(&StorageConfig::default());
        for (path, content) in [("/f/d/e/a", "old"), ("/f/s/stage", "new")] {
            let path = Path::new(path);
            storage.user_write(path, content.as_bytes(), false).unwrap();
        }
        disk.swap(Path::new("/f/s/stage"), Path::new("/f/d/e/a"))
            .await
            .unwrap();
        storage
            .user_rename(Path::new("/f/d"), Path::new("/f/b"))
            .unwrap();
        crash(&storage, &disk, true).await;
        assert_eq!(content(&storage, "b/e/a").as_deref(), Some(&b"new"[..]));
        assert_eq!(content(&storage, "s/stage").as_deref(), Some(&b"old"[..]));
    });
}

#[test]
fn cross_dir_rename_and_swap_are_atomic_across_power_loss() {
    // 1. Cross-dir swap: syncing EITHER side commits BOTH sides atomically;
    //    syncing NEITHER side undoes BOTH sides atomically.
    for sync_side in [None, Some("/f/s"), Some("/f/t")] {
        block_on(10, async move {
            let (storage, disk) = fresh(&StorageConfig::default());
            storage
                .user_write(Path::new("/f/s/a"), b"AAA", false)
                .unwrap();
            storage
                .user_write(Path::new("/f/t/b"), b"BBB", false)
                .unwrap();
            disk.swap(Path::new("/f/s/a"), Path::new("/f/t/b"))
                .await
                .unwrap();
            if let Some(dir) = sync_side {
                disk.sync_dir(Path::new(dir)).await.unwrap();
            }
            crash(&storage, &disk, true).await;
            let after = tree(&storage);
            if sync_side.is_some() {
                assert_eq!(content(&storage, "s/a").as_deref(), Some(&b"BBB"[..]));
                assert_eq!(content(&storage, "t/b").as_deref(), Some(&b"AAA"[..]));
            } else {
                assert_eq!(content(&storage, "s/a").as_deref(), Some(&b"AAA"[..]));
                assert_eq!(content(&storage, "t/b").as_deref(), Some(&b"BBB"[..]));
            }
            assert_eq!(after.len(), 4); // s, t, s/a, t/b
        });
    }

    // 2. Cross-dir rename: syncing the source commits both sides, and syncing
    //    neither undoes both. Syncing the destination alone may leave both names.
    let mut left_both = BTreeSet::new();
    for sync_side in [None, Some("/f/s"), Some("/f/t")] {
        for seed in 0..20 {
            let names = block_on(11, async move {
                let storage = Storage::new(&StorageConfig::default(), seed);
                let disk = storage.disk();
                storage.user_mkdir(Path::new("/f/t")).unwrap();
                storage
                    .user_write(Path::new("/f/s/a"), b"MOVED", false)
                    .unwrap();
                disk.rename_noreplace(Path::new("/f/s/a"), Path::new("/f/t/b"))
                    .await
                    .unwrap();
                if let Some(dir) = sync_side {
                    disk.sync_dir(Path::new(dir)).await.unwrap();
                }
                crash(&storage, &disk, true).await;
                ["s/a", "t/b"].map(|n| content(&storage, n).as_deref() == Some(&b"MOVED"[..]))
            });
            match sync_side {
                None => assert_eq!(names, [true, false]),
                Some("/f/s") => assert_eq!(names, [false, true]),
                _ => {
                    assert!(names[1]);
                    left_both.insert(names[0]);
                }
            }
        }
    }
    assert_eq!(left_both, BTreeSet::from([false, true]));
}

#[test]
fn reuse_inodes_mode_recycles_freed_inodes() {
    block_on(12, async {
        let cfg = StorageConfig {
            reuse_inodes: true,
            ..StorageConfig::default()
        };
        let (storage, disk) = fresh(&cfg);
        storage.user_write(Path::new("/f/a"), b"1", false).unwrap();
        let ino_a = disk.lstat(Path::new("/f/a")).await.unwrap().inode;

        // While an open file handle holds `ino_a`, removing `/f/a` must NOT
        // recycle `ino_a` yet.
        let held = disk.open(Path::new("/f/a")).await.unwrap();
        storage.user_remove(Path::new("/f/a")).unwrap();
        storage.user_write(Path::new("/f/b"), b"2", false).unwrap();
        let ino_b = disk.lstat(Path::new("/f/b")).await.unwrap().inode;
        assert_ne!(ino_b, ino_a, "must not reuse inode while open fd exists");

        // Dropping the open handle frees `ino_a`; next created file reuses it!
        drop(held);
        storage.user_write(Path::new("/f/c"), b"3", false).unwrap();
        let ino_c = disk.lstat(Path::new("/f/c")).await.unwrap().inode;
        assert_eq!(ino_c, ino_a, "expected freed inode to be reused");
    });
}
