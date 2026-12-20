//! The in-memory disk's fault model, stated from outside: what survives a
//! crash and a power loss. Every proof the simulation gives rests on it.

use std::io;
use std::path::{Path, PathBuf};

use attnsync_disk::{Disk, DiskFile, FileType};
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
        Op::SetExec(p, e) => disk.set_exec(path(*p), *e).await,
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
        assert!(disk.create_new(Path::new("/f/link/x")).await.is_err());
        assert!(disk.open(Path::new("/f/link")).await.is_err());
    });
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
