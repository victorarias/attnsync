//! Real-disk kernel-call proofs (F3, C420).
//!
//! Runs on btrfs (ai-sandbox), ext4 (Linux CI), and APFS (macOS CI) to prove
//! the exact kernel semantics of `RealDisk`: `renameat2`/`renameatx_np`
//! (`RENAME_EXCHANGE`/`RENAME_SWAP`, `RENAME_NOREPLACE`/`RENAME_EXCL`),
//! `O_NOFOLLOW`, `O_NONBLOCK` on FIFOs, read-only parent & `0o000` file
//! lifting, `statvfs`, `fs_behavior` probing, `exact_name`, `rename_case`,
//! cross-filesystem `EXDEV`, and symlink-safe watching.

#![expect(
    clippy::disallowed_methods,
    reason = "real-disk integration tests set up tempdirs, FIFOs, and second mounts"
)]

use std::ffi::OsStr;
use std::io;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{Duration, UNIX_EPOCH};

use attnsync_disk::{
    Disk, DiskFile, FileType, RealDisk, Watch, WatchEvent, is_swap_unsupported, is_symlink_error,
    read_part_in_steps,
};
use tempfile::TempDir;

mod other_filesystem;
use other_filesystem::OtherFilesystem;

async fn setup() -> (TempDir, PathBuf, RealDisk) {
    let dir = TempDir::new().expect("tempdir");
    let disk = RealDisk::new();
    let root = disk.resolve_root(dir.path()).await.expect("resolve_root");
    (dir, root, disk)
}

async fn write_file(disk: &RealDisk, path: &Path, bytes: &[u8]) {
    let mut f = disk.create_new(path).await.expect("create_new");
    f.write_at(0, bytes).await.expect("write_at");
    f.sync().await.expect("sync");
}

async fn read_file(disk: &RealDisk, path: &Path) -> Vec<u8> {
    let mut f = disk.open(path).await.expect("open");
    let meta = f.meta().await.expect("meta");
    f.read_at(0, meta.len as usize).await.expect("read_at")
}

#[tokio::test]
async fn swap_exchanges_files_dirs_and_symlinks_without_following() {
    let (_tmp, root, disk) = setup().await;

    // 1. File <-> File: inodes and contents exchange atomically.
    let a = root.join("a");
    let b = root.join("b");
    write_file(&disk, &a, b"alpha").await;
    write_file(&disk, &b, b"beta").await;
    let ino_a = disk.lstat(&a).await.unwrap().inode;
    let ino_b = disk.lstat(&b).await.unwrap().inode;

    disk.swap(&a, &b).await.expect("swap file <-> file");
    assert_eq!(disk.lstat(&a).await.unwrap().inode, ino_b);
    assert_eq!(disk.lstat(&b).await.unwrap().inode, ino_a);
    assert_eq!(read_file(&disk, &a).await, b"beta");
    assert_eq!(read_file(&disk, &b).await, b"alpha");

    // 2. File <-> Dir: a folder that appears at target swaps into stage and
    //    can be swapped straight back intact.
    let d = root.join("dir");
    disk.make_dir(&d).await.unwrap();
    write_file(&disk, &d.join("inside"), b"keep").await;
    disk.swap(&a, &d).await.expect("swap file <-> dir");
    assert_eq!(disk.lstat(&a).await.unwrap().file_type, FileType::Dir);
    assert_eq!(disk.lstat(&d).await.unwrap().file_type, FileType::File);
    assert_eq!(read_file(&disk, &a.join("inside")).await, b"keep");
    disk.swap(&a, &d).await.expect("swap dir back");
    assert_eq!(disk.lstat(&d).await.unwrap().file_type, FileType::Dir);
    assert_eq!(read_file(&disk, &d.join("inside")).await, b"keep");

    // 3. File <-> Symlink: swaps the symlink entry itself, never following it.
    let outside = TempDir::new().unwrap();
    let outside_file = outside.path().join("secret");
    std::fs::write(&outside_file, b"untouched").unwrap();
    let link = root.join("link");
    disk.make_symlink(&outside_file, &link).await.unwrap();

    disk.swap(&a, &link).await.expect("swap file <-> symlink");
    assert_eq!(disk.lstat(&a).await.unwrap().file_type, FileType::Symlink);
    assert_eq!(disk.read_link(&a).await.unwrap(), outside_file);
    assert_eq!(read_file(&disk, &link).await, b"beta");
    assert_eq!(std::fs::read(&outside_file).unwrap(), b"untouched");

    // 4. Swap with missing side fails with NotFound.
    let missing = root.join("missing");
    let err = disk.swap(&a, &missing).await.unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::NotFound);

    // 5. Swap with a symlink parent on the `b` side fails with ELOOP, and
    //    swapping a directory with its child fails with InvalidInput (not
    //    swap-unsupported).
    let link_parent = root.join("link_parent");
    disk.make_symlink(&d, &link_parent).await.unwrap();
    assert!(is_symlink_error(
        &disk
            .swap(&a, &link_parent.join("inside"))
            .await
            .unwrap_err()
    ));
    assert!(is_symlink_error(
        &disk
            .rename_noreplace(&a, &link_parent.join("moved"))
            .await
            .unwrap_err()
    ));
    let anc_err = disk.swap(&d, &d.join("inside")).await.unwrap_err();
    assert_eq!(anc_err.kind(), io::ErrorKind::InvalidInput);
    assert!(!is_swap_unsupported(&anc_err));

    // 6. On case-sensitive filesystems, swapping `/r/Foo` with `/r/foo/x` must
    //    succeed (not be falsely rejected as an ancestor via case folding).
    let beh = disk.fs_behavior(&root).await.unwrap();
    if beh.case_sensitive {
        let cap_file = root.join("Foo");
        let low_dir = root.join("foo");
        disk.make_dir(&low_dir).await.unwrap();
        let low_child = low_dir.join("x");
        write_file(&disk, &cap_file, b"upper").await;
        write_file(&disk, &low_child, b"lower").await;
        disk.swap(&cap_file, &low_child).await.unwrap();
        assert_eq!(read_file(&disk, &cap_file).await, b"lower");
        assert_eq!(read_file(&disk, &low_child).await, b"upper");
    }
}

#[tokio::test]
async fn rename_noreplace_never_overwrites_existing_file() {
    let (_tmp, root, disk) = setup().await;
    let src = root.join("src");
    let dst = root.join("dst");
    let free = root.join("free");
    write_file(&disk, &src, b"new").await;
    write_file(&disk, &dst, b"existing").await;

    let err = disk.rename_noreplace(&src, &dst).await.unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::AlreadyExists);
    assert_eq!(read_file(&disk, &src).await, b"new");
    assert_eq!(read_file(&disk, &dst).await, b"existing");

    // A new file never takes the place of one either.
    let err = disk.create_new(&dst).await.err().unwrap();
    assert_eq!(err.kind(), io::ErrorKind::AlreadyExists);
    assert_eq!(read_file(&disk, &dst).await, b"existing");

    disk.rename_noreplace(&src, &free).await.unwrap();
    assert_eq!(read_file(&disk, &free).await, b"new");
    assert_eq!(
        disk.lstat(&src).await.unwrap_err().kind(),
        io::ErrorKind::NotFound
    );
}

#[tokio::test]
async fn symlinks_are_never_followed_as_last_or_intermediate_component() {
    let (_tmp, root, disk) = setup().await;
    let outside = TempDir::new().unwrap();
    let outside_root = disk.resolve_root(outside.path()).await.unwrap();
    let outside_file = outside_root.join("target");
    write_file(&disk, &outside_file, b"outside").await;

    // Last-component symlink.
    let link_file = root.join("link_file");
    disk.make_symlink(&outside_file, &link_file).await.unwrap();
    assert!(is_symlink_error(
        &disk.open(&link_file).await.err().unwrap()
    ));
    assert!(is_symlink_error(
        &disk.open_rw(&link_file).await.err().unwrap()
    ));
    assert!(is_symlink_error(
        &disk.set_mode(&link_file, 0o755).await.unwrap_err()
    ));
    assert!(is_symlink_error(
        &disk.set_writable(&link_file, false).await.unwrap_err()
    ));

    // Intermediate symlink pointing to a directory outside the folder.
    let link_dir = root.join("link_dir");
    disk.make_symlink(&outside_root, &link_dir).await.unwrap();
    let through = link_dir.join("target");
    assert!(is_symlink_error(&disk.lstat(&through).await.unwrap_err()));
    assert!(is_symlink_error(&disk.open(&through).await.err().unwrap()));
    assert!(is_symlink_error(
        &disk.create_new(&link_dir.join("new")).await.err().unwrap()
    ));
    assert!(is_symlink_error(
        &disk.remove_file(&through).await.unwrap_err()
    ));
    assert_eq!(read_file(&disk, &outside_file).await, b"outside");
}

/// What an apply and a scan are told when a person has put something else in the place
/// of the folder that they work in.
#[tokio::test]
async fn an_entry_below_what_is_no_folder_any_more_is_gone() {
    let (_tmp, root, disk) = setup().await;
    let elsewhere = root.join("elsewhere");
    disk.make_dir(&elsewhere).await.unwrap();
    write_file(&disk, &elsewhere.join("a.md"), b"private").await;
    let (file, link) = (root.join("file"), root.join("link"));
    write_file(&disk, &file, b"a file").await;
    disk.make_symlink(&elsewhere, &link).await.unwrap();

    for place in [&file, &link] {
        let (a, b) = (place.join("a.md"), place.join("b.md"));
        let errors = [
            disk.lstat(&a).await.err(),
            disk.exact_name(&a).await.err(),
            disk.open(&a).await.err(),
            disk.read_link(&a).await.err(),
            disk.rename_noreplace(&a, &b).await.err(),
            disk.read_dir(place).await.err(),
            disk.sync_dir(place).await.err(),
        ];
        for (call, e) in errors.into_iter().enumerate() {
            let e = e.unwrap_or_else(|| panic!("call {call} went through {place:?}"));
            let is_gone = e.kind() == io::ErrorKind::NotADirectory || is_symlink_error(&e);
            assert!(is_gone, "call {call} below {place:?}: {e:?}");
        }
    }
    assert_eq!(read_file(&disk, &elsewhere.join("a.md")).await, b"private");
}

/// The simulation reads a part of a file in steps, and a real machine in one job. Whoever asks
/// must not see which.
#[tokio::test]
async fn a_part_read_in_one_job_is_what_the_steps_read() {
    let (_tmp, root, disk) = setup().await;
    let (dir, file) = (root.join("dir"), root.join("dir/file"));
    disk.make_dir(&dir).await.unwrap();
    let content: Vec<u8> = (0..300 << 10).map(|i| (i % 251) as u8).collect();
    write_file(&disk, &file, &content).await;
    let (link, link_dir) = (root.join("link"), root.join("link_dir"));
    disk.make_symlink(&file, &link).await.unwrap();
    disk.make_symlink(&dir, &link_dir).await.unwrap();
    let unreadable = root.join("unreadable");
    write_file(&disk, &unreadable, b"private").await;
    disk.set_mode(&unreadable, 0).await.unwrap();

    const PIECE: u64 = 128 << 10;
    let len = PIECE as usize;
    for (offset, what) in [
        (0, &content[..len]),
        (PIECE, &content[len..2 * len]),
        (2 * PIECE, &content[2 * len..]),
        (3 * PIECE, &[]),
    ] {
        let part = disk.read_part(&file, offset, len).await.unwrap();
        assert!(part.bytes == what, "from {offset}");
        assert_eq!(part.before, disk.lstat(&file).await.unwrap());
        assert_eq!(part.after, part.before);
        let steps = read_part_in_steps(&disk, &file, offset, len).await;
        assert!(part == steps.unwrap(), "from {offset}");
    }

    let told = |e: io::Error| (e.kind(), is_symlink_error(&e));
    for path in [
        root.join("gone"),
        dir.clone(),
        link,
        link_dir.join("file"),
        file.join("below"),
        unreadable.clone(),
    ] {
        let part = disk.read_part(&path, 0, len).await.map_err(told);
        let steps = read_part_in_steps(&disk, &path, 0, len).await;
        assert_eq!(part, steps.map_err(told), "{path:?}");
        // Only root can read what nobody may.
        assert!(part.is_err() || path == unreadable, "{path:?}");
    }
}

#[tokio::test]
async fn open_on_fifo_fails_without_blocking() {
    let (_tmp, root, disk) = setup().await;
    let fifo = root.join("pipe");
    let status = Command::new("mkfifo").arg(&fifo).status().expect("mkfifo");
    assert!(status.success());

    let err = disk.open(&fifo).await.err().unwrap();
    assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
    let err = disk.open_rw(&fifo).await.err().unwrap();
    assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
}

#[tokio::test]
async fn readonly_parent_and_zero_mode_file_can_be_lifted_and_restored() {
    let (_tmp, root, disk) = setup().await;
    let ro_dir = root.join("ro");
    disk.make_dir(&ro_dir).await.unwrap();
    let f = ro_dir.join("file");
    write_file(&disk, &f, b"hi").await;

    // Make parent read-only.
    disk.set_writable(&ro_dir, false).await.unwrap();
    assert!(!disk.lstat(&ro_dir).await.unwrap().owner_writable);
    let err = disk
        .create_new(&ro_dir.join("blocked"))
        .await
        .err()
        .unwrap();
    assert_eq!(err.kind(), io::ErrorKind::PermissionDenied);

    // Lift, operate, restore.
    disk.set_writable(&ro_dir, true).await.unwrap();
    assert!(disk.lstat(&ro_dir).await.unwrap().owner_writable);
    write_file(&disk, &ro_dir.join("allowed"), b"ok").await;
    disk.set_writable(&ro_dir, false).await.unwrap();
    assert!(!disk.lstat(&ro_dir).await.unwrap().owner_writable);

    // Only the owner's bit changes, not those of the group and others.
    let bits = |mode| std::os::unix::fs::PermissionsExt::from_mode(mode);
    std::fs::set_permissions(&ro_dir, bits(0o575)).unwrap();
    disk.set_writable(&ro_dir, true).await.unwrap();
    assert_eq!(disk.lstat(&ro_dir).await.unwrap().mode, 0o775);
    disk.set_writable(&ro_dir, false).await.unwrap();
    assert_eq!(disk.lstat(&ro_dir).await.unwrap().mode, 0o575);

    // Restore so TempDir cleanup succeeds.
    disk.set_writable(&ro_dir, true).await.unwrap();

    // A 0o000 file (Edge Case #18) can be made writable again via set_writable.
    let zero = root.join("zero");
    write_file(&disk, &zero, b"locked").await;
    std::fs::set_permissions(&zero, std::os::unix::fs::PermissionsExt::from_mode(0o000)).unwrap();
    assert!(!disk.lstat(&zero).await.unwrap().owner_writable);
    assert_eq!(
        disk.open_rw(&zero).await.err().unwrap().kind(),
        io::ErrorKind::PermissionDenied
    );
    disk.set_writable(&zero, true).await.unwrap();
    assert!(disk.lstat(&zero).await.unwrap().owner_writable);
    let mut handle = disk.open_rw(&zero).await.unwrap();
    handle.write_at(0, b"open!!").await.unwrap();
    handle.sync().await.unwrap();
}

#[tokio::test]
async fn new_entries_get_the_umask_default_and_set_mode_and_mtime_work() {
    use std::os::unix::fs::PermissionsExt;

    let (_tmp, root, disk) = setup().await;
    let mode = |p: &Path| std::fs::symlink_metadata(p).unwrap().permissions().mode() & 0o777;
    let p = root.join("script");
    write_file(&disk, &p, b"#!/bin/sh\n").await;
    std::fs::write(root.join("any"), b"").unwrap();
    assert_eq!(mode(&p), mode(&root.join("any")));
    disk.make_dir(&root.join("dir")).await.unwrap();
    std::fs::create_dir(root.join("any-dir")).unwrap();
    assert_eq!(mode(&root.join("dir")), mode(&root.join("any-dir")));

    for want in [0o600, 0o755, 0o444, 0o000, 0o644] {
        for p in [&p, &root.join("dir")] {
            disk.set_mode(p, want).await.unwrap();
            assert_eq!(mode(p), want);
            let meta = disk.lstat(p).await.unwrap();
            assert_eq!(meta.mode, want);
            assert_eq!(meta.owner_writable, want & 0o200 != 0);
        }
    }

    // Pre-1970 negative timestamp (e.g. 1969-12-31T23:59:59.500Z).
    let pre = UNIX_EPOCH - Duration::new(0, 500_000_000);
    disk.set_mtime(&p, pre).await.unwrap();
    let got = disk.lstat(&p).await.unwrap().mtime;
    // Allow up to 1s coarse truncation on exotic filesystems, exact on ext4/btrfs/APFS.
    let diff = got
        .duration_since(pre)
        .or_else(|_| pre.duration_since(got))
        .unwrap();
    assert!(
        diff < Duration::from_secs(1),
        "pre-1970 mtime drift: {diff:?}"
    );

    let root_space = disk.free_space(&root).await.unwrap();
    let file_space = disk.free_space(&p).await.unwrap();
    assert!(root_space.available > 0 && root_space.total >= root_space.available);
    assert_eq!(root_space.total, file_space.total);
}

#[tokio::test]
async fn fs_behavior_exact_name_and_rename_case_work_on_host_filesystem() {
    let (_tmp, root, disk) = setup().await;
    let beh = disk.fs_behavior(&root).await.unwrap();

    // Case-only rename: `notes.md` -> `Notes.md` in one step.
    let lower = root.join("notes.md");
    let upper = root.join("Notes.md");
    write_file(&disk, &lower, b"body").await;
    let ino = disk.lstat(&lower).await.unwrap().inode;

    disk.rename_case(&lower, &upper).await.unwrap();
    assert_eq!(disk.lstat(&upper).await.unwrap().inode, ino);
    assert_eq!(
        disk.exact_name(&upper).await.unwrap(),
        OsStr::new("Notes.md")
    );

    // On case-insensitive FS (APFS), querying with wrong case still reports
    // the exact on-disk spelling `Notes.md` and rename_case with wrong `from`
    // spelling fails with NotFound.
    if !beh.case_sensitive {
        assert_eq!(
            disk.exact_name(&lower).await.unwrap(),
            OsStr::new("Notes.md")
        );
        let err = disk
            .rename_case(&lower, &root.join("NOTES.md"))
            .await
            .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::NotFound);
    } else {
        // On case-sensitive FS (ext4/btrfs), rename_case must refuse to
        // overwrite a distinct file at the target spelling.
        write_file(&disk, &lower, b"distinct").await;
        let err = disk.rename_case(&lower, &upper).await.unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::AlreadyExists);

        // Hard-linked case siblings: exact_name must prefer the exact byte
        // match for each link, and rename_case must fail with AlreadyExists
        // (never a silent POSIX rename no-op).
        let hl_a = root.join("hardlink.txt");
        let hl_b = root.join("HardLink.txt");
        write_file(&disk, &hl_a, b"shared").await;
        std::fs::hard_link(&hl_a, &hl_b).unwrap();
        assert_eq!(
            disk.exact_name(&hl_a).await.unwrap(),
            OsStr::new("hardlink.txt")
        );
        assert_eq!(
            disk.exact_name(&hl_b).await.unwrap(),
            OsStr::new("HardLink.txt")
        );
        let err = disk.rename_case(&hl_a, &hl_b).await.unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::AlreadyExists);
    }

    // fs_behavior leaves no probe files behind.
    let entries = disk.read_dir(&root).await.unwrap();
    assert!(
        !entries
            .iter()
            .any(|e| e.name.to_string_lossy().starts_with(".attnsync-probe-")),
        "probe file leaked: {entries:?}"
    );

    // Normalization-only rename (NFD -> NFC).
    let nfd = root.join("cafe\u{0301}.md");
    let nfc = root.join("caf\u{00e9}.md");
    write_file(&disk, &nfd, b"coffee").await;
    let nfd_ino = disk.lstat(&nfd).await.unwrap().inode;
    disk.rename_case(&nfd, &nfc).await.unwrap();
    assert_eq!(disk.lstat(&nfc).await.unwrap().inode, nfd_ino);
    assert_eq!(
        disk.exact_name(&nfc).await.unwrap(),
        OsStr::new("caf\u{00e9}.md")
    );
}

#[tokio::test]
async fn cross_filesystem_rename_returns_crosses_devices() {
    let (_tmp, root, disk) = setup().await;
    let src = root.join("src");
    write_file(&disk, &src, b"cross-fs").await;
    let src_dev = disk.lstat(&src).await.unwrap().device;

    let other = OtherFilesystem::mount();
    let other_dir = &other.path;
    let dst = other_dir.join("dst");
    let other_dev = disk.lstat(other_dir).await.unwrap().device;
    assert_ne!(
        src_dev, other_dev,
        "test requires two distinct filesystems (same st_dev {src_dev})"
    );
    let err = disk.rename_noreplace(&src, &dst).await.unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::CrossesDevices);
}

#[tokio::test]
async fn real_watch_reports_changes_barrier_subdirs_and_deduplicates() {
    let (_tmp, root, disk) = setup().await;
    disk.make_dir(&root.join(".attn")).await.unwrap();
    let outside = TempDir::new().unwrap();
    let outside_root = disk.resolve_root(outside.path()).await.unwrap();
    disk.make_symlink(&outside_root, &root.join("ext_link"))
        .await
        .unwrap();

    let watch = disk.watch(&root).await.expect("watch");
    assert!(watch.degraded().is_none());

    // Write outside through the target dir first: with follow_symlinks(false),
    // the watcher must not report changes behind `ext_link`.
    write_file(&disk, &outside_root.join("outside.txt"), b"secret").await;
    let f = root.join("watched.txt");
    write_file(&disk, &f, b"hello").await;

    // Barrier guarantees all earlier events entered the watch queue (no sleep).
    watch.barrier().await.expect("barrier");
    assert!(watch.pending(), "barrier flushed watched.txt into queue");
    match watch.next().await.expect("watch event") {
        WatchEvent::Overflow => panic!("unexpected overflow on single file write"),
        WatchEvent::Changed(paths) => {
            assert!(
                !paths.iter().any(|p| p.ends_with("outside.txt")),
                "watcher followed symlink outside root: {paths:?}"
            );
            assert!(
                paths.iter().any(|p| p.ends_with("watched.txt")),
                "expected watched.txt in {paths:?}"
            );
        }
    }

    // Subdirectory creation + child write must report at least the directory or
    // child path (so the engine rescans the subtree).
    let sub = root.join("sub");
    disk.make_dir(&sub).await.unwrap();
    watch.follow(&sub).await;
    write_file(&disk, &sub.join("nested.txt"), b"inside").await;
    watch.barrier().await.expect("subdir barrier");
    assert!(watch.pending());
    match watch.next().await.expect("subdir watch event") {
        WatchEvent::Overflow => panic!("unexpected overflow on subdir creation"),
        WatchEvent::Changed(paths) => {
            assert!(
                paths
                    .iter()
                    .any(|p| p.ends_with("sub") || p.ends_with("nested.txt")),
                "expected sub or nested.txt in {paths:?}"
            );
        }
    }

    // Repeated writes to the same file must deduplicate and never overflow.
    {
        let mut handle = disk.open_rw(&f).await.unwrap();
        for i in 0..1_200u64 {
            handle.write_at(i, b"x").await.unwrap();
        }
        handle.sync().await.unwrap();
    }
    watch.barrier().await.expect("dedup barrier");
    assert!(watch.pending());
    match watch.next().await.expect("dedup watch event") {
        WatchEvent::Overflow => {
            panic!("repeated writes to one file must deduplicate, not overflow")
        }
        WatchEvent::Changed(paths) => {
            assert!(paths.iter().any(|p| p.ends_with("watched.txt")));
        }
    }

    // Without `.attn/`, barrier() fails with NotFound instead of writing a
    // cookie into the synced folder root.
    let (_tmp2, no_attn_root, disk2) = setup().await;
    let watch2 = disk2.watch(&no_attn_root).await.expect("watch2");
    let err = watch2.barrier().await.unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::NotFound);
    assert!(
        disk2.read_dir(&no_attn_root).await.unwrap().is_empty(),
        "barrier must not leave any file in folder root"
    );
}

#[tokio::test]
async fn resolve_root_file_io_chunks_and_symlink_eloop_coverage() {
    let (_tmp, root, disk) = setup().await;

    // resolve_root follows a symlinked root directory and rejects a file.
    let real_sub = root.join("real_sub");
    disk.make_dir(&real_sub).await.unwrap();
    let sym_sub = root.join("sym_sub");
    disk.make_symlink(&real_sub, &sym_sub).await.unwrap();
    assert_eq!(disk.resolve_root(&sym_sub).await.unwrap(), real_sub);

    let big = root.join("big.bin");
    let data: Vec<u8> = (0..(200 * 1024)).map(|i| (i % 251) as u8).collect();
    {
        let mut f = disk.create_new(&big).await.unwrap();
        f.write_at(0, &data).await.unwrap();
        f.write_at(10, b"PATCH").await.unwrap();
        f.set_len(180 * 1024).await.unwrap();
        f.sync().await.unwrap();
    }
    let mut expected = data[..180 * 1024].to_vec();
    expected[10..15].copy_from_slice(b"PATCH");
    assert_eq!(read_file(&disk, &big).await, expected);

    // resolve_root rejects a regular file.
    assert_eq!(
        disk.resolve_root(&big).await.unwrap_err().kind(),
        io::ErrorKind::NotADirectory
    );

    // free_space works on a regular file and rejects a symlink with ELOOP.
    let sp = disk.free_space(&big).await.unwrap();
    assert!(sp.total > 0 && sp.available <= sp.total);
    assert!(is_symlink_error(
        &disk.free_space(&sym_sub).await.unwrap_err()
    ));
    assert!(is_symlink_error(
        &disk.sync_dir(&sym_sub).await.unwrap_err()
    ));
    assert!(is_symlink_error(
        &disk.fs_behavior(&sym_sub).await.unwrap_err()
    ));
    assert!(is_symlink_error(&disk.watch(&sym_sub).await.err().unwrap()));
}

#[tokio::test]
async fn fold_key_matches_host_filesystem_collisions() {
    let (_tmp, root, disk) = setup().await;
    let beh = disk.fs_behavior(&root).await.unwrap();

    #[cfg(target_os = "macos")]
    assert!(
        !beh.case_sensitive && !beh.normalization_sensitive,
        "macOS test host must be case- and normalization-insensitive APFS so fold_key is verified against real APFS (got {beh:?})"
    );

    // Pairs covering ASCII case, Greek final sigma (context-dependent in
    // `str::to_lowercase`, uniform under Unicode full case folding), German ß,
    // micro sign µ/μ, long s ſ/s, canonical reordering across case fold
    // (İ + combining dot below vs ị + combining dot above), NFC vs NFD, and
    // distinct near misses (dotless ı vs i, dotted İ vs i, accented é vs e,
    // and unrelated names).
    let pairs: &[(&str, &str, bool)] = &[
        ("Notes.md", "notes.md", true),
        ("ΟΔΟΣ.md", "οδος.md", true),
        ("ΟΔΟΣ.md", "οδοσ.md", true),
        ("stra\u{00df}e.txt", "strasse.txt", true),
        ("\u{00b5}.txt", "\u{03bc}.txt", true),
        ("\u{017f}.txt", "s.txt", true),
        ("\u{0130}\u{0323}.txt", "\u{1ecb}\u{0307}.txt", true),
        ("caf\u{00e9}.txt", "cafe\u{0301}.txt", true),
        ("\u{0131}.txt", "i.txt", false),
        ("\u{0130}.txt", "i.txt", false),
        ("caf\u{00e9}.txt", "cafe.txt", false),
        ("alpha.txt", "beta.txt", false),
    ];

    for (i, &(a, b, expected_equal)) in pairs.iter().enumerate() {
        assert_eq!(
            attnsync_kernel::fold_key(a) == attnsync_kernel::fold_key(b),
            expected_equal,
            "unexpected fold_key agreement for ({a:?}, {b:?})"
        );

        // Collision probe: create `a`, then attempt `create_new(b)`.
        let probe_dir = root.join(format!("probe-{i}"));
        disk.make_dir(&probe_dir).await.unwrap();
        let pa = probe_dir.join(a);
        let pb = probe_dir.join(b);
        write_file(&disk, &pa, b"a").await;
        let disk_collides = match disk.create_new(&pb).await {
            Ok(_) => false,
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => true,
            Err(e) => panic!("unexpected error creating {b:?} beside {a:?}: {e}"),
        };

        // On a case- and normalization-insensitive filesystem (real APFS in
        // macOS CI), `attnsync_kernel::fold_key` must match actual filesystem
        // collisions on every pair.
        if !beh.case_sensitive && !beh.normalization_sensitive {
            assert_eq!(
                expected_equal, disk_collides,
                "fold_key disagreed with host APFS collision for ({a:?}, {b:?})"
            );
        }

        // `RealDisk::rename_case` shares `attnsync_kernel::fold_key`: it must
        // accept every folded-equal pair and reject distinct pairs with
        // InvalidInput on every platform.
        let ren_dir = root.join(format!("rename-{i}"));
        disk.make_dir(&ren_dir).await.unwrap();
        let ra = ren_dir.join(a);
        let rb = ren_dir.join(b);
        write_file(&disk, &ra, b"r").await;
        if expected_equal {
            disk.rename_case(&ra, &rb)
                .await
                .unwrap_or_else(|e| panic!("rename_case({a:?} -> {b:?}) failed: {e}"));
            assert_eq!(disk.exact_name(&rb).await.unwrap(), OsStr::new(b));
        } else {
            let err = disk.rename_case(&ra, &rb).await.unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
        }
    }
}
