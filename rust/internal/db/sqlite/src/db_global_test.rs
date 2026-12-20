// Conversion of internal/db/sqlite/db_global_test.go.

use protocol::{
    Counter, FILE_INFO_TYPE_DIRECTORY, FILE_INFO_TYPE_SYMLINK, FLAG_LOCAL_REMOTE_INVALID, FileInfo,
    LOCAL_DEVICE_ID, ShortID, Vector,
};

use crate::DB;
use crate::db_test::{
    BLOCK_SIZE, FOLDER_ID, dev, fi_names, gen_blocks, gen_file, must_collect, open_temp,
};

fn need_names(db: &DB, device: protocol::DeviceID, limit: i64, offset: i64) -> Vec<String> {
    fi_names(&must_collect(db.all_needed_global_files(
        FOLDER_ID,
        device,
        config::PULL_ORDER_ALPHABETIC,
        limit,
        offset,
    )))
}

#[test]
fn test_need() {
    let db = open_temp();

    // Some local files
    let v = Vector::default();
    let base_v = v.update(ShortID(1));
    let newer_v = base_v.clone().update(ShortID(42));
    let mut files = vec![
        gen_file("test1", 1, 0), // remote need
        gen_file("test2", 2, 0), // local need
        gen_file("test3", 3, 0), // global
    ];
    files[0].version = base_v.clone();
    files[1].version = base_v.clone();
    files[2].version = newer_v.clone();
    db.update(FOLDER_ID, LOCAL_DEVICE_ID, &files, &[]).unwrap();

    // Some remote files
    let mut remote = vec![
        gen_file("test2", 2, 100), // global
        gen_file("test3", 3, 101), // remote need
        gen_file("test4", 4, 102), // local need
    ];
    remote[0].version = newer_v.clone();
    remote[1].version = base_v;
    remote[2].version = newer_v;
    db.update(FOLDER_ID, dev(42), &remote, &[]).unwrap();

    // A couple are needed locally
    let local_need = need_names(&db, LOCAL_DEVICE_ID, 0, 0);
    assert_eq!(local_need, ["test2", "test4"], "bad local need");

    // Another couple are needed remotely
    let remote_need = need_names(&db, dev(42), 0, 0);
    assert_eq!(remote_need, ["test1", "test3"], "bad remote need");
}

#[test]
fn test_drop_recalcs_global() {
    // When we drop a device we may get a new global

    std::thread::scope(|s| {
        // DropAllFiles
        s.spawn(|| {
            test_drop_with_dropper(|db| {
                db.drop_all_files(FOLDER_ID, dev(42)).unwrap();
            })
        });

        // DropDevice
        s.spawn(|| {
            test_drop_with_dropper(|db| {
                db.drop_device(dev(42)).unwrap();
            })
        });

        // DropFilesNamed
        s.spawn(|| {
            test_drop_with_dropper(|db| {
                db.drop_files_named(
                    FOLDER_ID,
                    dev(42),
                    &["test1".to_string(), "test42".to_string()],
                )
                .unwrap();
            })
        });
    });
}

fn test_drop_with_dropper(dropper: impl FnOnce(&DB)) {
    let db = open_temp();

    // Some local files
    db.update(
        FOLDER_ID,
        LOCAL_DEVICE_ID,
        &[gen_file("test1", 1, 0), gen_file("test2", 2, 0)],
        &[],
    )
    .unwrap();

    // Some remote files
    let mut remote = vec![gen_file("test1", 3, 0)];
    remote[0].version = std::mem::take(&mut remote[0].version).update(ShortID(42));
    db.update(FOLDER_ID, dev(42), &remote, &[]).unwrap();

    // Remote test1 wins as the global, verify.
    let count = db.count_global(FOLDER_ID).unwrap();
    assert_eq!(
        count.bytes,
        (2 + 3) * BLOCK_SIZE,
        "bad global size to begin with: {count}"
    );
    let g = db
        .get_global_file(FOLDER_ID, "test1")
        .unwrap()
        .expect("missing global to begin with");
    assert_eq!(g.size, 3 * BLOCK_SIZE, "remote test1 should be the global");

    // Now remove that remote device
    dropper(&db);

    // Our test1 should now be the global
    let count = db.count_global(FOLDER_ID).unwrap();
    assert_eq!(
        count.bytes,
        (1 + 2) * BLOCK_SIZE,
        "bad global size after drop: {count}"
    );
    let g = db
        .get_global_file(FOLDER_ID, "test1")
        .unwrap()
        .expect("missing global after drop");
    assert_eq!(g.size, BLOCK_SIZE, "local test1 should be the global");
}

#[test]
fn test_need_deleted() {
    let db = open_temp();

    // Some local files
    db.update(
        FOLDER_ID,
        LOCAL_DEVICE_ID,
        &[gen_file("test1", 1, 0), gen_file("test2", 2, 0)],
        &[],
    )
    .unwrap();

    // A remote deleted file
    let mut remote = vec![gen_file("test1", 1, 101)];
    remote[0].set_deleted(ShortID(42));
    db.update(FOLDER_ID, dev(42), &remote, &[]).unwrap();

    // We need the one deleted file
    let s = db.count_need(FOLDER_ID, LOCAL_DEVICE_ID).unwrap();
    assert!(s.bytes == 0 && s.deleted == 1, "bad need: {s}");
}

#[test]
fn test_dont_need_ignored() {
    let db = open_temp();

    // A remote file
    let mut files = vec![gen_file("test1", 1, 103)];
    db.update(FOLDER_ID, dev(42), &files, &[]).unwrap();

    // Which we've ignored locally
    files[0].set_ignored();
    db.update(FOLDER_ID, LOCAL_DEVICE_ID, &files, &[]).unwrap();

    // We don't need it
    let s = db.count_need(FOLDER_ID, LOCAL_DEVICE_ID).unwrap();
    assert!(s.bytes == 0 && s.files == 0, "bad need: {s}");

    // It shouldn't show up in the need list
    let names = need_names(&db, LOCAL_DEVICE_ID, 0, 0);
    assert!(names.is_empty(), "need no files: {names:?}");
}

#[test]
fn test_dont_need_remote_invalid() {
    let db = open_temp();

    // A remote file with the invalid bit set
    let mut files = vec![gen_file("test1", 1, 103)];
    files[0].local_flags = FLAG_LOCAL_REMOTE_INVALID;
    db.update(FOLDER_ID, dev(42), &files, &[]).unwrap();

    // It's not part of the global size
    let s = db.count_global(FOLDER_ID).unwrap();
    assert!(s.bytes == 0 && s.files == 0, "bad global: {s}");

    // We don't need it
    let s = db.count_need(FOLDER_ID, LOCAL_DEVICE_ID).unwrap();
    assert!(s.bytes == 0 && s.files == 0, "bad need: {s}");

    // It shouldn't show up in the need list
    let names = need_names(&db, LOCAL_DEVICE_ID, 0, 0);
    assert!(names.is_empty(), "need no files: {names:?}");
}

#[test]
fn test_remote_dont_need_local_ignored() {
    let db = open_temp();

    // A local ignored file
    let mut file = gen_file("test1", 1, 103);
    file.set_ignored();
    db.update(FOLDER_ID, LOCAL_DEVICE_ID, &[file], &[]).unwrap();

    // Which the remote doesn't have (no update)

    // They don't need it
    let s = db.count_need(FOLDER_ID, dev(42)).unwrap();
    assert!(s.bytes == 0 && s.files == 0, "bad need: {s}");

    // It shouldn't show up in their need list
    let names = need_names(&db, dev(42), 0, 0);
    assert!(names.is_empty(), "need no files: {names:?}");
}

#[test]
fn test_local_dont_need_deleted_missing() {
    let db = open_temp();

    // A remote deleted file
    let mut file = gen_file("test1", 1, 103);
    file.set_deleted(ShortID(42));
    db.update(FOLDER_ID, dev(42), &[file], &[]).unwrap();

    // Which we don't have (no local update)

    // We don't need it
    let s = db.count_need(FOLDER_ID, LOCAL_DEVICE_ID).unwrap();
    assert!(
        s.bytes == 0 && s.files == 0 && s.deleted == 0,
        "bad need: {s}"
    );

    // It shouldn't show up in the need list
    let names = need_names(&db, LOCAL_DEVICE_ID, 0, 0);
    assert!(names.is_empty(), "need no files: {names:?}");
}

#[test]
fn test_remote_dont_need_deleted_missing() {
    let db = open_temp();

    // A local deleted file
    let mut file = gen_file("test1", 1, 103);
    file.set_deleted(ShortID(42));
    db.update(FOLDER_ID, LOCAL_DEVICE_ID, &[file], &[]).unwrap();

    // Which the remote doesn't have (no local update)

    // They don't need it
    let s = db.count_need(FOLDER_ID, dev(42)).unwrap();
    assert!(
        s.bytes == 0 && s.files == 0 && s.deleted == 0,
        "bad need: {s}"
    );

    // It shouldn't show up in their need list
    let names = need_names(&db, dev(42), 0, 0);
    assert!(names.is_empty(), "need no files: {names:?}");

    // Another remote has announced it, but has set the invalid bit,
    // presumably it's being ignored.
    let mut file = gen_file("test1", 1, 103);
    file.set_ignored();
    db.update(FOLDER_ID, dev(43), &[file], &[]).unwrap();

    // They don't need it, either
    let s = db.count_need(FOLDER_ID, dev(43)).unwrap();
    assert!(
        s.bytes == 0 && s.files == 0 && s.deleted == 0,
        "bad need: {s}"
    );

    // It shouldn't show up in their need list
    let names = need_names(&db, dev(42), 0, 0);
    assert!(names.is_empty(), "need no files: {names:?}");
}

#[test]
fn test_need_remote_symlink_and_dir() {
    let db = open_temp();

    // Two remote "specials", a symlink and a directory
    // (Go's `v.Update(1)` discards its result, so v stays empty.)
    let v = Vector::default();
    let files = vec![
        FileInfo {
            name: "sym".to_string(),
            r#type: FILE_INFO_TYPE_SYMLINK,
            sequence: 100,
            version: v.clone(),
            blocks: gen_blocks("symlink", 0, 1),
            ..Default::default()
        },
        FileInfo {
            name: "dir".to_string(),
            r#type: FILE_INFO_TYPE_DIRECTORY,
            sequence: 101,
            version: v,
            ..Default::default()
        },
    ];
    db.update(FOLDER_ID, dev(42), &files, &[]).unwrap();

    // We need them
    let s = db.count_need(FOLDER_ID, LOCAL_DEVICE_ID).unwrap();
    assert!(s.directories == 1 && s.symlinks == 1, "bad need: {s}");

    // They should be in the need list
    let names = need_names(&db, LOCAL_DEVICE_ID, 0, 0);
    assert_eq!(names.len(), 2, "bad need: {names:?}");
}

#[test]
fn test_need_pagination() {
    let db = open_temp();

    // Several remote files
    let files: Vec<FileInfo> = (0..10)
        .map(|i| gen_file(&format!("test{i}"), 1, 100 + i))
        .collect();
    db.update(FOLDER_ID, dev(42), &files, &[]).unwrap();

    // We should get the first two
    let names = need_names(&db, LOCAL_DEVICE_ID, 2, 0);
    assert_eq!(names, ["test0", "test1"], "bad need");

    // We should get the next three
    let names = need_names(&db, LOCAL_DEVICE_ID, 3, 2);
    assert_eq!(names, ["test2", "test3", "test4"], "bad need");

    // We should get the last five
    let names = need_names(&db, LOCAL_DEVICE_ID, 5, 5);
    assert_eq!(
        names,
        ["test5", "test6", "test7", "test8", "test9"],
        "bad need"
    );
}

#[test]
fn test_deleted_after_conflict() {
    // A delete that comes after a conflict should be applied, not lose the
    // conflict and suddenly cause an old conflict version to become
    // promoted.

    // 	D:\syncthing-windows-amd64-v2.0.0-rc.22.dev.11.gff88430e>syncthing --home=c:\PortableApp\SyncTrayzorPortable-x64\data\syncthing debug database-file tnhbr-gxtuf TreeSizeFreeSetup.exe
    // DEVICE   TYPE  NAME                   SEQUENCE  DELETED  MODIFIED                      SIZE      FLAGS    VERSION                                BLOCKLIST
    // -local-  FILE  TreeSizeFreeSetup.exe  499       del      2025-07-04T11:52:36.2804841Z  0         -------  HZJYWFM:1751507473,OMKHRPB:1751629956  -nil-
    // J5WNYJ6  FILE  TreeSizeFreeSetup.exe  500       del      2025-07-04T11:52:36.2804841Z  0         -------  HZJYWFM:1751507473,OMKHRPB:1751629956  -nil-
    // 23NHXGS  FILE  TreeSizeFreeSetup.exe  445       ---      2025-06-23T03:16:10.2804841Z  13832808  -nG----  HZJYWFM:1751507473                     7B4kLitF
    // JKX6ZDN  FILE  TreeSizeFreeSetup.exe  320       ---      2025-06-23T03:16:10.2804841Z  13832808  -------  JKX6ZDN:1750992570                     7B4kLitF

    let db = open_temp();

    // A file, updated by some remote device. This file is an old, conflicted copy.
    let mut file = gen_file("test1", 1, 101);
    file.modified_s = 1750992570;
    file.version = Vector {
        counters: vec![Counter {
            id: ShortID(5 << 60),
            value: 1750992570,
        }],
    };
    db.update(FOLDER_ID, dev(5), std::slice::from_ref(&file), &[])
        .unwrap();

    // The file, updated by a newer remote device. This file is the newer, conflict-winning copy.
    file.modified_s = 1751507473;
    file.version = Vector {
        counters: vec![Counter {
            id: ShortID(2 << 60),
            value: 1751507473,
        }],
    };
    db.update(FOLDER_ID, dev(2), std::slice::from_ref(&file), &[])
        .unwrap();

    // The file, deleted locally after syncing the file from the remote above..
    file.set_deleted(ShortID(4));
    db.update(FOLDER_ID, LOCAL_DEVICE_ID, &[file], &[]).unwrap();

    // The delete should be the global version
    let f = db
        .get_global_file(FOLDER_ID, "test1")
        .unwrap()
        .unwrap_or_default();
    assert!(f.is_deleted(), "should be deleted: {f:?}");
}
