// Conversion of internal/db/sqlite/db_test.go.

use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::Duration;

use db::{ErrFn, FileMetadata};
use go::errors;
use go::iter::Seq;
use protocol::{
    BlockInfo, DeviceID, FILE_INFO_TYPE_DIRECTORY, FileInfo, LOCAL_DEVICE_ID, ShortID, Vector,
};
use sha2::{Digest, Sha256};

use crate::db_service::new_service;
use crate::db_update::wrap;
use crate::{DB, open};

pub(crate) const FOLDER_ID: &str = "test";
pub(crate) const BLOCK_SIZE: i64 = 128 << 10;

/// A database in a fresh temporary directory, closed and removed when
/// dropped (Go's `t.TempDir()` and `t.Cleanup(db.Close)`).
pub(crate) struct TestDB {
    pub(crate) db: Arc<DB>,
    _dir: tempfile::TempDir,
}

impl std::ops::Deref for TestDB {
    type Target = Arc<DB>;
    fn deref(&self) -> &Arc<DB> {
        &self.db
    }
}

impl Drop for TestDB {
    fn drop(&mut self) {
        if let Err(err) = self.db.close()
            && !std::thread::panicking()
        {
            panic!("close: {err}");
        }
    }
}

pub(crate) fn open_temp() -> TestDB {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path().to_str().unwrap(), &[]).unwrap();
    TestDB { db, _dir: dir }
}

/// Go's `protocol.DeviceID{b}`.
pub(crate) fn dev(b: u8) -> DeviceID {
    let mut d = [0u8; 32];
    d[0] = b;
    DeviceID(d)
}

#[test]
fn test_basics() {
    let sdb = open_temp();

    // Some local files
    let local = vec![
        gen_file("test1", 1, 0),
        gen_dir("test2", 0),
        gen_file("test2/a", 2, 0),
        gen_file("test2/b", 3, 0),
    ];
    sdb.update(FOLDER_ID, LOCAL_DEVICE_ID, &local, &[]).unwrap();

    // Some remote files
    let mut remote = vec![
        gen_file("test3", 3, 101),
        gen_file("test4", 4, 102),
        gen_file("test1", 5, 103),
    ];
    // All newer than the local ones
    for r in &mut remote {
        r.version = std::mem::take(&mut r.version).update(ShortID(42));
    }
    sdb.update(FOLDER_ID, dev(42), &remote, &[]).unwrap();
    const LOCAL_SIZE: i64 = (1 + 2 + 3) * BLOCK_SIZE;
    const REMOTE_SIZE: i64 = (3 + 4 + 5) * BLOCK_SIZE;
    const GLOBAL_SIZE: i64 = (2 + 3 + 3 + 4 + 5) * BLOCK_SIZE;
    const NEED_SIZE_LOCAL: i64 = REMOTE_SIZE;
    const NEED_SIZE_REMOTE: i64 = (2 + 3) * BLOCK_SIZE;

    // SchemaVersion
    {
        let tx = sdb.sql.begin().unwrap();
        let ver = sdb.get_applied_schema_version(&tx).unwrap();
        assert_eq!(
            ver.schema_version,
            crate::basedb::CURRENT_SCHEMA_VERSION,
            "SchemaVersion: should be version 1: {ver:?}"
        );
        let d = go::time::now().sub_nanos(&ver.applied_time());
        assert!(
            (0..=60_000_000_000).contains(&d),
            "SchemaVersion: suspicious applied tim: {ver:?}"
        );
    }

    // Local
    {
        let fi = sdb
            .get_device_file(FOLDER_ID, LOCAL_DEVICE_ID, "test2/a") // exists
            .unwrap()
            .expect("Local: not found");
        assert_eq!(fi.name, "test2/a", "Local: should have got test2/a");
        assert_eq!(fi.blocks.len(), 2, "Local: expected two blocks");

        let ok = sdb
            .get_device_file(FOLDER_ID, LOCAL_DEVICE_ID, "test3") // does not exist
            .unwrap();
        assert!(ok.is_none(), "Local: should be not found");
    }

    // Global
    {
        let fi = sdb
            .get_global_file(FOLDER_ID, "test1")
            .unwrap()
            .expect("Global: not found");
        assert_eq!(fi.size, 5 * BLOCK_SIZE, "Global: should be the remote file");
    }

    // AllLocal
    {
        let have = must_collect(sdb.all_local_files(FOLDER_ID, LOCAL_DEVICE_ID));
        assert_eq!(have.len(), 4, "AllLocal: expected four files: {have:?}");
        let have = must_collect(sdb.all_local_files(FOLDER_ID, dev(42)));
        assert_eq!(have.len(), 3, "AllLocal: expected three files: {have:?}");
    }

    // AllNeededNamesLocal
    {
        let need = fi_names(&must_collect(sdb.all_needed_global_files(
            FOLDER_ID,
            LOCAL_DEVICE_ID,
            config::PULL_ORDER_ALPHABETIC,
            0,
            0,
        )));
        assert!(
            need.len() == 3 && need[0] == "test1",
            "expected three files, ordered alphabetically: {need:?}"
        );

        let need = fi_names(&must_collect(sdb.all_needed_global_files(
            FOLDER_ID,
            LOCAL_DEVICE_ID,
            config::PULL_ORDER_ALPHABETIC,
            1,
            0,
        )));
        assert!(
            need.len() == 1 && need[0] == "test1",
            "expected one file, limited, ordered alphabetically: {need:?}"
        );
        let need = fi_names(&must_collect(sdb.all_needed_global_files(
            FOLDER_ID,
            LOCAL_DEVICE_ID,
            config::PULL_ORDER_LARGEST_FIRST,
            0,
            0,
        )));
        assert!(
            need.len() == 3 && need[0] == "test1", // largest
            "expected three files, ordered largest to smallest: {need:?}"
        );
        let need = fi_names(&must_collect(sdb.all_needed_global_files(
            FOLDER_ID,
            LOCAL_DEVICE_ID,
            config::PULL_ORDER_SMALLEST_FIRST,
            0,
            0,
        )));
        assert!(
            need.len() == 3 && need[0] == "test3", // smallest
            "expected three files, ordered smallest to largest: {need:?}"
        );

        let need = fi_names(&must_collect(sdb.all_needed_global_files(
            FOLDER_ID,
            LOCAL_DEVICE_ID,
            config::PULL_ORDER_NEWEST_FIRST,
            0,
            0,
        )));
        assert!(
            need.len() == 3 && need[0] == "test1", // newest
            "expected three files, ordered newest to oldest: {need:?}"
        );
        let need = fi_names(&must_collect(sdb.all_needed_global_files(
            FOLDER_ID,
            LOCAL_DEVICE_ID,
            config::PULL_ORDER_OLDEST_FIRST,
            0,
            0,
        )));
        assert!(
            need.len() == 3 && need[0] == "test3", // oldest
            "expected three files, ordered oldest to newest: {need:?}"
        );
    }

    // LocalSize
    {
        // Local device

        let c = sdb.count_local(FOLDER_ID, LOCAL_DEVICE_ID).unwrap();
        assert_eq!(c.files, 3, "LocalSize: one file expected: {c}");
        assert_eq!(c.directories, 1, "LocalSize: one directory expected: {c}");
        assert_eq!(c.bytes, LOCAL_SIZE, "LocalSize: size unexpected: {c}");

        // Other device

        let c = sdb.count_local(FOLDER_ID, dev(42)).unwrap();
        assert_eq!(c.files, 3, "LocalSize: three files expected: {c}");
        assert_eq!(c.directories, 0, "LocalSize: no directories expected: {c}");
        assert_eq!(c.bytes, REMOTE_SIZE, "LocalSize: size unexpected: {c}");
    }

    // GlobalSize
    {
        let c = sdb.count_global(FOLDER_ID).unwrap();
        assert_eq!(c.files, 5, "GlobalSize: five files expected: {c}");
        assert_eq!(c.directories, 1, "GlobalSize: one directory expected: {c}");
        assert_eq!(c.bytes, GLOBAL_SIZE, "GlobalSize: size unexpected: {c}");
    }

    // NeedSizeLocal
    {
        let c = sdb.count_need(FOLDER_ID, LOCAL_DEVICE_ID).unwrap();
        assert_eq!(c.files, 3, "NeedSizeLocal: three files expected: {c}");
        assert_eq!(
            c.directories, 0,
            "NeedSizeLocal: no directories expected: {c}"
        );
        assert_eq!(
            c.bytes, NEED_SIZE_LOCAL,
            "NeedSizeLocal: size unexpected: {c}"
        );
    }

    // NeedSizeRemote
    {
        let c = sdb.count_need(FOLDER_ID, dev(42)).unwrap();
        assert_eq!(c.files, 2, "NeedSizeRemote: two files expected: {c}");
        assert_eq!(
            c.directories, 1,
            "NeedSizeRemote: one directory expected: {c}"
        );
        assert_eq!(
            c.bytes, NEED_SIZE_REMOTE,
            "NeedSizeRemote: size unexpected: {c}"
        );
    }

    // Folders
    {
        let folders = sdb.list_folders().unwrap();
        assert!(
            folders.len() == 1 && folders[0] == FOLDER_ID,
            "Folders: expected one folder: {folders:?}"
        );
    }

    // DevicesForFolder
    {
        let devs = sdb.list_devices_for_folder("test").unwrap();
        assert!(
            devs.len() == 1 && devs[0] == dev(42),
            "DevicesForFolder: expected one device: {devs:?}"
        );
    }

    // Sequence
    {
        let iid = sdb.get_index_id(FOLDER_ID, LOCAL_DEVICE_ID).unwrap();
        assert_ne!(iid.0, 0, "Sequence: expected index ID");

        let seq = sdb.get_device_sequence(FOLDER_ID, LOCAL_DEVICE_ID).unwrap();
        assert_eq!(
            seq, 4,
            "Sequence: expected local sequence to match number of files inserted"
        );

        let seq = sdb.get_device_sequence(FOLDER_ID, dev(42)).unwrap();
        assert_eq!(
            seq, 103,
            "Sequence: expected remote sequence to match highest sent"
        );

        // Non-existent should be zero and no error
        let seq = sdb.get_device_sequence("trolol", LOCAL_DEVICE_ID).unwrap();
        assert_eq!(seq, 0, "Sequence: expected zero sequence");
        let seq = sdb.get_device_sequence("trolol", dev(42)).unwrap();
        assert_eq!(seq, 0, "Sequence: expected zero sequence");
        let seq = sdb.get_device_sequence(FOLDER_ID, dev(99)).unwrap();
        assert_eq!(seq, 0, "Sequence: expected zero sequence");
    }

    // AllGlobalPrefix
    {
        let vals: Vec<FileMetadata> = must_collect(sdb.all_global_files_prefix(FOLDER_ID, "test2"));

        // Vals should be test2, test2/a, test2/b
        assert_eq!(
            vals.len(),
            3,
            "AllGlobalPrefix: expected three items: {vals:?}"
        );
        assert_eq!(vals[0].name, "test2", "AllGlobalPrefix: {vals:?}");

        // Empty prefix should be all the files
        let vals = must_collect(sdb.all_global_files_prefix(FOLDER_ID, ""));
        assert_eq!(
            vals.len(),
            6,
            "AllGlobalPrefix: expected six items: {vals:?}"
        );
    }

    // AllLocalPrefix
    {
        let vals =
            must_collect(sdb.all_local_files_with_prefix(FOLDER_ID, LOCAL_DEVICE_ID, "test2"));

        // Vals should be test2, test2/a, test2/b
        assert_eq!(
            vals.len(),
            3,
            "AllLocalPrefix: expected three items: {vals:?}"
        );
        assert_eq!(vals[0].name, "test2", "AllLocalPrefix: {vals:?}");

        // Empty prefix should be all the files
        let vals = must_collect(sdb.all_local_files_with_prefix(FOLDER_ID, LOCAL_DEVICE_ID, ""));

        assert_eq!(
            vals.len(),
            4,
            "AllLocalPrefix: expected four items: {vals:?}"
        );
    }

    // AllLocalSequenced
    {
        let vals = must_collect(sdb.all_local_files_by_sequence(FOLDER_ID, LOCAL_DEVICE_ID, 3, 0));

        // Vals should be test2/a, test2/b
        assert_eq!(
            vals.len(),
            2,
            "AllLocalSequenced: expected three items: {vals:?}"
        );
        assert!(
            vals[0].name == "test2/a" && vals[0].sequence == 3,
            "AllLocalSequenced: {vals:?}"
        );
    }
}

#[test]
fn test_prefix_globbing() {
    let sdb = open_temp();

    // Some local files
    let local = vec![
        gen_file("test1", 1, 0),
        gen_dir("test2", 0),
        gen_file("test2/a", 2, 0),
        gen_dir("test2/b", 0),
        gen_file("test2/b/c", 3, 0),
    ];
    sdb.update(FOLDER_ID, LOCAL_DEVICE_ID, &local, &[]).unwrap();

    let vals = must_collect(sdb.all_local_files_with_prefix(FOLDER_ID, LOCAL_DEVICE_ID, "test2"));

    // Vals should be test2, test2/a, test2/b, test2/b/c
    assert_eq!(vals.len(), 4, "expected four items: {vals:?}");
    assert!(
        vals[0].name == "test2" && vals[3].name == "test2/b/c",
        "{vals:?}"
    );

    // Empty prefix should be all the files
    let vals = must_collect(sdb.all_local_files_with_prefix(FOLDER_ID, LOCAL_DEVICE_ID, ""));

    assert_eq!(vals.len(), 5, "expected five items: {vals:?}");

    // Same as partial prefix
    let vals = must_collect(sdb.all_local_files_with_prefix(FOLDER_ID, LOCAL_DEVICE_ID, "tes"));

    assert_eq!(vals.len(), 5, "expected five items: {vals:?}");

    // Prefix should be case sensitive, so no match here
    let vals = must_collect(sdb.all_local_files_with_prefix(FOLDER_ID, LOCAL_DEVICE_ID, "tEsT2"));

    assert_eq!(vals.len(), 0, "expected no items: {vals:?}");

    // Subdir should match
    let vals = must_collect(sdb.all_local_files_with_prefix(FOLDER_ID, LOCAL_DEVICE_ID, "test2/b"));

    assert_eq!(vals.len(), 2, "expected two items: {vals:?}");
}

#[test]
fn test_prefix_globbing_star() {
    let sdb = open_temp();

    // Some local files
    let local = vec![
        gen_file("test1a", 1, 0),
        gen_file("test*a", 2, 0),
        gen_file("test2a", 3, 0),
    ];
    sdb.update(FOLDER_ID, LOCAL_DEVICE_ID, &local, &[]).unwrap();

    let vals = must_collect(sdb.all_local_files_with_prefix(FOLDER_ID, LOCAL_DEVICE_ID, "test*a"));

    // Vals should be test*a
    assert_eq!(vals.len(), 1, "expected one item: {vals:?}");
    assert_eq!(vals[0].name, "test*a", "{vals:?}");
}

#[test]
fn test_availability() {
    let db = open_temp();

    const FOLDER_ID: &str = "test";

    // Some local files
    db.update(
        FOLDER_ID,
        LOCAL_DEVICE_ID,
        &[gen_file("test1", 1, 0), gen_file("test2", 2, 0)],
        &[],
    )
    .unwrap();

    // Some remote files
    db.update(
        FOLDER_ID,
        dev(42),
        &[gen_file("test2", 2, 1), gen_file("test3", 3, 2)],
        &[],
    )
    .unwrap();

    // Further remote files
    db.update(
        FOLDER_ID,
        dev(45),
        &[gen_file("test3", 3, 1), gen_file("test4", 4, 2)],
        &[],
    )
    .unwrap();

    let a = db.get_global_availability(FOLDER_ID, "test1").unwrap();
    assert_eq!(a.len(), 0, "expected no availability (only local): {a:?}");

    let a = db.get_global_availability(FOLDER_ID, "test2").unwrap();
    assert!(
        a.len() == 1 && a[0] == dev(42),
        "expected one availability (only 42): {a:?}"
    );

    let a = db.get_global_availability(FOLDER_ID, "test3").unwrap();
    assert!(
        a.len() == 2 && a[0] == dev(42) && a[1] == dev(45),
        "expected two availabilities (both remotes): {a:?}"
    );
}

#[test]
fn test_drop_files_named() {
    let db = open_temp();

    const FOLDER_ID: &str = "test";

    // Some local files
    db.update(
        FOLDER_ID,
        LOCAL_DEVICE_ID,
        &[gen_file("test1", 1, 0), gen_file("test2", 2, 0)],
        &[],
    )
    .unwrap();

    // Drop test1
    db.drop_files_named(FOLDER_ID, LOCAL_DEVICE_ID, &["test1".to_string()])
        .unwrap();

    // Check
    let r = db.get_device_file(FOLDER_ID, LOCAL_DEVICE_ID, "test1");
    assert!(matches!(r, Ok(None)), "expected to not exist: {r:?}");
    let c = db.count_local(FOLDER_ID, LOCAL_DEVICE_ID).unwrap();
    assert_eq!(c.files, 1, "expected count to be one: {c}");
    let r = db.get_device_file(FOLDER_ID, LOCAL_DEVICE_ID, "test2");
    assert!(matches!(r, Ok(Some(_))), "expected to exist: {r:?}");
}

#[test]
fn test_drop_folder() {
    let db = open_temp();

    // Some local files

    // Folder A
    db.update(
        "a",
        LOCAL_DEVICE_ID,
        &[gen_file("test1", 1, 0), gen_file("test2", 2, 0)],
        &[],
    )
    .unwrap();

    // Folder B
    db.update(
        "b",
        LOCAL_DEVICE_ID,
        &[gen_file("test1", 1, 0), gen_file("test2", 2, 0)],
        &[],
    )
    .unwrap();

    // Drop A
    db.drop_folder("a").unwrap();

    // Check
    let r = db.get_device_file("a", LOCAL_DEVICE_ID, "test1");
    assert!(matches!(r, Ok(None)), "expected to not exist: {r:?}");
    let c = db.count_local("a", LOCAL_DEVICE_ID).unwrap();
    assert_eq!(c.files, 0, "expected count to be zero: {c}");

    let r = db.get_device_file("b", LOCAL_DEVICE_ID, "test1");
    assert!(matches!(r, Ok(Some(_))), "expected to exist: {r:?}");
    let c = db.count_local("b", LOCAL_DEVICE_ID).unwrap();
    assert_eq!(c.files, 2, "expected count to be two: {c}");
}

#[test]
fn test_drop_device() {
    let db = open_temp();

    // Some local files

    // Device 1
    db.update(
        "a",
        dev(1),
        &[gen_file("test1", 1, 1), gen_file("test2", 2, 2)],
        &[],
    )
    .unwrap();

    // Device 2
    db.update(
        "a",
        dev(2),
        &[gen_file("test1", 1, 1), gen_file("test2", 2, 2)],
        &[],
    )
    .unwrap();

    // Drop 1
    db.drop_device(dev(1)).unwrap();

    // Check
    let r = db.get_device_file("a", dev(1), "test1");
    assert!(matches!(r, Ok(None)), "expected to not exist: {r:?}");
    let c = db.count_local("a", dev(1)).unwrap();
    assert_eq!(c.files, 0, "expected count to be zero: {c}");
    let r = db.get_device_file("a", dev(2), "test1");
    assert!(matches!(r, Ok(Some(_))), "expected to exist: {r:?}");
    let c = db.count_local("a", dev(2)).unwrap();
    assert_eq!(c.files, 2, "expected count to be two: {c}");

    // Drop something that doesn't exist
    db.drop_device(dev(99)).unwrap();
}

#[test]
fn test_drop_all_files() {
    let db = open_temp();

    // Some local files

    // Device 1 folder A
    db.update(
        "a",
        dev(1),
        &[gen_file("test1", 1, 1), gen_file("test2", 2, 2)],
        &[],
    )
    .unwrap();

    // Device 1 folder B
    db.update(
        "b",
        dev(1),
        &[gen_file("test1", 1, 1), gen_file("test2", 2, 2)],
        &[],
    )
    .unwrap();

    // The sequence is non-zero before the drop
    let seq = db.get_device_sequence("a", dev(1)).unwrap();
    assert_ne!(seq, 0, "expected non-zero sequence before drop");

    // Drop folder A
    db.drop_all_files("a", dev(1)).unwrap();

    // Check
    let r = db.get_device_file("a", dev(1), "test1");
    assert!(matches!(r, Ok(None)), "expected to not exist: {r:?}");
    let c = db.count_local("a", dev(1)).unwrap();
    assert_eq!(c.files, 0, "expected count to be zero: {c}");
    let r = db.get_device_file("b", dev(1), "test1");
    assert!(matches!(r, Ok(Some(_))), "expected to exist: {r:?}");
    let c = db.count_local("b", dev(1)).unwrap();
    assert_eq!(c.files, 2, "expected count to be two: {c}");

    // The device sequence for the dropped folder is reset to zero.
    let seq = db.get_device_sequence("a", dev(1)).unwrap();
    assert_eq!(
        seq, 0,
        "expected sequence to be reset to zero after DropAllFiles"
    );
    // Sequence for the untouched folder is unaffected.
    let seq = db.get_device_sequence("b", dev(1)).unwrap();
    assert_ne!(seq, 0, "expected non-zero sequence for untouched folder");

    // Drop things that don't exist
    db.drop_all_files("a", dev(99)).unwrap();
    db.drop_all_files("trolol", dev(1)).unwrap();
    db.drop_all_files("trolol", dev(99)).unwrap();
}

#[test]
fn test_drop_folder_device() {
    let db = open_temp();

    // Files from device 1 in folder a
    db.update(
        "a",
        dev(1),
        &[gen_file("test1", 1, 101), gen_file("test2", 2, 102)],
        &[],
    )
    .unwrap();

    // Device 1 has an index ID.
    db.set_index_id("a", dev(1), protocol::IndexID(0xdeadbeef))
        .unwrap();
    let id = db.get_index_id("a", dev(1)).unwrap();
    assert_eq!(
        id,
        protocol::IndexID(0xdeadbeef),
        "expected index ID to be set, got {id}"
    );

    // Drop device 1 from folder a
    db.drop_folder_device("a", dev(1)).unwrap();

    // Files for device 1 in folder a are gone
    let r = db.get_device_file("a", dev(1), "test1");
    assert!(
        matches!(r, Ok(None)),
        "expected device 1 file in folder A to not exist: {r:?}"
    );
    let c = db.count_local("a", dev(1)).unwrap();
    assert_eq!(
        c.files, 0,
        "expected device 1 count in folder A to be zero: {c}"
    );

    // The index ID for device 1 in folder A is gone.
    let id = db.get_index_id("a", dev(1)).unwrap();
    assert_eq!(id.0, 0, "expected index ID to be cleared, got {id}");
    let seq = db.get_device_sequence("a", dev(1)).unwrap();
    assert_eq!(
        seq, 0,
        "expected sequence to be zero after DropFolderDevice"
    );
}

#[test]
fn test_concurrent_update() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path().join("db").to_str().unwrap(), &[]).unwrap();

    const FOLDER_ID: &str = "test";

    let files = Arc::new(vec![
        gen_file("test1", 1, 1),
        gen_file("test2", 2, 2),
        gen_file("test3", 3, 3),
        gen_file("test4", 4, 4),
    ]);

    const N: u8 = 32;
    let handles: Vec<_> = (0..N)
        .map(|i| {
            let db = db.clone();
            let files = files.clone();
            std::thread::spawn(move || {
                let mut d = [0u8; 32];
                d[0] = i;
                d[1] = i;
                d[2] = i;
                db.update(FOLDER_ID, DeviceID(d), &files, &[])
            })
        })
        .collect();
    for (i, h) in handles.into_iter().enumerate() {
        if let Err(err) = h.join().unwrap() {
            panic!("{i}: {err}");
        }
    }
    db.close().unwrap();
}

#[test]
fn test_concurrent_update_select() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path().join("db").to_str().unwrap(), &[]).unwrap();

    const FOLDER_ID: &str = "test";

    // Some local files
    let files = vec![
        gen_file("test1", 1, 1),
        gen_file("test2", 2, 2),
        gen_file("test3", 3, 3),
        gen_file("test4", 4, 4),
    ];

    // Insert the files for a remote device
    db.update(FOLDER_ID, dev(42), &files, &[]).unwrap();

    // Iterate over handled files and insert them for the local device.
    // This is similar to a pattern we have in other places and should
    // work.
    let mut handled = 0;
    let (it, err_fn) = db.all_needed_global_files(
        FOLDER_ID,
        LOCAL_DEVICE_ID,
        config::PULL_ORDER_ALPHABETIC,
        0,
        0,
    );
    it(&mut |mut glob| {
        glob.version = std::mem::take(&mut glob.version).update(ShortID(1));
        db.update(FOLDER_ID, LOCAL_DEVICE_ID, &[glob], &[]).unwrap();
        handled += 1;
        true
    });
    err_fn().unwrap();

    assert_eq!(handled, files.len(), "should have handled all the files");
    db.close().unwrap();
}

#[test]
fn test_all_for_blocks_hash() {
    let sdb = open_temp();

    // test1 is unique, while test2 and test3 have the same blocks and hence
    // the same blocks hash

    let mut files = vec![
        gen_file("test1", 1, 1),
        gen_file("test2", 2, 2),
        gen_file("test3", 3, 3),
    ];
    files[2].blocks = files[1].blocks.clone();

    sdb.update(FOLDER_ID, LOCAL_DEVICE_ID, &files, &[]).unwrap();

    // Check test1

    let test1 = sdb
        .get_device_file(FOLDER_ID, LOCAL_DEVICE_ID, "test1")
        .unwrap()
        .expect("expected to exist");

    let vals = must_collect(sdb.all_local_files_with_blocks_hash(FOLDER_ID, &test1.blocks_hash));
    assert_eq!(vals.len(), 1, "expected one file to match: {vals:?}");

    // Check test2 which also matches test3

    let test2 = sdb
        .get_device_file(FOLDER_ID, LOCAL_DEVICE_ID, "test2")
        .unwrap()
        .expect("expected to exist");

    let vals = must_collect(sdb.all_local_files_with_blocks_hash(FOLDER_ID, &test2.blocks_hash));
    assert_eq!(vals.len(), 2, "expected two files to match: {vals:?}");
    assert_eq!(vals[0].name, "test2", "expected test2: {:?}", vals[0]);
    assert_eq!(vals[1].name, "test3", "expected test3: {:?}", vals[1]);
}

#[test]
fn test_blocklist_garbage_collection() {
    let sdb = open_temp();
    let svc = new_service(sdb.db.clone(), Duration::from_secs(3600));

    // Add three files

    let files = vec![
        gen_file("test1", 1, 1),
        gen_file("test2", 2, 2),
        gen_file("test3", 3, 3),
    ];

    sdb.update(FOLDER_ID, LOCAL_DEVICE_ID, &files, &[]).unwrap();

    // There should exist three blockslists and six blocks

    let fdb = sdb.get_folder_db(FOLDER_ID, false).unwrap();

    let count: i64 = fdb.sql.get("SELECT count(*) FROM blocklists", []).unwrap();
    assert_eq!(count, 3, "expected 3 blocklists");
    let count: i64 = fdb.sql.get("SELECT count(*) FROM blocks", []).unwrap();
    assert_eq!(count, 6, "expected 6 blocks");

    // Mark test3 as deleted, it's blocks and blocklist are now eligible for collection
    let mut files = files[2..].to_vec();
    files[0].set_deleted(ShortID(42));
    sdb.update(FOLDER_ID, LOCAL_DEVICE_ID, &files, &[]).unwrap();

    // Run garbage collection
    svc.periodic(&go::context::background()).unwrap();

    // There should exist two blockslists and four blocks

    let count: i64 = fdb.sql.get("SELECT count(*) FROM blocklists", []).unwrap();
    assert_eq!(count, 2, "expected 2 blocklists");
    let count: i64 = fdb.sql.get("SELECT count(*) FROM blocks", []).unwrap();
    assert_eq!(count, 3, "expected 3 blocks");
}

#[test]
fn test_insert_large_file() {
    let sdb = open_temp();

    // Add a large file (many blocks)

    let files = vec![gen_file("test1", 16000, 1)];
    sdb.update(FOLDER_ID, LOCAL_DEVICE_ID, &files, &[]).unwrap();

    // Verify all the blocks are here

    for (i, block) in files[0].blocks.iter().enumerate() {
        let (it, err_fn) = sdb.all_local_blocks_with_hash(FOLDER_ID, &block.hash);
        let bs = itererr::collect(it, err_fn).unwrap();
        assert!(!bs.is_empty(), "missing blocks for {i}");
    }
}

#[test]
fn test_error_wrap() {
    // Go's first check, that a nil error wraps to nil, has no Rust
    // counterpart: wrap! is only called on an error.

    let foo_err = errors::new("foo");
    let err = wrap!(foo_err.clone());
    assert_eq!(err.to_string(), "testerrorwrap: foo");

    let err = wrap!(foo_err, "bar", "baz");
    assert_eq!(err.to_string(), "testerrorwrap (bar, baz): foo");
}

#[test]
fn test_strange_deleted_global_bug() {
    // This exercises an edge case with serialisation and ordering of
    // version vectors. It does not need to make sense, it just needs to
    // pass.

    let sdb = open_temp();

    // One remote device announces the original version of the file

    let mut file = gen_file("test", 1, 1);
    file.version = Vector {
        counters: vec![protocol::Counter {
            id: ShortID(35494436325452),
            value: 1742900373,
        }],
    };
    let _ = sdb.update(FOLDER_ID, dev(42), std::slice::from_ref(&file), &[]);

    // Another one announces a newer one that is deleted

    let mut del = file.clone();
    del.set_deleted(ShortID(43));
    del.version = Vector {
        counters: vec![
            protocol::Counter {
                id: ShortID(55445057455644),
                value: 1742918457,
            },
            protocol::Counter {
                id: ShortID(35494436325452),
                value: 1742900373,
            },
        ],
    };
    let _ = sdb.update(FOLDER_ID, dev(43), &[del], &[]);

    // We have an instance of the original file

    let _ = sdb.update(FOLDER_ID, LOCAL_DEVICE_ID, &[file], &[]);

    // Which one is the global? It should be the deleted one, clearly.

    let g = sdb
        .get_global_file(FOLDER_ID, "test")
        .unwrap()
        .unwrap_or_default();
    assert!(g.deleted, "should be deleted: {g:?}");
}

#[test]
fn test_open_special_name() {
    let dir = tempfile::tempdir().unwrap();

    // Create a "base" dir that is in the way if the path becomes
    // incorrectly truncated in the next steps.
    let base = dir.path().join("test");
    std::fs::create_dir(&base).unwrap();
    let base = base.to_str().unwrap().to_string();

    // Should be able to open a path with a hash sign in it.
    let p1 = format!("{base}#foo");
    let db = open(&p1, &[]).unwrap();
    let _ = db.close();

    // Should be able to open a path with something that looks like
    // query params.
    let p2 = format!("{base}?foo=bar");
    let db = open(&p2, &[]).unwrap();
    let _ = db.close();

    // Better not a have problem with a single ampersand either.
    let p2 = format!("{base}&foo");
    let db = open(&p2, &[]).unwrap();
    let _ = db.close();
}

#[test]
fn test_blocks_inserted() {
    // Verifies that blocks are inserted after syncing a file

    let sdb = open_temp();

    // Add remote file

    let files = vec![gen_file("test1", 100, 1)];
    sdb.update(FOLDER_ID, dev(42), &files, &[]).unwrap();

    // Add the same file locally

    sdb.update(FOLDER_ID, LOCAL_DEVICE_ID, &files, &[]).unwrap();

    // Verify all the blocks are here

    for (i, block) in files[0].blocks.iter().enumerate() {
        let (it, err_fn) = sdb.all_local_blocks_with_hash(FOLDER_ID, &block.hash);
        let bs = itererr::collect(it, err_fn).unwrap();
        assert!(!bs.is_empty(), "missing blocks for {i}");
    }
}

pub(crate) fn must_collect<T>((it, err_fn): (Seq<'_, T>, ErrFn<'_>)) -> Vec<T> {
    itererr::collect(it, err_fn).unwrap()
}

pub(crate) fn fi_names(fs: &[FileInfo]) -> Vec<String> {
    fs.iter().map(|fi| fi.name.clone()).collect()
}

pub(crate) fn gen_dir(name: &str, seq: i64) -> FileInfo {
    FileInfo {
        name: name.to_string(),
        r#type: FILE_INFO_TYPE_DIRECTORY,
        modified_s: go::time::now().unix(),
        modified_by: ShortID(1),
        sequence: seq,
        version: Vector::default().update(ShortID(1)),
        permissions: 0o755,
        modified_ns: 12345678,
        ..Default::default()
    }
}

pub(crate) fn gen_file(name: &str, num_blocks: i64, seq: i64) -> FileInfo {
    let ts = strictly_monotonic_nanos();
    let s = ts / 1_000_000_000;
    let ns = (ts % 1_000_000_000) as i32;
    FileInfo {
        name: name.to_string(),
        size: num_blocks * BLOCK_SIZE,
        modified_s: s,
        modified_by: ShortID(1),
        version: Vector::default().update(ShortID(1)),
        sequence: seq,
        blocks: gen_blocks(name, 0, num_blocks),
        permissions: 0o644,
        modified_ns: ns,
        raw_block_size: BLOCK_SIZE as i32,
        ..Default::default()
    }
}

pub(crate) fn gen_blocks(name: &str, seed: u64, count: i64) -> Vec<BlockInfo> {
    (0..count)
        .map(|i| BlockInfo {
            hash: gen_block_hash(name, seed, i as u64),
            size: BLOCK_SIZE,
            offset: BLOCK_SIZE * i,
        })
        .collect()
}

fn gen_block_hash(name: &str, seed: u64, index: u64) -> Vec<u8> {
    let mut bs: [u8; 32] = Sha256::digest(name.as_bytes()).into();
    for (i, b) in seed.to_le_bytes().iter().enumerate() {
        bs[i] ^= b;
    }
    for (i, b) in index.to_le_bytes().iter().enumerate() {
        bs[i] ^= b;
    }
    bs.to_vec()
}

/// Go's `internal/timeutil.StrictlyMonotonicNanos` (a test-only
/// dependency there): the current Unix time in nanoseconds, strictly
/// greater than any value returned before.
fn strictly_monotonic_nanos() -> i64 {
    static PREV_NANOS: AtomicI64 = AtomicI64::new(0);
    loop {
        let old = PREV_NANOS.load(Ordering::SeqCst);
        let now = go::time::now().unix_nano().max(old + 1);
        if PREV_NANOS
            .compare_exchange(old, now, Ordering::SeqCst, Ordering::SeqCst)
            .is_ok()
        {
            return now;
        }
    }
}
