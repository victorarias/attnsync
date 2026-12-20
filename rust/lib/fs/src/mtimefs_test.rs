// Conversion of lib/fs/mtimefs_test.go.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use go::errors::{self, Error};
use go::filepath;
use go::time::Time;

use crate::basicfs::FILESYSTEM_TYPE_BASIC;
use crate::filesystem::{FileMode, Filesystem, new_filesystem, unwrap_filesystem, write_file};
#[cfg(target_os = "macos")]
use crate::mtimefs::with_case_insensitivity;
use crate::mtimefs::{ChtimesFn, Database, MtimeFS, MtimeFSOption, new_mtime_option};
use crate::walkfs::WalkFilesystem;

const HOUR: Duration = Duration::from_secs(3600);

fn set_chtimes(fs: &MtimeFS, f: ChtimesFn) {
    *fs.chtimes.write().unwrap() = f;
}

#[test]
fn test_mtime_fs() {
    let td = tempfile::tempdir().unwrap();
    let td_path = td.path().to_str().unwrap();
    std::fs::create_dir(td.path().join("testdata")).unwrap();
    std::fs::write(td.path().join("testdata/exists0"), "hello").unwrap();
    std::fs::write(td.path().join("testdata/exists1"), "hello").unwrap();
    std::fs::write(td.path().join("testdata/exists2"), "hello").unwrap();

    // a random time with nanosecond precision
    let test_time = go::time::unix(1234567890, 123456789);

    let mtimefs = new_mtime_fs(td_path, Arc::new(MapStore::default()), &[]);

    // Do one Chtimes call that will go through to the normal filesystem
    set_chtimes(&mtimefs, Box::new(crate::os::chtimes));
    if let Err(err) = mtimefs.chtimes("testdata/exists0", test_time, test_time) {
        panic!("Should not have failed: {err}");
    }

    // Do one call that gets an error back from the underlying Chtimes
    set_chtimes(&mtimefs, Box::new(fail_chtimes));
    if let Err(err) = mtimefs.chtimes("testdata/exists1", test_time, test_time) {
        panic!("Should not have failed: {err}");
    }

    // Do one call that gets struck by an exceptionally evil Chtimes
    set_chtimes(&mtimefs, Box::new(evil_chtimes));
    if let Err(err) = mtimefs.chtimes("testdata/exists2", test_time, test_time) {
        panic!("Should not have failed: {err}");
    }

    // All of the calls were successful, so an Lstat on them should return
    // the test timestamp.

    for file in ["testdata/exists0", "testdata/exists1", "testdata/exists2"] {
        let info = mtimefs.lstat(file).expect("Lstat shouldn't fail");
        assert!(
            info.mod_time().equal(&test_time),
            "Time mismatch; {:?} != expected {test_time:?}",
            info.mod_time()
        );
    }

    // The two last files should certainly not have the correct timestamp
    // when looking directly on disk though.

    for file in ["testdata/exists1", "testdata/exists2"] {
        let info =
            crate::os::lstat(&filepath::join(&[td_path, file])).expect("Lstat shouldn't fail");
        assert!(
            !info.mod_time().equal(&test_time),
            "Unexpected time match; {:?} == {test_time:?}",
            info.mod_time()
        );
    }

    // Changing the timestamp on disk should be reflected in a new Lstat
    // call. Choose a time that is likely to be able to be on all reasonable
    // filesystems.

    let test_time = go::time::now()
        .add(5 * HOUR)
        .truncate(Duration::from_secs(60));
    let _ = crate::os::chtimes(
        &filepath::join(&[td_path, "testdata/exists0"]),
        test_time,
        test_time,
    );
    let info = mtimefs
        .lstat("testdata/exists0")
        .expect("Lstat shouldn't fail");
    assert!(
        info.mod_time().equal(&test_time),
        "Time mismatch; {:?} != expected {test_time:?}",
        info.mod_time()
    );
}

#[test]
fn test_mtime_fs_walk() {
    let dir = tempfile::tempdir().unwrap();

    let (mtimefs, walk_fs) = new_mtime_fs_with_walk(
        dir.path().to_str().unwrap(),
        Arc::new(MapStore::default()),
        &[],
    );
    let underlying = mtimefs.underlying().unwrap();
    set_chtimes(&mtimefs, Box::new(fail_chtimes));

    std::fs::write(dir.path().join("file"), "hello").unwrap();

    let old_stat = mtimefs.lstat("file").unwrap();

    let new_time = go::time::now().add_nanos(-2 * 3600 * 1_000_000_000);

    mtimefs.chtimes("file", new_time, new_time).unwrap();

    let new_stat = mtimefs.lstat("file").unwrap();
    assert!(
        new_stat.mod_time().equal(&new_time),
        "expected time {new_time:?}, lstat time {:?}",
        new_stat.mod_time()
    );

    let underlying_stat = underlying.lstat("file").unwrap();
    assert!(
        underlying_stat.mod_time().equal(&old_stat.mod_time()),
        "expected time {:?}, lstat time {:?}",
        old_stat.mod_time(),
        underlying_stat.mod_time()
    );

    let mut found = false;
    let _ = walk_fs.walk("", &mut |path, info, _err| {
        if path == "file" {
            found = true;
            let info = info.expect("file has info");
            assert!(
                info.mod_time().equal(&new_time),
                "expected time {new_time:?}, lstat time {:?}",
                info.mod_time()
            );
        }
        Ok(())
    });

    assert!(found, "did not find");
}

#[test]
fn test_mtime_fs_open() {
    let dir = tempfile::tempdir().unwrap();

    let mtimefs = new_mtime_fs(
        dir.path().to_str().unwrap(),
        Arc::new(MapStore::default()),
        &[],
    );
    let underlying = mtimefs.underlying().unwrap();
    set_chtimes(&mtimefs, Box::new(fail_chtimes));

    std::fs::write(dir.path().join("file"), "hello").unwrap();

    let old_stat = mtimefs.lstat("file").unwrap();

    let new_time = go::time::now().add_nanos(-2 * 3600 * 1_000_000_000);

    mtimefs.chtimes("file", new_time, new_time).unwrap();

    let new_stat = mtimefs.lstat("file").unwrap();
    assert!(
        new_stat.mod_time().equal(&new_time),
        "expected time {new_time:?}, lstat time {:?}",
        new_stat.mod_time()
    );

    let underlying_stat = underlying.lstat("file").unwrap();
    assert!(
        underlying_stat.mod_time().equal(&old_stat.mod_time()),
        "expected time {:?}, lstat time {:?}",
        old_stat.mod_time(),
        underlying_stat.mod_time()
    );

    let fd = mtimefs.open("file").unwrap();

    let info = fd.stat().unwrap();
    assert!(
        info.mod_time().equal(&new_time),
        "expected time {new_time:?}, lstat time {:?}",
        info.mod_time()
    );
    fd.close().unwrap();
}

#[test]
fn test_mtime_fs_insensitive() {
    // blatantly assume file systems here are case insensitive. Might be
    // a spurious failure on oddly configured systems.
    #[cfg(target_os = "macos")]
    {
        let the_test = |fs: &MtimeFS, should_succeed: bool| {
            let _ = fs.remove_all("testdata");
            let _ = fs.mkdir("testdata", FileMode(0o755));
            let _ = write_file(fs, "testdata/FiLe", b"hello", FileMode(0o644));

            // a random time with nanosecond precision
            let test_time = go::time::unix(1234567890, 123456789);

            // Do one call that gets struck by an exceptionally evil Chtimes, with a
            // different case from what is on disk.
            set_chtimes(fs, Box::new(evil_chtimes));
            if let Err(err) = fs.chtimes("testdata/fIlE", test_time, test_time) {
                panic!("Should not have failed: {err}");
            }

            // Check that we get back the mtime we set, if we were supposed to succeed.
            let info = fs.lstat("testdata/FILE").expect("Lstat shouldn't fail");
            assert_eq!(
                info.mod_time().equal(&test_time),
                should_succeed,
                "Time mismatch; got {:?}, comparison {test_time:?}",
                info.mod_time()
            );
            let _ = fs.remove_all("testdata");
        };

        // The test should fail with a case sensitive mtimefs
        let dir = tempfile::tempdir().unwrap();
        the_test(
            &new_mtime_fs(
                dir.path().to_str().unwrap(),
                Arc::new(MapStore::default()),
                &[],
            ),
            false,
        );

        // And succeed with a case insensitive one.
        let dir = tempfile::tempdir().unwrap();
        the_test(
            &new_mtime_fs(
                dir.path().to_str().unwrap(),
                Arc::new(MapStore::default()),
                &[with_case_insensitivity(true)],
            ),
            true,
        );
    }
    #[cfg(not(target_os = "macos"))]
    {
        eprintln!("need case insensitive FS");
        let _ = (write_file, FileMode(0));
    }
}

// The mapStore is a simple database

#[derive(Default)]
pub(crate) struct MapStore(Mutex<HashMap<String, (Time, Time)>>);

impl Database for MapStore {
    fn put_mtime(&self, _: &str, name: &str, real: Time, virtual_: Time) -> Result<(), Error> {
        self.0
            .lock()
            .unwrap()
            .insert(name.to_string(), (real, virtual_));
        Ok(())
    }

    fn get_mtime(&self, _: &str, name: &str) -> (Time, Time) {
        self.0
            .lock()
            .unwrap()
            .get(name)
            .copied()
            .unwrap_or_default()
    }

    fn delete_mtime(&self, _: &str, name: &str) -> Result<(), Error> {
        self.0.lock().unwrap().remove(name);
        Ok(())
    }
}

// failChtimes does nothing, and fails
fn fail_chtimes(_: &str, _: Time, _: Time) -> Result<(), Error> {
    Err(errors::new("no"))
}

// evilChtimes will set an mtime that's 300 days in the future of what was
// asked for, and truncate the time to the closest hour.
fn evil_chtimes(name: &str, mtime: Time, atime: Time) -> Result<(), Error> {
    crate::os::chtimes(
        name,
        mtime.add(300 * HOUR).truncate(HOUR),
        atime.add(300 * HOUR).truncate(HOUR),
    )
}

fn new_mtime_fs(path: &str, db: Arc<dyn Database>, options: &[MtimeFSOption]) -> Arc<MtimeFS> {
    new_mtime_fs_with_walk(path, db, options).0
}

fn new_mtime_fs_with_walk(
    path: &str,
    db: Arc<dyn Database>,
    options: &[MtimeFSOption],
) -> (Arc<MtimeFS>, Arc<WalkFilesystem>) {
    let fs = new_filesystem(
        &FILESYSTEM_TYPE_BASIC,
        path,
        &[new_mtime_option(db, "", options)],
    );
    let wfs = unwrap_filesystem::<WalkFilesystem>(&fs).expect("walk filesystem layer");
    let mfs = unwrap_filesystem::<MtimeFS>(&fs).expect("mtime filesystem layer");
    (mfs, wfs)
}
