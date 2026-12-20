// Conversion of lib/versioner/trashcan_test.go.

use std::collections::BTreeMap;
use std::io::Read;
use std::time::Duration;

use fs::Filesystem;
use go::context;
use go::filepath;

use crate::trashcan::new_trashcan;
use crate::versioner::Versioner;

fn cfg_with_versions_dir(folder: &str, versions: &str) -> config::FolderConfiguration {
    let mut cfg = config::FolderConfiguration {
        filesystem_type: config::FILESYSTEM_TYPE_BASIC,
        path: folder.to_string(),
        ..Default::default()
    };
    cfg.versioning.fs_type = config::FILESYSTEM_TYPE_BASIC;
    cfg.versioning.fs_path = versions.to_string();
    cfg
}

#[test]
fn test_trashcan_archive_restore_switcharoo() {
    // This tests that trashcan versioner restoration correctly archives existing file, because trashcan versioner
    // files are untagged, archiving existing file to replace with a restored version technically should collide in
    // in names.
    let tmp_dir1 = tempfile::tempdir().unwrap();
    let tmp_dir2 = tempfile::tempdir().unwrap();
    let tmp_dir2 = tmp_dir2.path().to_str().unwrap();

    let cfg = cfg_with_versions_dir(tmp_dir1.path().to_str().unwrap(), tmp_dir2);
    let folder_fs = cfg.filesystem(&[]);

    let versions_fs = fs::new_filesystem(&fs::FILESYSTEM_TYPE_BASIC, tmp_dir2, &[]);

    write_file(&*folder_fs, "file", "A");

    let versioner = new_trashcan(&cfg);

    versioner.archive("file").unwrap();

    let err = folder_fs.stat("file").err();
    assert!(err.as_ref().is_some_and(fs::is_not_exist), "{err:?}");

    // Check versions
    let versions = versioner.get_versions().unwrap();

    let file_versions = &versions["file"];
    assert_eq!(
        file_versions.len(),
        1,
        "unexpected number of versions: {} != 1",
        file_versions.len()
    );

    let file_version = file_versions[0];

    assert!(
        file_version.mod_time.equal(&file_version.version_time),
        "time mismatch"
    );

    let content = read_file(&*versions_fs, "file");
    assert_eq!(content, "A", "expected A got {content}");

    write_file(&*folder_fs, "file", "B");

    let version_info = versions_fs.stat("file").unwrap();

    assert!(
        version_info
            .mod_time()
            .truncate(Duration::from_secs(1))
            .equal(&file_version.mod_time),
        "time mismatch"
    );

    versioner
        .restore("file", file_version.version_time)
        .unwrap();

    let content = read_file(&*folder_fs, "file");
    assert_eq!(content, "A", "expected A got {content}");

    let content = read_file(&*versions_fs, "file");
    assert_eq!(content, "B", "expected B got {content}");
}

#[test]
fn test_trashcan_restore_deleted_file() {
    // This tests that the Trash Can restore function works correctly when the file
    // to be restored was deleted/nonexistent in the folder where the file/folder is
    // going to be restored in. (Issue: #7965)

    let tmp_dir1 = tempfile::tempdir().unwrap();
    let tmp_dir2 = tempfile::tempdir().unwrap();
    let tmp_dir2 = tmp_dir2.path().to_str().unwrap();

    let cfg = cfg_with_versions_dir(tmp_dir1.path().to_str().unwrap(), tmp_dir2);

    let folder_fs = cfg.filesystem(&[]);

    let versions_fs = fs::new_filesystem(&fs::FILESYSTEM_TYPE_BASIC, tmp_dir2, &[]);

    let versioner = new_trashcan(&cfg);

    write_file(&*folder_fs, "file", "Some content");

    versioner.archive("file").unwrap();

    // Shouldn't be in the default folder anymore, thus "deleted"
    let err = folder_fs.stat("file").err();
    assert!(err.as_ref().is_some_and(fs::is_not_exist), "{err:?}");

    // It should, however, be in the archive
    let err = versions_fs.lstat("file").err();
    assert!(!err.as_ref().is_some_and(fs::is_not_exist), "{err:?}");

    let versions = versioner.get_versions().unwrap();

    let file_versions = &versions["file"];
    assert_eq!(
        file_versions.len(),
        1,
        "unexpected number of versions: {} != 1",
        file_versions.len()
    );

    let file_version = file_versions[0];

    assert!(
        file_version.mod_time.equal(&file_version.version_time),
        "time mismatch"
    );

    // Restore the file from the archive.
    versioner
        .restore("file", file_version.version_time)
        .unwrap();

    // The file should be correctly restored
    let content = read_file(&*folder_fs, "file");
    assert_eq!(content, "Some content", "expected A got {content}");

    // It should no longer be in the archive
    let err = versions_fs.lstat("file").err();
    assert!(err.as_ref().is_some_and(fs::is_not_exist), "{err:?}");
}

fn read_file(filesystem: &dyn Filesystem, name: &str) -> String {
    let fd = filesystem.open(name).unwrap();
    let mut buf = String::new();
    let mut reader: &dyn fs::File = &*fd;
    let res = reader.read_to_string(&mut buf);
    let _ = fd.close();
    res.unwrap();
    buf
}

fn write_file(filesystem: &dyn Filesystem, name: &str, content: &str) {
    let fd = filesystem
        .open_file(
            name,
            fs::OPT_READ_WRITE | fs::OPT_CREATE,
            fs::FileMode(0o777),
        )
        .unwrap();
    go::defer!(let _ = fd.close());
    fd.truncate(content.len() as i64).unwrap();

    let n = fd.write(content.as_bytes()).unwrap();
    assert_eq!(n, content.len(), "{} {}", n, content.len());
}

#[test]
fn test_trashcan_clean_out() {
    let test_dir = tempfile::tempdir().unwrap();

    let mut cfg = config::FolderConfiguration {
        filesystem_type: config::FILESYSTEM_TYPE_BASIC,
        path: test_dir.path().to_str().unwrap().to_string(),
        ..Default::default()
    };
    cfg.versioning
        .params
        .insert("cleanoutDays".into(), "7".into());

    let fs = cfg.filesystem(&[]);

    let v = new_trashcan(&cfg);

    let testcases: BTreeMap<&str, bool> = BTreeMap::from([
        (".stversions/file1", false),
        (".stversions/file2", true),
        (".stversions/keep1/file1", false),
        (".stversions/keep1/file2", false),
        (".stversions/keep2/file1", false),
        (".stversions/keep2/file2", true),
        (".stversions/keep3/keepsubdir/file1", false),
        (".stversions/remove/file1", true),
        (".stversions/remove/file2", true),
        (".stversions/remove/removesubdir/file1", true),
    ]);

    // Go's t.Run("trashcan versioner trashcan clean up", ...)
    let old_time = go::time::now().add_nanos(-8 * 24 * 3_600_000_000_000);
    for (&file, &should_remove) in &testcases {
        let _ = fs.mkdir_all(&filepath::dir(file), fs::FileMode(0o777));

        write_file(&*fs, file, "some content");

        if should_remove {
            fs.chtimes(file, old_time, old_time).unwrap();
        }
    }

    v.clean(&context::background()).unwrap();

    for (&file, &should_remove) in &testcases {
        let res = fs.lstat(file);
        match res {
            Err(ref err) if should_remove && go::errors::is_not_exist(err) => {}
            Ok(_) if !should_remove => {}
            _ if should_remove => panic!("{file} should have been removed"),
            _ => panic!("{file} should not have been removed"),
        }
    }

    if let Err(err) = fs.lstat(".stversions/keep3") {
        assert!(
            !go::errors::is_not_exist(&err),
            "directory with non empty subdirs should not be removed"
        );
    }

    let err = fs.lstat(".stversions/remove").err();
    assert!(
        err.as_ref().is_some_and(go::errors::is_not_exist),
        "empty directory should have been removed"
    );
}
