// Conversion of lib/versioner/simple_test.go.

use std::os::unix::fs::PermissionsExt;
use std::time::Duration;

use crate::simple::new_simple;
use crate::util::{DEFAULT_PATH, dup_dir_tree, extract_tag, tag_filename};
use crate::versioner::Versioner;

fn basic_cfg(path: &str) -> config::FolderConfiguration {
    config::FolderConfiguration {
        filesystem_type: config::FILESYSTEM_TYPE_BASIC,
        path: path.to_string(),
        ..Default::default()
    }
}

#[test]
fn test_tagged_filename() {
    let cases: &[[&str; 3]] = &[
        ["foo/bar.baz", "tag", "foo/bar~tag.baz"],
        ["bar.baz", "tag", "bar~tag.baz"],
        ["bar", "tag", "bar~tag"],
        [
            "~$ufheft2.docx",
            "20140612-200554",
            "~$ufheft2~20140612-200554.docx",
        ],
        [
            "alle~4.mgz",
            "20141106-094415",
            "alle~4~20141106-094415.mgz",
        ],
        // Parsing test only
        ["", "tag-only", "foo/bar.baz~tag-only"],
        ["", "tag-only", "bar.baz~tag-only"],
        ["", "20140612-200554", "~$ufheft2.docx~20140612-200554"],
        ["", "20141106-094415", "alle~4.mgz~20141106-094415"],
    ];

    for tc in cases {
        if !tc[0].is_empty() {
            // Test tagger
            let tf = tag_filename(tc[0], tc[1]);
            assert_eq!(tf, tc[2], "{} != {}", tf, tc[2]);
        }

        // Test parser
        let tag = extract_tag(tc[2]);
        assert_eq!(tag, tc[1], "{} != {}", tag, tc[1]);
    }
}

#[test]
fn test_simple_versioning_version_count() {
    let dir = tempfile::tempdir().unwrap();

    let mut cfg = basic_cfg(dir.path().to_str().unwrap());
    cfg.versioning.params.insert("keep".into(), "2".into());
    let fs = cfg.filesystem(&[]);

    let v = new_simple(&cfg);

    let path = "test";

    for i in 1..=3 {
        let f = fs.create(path).unwrap();
        f.close().unwrap();
        v.archive(path).unwrap();

        let n = fs.dir_names(DEFAULT_PATH).unwrap();

        assert_eq!(n.len(), i.min(2), "Wrong count");

        std::thread::sleep(Duration::from_secs(1));
    }
}

/// Marks the child process that runs `path_tildes_child`.
const PATH_TILDES_CHILD_ENV: &str = "ST_VERSIONER_TEST_PATH_TILDES_CHILD";

/// Test that folder and version paths with leading tildes are expanded
/// to the user's home directory. (issue #9241)
///
/// Go sets HOME with t.Setenv. Changing the environment while other tests
/// run is unsound in Rust, so the test body runs in a child process of this
/// test binary with HOME set.
#[test]
fn test_path_tildes() {
    let home = tempfile::tempdir().unwrap();
    let out = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "simple_test::path_tildes_child",
            "--exact",
            "--include-ignored",
            "--test-threads=1",
        ])
        .env("HOME", home.path())
        .env(PATH_TILDES_CHILD_ENV, "1")
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(
        out.status.success() && stdout.contains("1 passed"),
        "child test failed:\n{stdout}\n{}",
        String::from_utf8_lossy(&out.stderr)
    );
}

#[test]
#[ignore = "run by test_path_tildes in a child process with HOME set"]
fn path_tildes_child() {
    if std::env::var_os(PATH_TILDES_CHILD_ENV).is_none() {
        return; // never touch the real home directory
    }
    let home = std::env::var("HOME").unwrap();
    std::fs::create_dir(format!("{home}/folder")).unwrap();

    let mut cfg = basic_cfg("~/folder");
    cfg.versioning.fs_path = "~/versions".into();
    cfg.versioning.fs_type = config::FILESYSTEM_TYPE_BASIC;
    cfg.versioning.params.insert("keep".into(), "2".into());
    let fs = cfg.filesystem(&[]);
    let v = new_simple(&cfg);

    const TEST_PATH: &str = "test";

    let f = fs.create(TEST_PATH).unwrap();
    f.close().unwrap();
    v.archive(TEST_PATH).unwrap();

    // Check that there are no entries in the folder directory; this is
    // specifically to check that there is no directory named "~" there.
    let mut names = fs.dir_names(".").unwrap();
    assert_eq!(
        names.len(),
        0,
        "found {} files in folder dir, want 0",
        names.len()
    );

    // Check that the versions directory contains one file that begins with
    // our test path.
    for de in std::fs::read_dir(format!("{home}/versions")).unwrap() {
        names.push(de.unwrap().file_name().to_string_lossy().into_owned());
    }
    assert_eq!(
        names.len(),
        1,
        "found {} files in versions dir, want 1",
        names.len()
    );
    assert!(
        names[0].starts_with(TEST_PATH),
        "found versioned file {:?}, want one that begins with {:?}",
        names[0],
        TEST_PATH
    );
}

#[test]
fn test_archive_folders_creation_permission() {
    let dir = tempfile::tempdir().unwrap();
    let versions_dir = tempfile::tempdir().unwrap();
    let dir = dir.path().to_str().unwrap();
    let versions_dir = versions_dir.path().to_str().unwrap();

    let mut cfg = basic_cfg(dir);
    cfg.versioning.fs_path = versions_dir.into();
    cfg.versioning.fs_type = config::FILESYSTEM_TYPE_BASIC;
    cfg.versioning.params.insert("keep".into(), "2".into());
    let vfs = cfg.filesystem(&[]);
    let v = new_simple(&cfg);

    // Create two folders and set their permissions
    let folder1_path = format!("{dir}/folder1");
    let folder1_perms = 0o777;
    let folder1_versions_path = format!("{versions_dir}/folder1");
    std::fs::create_dir(&folder1_path).unwrap();
    // chmod incase umask changes the create permissions
    std::fs::set_permissions(
        &folder1_path,
        std::fs::Permissions::from_mode(folder1_perms),
    )
    .unwrap();

    let folder2_path = format!("{folder1_path}/földer2");
    let folder2_versions_path = format!("{folder1_versions_path}/földer2");
    let folder2_perms = 0o744;
    std::fs::create_dir(&folder2_path).unwrap();
    // chmod incase umask changes the create permissions
    std::fs::set_permissions(
        &folder2_path,
        std::fs::Permissions::from_mode(folder2_perms),
    )
    .unwrap();

    // create a file
    let file_path = "folder1/földer2/testFile";
    let f = vfs.create(file_path).unwrap();
    f.close().unwrap();

    let check = || {
        // check permissions of the created version folders
        let perm = |p: &str| std::fs::metadata(p).unwrap().permissions().mode() & 0o777;
        assert_eq!(
            perm(&folder1_versions_path),
            folder1_perms,
            "folder1 permissions"
        );
        assert_eq!(
            perm(&folder2_versions_path),
            folder2_perms,
            "földer2 permissions"
        );
    };

    v.archive(file_path).unwrap();
    check();

    // Archive again to test that archiving doesn't fail if the versioned folders already exist
    v.archive(file_path).unwrap();
    check();
}

#[test]
fn test_dup_dir_tree_write_permissions() {
    // The structure should be replicated, with user permission bits set along the way

    let src_fs = fs::new_filesystem(
        &fs::FILESYSTEM_TYPE_FAKE,
        "TestDupDirTreeWritePermissions/srcFs",
        &[],
    );
    let dst_fs = fs::new_filesystem(
        &fs::FILESYSTEM_TYPE_FAKE,
        "TestDupDirTreeWritePermissions/dstFs",
        &[],
    );

    // A source dir to duplicate
    let _ = src_fs.mkdir("foo", fs::FileMode(0o444));
    let _ = src_fs.mkdir("foo/bar", fs::FileMode(0o555));
    let _ = src_fs.mkdir("foo/bar/baz", fs::FileMode(0o000));

    // Duplication should succeed
    dup_dir_tree(&*src_fs, &*dst_fs, "foo/bar/baz").unwrap();

    // Permissions should be the same, but with read/write/execute bits for
    // the user
    for (path, want) in [("foo", 0o744), ("foo/bar", 0o755), ("foo/bar/baz", 0o700)] {
        let info = dst_fs.lstat(path).unwrap();
        assert_eq!(
            info.mode(),
            fs::FileMode(want),
            "{path}: 0o{:o}",
            info.mode().0
        );
    }
}

#[test]
fn test_dup_dir_fast_path() {
    let src_fs = fs::new_filesystem(&fs::FILESYSTEM_TYPE_FAKE, "TestDupDirFastPath/srcFs", &[]);
    let dst_fs = fs::new_filesystem(&fs::FILESYSTEM_TYPE_FAKE, "TestDupDirFastPath/dstFs", &[]);

    // A source dir to duplicate
    let _ = src_fs.mkdir("foo", fs::FileMode(0o444));
    let _ = src_fs.mkdir("foo/bar", fs::FileMode(0o555));
    let _ = src_fs.mkdir("foo/bar/baz", fs::FileMode(0o000));

    // The destination exists, but with too few permission bits
    let _ = dst_fs.mkdir_all("foo/bar/baz", fs::FileMode(0o555));

    // Duplication should succeed
    dup_dir_tree(&*src_fs, &*dst_fs, "foo/bar/baz").unwrap();

    // Permissions for the destination should have been updated. (This
    // differs from what would have been created by the duplication of the
    // 0o000 dir in the src, because it already existed.)
    let info = dst_fs.lstat("foo/bar/baz").unwrap();
    assert_eq!(
        info.mode(),
        fs::FileMode(0o755),
        "foo/bar/baz: 0o{:o}",
        info.mode().0
    );
}
