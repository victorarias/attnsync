// Conversion of lib/osutil/traversessymlink_test.go.
// BenchmarkTraversesSymlink is not converted.

use fs::FileMode;
use go::filepath;

use crate::traverses_symlink;

#[test]
fn test_traverses_symlink() {
    let test_fs = fs::new_filesystem(&fs::FILESYSTEM_TYPE_FAKE, &rand::string(32), &[]);
    let _ = test_fs.mkdir_all("a/b/c", FileMode(0o755));
    test_fs
        .create_symlink(&filepath::join(&["a", "b"]), &filepath::join(&["a", "l"]))
        .unwrap();

    // a/l -> b, so a/l/c should resolve by normal stat
    let info = test_fs.lstat("a/l/c").expect("unexpected error");
    assert!(info.is_dir(), "error in setup, a/l/c should be a directory");

    let cases = [
        // Exist
        (".", false),
        ("a", false),
        ("a/b", false),
        ("a/b/c", false),
        // Don't exist
        ("x", false),
        ("a/x", false),
        ("a/b/x", false),
        ("a/x/c", false),
        // Symlink or behind symlink
        ("a/l", true),
        ("a/l/c", true),
        // Non-existing behind a symlink
        ("a/l/x", true),
    ];

    for (name, traverses) in cases {
        let res = traverses_symlink(&*test_fs, name);
        assert_eq!(
            res.is_err(),
            traverses,
            "TraversesSymlink({name:?}) = {res:?}"
        );
    }
}

#[test]
fn test_symlinked_fs_root_traversal() {
    // Normal FS operations should work inside a folder root that is a symlink
    let dir = tempfile::tempdir().unwrap();
    let test_fs_path = dir.path().to_str().unwrap();
    let test_fs = fs::new_filesystem(&fs::FILESYSTEM_TYPE_BASIC, test_fs_path, &[]);
    let _ = test_fs.mkdir_all(&filepath::join(&["a", "b", "c"]), FileMode(0o755));
    test_fs
        .create_symlink("b", &filepath::join(&["a", "l"]))
        .unwrap();

    // a/l -> b, so a/l/c should resolve by normal stat
    let info = test_fs.lstat("a/l/c").expect("unexpected error");
    assert!(info.is_dir(), "error in setup, a/l/c should be a directory");

    let test_fs = fs::new_filesystem(
        &fs::FILESYSTEM_TYPE_BASIC,
        &filepath::join(&[test_fs_path, "a/l"]),
        &[],
    );
    if let Err(err) = traverses_symlink(&*test_fs, ".") {
        panic!(
            "TraversesSymlink on filesystem with symlink at root returned error for \".\": {err}"
        );
    }

    // We should be able to create and list files within the symlinked root
    let fd = test_fs.create("test").unwrap();
    let _ = fd.close();
    let names = test_fs.dir_names(".").unwrap();
    assert!(
        names.iter().any(|n| n == "test"),
        "missing test file in listing: {names:?}"
    );
}
