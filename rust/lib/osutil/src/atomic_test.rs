// Conversion of lib/osutil/atomic_test.go.

use std::os::unix::fs::PermissionsExt;

use crate::atomic::create_atomic;

#[test]
fn test_create_atomic_create() {
    // Go works in ./testdata; a temporary directory stands in for it.
    let testdata = tempfile::tempdir().unwrap();
    let file = testdata.path().join("file");
    let file_str = file.to_str().unwrap();

    let mut w = create_atomic(file_str).unwrap();

    let n = w.write(b"hello").unwrap();
    assert_eq!(n, 5, "written bytes");

    assert!(std::fs::read(&file).is_err(), "file should not exist");

    w.close().unwrap();

    let bs = std::fs::read(&file).unwrap();
    assert_eq!(bs, b"hello", "incorrect data");
}

#[test]
fn test_create_atomic_replace() {
    test_create_atomic_replace_(0o666);
}

#[test]
fn test_create_atomic_replace_read_only() {
    test_create_atomic_replace_(0o444); // windows compatible read-only bits
}

fn test_create_atomic_replace_(old_perms: u32) {
    let testdir = tempfile::tempdir().unwrap();
    let testfile = testdir.path().join("testfile");

    std::fs::write(&testfile, "some old data").unwrap();

    std::fs::set_permissions(&testfile, std::fs::Permissions::from_mode(old_perms)).unwrap();
    // Trust, but verify.
    let mode = std::fs::metadata(&testfile).unwrap().permissions().mode() & 0o7777;
    assert_eq!(mode, old_perms, "Wrong perms 0{mode:o}");

    let mut w = create_atomic(testfile.to_str().unwrap()).unwrap();

    w.write(b"hello").unwrap();
    w.close().unwrap();

    let bs = std::fs::read(&testfile).unwrap();
    assert_eq!(bs, b"hello", "incorrect data");

    let mode = std::fs::metadata(&testfile).unwrap().permissions().mode() & 0o7777;
    assert_eq!(
        mode, old_perms,
        "Perms changed during atomic write: 0{mode:o}"
    );
}
