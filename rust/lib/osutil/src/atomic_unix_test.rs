// Conversion of lib/osutil/atomic_unix_test.go.

use fs::FileMode;

use crate::tempfile::temp_file;

#[test]
fn test_temp_file_permissions() {
    // Set a zero umask, so any files created will have the permission bits
    // asked for in the create call and nothing less.
    // SAFETY: umask has no memory arguments.
    let old_mask = unsafe { libc::umask(0) };
    // SAFETY: as above.
    go::defer!(unsafe { libc::umask(old_mask) });

    // Go checks os.CreateTemp, which CreateAtomic relied on when the comment
    // was written; CreateAtomic now uses TempFile, so that is what is checked.
    let dir = tempfile::tempdir().unwrap();
    let fsys = fs::new_filesystem(
        &fs::FILESYSTEM_TYPE_BASIC,
        dir.path().to_str().unwrap(),
        &[],
    );
    let fd = temp_file(&*fsys, "", "test").unwrap();

    let info = fd.stat().unwrap();
    let _ = fd.close();

    // The temp file should have 0600 permissions at the most, or we have a
    // security problem in CreateAtomic.
    let mode = info.mode();
    assert!(
        mode & !FileMode(0o600) == FileMode(0),
        "Permission 0{:03o} is too generous",
        mode.0
    );
}
