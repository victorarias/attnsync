// Conversion of lib/model/utils_test.go.
//
// TestOSWindowsRemove, TestOSWindowsRemoveAll and
// TestInWritableDirWindowsRename only run on Windows (they skip elsewhere)
// and are not converted (see NOTES.md).

use std::sync::Arc;

use parking_lot::Mutex;

#[test]
#[ignore = "skeleton: not converted yet"]
fn test_in_writeable_dir() {
    todo!("utils_test.go:TestInWriteableDir")
}

/// Go's `restoreDeniedFilesystem`: embeds a filesystem and fails the
/// second Chmod. Its `fs::Filesystem` impl delegates every method to
/// `filesystem` except `chmod`.
pub(crate) struct RestoreDeniedFilesystem {
    pub(crate) filesystem: Arc<dyn fs::Filesystem>,
    pub(crate) chmods: Mutex<i64>,
}

#[test]
#[ignore = "skeleton: not converted yet"]
fn test_writable_directory_restore_reports_through_its_filesystem_logger() {
    todo!("utils_test.go:TestWritableDirectoryRestoreReportsThroughItsFilesystemLogger")
}
