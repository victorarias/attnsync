// Conversion of lib/versioner/empty_dir_tracker_test.go.

use crate::empty_dir_tracker::EmptyDirTracker;

/// TestEmptyDirs models the following .stversions structure:
///
/// ```text
/// .stversions/
/// ├── keep1
/// │   └── file1
/// ├── keep2
/// │   └── keep21
/// │       └── keep22
/// │           └── file1
/// ├── remove1
/// └── remove2
///     └── remove21
///         └── remove22
/// ```
#[test]
fn test_empty_dirs() {
    let paths: &[(&str, bool)] = &[
        (".", false),
        ("keep1", false),
        ("keep1/file1", true),
        ("keep2", false),
        ("keep2/keep21", false),
        ("keep2/keep21/keep22", false),
        ("keep2/keep21/keep22/file1", true),
        ("remove1", false),
        ("remove2", false),
        ("remove2/remove21", false),
        ("remove2/remove21/remove22", false),
    ];

    let expected = vec![
        "remove2/remove21/remove22",
        "remove2/remove21",
        "remove2",
        "remove1",
    ];

    let mut dir_tracker = EmptyDirTracker::default();
    for &(path, is_file) in paths {
        if is_file {
            dir_tracker.add_file(path);
        } else {
            dir_tracker.add_dir(path);
        }
    }

    let result = dir_tracker.empty_dirs();
    assert_eq!(
        result, expected,
        "Incorrect empty directories list; got {result:?}, expected {expected:?}"
    );
}
