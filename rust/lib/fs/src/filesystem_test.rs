// Conversion of lib/fs/filesystem_test.go.

use std::sync::Arc;

use go::filepath;
use go::time::Time;

use crate::basicfs::new_basic_filesystem;
use crate::casefs::{OptionDetectCaseConflicts, is_err_case_conflict};
use crate::fakefs::FILESYSTEM_TYPE_FAKE;
use crate::filesystem::{FileMode, Filesystem, canonicalize, is_internal, new_filesystem};
use crate::folding::unicode_lowercase_normalized;
use crate::mtimefs::new_mtime_option;
use crate::mtimefs_test::MapStore;
use crate::util::is_parent;

#[test]
fn test_is_internal() {
    let cases = [
        (".stfolder", true),
        (".stignore", true),
        (".stversions", true),
        (".stfolder/foo", true),
        (".stignore/foo", true),
        (".stversions/foo", true),
        (".stfolderfoo", false),
        (".stignorefoo", false),
        (".stversionsfoo", false),
        ("foo.stfolder", false),
        ("foo.stignore", false),
        ("foo.stversions", false),
        ("foo/.stfolder", false),
        ("foo/.stignore", false),
        ("foo/.stversions", false),
    ];

    for (file, internal) in cases {
        let res = is_internal(filepath::from_slash(file));
        assert_eq!(res, internal, "Unexpected result: IsInternal({file:?})");
    }
}

#[test]
fn test_canonicalize() {
    let cases: &[(&str, &str, bool)] = &[
        // Valid cases
        ("/bar", "bar", true),
        ("/bar/baz", "bar/baz", true),
        ("bar", "bar", true),
        ("bar/baz", "bar/baz", true),
        // Not escape attempts, but oddly formatted relative paths
        ("", ".", true),
        ("/", ".", true),
        ("/..", ".", true),
        ("./bar", "bar", true),
        ("./bar/baz", "bar/baz", true),
        ("bar/../baz", "baz", true),
        ("/bar/../baz", "baz", true),
        ("./bar/../baz", "baz", true),
        // Results in an allowed path, but does it by probing. Disallowed.
        ("../foo", "", false),
        ("../foo/bar", "", false),
        ("../foo/bar", "", false),
        ("../../baz/foo/bar", "", false),
        ("bar/../../foo/bar", "", false),
        ("bar/../../../baz/foo/bar", "", false),
        // Escape attempts.
        ("..", "", false),
        ("../", "", false),
        ("../bar", "", false),
        ("../foobar", "", false),
        ("bar/../../quux/baz", "", false),
    ];

    for &(path, expected, ok) in cases {
        match canonicalize(path) {
            Ok(res) => {
                assert!(ok, "Unexpected pass for Canonicalize({path:?}) => {res:?}");
                assert_eq!(
                    res,
                    filepath::from_slash(expected),
                    "Unexpected result for Canonicalize({path:?})"
                );
            }
            Err(err) => assert!(!ok, "Unexpected error for Canonicalize({path:?}): {err}"),
        }
    }
}

#[test]
fn test_file_mode_string() {
    let fm = FileMode(0o777);
    assert_eq!(fm.to_string(), "-rwxrwxrwx");
}

#[test]
fn test_is_parent() {
    let test = |path: &str, parent: &str, expected: bool| {
        let path = filepath::from_slash(path);
        let parent = filepath::from_slash(parent);
        assert_eq!(
            is_parent(path, parent),
            expected,
            "Unexpected result: IsParent({path:?}, {parent:?})"
        );
    };
    let test_both = |path: &str, parent: &str, expected: bool| {
        test(path, parent, expected);
        test(&format!("/{path}"), &format!("/{parent}"), expected);
    };

    // rel - abs
    for parent in ["/", "/foo", "/foo/bar"] {
        for path in ["", ".", "foo", "foo/bar", "bas", "bas/baz"] {
            test(parent, path, false);
            test(path, parent, false);
        }
    }

    // equal
    for path in ["/", "/foo", "/foo/bar", "", ".", "foo", "foo/bar"] {
        test(path, path, false);
    }

    test("", ".", false);
    test(".", "", false);
    for parent in ["", "."] {
        for path in ["foo", "foo/bar"] {
            test(path, parent, true);
            test(parent, path, false);
        }
    }
    for parent in ["foo", "foo/bar"] {
        for path in ["bar", "bar/foo"] {
            test_both(path, parent, false);
            test_both(parent, path, false);
        }
    }
    for parent in ["foo", "foo/bar"] {
        for path in ["foo/bar/baz", "foo/bar/baz/bas"] {
            test_both(path, parent, true);
            test_both(parent, path, false);
        }
    }
}

/// Reproduces issue 9677:
/// The combination of caching the entire case FS and moving the case FS to be
/// the outmost layer of the FS lead to the mtime FS disappearing. This is
/// because in many places we intentionally create the filesystem without access
/// to the DB and thus without the mtime FS layer. With the case FS layer
/// outside, all the inner layers are also cached - notable without an mtime FS
/// layer. Later when we do try to create an FS with DB/mtime FS, we still get
/// the cached FS without mtime FS.
#[test]
fn test_repro9677_missing_mtime_fs() {
    let mtime_db = Arc::new(MapStore::default());
    let name = "Testfile";
    let name_lower = unicode_lowercase_normalized(name);
    let test_time = go::time::unix(1723491493, 123456789);
    let uri = "TestRepro9677MissingMtimeFS?insens=true&timeprecisionsecond=true";

    // Create a file with an mtime FS entry
    let first_fs = new_filesystem(
        &FILESYSTEM_TYPE_FAKE,
        uri,
        &[
            Arc::new(OptionDetectCaseConflicts),
            new_mtime_option(mtime_db.clone(), "", &[]),
        ],
    );

    // Create a file, set its mtime and check that we get the expected mtime when stat-ing.
    let file = first_fs.create(name).unwrap();
    file.close().unwrap();
    first_fs.chtimes(name, test_time, test_time).unwrap();

    let check_mtime = |fs: &dyn Filesystem, test_time: Time| {
        let info = fs.lstat(name).unwrap();
        assert!(
            info.mod_time().equal(&test_time),
            "Expected mtime {test_time:?} for {name}, got {:?}",
            info.mod_time()
        );
        let err = fs.lstat(&name_lower).err();
        assert!(
            err.as_ref().is_some_and(is_err_case_conflict),
            "Expected case-conflict error, got {err:?}"
        );
    };

    check_mtime(&*first_fs, test_time);

    // This time we first create some filesystem without a database and thus no
    // mtime-FS, which is used in various places outside of the folder code. We
    // aren't actually going to do anything, this just adds an entry to the
    // caseFS cache. And that's the crucial bit: In the broken case this test is
    // reproducing, it will add the FS without mtime-FS, so all future FSes will
    // be without mtime, even if requested:
    new_filesystem(
        &FILESYSTEM_TYPE_FAKE,
        uri,
        &[Arc::new(OptionDetectCaseConflicts)],
    );

    let new_fs = new_filesystem(
        &FILESYSTEM_TYPE_FAKE,
        uri,
        &[
            Arc::new(OptionDetectCaseConflicts),
            new_mtime_option(mtime_db, "", &[]),
        ],
    );
    check_mtime(&*new_fs, test_time);
}

#[test]
fn test_basic_filesystem_roots() {
    let bfs = new_basic_filesystem("/", &[]);
    let roots = bfs.roots().unwrap();
    // The expected results depends on the system and we can't say too much,
    // but do some sanity checking.
    assert!(
        roots.len() <= 25,
        "suspiciously large number of filesystem roots: {}",
        roots.len()
    );
    let mut rm = std::collections::HashSet::new();
    for root in roots {
        assert!(!root.is_empty(), "empty root");
        assert!(rm.insert(root.clone()), "duplicate root {root:?}");
    }
}
