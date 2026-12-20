// Conversion of lib/fs/basicfs_test.go.

use std::os::unix::fs::PermissionsExt;
use std::sync::Arc;

use go::errors::{self, Errno};
use go::filepath;
use protocol::Xattr;

use crate::basicfs::{BasicFilesystem, FILESYSTEM_TYPE_BASIC, new_basic_filesystem, rooted};
use crate::basicfs_unix::rel;
use crate::filesystem::{
    ERR_XATTRS_NOT_SUPPORTED, FileMode, Filesystem, PATH_SEPARATOR, XattrFilter,
};
use crate::walkfs_test::test_walk_skip_symlink;

pub(crate) fn setup() -> (Arc<BasicFilesystem>, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    (new_basic_filesystem(dir.path().to_str().unwrap(), &[]), dir)
}

fn perm(path: &std::path::Path) -> u32 {
    std::fs::metadata(path).unwrap().permissions().mode() & 0o777
}

#[test]
fn test_chmod_file() {
    let (fs, dir) = setup();
    let path = dir.path().join("file");

    std::fs::File::create(&path).unwrap();

    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o666)).unwrap();
    assert_eq!(perm(&path), 0o666, "wrong perm");

    fs.chmod("file", FileMode(0o444)).unwrap();

    assert_eq!(perm(&path), 0o444, "wrong perm");
}

#[test]
fn test_chown_file() {
    // SAFETY: getuid has no preconditions.
    if unsafe { libc::getuid() } != 0 {
        // We are not root. No expectation of being able to chown. Our tests
        // typically don't run with CAP_FOWNER.
        eprintln!("Test not possible");
        return;
    }

    let (fs, dir) = setup();
    let path = dir.path().join("file");

    std::fs::File::create(&path).unwrap();

    fs.lstat("file").unwrap();

    let new_uid = 1000 + rand::intn(30000);
    let new_gid = 1000 + rand::intn(30000);

    fs.lchown("file", &new_uid.to_string(), &new_gid.to_string())
        .unwrap();

    let info = fs.lstat("file").unwrap();
    assert_eq!(info.owner(), new_uid, "Incorrect owner");
    assert_eq!(info.group(), new_gid, "Incorrect group");
}

#[test]
fn test_chmod_dir() {
    let (fs, dir) = setup();
    let path = dir.path().join("dir");

    let mode = 0o755;

    std::fs::create_dir(&path).unwrap();
    // On UNIX, Mkdir will subtract the umask, so force desired mode explicitly
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(mode)).unwrap();

    assert_eq!(perm(&path), mode, "wrong perm");

    fs.chmod("dir", FileMode(0o555)).unwrap();

    assert_eq!(perm(&path), 0o555, "wrong perm");
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(mode)).unwrap();
}

#[test]
fn test_chtimes() {
    let (fs, dir) = setup();
    let path = dir.path().join("file");
    std::fs::File::create(&path).unwrap();

    let mtime = go::time::now().add_nanos(-3600 * 1_000_000_000);

    let _ = fs.chtimes("file", mtime, mtime);

    let stat = crate::os::stat(path.to_str().unwrap()).unwrap();

    let diff = stat.mod_time().sub_nanos(&mtime);
    assert!(
        (-3_000_000_000..=3_000_000_000).contains(&diff),
        "{:?} != {:?}",
        stat.mod_time(),
        mtime
    );
}

#[test]
fn test_create() {
    let (fs, dir) = setup();
    let path = dir.path().join("file");

    assert!(std::fs::metadata(&path).is_err(), "exists?");

    let fd = fs.create("file").unwrap();
    fd.close().unwrap();

    std::fs::metadata(&path).unwrap();
}

#[test]
fn test_create_symlink() {
    let (fs, dir) = setup();
    let path = dir.path().join("file");

    fs.create_symlink("blah", "file").unwrap();

    assert_eq!(std::fs::read_link(&path).unwrap().to_str(), Some("blah"));

    std::fs::remove_file(&path).unwrap();

    fs.create_symlink(&filepath::join(&["..", "blah"]), "file")
        .unwrap();

    assert_eq!(
        std::fs::read_link(&path).unwrap().to_str(),
        Some(filepath::join(&["..", "blah"]).as_str())
    );
}

#[test]
fn test_dir_names() {
    let (fs, dir) = setup();

    // Case differences
    let mut test_cases = vec!["a", "bC"];
    test_cases.sort();

    for sub in &test_cases {
        std::fs::create_dir(dir.path().join(sub)).unwrap();
    }

    let mut dirs = fs.dir_names(".").unwrap();
    assert_eq!(dirs.len(), test_cases.len(), "{dirs:?} {test_cases:?}");
    dirs.sort();
    assert_eq!(dirs, test_cases);
}

#[test]
fn test_names() {
    // Tests that all names are without the root directory.
    let (fs, _dir) = setup();

    let expected = "file";
    let fd = fs.create(expected).unwrap();

    assert_eq!(fd.name(), expected, "incorrect");
    assert_eq!(fd.stat().unwrap().name(), expected, "incorrect");
    fd.close().unwrap();

    fs.mkdir("dir", FileMode(0o777)).unwrap();

    let expected = filepath::join(&["dir", "file"]);
    let fd = fs.create(&expected).unwrap();

    assert_eq!(fd.name(), expected, "incorrect");

    // os.fd.Stat() returns just base, so do we.
    assert_eq!(
        fd.stat().unwrap().name(),
        filepath::base(&expected),
        "incorrect"
    );
    fd.close().unwrap();
}

#[test]
fn test_glob() {
    // Tests that all names are without the root directory.
    let (fs, _dir) = setup();

    for dir_to_create in [
        filepath::join(&["a", "test", "b"]),
        filepath::join(&["a", "best", "b"]),
        filepath::join(&["a", "best", "c"]),
    ] {
        fs.mkdir_all(&dir_to_create, FileMode(0o777)).unwrap();
    }

    let test_cases: Vec<(String, Vec<String>)> = vec![
        (
            filepath::join(&["a", "?est", "?"]),
            vec![
                filepath::join(&["a", "test", "b"]),
                filepath::join(&["a", "best", "b"]),
                filepath::join(&["a", "best", "c"]),
            ],
        ),
        (
            filepath::join(&["a", "?est", "b"]),
            vec![
                filepath::join(&["a", "test", "b"]),
                filepath::join(&["a", "best", "b"]),
            ],
        ),
        (
            filepath::join(&["a", "best", "?"]),
            vec![
                filepath::join(&["a", "best", "b"]),
                filepath::join(&["a", "best", "c"]),
            ],
        ),
    ];

    for (pattern, mut matches) in test_cases {
        let mut results = fs.glob(&pattern).unwrap();
        results.sort();
        matches.sort();
        assert_eq!(results, matches, "pattern {pattern}");
    }
}

#[test]
fn test_usage() {
    let (fs, _dir) = setup();
    let usage = fs.usage(".").unwrap();
    assert!(usage.free >= 1, "Disk is full? {}", usage.free);
}

#[test]
fn test_rooted() {
    struct Testcase {
        root: &'static str,
        rel: &'static str,
        joined: &'static str,
        ok: bool,
    }
    const fn tc(root: &'static str, rel: &'static str, joined: &'static str, ok: bool) -> Testcase {
        Testcase {
            root,
            rel,
            joined,
            ok,
        }
    }
    let cases = [
        // Valid cases
        tc("foo", "bar", "foo/bar", true),
        tc("foo", "/bar", "foo/bar", true),
        tc("foo/", "bar", "foo/bar", true),
        tc("foo/", "/bar", "foo/bar", true),
        tc("baz/foo", "bar", "baz/foo/bar", true),
        tc("baz/foo", "/bar", "baz/foo/bar", true),
        tc("baz/foo/", "bar", "baz/foo/bar", true),
        tc("baz/foo/", "/bar", "baz/foo/bar", true),
        tc("foo", "bar/baz", "foo/bar/baz", true),
        tc("foo", "/bar/baz", "foo/bar/baz", true),
        tc("foo/", "bar/baz", "foo/bar/baz", true),
        tc("foo/", "/bar/baz", "foo/bar/baz", true),
        tc("baz/foo", "bar/baz", "baz/foo/bar/baz", true),
        tc("baz/foo", "/bar/baz", "baz/foo/bar/baz", true),
        tc("baz/foo/", "bar/baz", "baz/foo/bar/baz", true),
        tc("baz/foo/", "/bar/baz", "baz/foo/bar/baz", true),
        // Not escape attempts, but oddly formatted relative paths.
        tc("foo", "", "foo", true),
        tc("foo", "/", "foo", true),
        tc("foo", "/..", "foo", true),
        tc("foo", "./bar", "foo/bar", true),
        tc("foo/", "", "foo", true),
        tc("foo/", "/", "foo", true),
        tc("foo/", "/..", "foo", true),
        tc("foo/", "./bar", "foo/bar", true),
        tc("baz/foo", "./bar", "baz/foo/bar", true),
        tc("foo", "./bar/baz", "foo/bar/baz", true),
        tc("baz/foo", "./bar/baz", "baz/foo/bar/baz", true),
        tc("baz/foo", "bar/../baz", "baz/foo/baz", true),
        tc("baz/foo", "/bar/../baz", "baz/foo/baz", true),
        tc("baz/foo", "./bar/../baz", "baz/foo/baz", true),
        // Results in an allowed path, but does it by probing. Disallowed.
        tc("foo", "../foo", "", false),
        tc("foo", "../foo/bar", "", false),
        tc("baz/foo", "../foo/bar", "", false),
        tc("baz/foo", "../../baz/foo/bar", "", false),
        tc("baz/foo", "bar/../../foo/bar", "", false),
        tc("baz/foo", "bar/../../../baz/foo/bar", "", false),
        // Escape attempts.
        tc("foo", "..", "", false),
        tc("foo", "../", "", false),
        tc("foo", "../bar", "", false),
        tc("foo", "../foobar", "", false),
        tc("foo/", "../bar", "", false),
        tc("foo/", "../foobar", "", false),
        tc("baz/foo", "../bar", "", false),
        tc("baz/foo", "../foobar", "", false),
        tc("baz/foo/", "../bar", "", false),
        tc("baz/foo/", "../foobar", "", false),
        tc("baz/foo/", "bar/../../quux/baz", "", false),
        // Empty root is a misconfiguration.
        tc("", "/foo", "", false),
        tc("", "foo", "", false),
        tc("", ".", "", false),
        tc("", "..", "", false),
        tc("", "/", "", false),
        tc("", "", "", false),
        // Root=/ is valid, and things should be verified as usual.
        tc("/", "foo", "/foo", true),
        tc("/", "/foo", "/foo", true),
        tc("/", "../foo", "", false),
        tc("/", "..", "", false),
        tc("/", "/", "/", true),
        tc("/", "", "/", true),
        // special case for filesystems to be able to MkdirAll('.') for example
        tc("/", ".", "/", true),
    ];

    let mut failures = Vec::new();
    for tc in &cases {
        let res = rooted(tc.rel, tc.root);
        match (tc.ok, res) {
            (true, Err(err)) => failures.push(format!(
                "Unexpected error for rooted({:?}, {:?}): {err}",
                tc.root, tc.rel
            )),
            (true, Ok(res)) => {
                let exp = filepath::from_slash(tc.joined);
                if res != exp {
                    failures.push(format!(
                        "Unexpected result for rooted({:?}, {:?}): {res:?} != expected {exp:?}",
                        tc.root, tc.rel
                    ));
                }
            }
            (false, Ok(res)) => failures.push(format!(
                "Unexpected pass for rooted({:?}, {:?}) => {res:?}",
                tc.root, tc.rel
            )),
            (false, Err(_)) => {}
        }
    }
    assert!(failures.is_empty(), "{failures:#?}");
}

#[test]
fn test_new_basic_filesystem() {
    let current_dir = filepath::abs(".").unwrap();
    let test_cases = [
        ("/foo/bar/baz", "/foo/bar/baz", "/foo/bar/baz"),
        ("/foo/bar/baz/", "/foo/bar/baz", "/foo/bar/baz"),
        ("", current_dir.as_str(), current_dir.as_str()),
        (".", current_dir.as_str(), current_dir.as_str()),
        ("/", "/", "/"),
    ];

    for (input, expected_root, expected_uri) in test_cases {
        let fs = new_basic_filesystem(input, &[]);
        assert_eq!(fs.root, expected_root, "root");
        assert_eq!(fs.uri(), expected_uri, "uri");
    }

    let fs = new_basic_filesystem("relative/path", &[]);
    assert!(
        fs.root != "relative/path" && fs.root.starts_with(PATH_SEPARATOR),
        "newBasicFilesystem(\"relative/path\").root == {:?}, expected absolutification",
        fs.root
    );
}

#[test]
fn test_rel() {
    let test_cases = [
        ("/", "/", ""),
        ("/", "/test", "test"),
        ("/", "/Test", "Test"),
        ("/Test", "/Test/test", "test"),
    ];

    for (root, abs, expected_rel) in test_cases {
        let res = rel(abs, root);
        assert_eq!(res, expected_rel, "rel({abs:?}, {root:?})");
    }
}

#[test]
fn test_xattr() {
    let (tfs, _dir) = setup();
    tfs.mkdir("/test", FileMode(0o755)).unwrap();

    let xattr_size = || 20 + rand::intn(20) as usize;
    let random = |n: usize| {
        let mut value = vec![0u8; n];
        rand::read(&mut value).unwrap();
        value
    };

    // Create a set of random attributes that we will set and read back
    let mut attrs: Vec<Xattr> = (0..10)
        .map(|i| Xattr {
            name: format!("user.test-{i}"),
            value: random(xattr_size()),
        })
        .collect();

    // Set the xattrs, read them back and compare
    match tfs.set_xattr("/test", &attrs, &TestXattrFilter) {
        Err(err)
            if errors::is(&err, &ERR_XATTRS_NOT_SUPPORTED)
                || err == errors::Error::from_value(Errno(libc::EOPNOTSUPP)) =>
        {
            eprintln!("xattrs not supported");
            return;
        }
        Err(err) => panic!("{err}"),
        Ok(()) => {}
    }
    let res = tfs.get_xattr("/test", &TestXattrFilter).unwrap();
    assert_eq!(
        res.len(),
        attrs.len(),
        "length of returned xattrs does not match"
    );
    for (xa, want) in res.iter().zip(&attrs) {
        assert_eq!(xa.name, want.name, "xattr name");
        assert_eq!(xa.value, want.value, "xattr value");
    }

    // Remove a couple, change a couple, and add another couple of
    // attributes. Replacing the xattrs again should work.
    attrs.drain(..2);
    attrs[1].value = random(xattr_size());
    attrs[3].value = random(xattr_size());
    for i in 10..12 {
        attrs.push(Xattr {
            name: format!("user.test-{i}"),
            value: random(xattr_size()),
        });
    }
    attrs.sort_by(|a, b| a.name.cmp(&b.name));
    // Set the xattrs, read them back and compare
    tfs.set_xattr("/test", &attrs, &TestXattrFilter).unwrap();
    let res = tfs.get_xattr("/test", &TestXattrFilter).unwrap();
    assert_eq!(
        res.len(),
        attrs.len(),
        "length of returned xattrs does not match"
    );
    for (xa, want) in res.iter().zip(&attrs) {
        assert_eq!(xa.name, want.name, "xattr name");
        assert_eq!(xa.value, want.value, "xattr value");
    }
}

#[test]
fn test_basic_walk_skip_symlink() {
    let (_fs, dir) = setup();
    test_walk_skip_symlink(&FILESYSTEM_TYPE_BASIC, dir.path().to_str().unwrap());
}

pub(crate) struct TestXattrFilter;

// Permit only xattrs generated by our test, avoiding issues with SELinux etc.
impl XattrFilter for TestXattrFilter {
    fn permit(&self, name: &str) -> bool {
        name.starts_with("user.test-")
    }

    fn get_max_single_entry_size(&self) -> i64 {
        0
    }

    fn get_max_total_size(&self) -> i64 {
        0
    }
}
