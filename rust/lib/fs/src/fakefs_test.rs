// Conversion of lib/fs/fakefs_test.go.

use std::io::{Read, SeekFrom};
use std::sync::Arc;

use crate::basicfs::new_basic_filesystem;
use crate::fakefs::{RANDOM_BLOCK_SHIFT, new_fake_filesystem};
use crate::filesystem::{
    FileMode, Filesystem, OPT_CREATE, OPT_EXCLUSIVE, OPT_READ_ONLY, OPT_READ_WRITE,
};

fn read_all(fd: &dyn crate::File) -> Vec<u8> {
    let mut out = Vec::new();
    let mut r: &dyn crate::File = fd;
    r.read_to_end(&mut out).unwrap();
    out
}

#[test]
fn test_fake_fs() {
    // Test some basic aspects of the fakeFS

    let fs = new_fake_filesystem("/foo/bar/baz", &[]);

    // MkdirAll
    fs.mkdir_all("dira/dirb", FileMode(0o755)).unwrap();
    fs.stat("dira/dirb").unwrap();

    // Mkdir
    fs.mkdir("dira/dirb/dirc", FileMode(0o755)).unwrap();
    fs.stat("dira/dirb/dirc").unwrap();

    // Create
    let fd = fs.create("/dira/dirb/test").unwrap();

    // Write
    fd.write(b"hello").unwrap();

    // Stat on fd
    let info = fd.stat().unwrap();
    assert_eq!(info.name(), "test", "wrong name");
    assert_eq!(info.size(), 5, "wrong size");

    // Stat on fs
    let info = fs.stat("dira/dirb/test").unwrap();
    assert_eq!(info.name(), "test", "wrong name");
    assert_eq!(info.size(), 5, "wrong size");

    // Seek
    fd.seek(SeekFrom::Start(1)).unwrap();

    // Read
    let bs0 = read_all(&*fd);
    assert_eq!(bs0.len(), 4, "wrong number of bytes");

    // Read again, same data hopefully
    fd.seek(SeekFrom::Start(0)).unwrap();
    let bs1 = read_all(&*fd);
    assert_eq!(bs0, bs1[1..], "wrong data");

    // Create symlink
    fs.create_symlink("foo", "dira/dirb/symlink").unwrap();
    assert_eq!(
        fs.read_symlink("dira/dirb/symlink").unwrap(),
        "foo",
        "Wrong symlink destination"
    );

    // Chown
    fs.lchown("dira", "1234", "5678").unwrap();
    let info = fs.lstat("dira").unwrap();
    assert!(
        info.owner() == 1234 && info.group() == 5678,
        "Wrong owner/group"
    );
}

fn test_fake_fs_read(fs: &dyn Filesystem) {
    // Test some basic aspects of the fakeFS
    // Create
    let fd = fs.create("test").unwrap();
    let _ = fd.truncate(3 << RANDOM_BLOCK_SHIFT);

    // Read
    let _ = fd.seek(SeekFrom::Start(0));
    let bs0 = read_all(&*fd);
    assert_eq!(bs0.len(), 3 << RANDOM_BLOCK_SHIFT, "wrong number of bytes");

    // Read again, starting at an odd offset
    let _ = fd.seek(SeekFrom::Start(0));
    let mut buf0 = vec![0u8; 12345];
    let n = fd.read(&mut buf0).unwrap();
    assert_eq!(n, buf0.len(), "short read");
    let buf1 = read_all(&*fd);
    assert_eq!(
        buf1.len(),
        (3 << RANDOM_BLOCK_SHIFT) - buf0.len(),
        "wrong number of bytes"
    );

    let mut bs1 = buf0;
    bs1.extend_from_slice(&buf1);
    assert!(bs0 == bs1, "data mismatch");

    // Read large block with ReadAt
    let mut bs2 = vec![0u8; 3 << RANDOM_BLOCK_SHIFT];
    fd.read_at(&mut bs2, 0).unwrap();
    assert!(bs0 == bs2, "data mismatch");
    fd.close().unwrap();
}

type TestImpl = fn(&dyn Filesystem);

#[test]
fn test_fake_fs_case_sensitive() {
    let tests: &[(&str, TestImpl)] = &[
        ("Read", test_fake_fs_read),
        ("OpenFile", test_fake_fs_open_file),
        ("RemoveAll", test_fake_fs_remove_all),
        ("Remove", test_fake_fs_remove),
        ("Rename", test_fake_fs_rename),
        ("Mkdir", test_fake_fs_mkdir),
        ("SameFile", test_fake_fs_same_file),
        ("DirNames", test_dir_names),
        ("FileName", test_fake_fs_file_name),
    ];
    let mut filesystems: Vec<(&str, Arc<dyn Filesystem>)> =
        vec![("fakeFS", new_fake_filesystem("/foo", &[]))];

    let (test_dir, sensitive) = create_test_dir();
    if sensitive {
        filesystems.push((
            std::env::consts::OS,
            new_basic_filesystem(test_dir.path().to_str().unwrap(), &[]),
        ));
    }

    run_tests(tests, &filesystems);
}

#[test]
fn test_fake_fs_case_insensitive() {
    let tests: &[(&str, TestImpl)] = &[
        ("Read", test_fake_fs_read),
        ("OpenFile", test_fake_fs_open_file),
        ("RemoveAll", test_fake_fs_remove_all),
        ("Remove", test_fake_fs_remove),
        ("Mkdir", test_fake_fs_mkdir),
        ("SameFile", test_fake_fs_same_file),
        ("DirNames", test_dir_names),
        ("FileName", test_fake_fs_file_name),
        ("GeneralInsens", test_fake_fs_case_insensitive_),
        ("MkdirAllInsens", test_fake_fs_case_insensitive_mkdir_all),
        ("StatInsens", test_fake_fs_stat_insens),
        ("RenameInsens", test_fake_fs_rename_insensitive),
        ("MkdirInsens", test_fake_fs_mkdir_insens),
        ("OpenFileInsens", test_fake_fs_open_file_insens),
        ("RemoveAllInsens", test_fake_fs_remove_all_insens),
        ("RemoveInsens", test_fake_fs_remove_insens),
        ("SameFileInsens", test_fake_fs_same_file_insens),
        ("CreateInsens", test_fake_fs_create_insens),
        ("FileNameInsens", test_fake_fs_file_name_insens),
    ];

    let mut filesystems: Vec<(&str, Arc<dyn Filesystem>)> =
        vec![("fakeFS", new_fake_filesystem("/foobar?insens=true", &[]))];

    let (test_dir, sensitive) = create_test_dir();
    if !sensitive {
        filesystems.push((
            std::env::consts::OS,
            new_basic_filesystem(test_dir.path().to_str().unwrap(), &[]),
        ));
    }

    run_tests(tests, &filesystems);
}

fn create_test_dir() -> (tempfile::TempDir, bool) {
    let test_dir = tempfile::tempdir().unwrap();

    if let Err(err) = std::fs::File::create(test_dir.path().join(".stfolder")) {
        panic!("could not create .stfolder: {err}");
    }

    let sensitive = std::fs::File::open(test_dir.path().join(".STfolder")).is_err();

    (test_dir, sensitive)
}

fn run_tests(tests: &[(&str, TestImpl)], filesystems: &[(&str, Arc<dyn Filesystem>)]) {
    for (fs_name, fs) in filesystems {
        for (test_name, test) in tests {
            let name = format!("{test_name}_{fs_name}");
            eprintln!("=== RUN {name}");
            test(&**fs);
            if let Err(err) = cleanup(&**fs) {
                panic!("{name}: cleanup failed: {err}");
            }
        }
    }
}

fn test_fake_fs_case_insensitive_(fs: &dyn Filesystem) {
    let bs1 = b"test";

    fs.mkdir("/fUbar", FileMode(0o755)).unwrap();

    let fd1 = fs.create("fuBAR/SISYPHOS").expect("could not create file");

    fd1.write(bs1).unwrap();

    // Try reading from the same file with different filenames
    let fd2 = fs
        .open("Fubar/Sisyphos")
        .expect("could not open file by its case-differing filename");

    fd2.seek(SeekFrom::Start(0)).unwrap();

    let bs2 = read_all(&*fd2);

    assert_eq!(bs1.len(), bs2.len(), "wrong number of bytes");
    fd2.close().unwrap();
    fd1.close().unwrap();
}

fn test_fake_fs_case_insensitive_mkdir_all(fs: &dyn Filesystem) {
    fs.mkdir_all("/fOO/Bar/bAz", FileMode(0o755)).unwrap();

    let fd = fs
        .open_file("/foo/BaR/BaZ/tESt", OPT_CREATE, FileMode(0o644))
        .unwrap();

    fd.close().unwrap();

    fs.rename("/FOO/BAR/baz/tesT", "/foo/baR/BAZ/Qux").unwrap();
}

fn test_dir_names(fs: &dyn Filesystem) {
    let filenames = ["fOO", "Bar", "baz"];
    for filename in filenames {
        match fs.create(&format!("/{filename}")) {
            Err(err) => panic!("Could not create {filename}: {err}"),
            Ok(fd) => fd.close().unwrap(),
        }
    }

    assert_dir(fs, "/", &filenames);
}

fn assert_dir(fs: &dyn Filesystem, directory: &str, filenames: &[&str]) {
    let mut got = fs.dir_names(directory).unwrap();

    let mut filenames: Vec<String> = filenames.iter().map(|s| s.to_string()).collect();
    if go::path::clean(directory) == "/" {
        filenames.push(".stfolder".to_string());
    }
    filenames.sort();
    got.sort();

    assert_eq!(filenames, got, "want {filenames:?}, got {got:?}");
}

fn test_fake_fs_stat_insens(fs: &dyn Filesystem) {
    // this is to test that neither fs.Stat nor fd.Stat change the filename
    // both in directory and in previous Stat results
    let fd1 = fs.create("aAa").unwrap();

    let info1 = fs.stat("AAA").unwrap();

    fs.stat("AaA").unwrap();

    let info2 = fd1.stat().unwrap();

    let fd2 = fs.open("aaa").unwrap();

    fd2.stat().unwrap();

    assert_eq!(info1.name(), "AAA");
    assert_eq!(info2.name(), "aAa");

    assert_dir(fs, "/", &["aAa"]);
    fd2.close().unwrap();
    fd1.close().unwrap();
}

fn test_fake_fs_file_name(fs: &dyn Filesystem) {
    let test_cases = [("bar", "bar")];

    for (create, open) in test_cases {
        fs.create(create).unwrap().close().unwrap();

        let fd = fs.open(open).unwrap();

        assert_eq!(fd.name(), open);
        fd.close().unwrap();
    }
}

fn test_fake_fs_file_name_insens(fs: &dyn Filesystem) {
    let test_cases = [("BaZ", "bAz")];

    for (create, open) in test_cases {
        fs.create(create).unwrap().close().unwrap();

        let fd = fs.open(open).unwrap();

        assert_eq!(fd.name(), open);
        fd.close().unwrap();
    }
}

fn test_fake_fs_rename(fs: &dyn Filesystem) {
    fs.mkdir_all("/foo/bar/baz", FileMode(0o755)).unwrap();

    fs.create("/foo/bar/baz/qux").unwrap().close().unwrap();

    assert!(
        fs.rename("/foo/bar/baz/qux", "/foo/notthere/qux").is_err(),
        "rename to non-existent dir gave no error"
    );

    fs.mkdir_all("/baz/bar/foo", FileMode(0o755)).unwrap();

    fs.rename("/foo/bar/baz/qux", "/baz/bar/foo/qux").unwrap();

    let dirs: &[(&str, &[&str])] = &[
        ("/", &["foo", "baz"]),
        ("/foo", &["bar"]),
        ("/foo/bar/baz", &[]),
        ("/baz/bar/foo", &["qux"]),
    ];

    for (dir, files) in dirs {
        assert_dir(fs, dir, files);
    }

    fs.rename("/baz/bar/foo", "/baz/bar/FOO").unwrap();

    assert_dir(fs, "/baz/bar", &["FOO"]);
    assert_dir(fs, "/baz/bar/FOO", &["qux"]);
}

fn test_fake_fs_rename_insensitive(fs: &dyn Filesystem) {
    fs.mkdir_all("/baz/bar/foo", FileMode(0o755)).unwrap();

    fs.mkdir_all("/foO/baR/baZ", FileMode(0o755)).unwrap();

    fs.create("/BAZ/BAR/FOO/QUX").unwrap().close().unwrap();

    fs.rename("/Baz/bAr/foO/QuX", "/Foo/Bar/Baz/qUUx").unwrap();

    let dirs: &[(&str, &[&str])] = &[
        ("/", &["foO", "baz"]),
        ("/foo", &["baR"]),
        ("/foo/bar/baz", &["qUUx"]),
        ("/baz/bar/foo", &[]),
    ];

    for (dir, files) in dirs {
        assert_dir(fs, dir, files);
    }

    // not checking on darwin due to https://github.com/golang/go/issues/35222
    if !build::IS_DARWIN {
        if let Err(err) = fs.rename("/foo/bar/BAZ", "/FOO/BAR/bAz") {
            panic!("Could not perform in-place case-only directory rename: {err}");
        }

        assert_dir(fs, "/foo/bar", &["bAz"]);
        assert_dir(fs, "/fOO/bAr/baz", &["qUUx"]);
    }

    if let Err(err) = fs.rename("foo/bar/baz/quux", "foo/bar/BaZ/Quux") {
        panic!("File rename failed: {err}");
    }

    assert_dir(fs, "/FOO/BAR/BAZ", &["Quux"]);
}

fn test_fake_fs_mkdir(fs: &dyn Filesystem) {
    fs.mkdir("/foo", FileMode(0o755)).unwrap();

    fs.stat("/foo").unwrap();

    assert!(
        fs.mkdir("/foo", FileMode(0o755)).is_err(),
        "got no error while creating existing directory"
    );
}

fn test_fake_fs_mkdir_insens(fs: &dyn Filesystem) {
    fs.mkdir("/foo", FileMode(0o755)).unwrap();

    fs.stat("/Foo").unwrap();

    assert!(
        fs.mkdir("/FOO", FileMode(0o755)).is_err(),
        "got no error while creating existing directory"
    );
}

fn test_fake_fs_open_file(fs: &dyn Filesystem) {
    if let Ok(fd) = fs.open_file("foobar", OPT_READ_ONLY, FileMode(0o664)) {
        fd.close().unwrap();
        panic!("got no error opening a non-existing file");
    }

    fs.open_file("foobar", OPT_READ_WRITE | OPT_CREATE, FileMode(0o664))
        .unwrap()
        .close()
        .unwrap();

    if let Ok(fd) = fs.open_file(
        "foobar",
        OPT_READ_WRITE | OPT_CREATE | OPT_EXCLUSIVE,
        FileMode(0o664),
    ) {
        fd.close().unwrap();
        panic!("created an existing file while told not to");
    }

    fs.open_file("foobar", OPT_READ_WRITE | OPT_CREATE, FileMode(0o664))
        .unwrap()
        .close()
        .unwrap();

    fs.open_file("foobar", OPT_READ_WRITE, FileMode(0o664))
        .unwrap()
        .close()
        .unwrap();
}

fn test_fake_fs_open_file_insens(fs: &dyn Filesystem) {
    if let Ok(fd) = fs.open_file("FooBar", OPT_READ_ONLY, FileMode(0o664)) {
        fd.close().unwrap();
        panic!("got no error opening a non-existing file");
    }

    fs.open_file("fOObar", OPT_READ_WRITE | OPT_CREATE, FileMode(0o664))
        .unwrap()
        .close()
        .unwrap();

    if let Ok(fd) = fs.open_file(
        "fOoBaR",
        OPT_READ_WRITE | OPT_CREATE | OPT_EXCLUSIVE,
        FileMode(0o664),
    ) {
        fd.close().unwrap();
        panic!("created an existing file while told not to");
    }

    fs.open_file("FoObAr", OPT_READ_WRITE | OPT_CREATE, FileMode(0o664))
        .unwrap()
        .close()
        .unwrap();

    fs.open_file("FOOBAR", OPT_READ_WRITE, FileMode(0o664))
        .unwrap()
        .close()
        .unwrap();
}

fn test_fake_fs_remove_all(fs: &dyn Filesystem) {
    fs.mkdir("/foo", FileMode(0o755)).unwrap();

    let filenames = ["bar", "baz", "qux"];
    for filename in filenames {
        match fs.create(&format!("/foo/{filename}")) {
            Err(err) => panic!("Could not create {filename}: {err}"),
            Ok(fd) => fd.close().unwrap(),
        }
    }

    fs.remove_all("/foo").unwrap();

    assert!(
        fs.stat("/foo").is_err(),
        "this should be an error, as file doesn not exist anymore"
    );

    assert!(
        fs.remove_all("/foo/bar").is_ok(),
        "real systems don't return error here"
    );
}

fn test_fake_fs_remove_all_insens(fs: &dyn Filesystem) {
    fs.mkdir("/Foo", FileMode(0o755)).unwrap();

    let filenames = ["bar", "baz", "qux"];
    for filename in filenames {
        match fs.create(&format!("/FOO/{filename}")) {
            Err(err) => panic!("Could not create {filename}: {err}"),
            Ok(fd) => fd.close().unwrap(),
        }
    }

    if let Err(err) = fs.remove_all("/fOo") {
        panic!("Could not remove dir: {err}");
    }

    assert!(
        fs.stat("/foo").is_err(),
        "this should be an error, as file doesn not exist anymore"
    );

    assert!(
        fs.remove_all("/foO/bAr").is_ok(),
        "real systems don't return error here"
    );
}

fn test_fake_fs_remove(fs: &dyn Filesystem) {
    fs.mkdir("/Foo", FileMode(0o755)).unwrap();

    fs.create("/Foo/Bar").unwrap().close().unwrap();

    assert!(fs.remove("/Foo").is_err(), "not empty, should give error");

    fs.remove("/Foo/Bar").unwrap();

    fs.remove("/Foo").unwrap();
}

fn test_fake_fs_remove_insens(fs: &dyn Filesystem) {
    fs.mkdir("/Foo", FileMode(0o755)).unwrap();

    fs.create("/Foo/Bar").unwrap().close().unwrap();

    assert!(fs.remove("/FOO").is_err(), "not empty, should give error");

    fs.remove("/Foo/BaR").unwrap();

    fs.remove("/FoO").unwrap();
}

fn test_fake_fs_same_file(fs: &dyn Filesystem) {
    fs.mkdir("/Foo", FileMode(0o755)).unwrap();

    let filenames = ["Bar", "Baz", "/Foo/Bar"];
    for filename in filenames {
        match fs.create(filename) {
            Err(err) => panic!("Could not create {filename}: {err}"),
            Ok(fd) => fd.close().unwrap(),
        }
    }

    let test_cases = [
        ("Bar", "Baz", false),
        ("Bar", "/Foo/Bar", false),
        ("Bar", "Bar", true),
    ];

    for (f1, f2, want) in test_cases {
        assert_same_file(fs, f1, f2, want);
    }
}

fn test_fake_fs_same_file_insens(fs: &dyn Filesystem) {
    fs.mkdir("/Foo", FileMode(0o755)).unwrap();

    let filenames = ["Bar", "Baz"];
    for filename in filenames {
        match fs.create(filename) {
            Err(err) => panic!("Could not create {filename}: {err}"),
            Ok(fd) => fd.close().unwrap(),
        }
    }

    let test_cases = [("bAr", "baZ", false), ("baz", "BAZ", true)];

    for (f1, f2, want) in test_cases {
        assert_same_file(fs, f1, f2, want);
    }
}

fn assert_same_file(fs: &dyn Filesystem, f1: &str, f2: &str, want: bool) {
    let fi1 = fs.stat(f1).unwrap();

    let fi2 = fs.stat(f2).unwrap();

    let got = fs.same_file(&*fi1, &*fi2);
    assert_eq!(
        got, want,
        "for {f1:?} and {f2:?} want SameFile {want}, got {got}"
    );
}

fn test_fake_fs_create_insens(fs: &dyn Filesystem) {
    let fd1 = fs.create("FOO").unwrap();

    let fd2 = fs.create("fOo").unwrap();

    assert_eq!(fd1.name(), "FOO", "name of the file created as \"FOO\"");

    assert_eq!(fd2.name(), "fOo", "name of created file \"fOo\"");

    // one would expect DirNames to show the last wrapperType, but in fact it shows
    // the original one
    assert_dir(fs, "/", &["FOO"]);
    fd2.close().unwrap();
    fd1.close().unwrap();
}

#[test]
fn test_read_write_content() {
    let fs = new_fake_filesystem("foo?content=true", &[]);
    let fd = fs.create("file").unwrap();

    fd.write(b"foo").unwrap();
    fd.write_at(b"bar", 5).unwrap();
    let expected = b"foo\x00\x00bar";

    let mut buf = vec![0u8; expected.len() - 1];
    let n = fd.read_at(&mut buf, 1).unwrap(); // note offset one byte
    assert_eq!(n, expected.len() - 1, "wrong number of bytes read");
    assert_eq!(&buf[..n], &expected[1..], "wrong data in file");
}

fn cleanup(fs: &dyn Filesystem) -> Result<(), go::errors::Error> {
    let filenames = fs.dir_names("/").unwrap_or_default();
    for filename in filenames {
        if filename != ".stfolder" {
            fs.remove_all(&filename)?;
        }
    }

    Ok(())
}

/// Not in Go: a receipt that the generated tree and file contents match Go's
/// byte for byte. Expected values printed by the Go fakeFS for the same URI
/// (Walk, then Lstat, the first 16 bytes and 16 bytes at offset 200000).
#[test]
fn test_fake_fs_matches_go_generation() {
    let expected: &[(&str, i64, i64, &str, &str)] = &[
        (
            "35/b5/128de2fa91462f2f",
            356930,
            1058173980,
            "57585bcdb526067c3561aa3f604f5107",
            "64a39e8f4ba4e3aa9eca93ac55647df0",
        ),
        (
            "74/b4/1ee5c9ad1a6d4bd6",
            214863,
            1099306506,
            "c1ec7155818767fcfbda707bf6d90c4e",
            "09a198c102d1c9af5d0a951d4fbc6e44",
        ),
        (
            "d7/ac/6fd16f2e0935e78b",
            270269,
            1311618757,
            "5312e0118a559755e6f85dd53792f4cf",
            "5afcc3d122b0fa6f2fbfb1aa90ef42da",
        ),
        (
            "f8/ac/2bdd01665c380962",
            258952,
            1222456988,
            "9ea4ec478de383e064c9e5f52fb360be",
            "af3b26816898d1854e7a200c04b2d3b2",
        ),
    ];
    let hex = |b: &[u8]| b.iter().map(|x| format!("{x:02x}")).collect::<String>();

    let fsys = crate::new_filesystem(
        &crate::FILESYSTEM_TYPE_FAKE,
        "receipt?files=4&seed=7&sizeavg=300000",
        &[],
    );
    let mut paths = Vec::new();
    fsys.walk("/", &mut |path, info, _| {
        if info.is_some_and(|i| !i.is_dir()) {
            paths.push(path.to_string());
        }
        Ok(())
    })
    .unwrap();
    paths.sort();
    assert_eq!(paths, expected.iter().map(|e| e.0).collect::<Vec<_>>());

    for &(path, size, mtime, head, mid) in expected {
        let info = fsys.lstat(path).unwrap();
        assert_eq!(info.size(), size, "{path}");
        assert_eq!(info.mod_time().unix(), mtime, "{path}");
        let fd = fsys.open(path).unwrap();
        let mut buf = [0u8; 16];
        let mut r: &dyn crate::File = &*fd;
        r.read_exact(&mut buf).unwrap();
        assert_eq!(hex(&buf), head, "{path}");
        fd.read_at(&mut buf, 200000).unwrap();
        assert_eq!(hex(&buf), mid, "{path}");
    }
}
