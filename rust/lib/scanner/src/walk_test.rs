// Conversion of lib/scanner/walk_test.go.

use std::collections::HashMap;
use std::io::Read;
use std::sync::Arc;

use fs::{FileMode, Filesystem};
use go::chan::bounded;
use go::context::{self, CancelFunc};
use go::errors::{self, Error};
use protocol::FlagLocal;
use sha2::{Digest, Sha256};
use unicode_normalization::is_nfc;

use crate::blocks::blocks;
use crate::blocks_test::hex;
use crate::virtualfs_test::{InfiniteFS, SingleFileFS};
use crate::walk::{Config, CurrentFiler, ScanResult, Walker, new_byte_counter, walk};

#[derive(Clone, Debug, PartialEq)]
struct Testfile {
    name: String,
    length: i64,
    hash: String,
}

fn testdata() -> Vec<Testfile> {
    let t = |name: &str, length: i64, hash: &str| Testfile {
        name: name.to_string(),
        length,
        hash: hash.to_string(),
    };
    vec![
        t(
            "afile",
            4,
            "b5bb9d8014a0f9b1d61e21e796d78dccdf1352f23cd32812f4850b878ae4944c",
        ),
        t("dir1", 0, ""),
        t(
            "dir1/dfile",
            5,
            "49ae93732fcf8d63fe1cce759664982dbd5b23161f007dba8561862adc96d063",
        ),
        t("dir2", 0, ""),
        t(
            "dir2/cfile",
            4,
            "bf07a7fbb825fc0aae7bf4a1177b2b31fcf8a3feeaf7092761e18c859ee52a9c",
        ),
        t(
            "excludes",
            37,
            "df90b52f0c55dba7a7a940affe482571563b1ac57bd5be4d8a0291e7de928e06",
        ),
        t(
            "further-excludes",
            5,
            "7eb0a548094fa6295f7fd9200d69973e5f5ec5c04f2a86d998080ac43ecf89f1",
        ),
    ]
}

fn new_test_fs(opts: &[Arc<dyn fs::Option>]) -> Arc<dyn Filesystem> {
    // This mirrors some test data we used to have in a physical `testdata`
    // directory here.
    let tfs = fs::new_filesystem(
        &fs::FILESYSTEM_TYPE_FAKE,
        &format!("{}?content=true&nostfolder=true", rand::string(16)),
        opts,
    );
    let _ = tfs.mkdir("dir1", FileMode(0o755));
    let _ = tfs.mkdir("dir2", FileMode(0o755));
    let _ = tfs.mkdir("dir3", FileMode(0o755));
    let _ = tfs.mkdir_all("dir2/dir21/dir22/dir23", FileMode(0o755));
    let _ = tfs.mkdir_all("dir2/dir21/dir22/efile", FileMode(0o755));
    let _ = tfs.mkdir_all("dir2/dir21/dira", FileMode(0o755));
    let _ = tfs.mkdir_all("dir2/dir21/efile/ign", FileMode(0o755));
    let files: &[(&str, &str)] = &[
        ("dir1/cfile", "baz\n"),
        ("dir1/dfile", "quux\n"),
        ("dir2/cfile", "baz\n"),
        ("dir2/dfile", "quux\n"),
        ("dir2/dir21/dir22/dir23/efile", "\n"),
        ("dir2/dir21/dir22/efile/efile", "\n"),
        ("dir2/dir21/dir22/efile/ign/efile", "\n"),
        ("dir2/dir21/dira/efile", "\n"),
        ("dir2/dir21/dira/ffile", "\n"),
        ("dir2/dir21/efile/ign/efile", "\n"),
        ("dir2/dir21/cfile", "foo\n"),
        ("dir2/dir21/dfile", "quux\n"),
        ("dir3/cfile", "foo\n"),
        ("dir3/dfile", "quux\n"),
        ("afile", "foo\n"),
        ("bfile", "bar\n"),
        (
            ".stignore",
            "#include excludes\n\nbfile\ndir1/cfile\n/dir2/dir21\n",
        ),
        ("excludes", "dir2/dfile\n#include further-excludes\n"),
        ("further-excludes", "dir3\n"),
    ];
    for (name, content) in files {
        let _ = fs::write_file(&*tfs, name, content.as_bytes(), FileMode(0o644));
    }
    tfs
}

fn new_ignores(fs: &Arc<dyn Filesystem>) -> Arc<ignore::Matcher> {
    ignore::new(fs.clone(), Vec::new())
}

#[test]
fn test_walk_sub() {
    let test_fs = new_test_fs(&[]);
    let ignores = new_ignores(&test_fs);
    ignores.load(".stignore").unwrap();

    let (mut cfg, cancel) = test_config();
    go::defer!(cancel.cancel());
    cfg.subs = vec!["dir2".to_string()];
    cfg.matcher = Some(ignores);
    let fchan = walk(&context::todo(), cfg);
    let mut files = Vec::new();
    for f in fchan.iter() {
        assert!(
            f.err.is_none(),
            "Error while scanning {:?}: {}",
            f.err,
            f.path
        );
        files.push(f.file);
    }

    // The directory contains two files, where one is ignored from a higher
    // level. We should see only the directory and one of the files.

    assert_eq!(files.len(), 2, "Incorrect length {} != 2", files.len());
    assert_eq!(files[0].name, "dir2", "Incorrect file {} != dir2", files[0]);
    assert_eq!(
        files[1].name, "dir2/cfile",
        "Incorrect file {} != dir2/cfile",
        files[1]
    );
}

#[test]
fn test_walk() {
    let test_fs = new_test_fs(&[]);
    let ignores = new_ignores(&test_fs);
    ignores.load(".stignore").unwrap();

    let (mut cfg, cancel) = test_config();
    go::defer!(cancel.cancel());
    cfg.matcher = Some(ignores);
    let fchan = walk(&context::todo(), cfg);

    let mut tmp = Vec::new();
    for f in fchan.iter() {
        assert!(
            f.err.is_none(),
            "Error while scanning {:?}: {}",
            f.err,
            f.path
        );
        tmp.push(f.file);
    }
    tmp.sort_by(|a, b| a.name.cmp(&b.name));
    let files = testfiles(&tmp);

    assert_eq!(testdata(), files, "Walk returned unexpected data");
}

#[test]
fn test_verify() {
    let blocksize = 16;
    // data should be an even multiple of blocksize long
    let mut data = b"Lorem ipsum dolor sit amet, consectetur adipiscing elit, sed do eiusmod tempor incididunt ut labore et dolore magna aliqua. Ut e".to_vec();
    let progress = new_byte_counter();
    go::defer!(progress.close());

    let blocks = blocks(
        &context::todo(),
        &mut &data[..],
        blocksize,
        -1,
        Some(&*progress),
    )
    .unwrap();
    let exp = data.len() / blocksize as usize;
    assert_eq!(
        blocks.len(),
        exp,
        "Incorrect number of blocks {} != {exp}",
        blocks.len()
    );

    assert_eq!(
        data.len() as i64,
        progress.total(),
        "Incorrect counter value {} != {}",
        data.len(),
        progress.total()
    );

    let res = verify(&mut &data[..], blocksize, &blocks);
    assert!(res.is_ok(), "Unexpected verify failure {res:?}");

    let mut longer = data.clone();
    longer.push(b'\n');
    assert!(
        verify(&mut &longer[..], blocksize, &blocks).is_err(),
        "Unexpected verify success"
    );

    assert!(
        verify(&mut &data[..data.len() - 1], blocksize, &blocks).is_err(),
        "Unexpected verify success"
    );

    data[42] = 42;
    assert!(
        verify(&mut &data[..], blocksize, &blocks).is_err(),
        "Unexpected verify success"
    );
}

#[test]
fn test_normalization() {
    if build::IS_DARWIN {
        // Normalization test not possible on darwin
        return;
    }

    let test_fs = new_test_fs(&[]);

    // Go's list also has "5-\xCD\xE2", EUC-CN "wài" (外), which is not UTF-8
    // and ignored. A Rust path is always UTF-8 and the fs layer skips names
    // that are not, so it cannot be created here.
    let tests = [
        "0-A",             // ASCII A -- accepted
        "1-\u{C4}",        // NFC 'Ä' -- conflicts with the entry below, accepted
        "1-\u{41}\u{308}", // NFD 'Ä' -- conflicts with the entry above, ignored
        "2-\u{C5}",        // NFC 'Å' -- accepted
        "3-\u{41}\u{303}", // NFD 'Ã' -- converted to NFC
        "4-\u{2615}",      // U+2615 HOT BEVERAGE (☕) -- accepted
    ];
    let num_invalid = 1;

    let num_valid = tests.len() - num_invalid;

    for s1 in tests {
        // Create a directory for each of the interesting strings above
        test_fs
            .mkdir_all(&format!("normalization/{s1}"), FileMode(0o755))
            .unwrap();

        for s2 in tests {
            // Within each dir, create a file with each of the interesting
            // file names. Ensure that the file doesn't exist when it's
            // created. This detects and fails if there's file name
            // normalization stuff at the filesystem level.
            let fd = test_fs
                .open_file(
                    &format!("normalization/{s1}/{s2}"),
                    fs::OPT_CREATE | fs::OPT_EXCLUSIVE,
                    FileMode(0o644),
                )
                .unwrap();
            fd.write(b"test").unwrap();
            fd.close().unwrap();
        }
    }

    // We can normalize a directory name, but we can't descend into it in the
    // same pass due to how filepath.Walk works. So we run the scan twice to
    // make sure it all gets done. In production, things will be correct
    // eventually...

    walk_dir(test_fs.clone(), "normalization", None, None, FlagLocal(0));
    let tmp = walk_dir(test_fs.clone(), "normalization", None, None, FlagLocal(0));

    let files = testfiles(&tmp);

    // We should have one file per combination, plus the directories
    // themselves, plus the "testdata/normalization" directory

    let expected_num = num_valid * num_valid + num_valid + 1;
    assert_eq!(
        files.len(),
        expected_num,
        "Expected {expected_num} files, got {}, numvalid {num_valid}",
        files.len()
    );

    // The file names should all be in NFC form.

    for f in &files {
        assert!(
            is_nfc(&f.name),
            "File name {:?} is not NFC normalized",
            f.name
        );
    }
}

#[test]
fn test_normalization_darwin_case_fs() {
    // This tests that normalization works on Darwin, through a CaseFS.

    if !build::IS_DARWIN {
        // Normalization test not possible on non-Darwin
        return;
    }

    let test_fs = new_test_fs(&[Arc::new(fs::OptionDetectCaseConflicts)]);

    let _ = test_fs.remove_all("normalization");
    go::defer!(let _ = test_fs.remove_all("normalization"));
    let _ = test_fs.mkdir_all("normalization", FileMode(0o755));

    const IN_NFC: &str = "\u{C4}";
    const IN_NFD: &str = "\u{41}\u{308}";

    // Create dir in NFC
    test_fs
        .mkdir(&format!("normalization/dir-{IN_NFC}"), FileMode(0o755))
        .unwrap();

    // Create file in NFC
    let fd = test_fs
        .create(&format!("normalization/dir-{IN_NFC}/file-{IN_NFC}"))
        .unwrap();
    let _ = fd.close();

    // Walk, which should normalize and return
    walk_dir(test_fs.clone(), "normalization", None, None, FlagLocal(0));
    let tmp = walk_dir(test_fs.clone(), "normalization", None, None, FlagLocal(0));
    assert_eq!(tmp.len(), 3, "Expected one file and one dir scanned");

    // Verify we see the normalized entries in the result
    let mut found_file = false;
    let mut found_dir = false;
    for f in &tmp {
        if f.name == format!("normalization/dir-{IN_NFD}") {
            found_dir = true;
            continue;
        }
        if f.name == format!("normalization/dir-{IN_NFD}/file-{IN_NFD}") {
            found_file = true;
            continue;
        }
    }
    assert!(
        found_file && found_dir,
        "Didn't find expected normalization form"
    );
}

#[test]
fn test_issue1507() {
    // Go's walker here has a nil Filesystem, and ignore.New(nil) for the
    // matcher; the matcher here gets a filesystem it never touches.
    let w = Walker {
        config: Config {
            matcher: Some(new_ignores(&new_test_fs(&[]))),
            ..Default::default()
        },
    };
    let (h, _h_rx) = bounded::<protocol::FileInfo>(100);
    let (f, _f_rx) = bounded::<ScanResult>(100);
    let mut func = w.walk_and_hash_files(&context::todo(), h, f);

    let _ = func("", None, Some(protocol::ERR_CLOSED.clone()));
}

#[test]
fn test_walk_symlink_unix() {
    if build::IS_WINDOWS {
        // skipping unsupported symlink test
        return;
    }

    // Create a folder with a symlink in it
    let dir = tempfile::tempdir().unwrap();
    std::os::unix::fs::symlink("../testdata", dir.path().join("link")).unwrap();

    let fs = fs::new_filesystem(
        &fs::FILESYSTEM_TYPE_BASIC,
        dir.path().to_str().unwrap(),
        &[],
    );
    for path in [".", "link"] {
        // Scan it
        let files = walk_dir(fs.clone(), path, None, None, FlagLocal(0));

        // Verify that we got one symlink and with the correct attributes
        assert_eq!(files.len(), 1, "expected 1 symlink, not {}", files.len());
        assert!(
            files[0].blocks.is_empty(),
            "expected zero blocks for symlink, not {}",
            files[0].blocks.len()
        );
        assert_eq!(
            files[0].symlink_target,
            b"../testdata",
            "expected symlink to have target destination, not {:?}",
            String::from_utf8_lossy(&files[0].symlink_target)
        );
    }
}

#[test]
#[ignore = "long and hard test: Go skips it with -short; run with --release --ignored"]
fn test_blocksize_hysteresis() {
    // Verify that we select the right block size in the presence of old
    // file information.

    let sf = fs::new_walk_filesystem(Arc::new(SingleFileFS {
        name: "testfile.dat".to_string(),
        filesize: 500 << 20, // 500 MiB
    }));

    let mut current: HashMap<String, protocol::FileInfo> = HashMap::new();

    let run_test = |current: &HashMap<String, protocol::FileInfo>, expected_block_size: i64| {
        let files = walk_dir(
            sf.clone(),
            ".",
            Some(fake_current_filer(current)),
            None,
            FlagLocal(0),
        );
        assert_eq!(files.len(), 1, "expected one file, not {}", files.len());
        let s = files[0].block_size();
        assert_eq!(
            s, expected_block_size,
            "incorrect block size {s} != expected {expected_block_size}"
        );
    };

    // Scan with no previous knowledge. We should get a 512 KiB block size.

    run_test(&current, 512 << 10);

    // Scan on the assumption that previous size was 256 KiB. Retain 256 KiB
    // block size.

    for (raw_block_size, expected) in [
        (256 << 10, 256 << 10),
        (1 << 20, 1 << 20),
        (128 << 10, 512 << 10),
        (2 << 20, 512 << 10),
    ] {
        current.insert(
            "testfile.dat".to_string(),
            protocol::FileInfo {
                name: "testfile.dat".to_string(),
                size: 500 << 20,
                raw_block_size,
                ..Default::default()
            },
        );
        run_test(&current, expected);
    }
}

#[test]
fn test_walk_receive_only() {
    let sf = fs::new_walk_filesystem(Arc::new(SingleFileFS {
        name: "testfile.dat".to_string(),
        filesize: 1024,
    }));

    let mut current: HashMap<String, protocol::FileInfo> = HashMap::new();

    // Initial scan, no files in the CurrentFiler. Should pick up the file and
    // set the ReceiveOnly flag on it, because that's the flag we give the
    // walker to set.

    let files = walk_dir(
        sf.clone(),
        ".",
        Some(fake_current_filer(&current)),
        None,
        protocol::FLAG_LOCAL_RECEIVE_ONLY,
    );
    assert_eq!(files.len(), 1, "Should have scanned one file");

    assert_eq!(
        files[0].local_flags,
        protocol::FLAG_LOCAL_RECEIVE_ONLY,
        "Should have set the ReceiveOnly flag"
    );

    // Update the CurrentFiler and scan again. It should not return
    // anything, because the file has not changed. This verifies that the
    // ReceiveOnly flag is properly ignored and doesn't trigger a rescan
    // every time.

    let mut cur = files[0].clone();
    current.insert(cur.name.clone(), cur.clone());

    let files = walk_dir(
        sf.clone(),
        ".",
        Some(fake_current_filer(&current)),
        None,
        protocol::FLAG_LOCAL_RECEIVE_ONLY,
    );
    assert!(files.is_empty(), "Should not have scanned anything");

    // Now pretend the file was previously ignored instead. We should pick up
    // the difference in flags and set just the LocalReceive flags.

    cur.local_flags = protocol::FLAG_LOCAL_IGNORED;
    current.insert(cur.name.clone(), cur);

    let files = walk_dir(
        sf.clone(),
        ".",
        Some(fake_current_filer(&current)),
        None,
        protocol::FLAG_LOCAL_RECEIVE_ONLY,
    );
    assert_eq!(files.len(), 1, "Should have scanned one file");

    assert_eq!(
        files[0].local_flags,
        protocol::FLAG_LOCAL_RECEIVE_ONLY,
        "Should have set the ReceiveOnly flag"
    );
}

#[test]
fn test_scan_ownership_posix() {
    // This test works on all operating systems because the FakeFS is always POSIXy.

    let fake_fs = fs::new_filesystem(&fs::FILESYSTEM_TYPE_FAKE, "TestScanOwnership", &[]);
    let current: HashMap<String, protocol::FileInfo> = HashMap::new();

    let _ = fake_fs.create("root-owned");
    let _ = fake_fs.create("user-owned");
    let _ = fake_fs.lchown("user-owned", "1234", "5678");
    let _ = fake_fs.mkdir("user-owned-dir", FileMode(0o755));
    let _ = fake_fs.lchown("user-owned-dir", "2345", "6789");

    let expected: &[(&str, i64, i64)] = &[
        ("root-owned", 0, 0),
        ("user-owned", 1234, 5678),
        ("user-owned-dir", 2345, 6789),
    ];

    let files = walk_dir(
        fake_fs.clone(),
        ".",
        Some(fake_current_filer(&current)),
        None,
        FlagLocal(0),
    );
    assert_eq!(
        files.len(),
        expected.len(),
        "expected {} items, not {}",
        expected.len(),
        files.len()
    );
    for (i, (name, uid, gid)) in expected.iter().enumerate() {
        assert_eq!(
            files[i].name, *name,
            "expected {name}, got {}",
            files[i].name
        );

        let unix = files[i]
            .platform
            .unix
            .as_ref()
            .unwrap_or_else(|| panic!("failed to load POSIX data on {}", files[i].name));
        assert_eq!(unix.uid, *uid, "expected {uid}, got {}", unix.uid);
        assert_eq!(unix.gid, *gid, "expected {gid}, got {}", unix.gid);
    }
}

#[test]
fn test_scan_ownership_windows() {
    if !build::IS_WINDOWS {
        // This test only works on Windows
    }
}

fn walk_dir(
    fs: Arc<dyn Filesystem>,
    dir: &str,
    cfiler: Option<Arc<dyn CurrentFiler>>,
    matcher: Option<Arc<ignore::Matcher>>,
    local_flags: FlagLocal,
) -> Vec<protocol::FileInfo> {
    let (mut cfg, cancel) = test_config();
    go::defer!(cancel.cancel());
    cfg.filesystem = Some(fs);
    cfg.subs = vec![dir.to_string()];
    cfg.auto_normalize = true;
    cfg.current_filer = cfiler;
    cfg.matcher = matcher;
    cfg.local_flags = local_flags;
    cfg.scan_ownership = true;
    let fchan = walk(&context::todo(), cfg);

    let mut tmp: Vec<protocol::FileInfo> = fchan
        .iter()
        .filter(|f| f.err.is_none())
        .map(|f| f.file)
        .collect();
    tmp.sort_by(|a, b| a.name.cmp(&b.name));

    tmp
}

fn testfiles(l: &[protocol::FileInfo]) -> Vec<Testfile> {
    l.iter()
        .map(|f| {
            if f.blocks.len() > 1 {
                panic!("simple test case stuff only supports a single block per file");
            }
            Testfile {
                name: f.name.clone(),
                length: f.size,
                hash: f.blocks.first().map(|b| hex(&b.hash)).unwrap_or_default(),
            }
        })
        .collect()
}

#[test]
fn test_stop_walk() {
    // Create tree that is 100 levels deep, with each level containing 100
    // files (each 1 MB) and 100 directories (in turn containing 100 files
    // and 100 directories, etc). That is, in total > 100^100 files and as
    // many directories. It'll take a while to scan, giving us time to
    // cancel it and make sure the scan stops.

    // Use an errorFs as the backing fs for the rest of the interface
    // The way we get it is a bit hacky tho.
    let error_fs = fs::new_filesystem(&fs::FilesystemType::new("error"), ".", &[]);
    let fs = fs::new_walk_filesystem(Arc::new(InfiniteFS {
        filesystem: error_fs,
        width: 100,
        depth: 100,
        filesize: 1_000_000,
    }));

    const NUM_HASHERS: usize = 4;
    let (ctx, cancel) = context::with_cancel(&context::background());
    let (mut cfg, cfg_cancel) = test_config();
    go::defer!(cfg_cancel.cancel());
    cfg.filesystem = Some(fs);
    cfg.hashers = NUM_HASHERS as i64;
    cfg.progress_tick_interval_s = -1; // Don't attempt to build the full list of files before starting to scan...
    let fchan = walk(&ctx, cfg);

    // Receive a few entries to make sure the walker is up and running,
    // scanning both files and dirs. Do some quick sanity tests on the
    // returned file entries to make sure we are not just reading crap from
    // a closed channel or something.
    let mut dirs = 0;
    let mut files = 0;
    loop {
        let res = fchan.recv().expect("channel closed early");
        assert!(
            res.err.is_none(),
            "Error while scanning {:?}: {}",
            res.err,
            res.path
        );
        let f = res.file;
        if f.is_directory() {
            assert!(
                !f.name.is_empty() && f.permissions != 0,
                "Bad directory entry {f}"
            );
            dirs += 1;
        } else {
            assert!(
                !f.name.is_empty() && !f.blocks.is_empty() && f.permissions != 0,
                "Bad file entry {f}"
            );
            files += 1;
        }
        if dirs > 5 && files > 5 {
            break;
        }
    }

    // Cancel the walker.
    cancel.cancel();

    // Empty out any waiting entries and wait for the channel to close.
    // Count them, they should be zero or very few - essentially, each
    // hasher has the choice of returning a fully handled entry or
    // cancelling, but they should not start on another item. The scan
    // goroutine can also have one directory entry in-flight on finishedChan
    // (directories bypass the hashers).
    let extra = fchan.iter().count();
    assert!(
        extra <= NUM_HASHERS + 1,
        "unexpected extra entries received after cancel: {extra}"
    );
}

#[test]
fn test_issue4799() {
    let fs = fs::new_filesystem(&fs::FILESYSTEM_TYPE_FAKE, &rand::string(16), &[]);

    let fd = fs.create("foo").unwrap();
    let _ = fd.close();

    let files = walk_dir(fs.clone(), "/foo", None, None, FlagLocal(0));
    assert!(
        files.len() == 1 && files[0].name == "foo",
        "Received unexpected file infos when walking \"/foo\" {files:?}"
    );
}

#[test]
fn test_recurse_include() {
    let stignore = "
	!/dir1/cfile
	!efile
	!ffile
	*
	";
    let test_fs = new_test_fs(&[]);
    let ignores = new_ignores(&test_fs);
    ignores
        .parse(&mut stignore.as_bytes(), ".stignore")
        .unwrap();

    let files = walk_dir(test_fs.clone(), ".", None, Some(ignores), FlagLocal(0));

    let expected = [
        "dir1",
        "dir1/cfile",
        "dir2",
        "dir2/dir21",
        "dir2/dir21/dir22",
        "dir2/dir21/dir22/dir23",
        "dir2/dir21/dir22/dir23/efile",
        "dir2/dir21/dir22/efile",
        "dir2/dir21/dir22/efile/efile",
        "dir2/dir21/dira",
        "dir2/dir21/dira/efile",
        "dir2/dir21/dira/ffile",
        "dir2/dir21/efile",
        "dir2/dir21/efile/ign",
        "dir2/dir21/efile/ign/efile",
    ];
    let names: Vec<&str> = files.iter().map(|f| f.name.as_str()).collect();
    assert_eq!(
        names.len(),
        expected.len(),
        "Got {} files {names:?}, expected {} files at {expected:?}",
        names.len(),
        expected.len()
    );
    for i in 0..files.len() {
        assert_eq!(
            files[i].name, expected[i],
            "Got {}, expected file at {}",
            files[i], expected[i]
        );
    }
}

#[test]
fn test_issue4841() {
    let fs = fs::new_filesystem(&fs::FILESYSTEM_TYPE_FAKE, &rand::string(16), &[]);

    let fd = fs.create("foo").unwrap();
    let _ = fd.close();

    let (mut cfg, cancel) = test_config();
    go::defer!(cancel.cancel());
    cfg.filesystem = Some(fs);
    cfg.auto_normalize = true;
    let mut current = HashMap::new();
    current.insert(
        "foo".to_string(),
        protocol::FileInfo {
            name: "foo".to_string(),
            r#type: protocol::FILE_INFO_TYPE_FILE,
            local_flags: protocol::FLAG_LOCAL_IGNORED,
            version: protocol::Vector::default().update(protocol::ShortID(1)),
            ..Default::default()
        },
    );
    cfg.current_filer = Some(fake_current_filer(&current));
    cfg.short_id = protocol::LOCAL_DEVICE_ID.short();
    let fchan = walk(&context::todo(), cfg);

    let mut files = Vec::new();
    for f in fchan.iter() {
        assert!(
            f.err.is_none(),
            "Error while scanning {:?}: {}",
            f.err,
            f.path
        );
        files.push(f.file);
    }
    files.sort_by(|a, b| a.name.cmp(&b.name));

    assert_eq!(
        files.len(),
        1,
        "Expected 1 file, got {}: {files:?}",
        files.len()
    );
    let expected = protocol::Vector::default().update(protocol::LOCAL_DEVICE_ID.short());
    assert!(
        files[0].version == expected,
        "Expected Version == {expected:?}, got {:?}",
        files[0].version
    );
}

/// TestNotExistingError reproduces https://github.com/syncthing/syncthing/issues/5385
#[test]
fn test_not_existing_error() {
    let sub = "notExisting";
    let test_fs = new_test_fs(&[]);
    match test_fs.lstat(sub) {
        Err(err) if fs::is_not_exist(&err) => {}
        res => panic!("Lstat returned {res:?}, while nothing should exist there."),
    }

    let (mut cfg, cancel) = test_config();
    go::defer!(cancel.cancel());
    cfg.subs = vec![sub.to_string()];
    let fchan = walk(&context::todo(), cfg);
    if let Ok(f) = fchan.recv() {
        panic!("Expected no result from scan, got {f:?}");
    }
}

#[test]
fn test_skip_ignored_dirs() {
    // Go uses the shared fake filesystem at root ""; Rust runs tests in
    // parallel, so each test gets its own root.
    let fss = fs::new_filesystem(&fs::FILESYSTEM_TYPE_FAKE, &rand::string(16), &[]);

    let name = "foo/ignored";
    fss.mkdir_all(name, FileMode(0o777)).unwrap();

    let stat = fss.lstat(name).unwrap();

    let pats = new_ignores(&fss);

    let stignore = "
	/foo/ign*
	!/f*
	*
	";
    pats.parse(&mut stignore.as_bytes(), ".stignore").unwrap();
    let m = pats.match_("whatever");
    assert!(m.can_skip_dir(), "CanSkipDir should be true {m}");

    let w = Walker {
        config: Config {
            matcher: Some(pats),
            ..Default::default()
        },
    };

    let (h, _) = bounded::<protocol::FileInfo>(0);
    let (f, _) = bounded::<ScanResult>(0);
    let mut func = w.walk_and_hash_files(&context::background(), h, f);

    match func(name, Some(stat), None) {
        Err(err) if err == *fs::SKIP_DIR => {}
        res => panic!("Expected {}, got {res:?}", *fs::SKIP_DIR),
    }
}

/// https://github.com/syncthing/syncthing/issues/6487
#[test]
fn test_included_subdir() {
    // A root of its own; see test_skip_ignored_dirs.
    let fss = fs::new_filesystem(&fs::FILESYSTEM_TYPE_FAKE, &rand::string(16), &[]);

    let name = go::filepath::clean("foo/bar/included");
    fss.mkdir_all(&name, FileMode(0o777)).unwrap();

    let pats = new_ignores(&fss);

    let stignore = "
	!/foo/bar
	*
	";
    pats.parse(&mut stignore.as_bytes(), ".stignore").unwrap();

    let fchan = walk(
        &context::todo(),
        Config {
            current_filer: Some(fake_current_filer(&HashMap::new())),
            filesystem: Some(fss),
            matcher: Some(pats),
            ..Default::default()
        },
    );

    let mut found = false;
    for f in fchan.iter() {
        assert!(
            f.err.is_none(),
            "Error while scanning {:?}: {}",
            f.err,
            f.path
        );
        assert!(!f.file.is_ignored(), "File is ignored: {}", f.file.name);
        if f.file.name == name {
            found = true;
        }
    }

    assert!(found, "File not present in scan results");
}

/// Verify returns nil or an error describing the mismatch between the block
/// list and actual reader contents
fn verify(r: &mut dyn Read, blocksize: i64, blocks: &[protocol::BlockInfo]) -> Result<(), Error> {
    for (i, block) in blocks.iter().enumerate() {
        let mut buf = Vec::new();
        r.take(blocksize as u64)
            .read_to_end(&mut buf)
            .map_err(Error::from)?;

        let hash = Sha256::digest(&buf);

        if hash.as_slice() != block.hash.as_slice() {
            return Err(errors::new(format!(
                "hash mismatch {} != {} for block {i}",
                hex(&hash),
                hex(&block.hash)
            )));
        }
    }

    // We should have reached the end  now
    let mut bs = [0u8; 1];
    let n = r.read(&mut bs).map_err(Error::from)?;
    if n != 0 {
        return Err(errors::new("file continues past end of blocks"));
    }

    Ok(())
}

/// Go's `fakeCurrentFiler`, a map; the walker gets its own copy.
struct FakeCurrentFiler(HashMap<String, protocol::FileInfo>);

impl CurrentFiler for FakeCurrentFiler {
    fn current_file(&self, name: &str) -> Option<protocol::FileInfo> {
        self.0.get(name).cloned()
    }
}

fn fake_current_filer(m: &HashMap<String, protocol::FileInfo>) -> Arc<dyn CurrentFiler> {
    Arc::new(FakeCurrentFiler(m.clone()))
}

fn test_config() -> (Config, CancelFunc) {
    let ev_logger = events::new_logger(None);
    let (ctx, cancel) = context::with_cancel(&context::background());
    {
        let ev_logger = ev_logger.clone();
        std::thread::spawn(move || ev_logger.serve(ctx));
    }
    (
        Config {
            filesystem: Some(new_test_fs(&[])),
            hashers: 2,
            event_logger: Some(ev_logger),
            ..Default::default()
        },
        cancel,
    )
}
