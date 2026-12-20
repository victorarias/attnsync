// Conversion of lib/ignore/ignore_test.go.

use std::io::SeekFrom;
use std::sync::Arc;
use std::time::Duration;

use fs::{FileMode, Filesystem};
use go::errors::Error;

use crate::ignore::{
    self, DEFAULT_ESCAPE_CHAR, Matcher, is_parse_error, native_unicode_norm, parse_line,
};

const ESCAPE_PREFIX: &str = "#escape";
const ESCAPE_PREFIX_EQUAL: &str = "#escape=";

const TEST_FILES: &[(&str, &str)] = &[
    (
        ".stignore",
        "#include excludes
bfile
dir1/cfile
**/efile
/ffile
lost+found
",
    ),
    ("excludes", "dir2/dfile\n#include further-excludes\n"),
    ("further-excludes", "dir3\n"),
];

fn new_test_fs() -> Arc<dyn Filesystem> {
    let test_fs = fs::new_filesystem(
        &fs::FILESYSTEM_TYPE_FAKE,
        &format!("{}?content=true&nostfolder=true", rand::string(32)),
        &[],
    );

    // Add some data expected by the tests, previously existing on disk.
    let _ = test_fs.mkdir("dir3", FileMode(0o777));
    for (name, content) in TEST_FILES {
        let _ = fs::write_file(&*test_fs, name, content.as_bytes(), FileMode(0o666));
    }

    test_fs
}

/// Go's `pats.Parse(bytes.NewBufferString(s), file)`.
fn parse(pats: &Matcher, s: &str, file: &str) -> Result<(), Error> {
    pats.parse(&mut s.as_bytes(), file)
}

fn new(fs: &Arc<dyn Filesystem>) -> Arc<Matcher> {
    ignore::new(fs.clone(), Vec::new())
}

#[test]
fn test_ignore() {
    let test_fs = new_test_fs();

    let pats = new(&test_fs);
    pats.load(".stignore").unwrap();

    let tests: &[(&str, bool)] = &[
        ("afile", false),
        ("bfile", true),
        ("cfile", false),
        ("dfile", false),
        ("efile", true),
        ("ffile", true),
        ("dir1", false),
        ("dir1/cfile", true),
        ("dir1/dfile", false),
        ("dir1/efile", true),
        ("dir1/ffile", false),
        ("dir2", false),
        ("dir2/cfile", false),
        ("dir2/dfile", true),
        ("dir2/efile", true),
        ("dir2/ffile", false),
        ("dir3", true),
        ("dir3/afile", true),
        ("lost+found", true),
    ];

    for (i, (f, r)) in tests.iter().enumerate() {
        let res = pats.match_(f);
        assert_eq!(
            res.is_ignored(),
            *r,
            "Incorrect ignoreFile() #{i} ({f}); E: {r}, A: {res}"
        );
    }
}

#[test]
fn test_excludes() {
    let test_fs = new_test_fs();

    let stignore = "
	!iex2
	!ign1/ex
	ign1
	i*2
	!ign2
	";
    let pats = new(&test_fs);
    parse(&pats, stignore, ".stignore").unwrap();

    let tests: &[(&str, bool)] = &[
        ("ign1", true),
        ("ign2", true),
        ("ibla2", true),
        ("iex2", false),
        ("ign1/ign", true),
        ("ign1/ex", false),
        ("ign1/iex2", false),
        ("iex2/ign", false),
        ("foo/bar/ign1", true),
        ("foo/bar/ign2", true),
        ("foo/bar/iex2", false),
    ];

    for (f, r) in tests {
        let res = pats.match_(f);
        assert_eq!(
            res.is_ignored(),
            *r,
            "Incorrect match for {f}: {res} != {r}"
        );
    }
}

#[test]
fn test_flag_order() {
    let test_fs = new_test_fs();

    let stignore = "
	## Ok cases
	(?i)(?d)!ign1
	(?d)(?i)!ign2
	(?i)!(?d)ign3
	(?d)!(?i)ign4
	!(?i)(?d)ign5
	!(?d)(?i)ign6
	## Bad cases
	!!(?i)(?d)ign7
	(?i)(?i)(?d)ign8
	(?i)(?d)(?d)!ign9
	(?d)(?d)!ign10
	";
    let pats = new(&test_fs);
    parse(&pats, stignore, ".stignore").unwrap();

    for i in 1..7 {
        let pat = format!("ign{i}");
        let r = pats.match_(&pat);
        assert!(!(r.is_ignored() || r.is_deletable()), "incorrect {pat}");
    }
    for i in 7..10 {
        let pat = format!("ign{i}");
        assert!(!pats.match_(&pat).is_deletable(), "incorrect {pat}");
    }

    assert!(pats.match_("(?d)!ign10").is_ignored(), "incorrect");
}

#[test]
fn test_deletables() {
    let test_fs = new_test_fs();

    let stignore = "
	(?d)ign1
	(?d)(?i)ign2
	(?i)(?d)ign3
	!(?d)ign4
	!ign5
	!(?i)(?d)ign6
	ign7
	(?i)ign8
	";
    let pats = new(&test_fs);
    parse(&pats, stignore, ".stignore").unwrap();

    let tests: &[(&str, bool, bool)] = &[
        ("ign1", true, true),
        ("ign2", true, true),
        ("ign3", true, true),
        ("ign4", false, false),
        ("ign5", false, false),
        ("ign6", false, false),
        ("ign7", true, false),
        ("ign8", true, false),
    ];

    for (f, i, d) in tests {
        let r = pats.match_(f);
        assert!(
            r.is_ignored() == *i && r.is_deletable() == *d,
            "Incorrect match for {f}: {r} != Result{{{i}, {d}}}"
        );
    }
}

#[test]
#[ignore = "to fix: bad pattern not happening"]
fn test_bad_patterns() {
    let test_fs = new_test_fs();

    let bad_patterns = [
        "[",
        "/[",
        "**/[",
        "#include nonexistent",
        "#include .stignore",
    ];

    for pat in bad_patterns {
        let err = parse(&new(&test_fs), pat, ".stignore")
            .expect_err(&format!("No error for pattern {pat:?}"));
        assert!(
            is_parse_error(&err),
            "Should have been a parse error: {err}"
        );
        if pat.starts_with("#include") {
            assert!(
                !fs::is_not_exist(&err),
                "Includes should not toss a regular isNotExist error"
            );
        }
    }
}

#[test]
fn test_case_sensitivity() {
    let test_fs = new_test_fs();

    let ign = new(&test_fs);
    parse(&ign, "test", ".stignore").unwrap();

    let mut matches = vec!["test"];
    let mut dont_match = vec!["foo"];

    if build::IS_DARWIN || build::IS_WINDOWS {
        matches.extend(["TEST", "Test", "tESt"]);
    } else {
        dont_match.extend(["TEST", "Test", "tESt"]);
    }

    for tc in matches {
        assert!(
            ign.match_(tc).is_ignored(),
            "Incorrect match for {tc:?}: should be matched"
        );
    }

    for tc in dont_match {
        assert!(
            !ign.match_(tc).is_ignored(),
            "Incorrect match for {tc:?}: should not be matched"
        );
    }
}

#[test]
fn test_comments_and_blank_lines() {
    let test_fs = new_test_fs();

    let stignore = "
	// foo
	//bar

	//!baz
	//#dex

	//                        ips


	";
    let pats = new(&test_fs);
    parse(&pats, stignore, ".stignore").unwrap();
    assert!(pats.lock().patterns.is_empty(), "Expected no patterns");
}

#[test]
fn test_negated_globstar_only() {
    let test_fs = new_test_fs();

    let pats = new(&test_fs);
    parse(&pats, "!**/\n", ".stignore").unwrap();
    // Must not panic on an empty pattern component.
    pats.match_("foo");
}

#[test]
fn test_cache_reload() {
    let fs = fs::new_filesystem(
        &fs::FILESYSTEM_TYPE_FAKE,
        &format!("{}?content=true", rand::string(32)),
        &[],
    );

    let fd = osutil::temp_file(&*fs, "", "").unwrap();

    go::defer!(let _ = fd.close());
    go::defer!(let _ = fs.remove(&fd.name()));

    // Ignore file matches f1 and f2

    fd.write(b"f1\nf2\n").unwrap();

    let pats = new(&fs);
    pats.load(&fd.name()).unwrap();

    // Verify that both are ignored

    assert!(
        pats.match_("f1").is_ignored(),
        "Unexpected non-match for f1"
    );
    assert!(
        pats.match_("f2").is_ignored(),
        "Unexpected non-match for f2"
    );
    assert!(!pats.match_("f3").is_ignored(), "Unexpected match for f3");

    // Rewrite file to match f1 and f3

    fd.truncate(0).unwrap();
    fd.seek(SeekFrom::Start(0)).unwrap();
    fd.write(b"f1\nf3\n").unwrap();
    let _ = fd.sync();
    let fake_time = go::time::now().add(Duration::from_secs(5));
    let _ = fs.chtimes(&fd.name(), fake_time, fake_time);

    pats.load(&fd.name()).unwrap();

    // Verify that the new patterns are in effect

    assert!(
        pats.match_("f1").is_ignored(),
        "Unexpected non-match for f1"
    );
    assert!(!pats.match_("f2").is_ignored(), "Unexpected match for f2");
    assert!(
        pats.match_("f3").is_ignored(),
        "Unexpected non-match for f3"
    );
}

#[test]
fn test_hash() {
    let test_fs = new_test_fs();

    let p1 = new(&test_fs);
    p1.load(".stignore").unwrap();

    // Same list of patterns as .stignore, after expansion
    let stignore = "
	dir2/dfile
	dir3
	bfile
	dir1/cfile
	**/efile
	/ffile
	lost+found
	";
    let p2 = new(&test_fs);
    parse(&p2, stignore, ".stignore").unwrap();

    // Not same list of patterns
    let stignore = "
	dir2/dfile
	dir3
	bfile
	dir1/cfile
	/ffile
	lost+found
	";
    let p3 = new(&test_fs);
    parse(&p3, stignore, ".stignore").unwrap();

    assert!(!p1.hash().is_empty(), "p1 hash blank");
    assert!(!p2.hash().is_empty(), "p2 hash blank");
    assert!(!p3.hash().is_empty(), "p3 hash blank");
    assert_eq!(p1.hash(), p2.hash(), "p1-p2 hashes differ");
    assert_ne!(p1.hash(), p3.hash(), "p1-p3 hashes same");
}

#[test]
fn test_hash_of_empty() {
    let test_fs = new_test_fs();

    let p1 = new(&test_fs);

    p1.load(".stignore").unwrap();

    let first_hash = p1.hash();

    // Reloading with a non-existent file should empty the patterns and
    // recalculate the hash.
    // e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855 is
    // the sah256 of nothing.

    let _ = p1.load("file/does/not/exist");
    let second_hash = p1.hash();

    assert_ne!(first_hash, second_hash, "hash did not change");
    assert_eq!(
        second_hash, "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
        "second hash is not hash of empty string"
    );
    assert!(
        p1.lock().patterns.is_empty(),
        "there are more than zero patterns"
    );
}

#[test]
fn test_windows_patterns() {
    let test_fs = new_test_fs();

    // We should accept patterns as both a/b and a\b and match that against
    // both kinds of slash as well.
    if !build::IS_WINDOWS {
        // Windows specific test
        return;
    }

    let stignore = "
	a/b
	c\\d
	";
    let pats = new(&test_fs);

    parse(&pats, stignore, ".stignore").unwrap();

    for pat in [r"a\b", r"c\d"] {
        assert!(pats.match_(pat).is_ignored(), "Should match {pat}");
    }
}

#[test]
fn test_automatic_case_insensitivity() {
    let test_fs = new_test_fs();

    // We should do case insensitive matching by default on some platforms.
    if !build::IS_WINDOWS && !build::IS_DARWIN {
        // Windows/Mac specific test
        return;
    }

    let stignore = "
	A/B
	c/d
	";
    let pats = new(&test_fs);

    parse(&pats, stignore, ".stignore").unwrap();

    for pat in ["a/B", "C/d"] {
        assert!(pats.match_(pat).is_ignored(), "Should match {pat}");
    }
}

#[test]
fn test_commas() {
    let test_fs = new_test_fs();

    let stignore = "
	foo,bar.txt
	{baz,quux}.txt
	";
    let pats = new(&test_fs);

    parse(&pats, stignore, ".stignore").unwrap();

    let tests: &[(&str, bool)] = &[
        ("foo.txt", false),
        ("bar.txt", false),
        ("foo,bar.txt", true),
        ("baz.txt", true),
        ("quux.txt", true),
        ("baz,quux.txt", false),
    ];

    for (name, m) in tests {
        assert_eq!(
            pats.match_(name).is_ignored(),
            *m,
            "Match of {name} was {}, should be {m}",
            !m
        );
    }
}

#[test]
fn test_issue3164() {
    let test_fs = new_test_fs();

    let stignore = "
	(?d)(?i)*.part
	(?d)(?i)/foo
	(?d)(?i)**/bar
	";
    let pats = new(&test_fs);

    parse(&pats, stignore, ".stignore").unwrap();

    let expanded = pats.patterns();
    let expected = [
        "(?d)(?i)*.part",
        "(?d)(?i)**/*.part",
        "(?d)(?i)*.part/**",
        "(?d)(?i)**/*.part/**",
        "(?d)(?i)/foo",
        "(?d)(?i)/foo/**",
        "(?d)(?i)**/bar",
        "(?d)(?i)bar",
        "(?d)(?i)**/bar/**",
        "(?d)(?i)bar/**",
    ];

    assert_eq!(
        expanded.len(),
        expected.len(),
        "Unmatched count: {} != {}",
        expanded.len(),
        expected.len()
    );

    for i in 0..expanded.len() {
        assert_eq!(
            expanded[i], expected[i],
            "Pattern {i} does not match: {} != {}",
            expanded[i], expected[i]
        );
    }
}

#[test]
fn test_issue3174() {
    let test_fs = new_test_fs();

    let stignore = "
	*ä*
	";
    let pats = new(&test_fs);

    parse(&pats, stignore, ".stignore").unwrap();

    // The pattern above is normalized when parsing, and in order for this
    // string to match the pattern, it needs to use the same normalization. And
    // Go always uses NFC regardless of OS, while we use NFD on macos.
    assert!(
        pats.match_(&native_unicode_norm("åäö")).is_ignored(),
        "Should match"
    );
}

#[test]
fn test_issue3639() {
    let test_fs = new_test_fs();

    let stignore = "
	foo/
	";
    let pats = new(&test_fs);

    parse(&pats, stignore, ".stignore").unwrap();

    assert!(
        pats.match_("foo/bar").is_ignored(),
        "Should match 'foo/bar'"
    );
    assert!(!pats.match_("foo").is_ignored(), "Should not match 'foo'");
}

fn check_matches(pats: &Matcher, testcases: &[(&str, bool)]) {
    for (file, matches) in testcases {
        let res = pats.match_(file).is_ignored();
        assert_eq!(
            res, *matches,
            "Matches({file:?}) == {res}, expected {matches}"
        );
    }
}

#[test]
fn test_issue3674() {
    let test_fs = new_test_fs();

    let stignore = "
	a*b
	a**c
	";

    let testcases: &[(&str, bool)] = &[
        ("ab", true),
        ("asdfb", true),
        ("ac", true),
        ("asdfc", true),
        ("as/db", false),
        ("as/dc", true),
    ];

    let pats = new(&test_fs);

    parse(&pats, stignore, ".stignore").unwrap();

    check_matches(&pats, testcases);
}

#[test]
fn test_gobwas_glob_issue18() {
    let test_fs = new_test_fs();

    let stignore = "
	a?b
	bb?
	";

    let testcases: &[(&str, bool)] = &[
        ("ab", false),
        ("acb", true),
        ("asdb", false),
        ("bb", false),
        ("bba", true),
        ("bbaa", false),
    ];

    let pats = new(&test_fs);

    parse(&pats, stignore, ".stignore").unwrap();

    check_matches(&pats, testcases);
}

#[test]
fn test_root() {
    let test_fs = new_test_fs();

    let stignore = "
	!/a
	/*
	";

    let testcases: &[(&str, bool)] = &[(".", false), ("a", false), ("b", true)];

    let pats = new(&test_fs);

    parse(&pats, stignore, ".stignore").unwrap();

    check_matches(&pats, testcases);
}

#[test]
fn test_lines() {
    let test_fs = new_test_fs();

    let stignore = "
	#include excludes

	!/a
	/*
	!/a
	";

    let pats = new(&test_fs);

    parse(&pats, stignore, ".stignore").unwrap();

    let expected_lines = ["", "#include excludes", "", "!/a", "/*", "!/a", ""];

    let lines = pats.lines();
    assert_eq!(
        lines.len(),
        expected_lines.len(),
        "len(Lines()) == {}, expected {}",
        lines.len(),
        expected_lines.len()
    );
    for i in 0..lines.len() {
        assert_eq!(
            lines[i], expected_lines[i],
            "Lines()[{i}] == {}, expected {}",
            lines[i], expected_lines[i]
        );
    }
}

#[test]
fn test_duplicate_lines() {
    let test_fs = new_test_fs();

    let stignore = "
	!/a
	/*
	!/a
	";
    let stignore_filtered = "
	!/a
	/*
	";

    let pats = new(&test_fs);

    parse(&pats, stignore, ".stignore").unwrap();
    let pats_len = pats.lock().patterns.len();

    parse(&pats, stignore_filtered, ".stignore").unwrap();

    assert_eq!(
        pats_len,
        pats.lock().patterns.len(),
        "Parsed patterns differ when manually removing duplicate lines"
    );
}

#[test]
fn test_issue4680() {
    let test_fs = new_test_fs();

    let stignore = "
	#snapshot
	";

    let testcases: &[(&str, bool)] = &[("#snapshot", true), ("#snapshot/foo", true)];

    let pats = new(&test_fs);

    parse(&pats, stignore, ".stignore").unwrap();

    check_matches(&pats, testcases);
}

#[test]
fn test_issue4689() {
    let test_fs = new_test_fs();

    let stignore = "// orig";

    let pats = new(&test_fs);

    parse(&pats, stignore, ".stignore").unwrap();

    let lines = pats.lines();
    assert!(
        lines.len() == 1 && lines[0] == "// orig",
        "wrong lines parsing original comment:\n{lines:?}"
    );

    let stignore = "// new";

    parse(&pats, stignore, ".stignore").unwrap();

    let lines = pats.lines();
    assert!(
        lines.len() == 1 && lines[0] == "// new",
        "wrong lines parsing changed comment:\n{lines:?}"
    );
}

#[test]
fn test_issue4901() {
    let test_fs = new_test_fs();

    let stignore = "
	#include unicorn-lazor-death
	puppy
	";

    let pats = new(&test_fs);

    let fd = pats.fs.create(".stignore").unwrap();
    fd.write(stignore.as_bytes()).unwrap();

    // Cache does not suddenly make the load succeed.
    for _ in 0..2 {
        let err = pats.load(".stignore").expect_err("expected an error");
        assert!(err != *fs::ERR_NOT_EXIST, "unexpected error type: {err}");
        assert!(
            is_parse_error(&err),
            "failure to load included file should be a parse error"
        );
    }

    let fd = pats.fs.create("unicorn-lazor-death").unwrap();
    fd.write(b" ").unwrap();

    if let Err(err) = pats.load(".stignore") {
        panic!("unexpected error: {err}");
    }
}

/// TestIssue5009 checks that ignored dirs are only skipped if there are no include patterns.
/// https://github.com/syncthing/syncthing/issues/5009 (rc-only bug)
#[test]
fn test_issue5009() {
    let test_fs = new_test_fs();

    let pats = new(&test_fs);

    let stignore = "
	ign1
	i*2
	";
    parse(&pats, stignore, ".stignore").unwrap();
    assert!(
        pats.match_("ign2").can_skip_dir(),
        "CanSkipDir should be true without excludes"
    );

    let stignore = "
	!iex2
	!ign1/ex
	ign1
	i*2
	!ign2
	";

    parse(&pats, stignore, ".stignore").unwrap();

    assert!(
        !pats.match_("ign2").can_skip_dir(),
        "CanSkipDir should not be true with excludes"
    );
}

#[test]
fn test_special_chars() {
    let test_fs = new_test_fs();

    let pats = new(&test_fs);

    let stignore = "(?i)/#recycle
(?i)/#nosync
(?i)/$Recycle.bin
(?i)/$RECYCLE.BIN
(?i)/System Volume Information";
    parse(&pats, stignore, ".stignore").unwrap();

    let cases = [
        "#nosync",
        "$RECYCLE.BIN",
        "$RECYCLE.BIN/S-1-5-18/desktop.ini",
    ];

    for c in cases {
        assert!(pats.match_(c).is_ignored(), "{c:?} should be ignored");
    }
}

#[test]
fn test_intl_wildcards() {
    let test_fs = new_test_fs();

    let pats = new(&test_fs);

    let stignore = "1000春
200?春
300[0-9]春
400[0-9]?";
    parse(&pats, stignore, ".stignore").unwrap();

    let cases = ["1000春", "2002春", "3003春", "4004春"];

    for c in cases {
        assert!(pats.match_(c).is_ignored(), "{c:?} should be ignored");
    }
}

#[test]
fn test_partial_include_line() {
    let test_fs = new_test_fs();

    // Loading a partial #include line (no file mentioned) should error but not crash.

    let pats = new(&test_fs);

    let cases = [
        "#include",
        "#include\n",
        "#include ",
        "#include \n",
        "#include   \n\n\n",
    ];

    for tc in cases {
        let err = parse(&pats, tc, ".stignore").expect_err("should error out");
        assert!(
            is_parse_error(&err),
            "failure to load included file should be a parse error"
        );
    }
}

#[test]
fn test_skip_ignored_dirs() {
    let test_fs = new_test_fs();

    let tcs: &[(&str, bool)] = &[
        ("!/test", true),
        ("!/t[eih]t", true),
        ("!/t*t", true),
        ("!/t?t", true),
        ("!/**", true),
        ("!/parent/test", false),
        ("!/parent/t[eih]t", false),
        ("!/parent/t*t", false),
        ("!/parent/t?t", false),
        ("!/**.mp3", false),
        ("!/pa*nt/test", false),
        ("!/pa[sdf]nt/t[eih]t", false),
        ("!/lowest/pa[sdf]nt/test", false),
        ("!/lo*st/parent/test", false),
        ("/pa*nt/test", true),
        ("test", true),
        ("*", true),
    ];

    for (pattern, expected) in tcs {
        let pats = parse_line(pattern).unwrap();
        for pat in pats {
            let got = pat.allows_skipping_ignored_dirs();
            assert_eq!(
                got, *expected,
                "Pattern \"{pat}\": got {got}, expected {expected}"
            );
        }
    }

    let pats = new(&test_fs);

    let stignore = "
	/foo/ign*
	!/f*
	!/bar
	*
	";
    parse(&pats, stignore, ".stignore").unwrap();
    assert!(
        pats.match_("whatever").can_skip_dir(),
        "CanSkipDir should be true"
    );

    let stignore = "
	!/foo/ign*
	*
	";
    parse(&pats, stignore, ".stignore").unwrap();
    assert!(
        !pats.match_("whatever").can_skip_dir(),
        "CanSkipDir should be false"
    );
}

#[test]
fn test_empty_patterns() {
    let test_fs = new_test_fs();

    // These patterns are all invalid and should be rejected as such (without panicking...)
    let tcs = ["!", "(?d)", "(?i)"];

    for tc in tcs {
        let m = new(&test_fs);
        let err =
            parse(&m, tc, ".stignore").expect_err(&format!("Should reject invalid pattern {tc}"));
        assert!(is_parse_error(&err), "bad pattern should be a parse error");
    }
}

#[test]
fn test_windows_line_endings() {
    let test_fs = new_test_fs();

    if !build::IS_WINDOWS {
        // Windows specific
        return;
    }
    let lines = "foo\nbar\nbaz\n";

    let m = new(&test_fs);
    parse(&m, lines, ".stignore").unwrap();
    ignore::write_ignores(&test_fs, ".stignore", &m.lines()).unwrap();

    let fd = test_fs.open(".stignore").unwrap();
    let mut bs = Vec::new();
    let res = std::io::Read::read_to_end(&mut &*fd, &mut bs);
    let _ = fd.close();
    res.unwrap();

    let unix_line_endings = bs.iter().filter(|&&c| c == b'\n').count();
    let windows_line_endings = bs.windows(2).filter(|w| w == b"\r\n").count();
    assert!(
        unix_line_endings != 0 && windows_line_endings == unix_line_endings,
        "expected there to be a non-zero number of Windows line endings"
    );
}

struct EscapeTest {
    pattern: String,
    match_: &'static str,
    want: bool,
}

// pathSepIsBackslash could also be set to build.IsWindows, but this will work
// on any platform where the os.PathSeparator is a backslash (which is
// currently only Windows).
const PATH_SEP_IS_BACKSLASH: bool = fs::PATH_SEPARATOR == '\\';

fn backslash_tests() -> Vec<(&'static str, &'static str, bool)> {
    vec![
        (r"a", r"a", true),
        (r"a*", r"a", true),
        (r"a*b", r"ab", true),
        (r"*a", r"a", true),
        (r"*a*", r"a", true),
        (r"a?", r"ab", true),
        (r"a?b", r"acb", true),
        (r"?a", r"ba", true),
        (r"?a?", r"bac", true),
        (r"a[bc]", r"ab", true),
        (r"a[bc]d", r"abd", true),
        (r"[ab]c", r"ac", true),
        (r"[ab]c[de]", r"acd", true),
        (r"a{b,c}", r"ab", true),
        (r"a{b,c}d", r"abd", true),
        (r"{a,b}c", r"ac", true),
        (r"{a,b}c{d,e}", r"acd", true),
        (r"a/**", r"a/b/c", true),
        (r"a**c", r"a/b/c", true),
        (r"**/c", r"a/b/c", true),
        (r"a**b**c", r"a/b/c", true),
        (r"**/c/**", r"a/b/c/d/e", true),
        (r"a]b", r"a]b", true),
        (r"a}b", r"a}b", true),
        (r"a\*", r"a*", !PATH_SEP_IS_BACKSLASH),
        (r"a\*b", r"a*b", !PATH_SEP_IS_BACKSLASH),
        (r"\*a", r"*a", true), // backslash is first character
        (r"\*a\*", r"*a*", !PATH_SEP_IS_BACKSLASH),
        (r"a\?", r"a?", !PATH_SEP_IS_BACKSLASH),
        (r"a\?b", r"a?b", !PATH_SEP_IS_BACKSLASH),
        (r"\?a", r"?a", true), // backslash is first character
        (r"\?a\?", r"?a?", !PATH_SEP_IS_BACKSLASH),
        (r"a\[bc\]", r"a[bc]", !PATH_SEP_IS_BACKSLASH),
        (r"a\[bc\]d", r"a[bc]d", !PATH_SEP_IS_BACKSLASH),
        (r"\[ab\]c", r"[ab]c", !PATH_SEP_IS_BACKSLASH),
        (r"\[ab\]c\[de\]", r"[ab]c[de]", !PATH_SEP_IS_BACKSLASH),
        (r"a\{b,c\}", r"a{b,c}", !PATH_SEP_IS_BACKSLASH),
        (r"a\{b,c\}d", r"a{b,c}d", !PATH_SEP_IS_BACKSLASH),
        (r"\{a,b\}c", r"{a,b}c", !PATH_SEP_IS_BACKSLASH),
        (r"\{a,b\}c\{d,e\}", r"{a,b}c{d,e}", !PATH_SEP_IS_BACKSLASH),
        (r"a/\*\*", r"a/**", !PATH_SEP_IS_BACKSLASH),
        (r"a\*\*c", r"a**c", !PATH_SEP_IS_BACKSLASH),
        (r"\*\*/c", r"**/c", !PATH_SEP_IS_BACKSLASH),
        (r"a\*\*b\*\*c", r"a**b**c", !PATH_SEP_IS_BACKSLASH),
        (r"\*\*/c/\*\*", r"**/c/**", !PATH_SEP_IS_BACKSLASH),
        (r"\a", r"a", true), // backslash is first character
        (r"\a\b", r"ab", !PATH_SEP_IS_BACKSLASH),
        (r"\a\b", r"a/b", PATH_SEP_IS_BACKSLASH),
        (r"a\r\n", r"arn", !PATH_SEP_IS_BACKSLASH),
        (r"a\r\n", r"a/r/n", PATH_SEP_IS_BACKSLASH),
        (r"\a\r\n", r"arn", !PATH_SEP_IS_BACKSLASH),
        (r"\a\r\n", r"a/r/n", PATH_SEP_IS_BACKSLASH),
        (r"\a\r\n", r"/a/r/n", false), // leading backslash is stripped off
    ]
}

fn to_tests(t: Vec<(&'static str, &'static str, bool)>) -> Vec<EscapeTest> {
    t.into_iter()
        .map(|(pattern, match_, want)| EscapeTest {
            pattern: pattern.to_string(),
            match_,
            want,
        })
        .collect()
}

/// TestEscapeBackslash tests backslash (\) as the escape character.
#[test]
fn test_escape_backslash() {
    test_escape(&to_tests(backslash_tests()), true);
}

// pipeTests contains the same wants as backslashTests, but
// !pathSepIsBackslash is changed to true and
// pathSepIsBackslash is changed to false.
fn pipe_tests() -> Vec<(&'static str, &'static str, bool)> {
    vec![
        (r"a|*", r"a*", true),
        (r"a|*b", r"a*b", true),
        (r"|*a", r"*a", true), // backslash is first character
        (r"|*a|*", r"*a*", true),
        (r"a|?", r"a?", true),
        (r"a|?b", r"a?b", true),
        (r"|?a", r"?a", true), // backslash is first character
        (r"|?a|?", r"?a?", true),
        (r"a|[bc|]", r"a[bc]", true),
        (r"a|[bc|]d", r"a[bc]d", true),
        (r"|[ab|]c", r"[ab]c", true),
        (r"|[ab|]c|[de|]", r"[ab]c[de]", true),
        (r"a|{b,c|}", r"a{b,c}", true),
        (r"a|{b,c|}d", r"a{b,c}d", true),
        (r"|{a,b|}c", r"{a,b}c", true),
        (r"|{a,b|}c|{d,e|}", r"{a,b}c{d,e}", true),
        (r"a/|*|*", r"a/**", true),
        (r"a|*|*c", r"a**c", true),
        (r"|*|*/c", r"**/c", true),
        (r"a|*|*b|*|*c", r"a**b**c", true),
        (r"|*|*/c/|*|*", r"**/c/**", true),
        (r"a]b", r"a]b", true),
        (r"a}b", r"a}b", true),
        (r"|a", r"a", true), // backslash is first character
        (r"|a|b", r"ab", true),
        (r"|a|b", r"a/b", false),
        (r"a|r|n", r"arn", true),
        (r"a|r|n", r"a/r/n", false),
        (r"|a|r|n", r"arn", true),
        (r"|a|r|n", r"a/r/n", false),
        (r"|a|r|n", r"/a/r/n", false), // leading backslash is stripped off
    ]
}

/// TestEscapePipe tests when pipe (|) is the defaultEscapeChar character
/// (as it is on Windows).
#[test]
fn test_escape_pipe() {
    if DEFAULT_ESCAPE_CHAR != '|' {
        // Skipping: defaultEscapeChar is not a '|'
        return;
    }

    test_escape(&to_tests(pipe_tests()), true);
}

// overrideBackslashTests has the same wants as the pipeTests tests.
// The only difference in the tests is the pipe symbol in the pattern has been
// changed to a backslash. This could be done programmatically, if desired.
fn override_backslash_tests() -> Vec<(&'static str, &'static str, bool)> {
    vec![
        (r"a\*", r"a*", true),
        (r"a\*b", r"a*b", true),
        (r"\*a", r"*a", true), // backslash is first character
        (r"\*a\*", r"*a*", true),
        (r"a\?", r"a?", true),
        (r"a\?b", r"a?b", true),
        (r"\?a", r"?a", true), // backslash is first character
        (r"\?a\?", r"?a?", true),
        (r"a\[bc\]", r"a[bc]", true),
        (r"a\[bc\]d", r"a[bc]d", true),
        (r"\[ab\]c", r"[ab]c", true),
        (r"\[ab\]c\[de\]", r"[ab]c[de]", true),
        (r"a\{b,c\}", r"a{b,c}", true),
        (r"a\{b,c\}d", r"a{b,c}d", true),
        (r"\{a,b\}c", r"{a,b}c", true),
        (r"\{a,b\}c\{d,e\}", r"{a,b}c{d,e}", true),
        (r"a/\*\*", r"a/**", true),
        (r"a\*\*c", r"a**c", true),
        (r"\*\*/c", r"**/c", true),
        (r"a\*\*b\*\*c", r"a**b**c", true),
        (r"\*\*/c/\*\*", r"**/c/**", true),
        (r"a]b", r"a]b", true),
        (r"a}b", r"a}b", true),
        (r"\a", r"a", true), // backslash is first character
        (r"\a\b", r"ab", true),
        (r"\a\b", r"a/b", false),
        (r"a\r\n", r"arn", true),
        (r"a\r\n", r"a/r/n", false),
        (r"\a\r\n", r"arn", true),
        (r"\a\r\n", r"a/r/n", false),
        (r"\a\r\n", r"/a/r/n", false), // leading backslash is stripped off
    ]
}

/// TestEscapeOverrideBackslash tests when #escape=\ is in the .stignore file.
#[test]
fn test_escape_override_backslash() {
    let tests: Vec<EscapeTest> = override_backslash_tests()
        .into_iter()
        .map(|(pattern, match_, want)| EscapeTest {
            pattern: format!("{ESCAPE_PREFIX_EQUAL}\\\n{pattern}"),
            match_,
            want,
        })
        .collect();

    test_escape(&tests, true);
}

/// TestEscapeOverridePipe tests when #escape=| (or another character) is in the
/// .stignore file.
#[test]
fn test_escape_override_pipe() {
    let escape_chars = ["|", ">", "\u{241B}"]; // ␛

    let mut tests = Vec::new();

    for (pattern, match_, want) in pipe_tests() {
        for escape_char in escape_chars {
            tests.push(EscapeTest {
                pattern: format!(
                    "{ESCAPE_PREFIX_EQUAL}{escape_char}\n{}",
                    pattern.replace('|', escape_char)
                ),
                match_,
                want,
            });
        }
    }

    test_escape(&tests, true);
}

const ESCAPE_PREFIXES: &[&str] = &[
    "",
    "\n",
    "// comment\n",
    "\n// comment\n",
    "#include escape-excludes\n",
    "// comment\n#include escape-excludes\n",
    "#include escape-excludes\n//comment\n",
    "// comment\n#include escape-excludes\n//comment\n",
];

/// TestEscapeBeforePattern tests when #escape= is found before a pattern in the
/// .stignore file.
#[test]
fn test_escape_before_pattern() {
    let mut tests = Vec::new();

    for (pattern, match_, want) in override_backslash_tests() {
        for prefix in ESCAPE_PREFIXES {
            tests.push(EscapeTest {
                // Use backslash, as it should not be ignored,
                // so test against the overrideBackslashTests.
                pattern: format!("{prefix}{ESCAPE_PREFIX_EQUAL}\\\n{pattern}"),
                match_,
                want,
            });
        }
    }

    test_escape(&tests, true);
}

/// TestEscapeEmpty tests when #escape= (no char) is in the .stignore file.
#[test]
fn test_escape_empty() {
    let suffixes = ["", " ", "\t", "=", "= ", "=\t", "x"];

    let mut tests = Vec::new();

    for (pattern, match_, _) in backslash_tests() {
        for suffix in suffixes {
            tests.push(EscapeTest {
                pattern: format!("{ESCAPE_PREFIX}{suffix}\n{pattern}"),
                match_,
                want: false,
            });
        }
    }

    test_escape(&tests, false);
}

/// TestEscapeInvalid tests when #escape=x has extra characters after it
#[test]
fn test_escape_invalid() {
    let suffixes = ["\\\\", "||", "\u{241B}\u{241B}", "xx"]; // ␛

    let mut tests = Vec::new();

    for (pattern, match_, _) in backslash_tests() {
        for suffix in suffixes {
            tests.push(EscapeTest {
                pattern: format!("{ESCAPE_PREFIX_EQUAL}{suffix}\n{pattern}"),
                match_,
                want: false,
            });
        }
    }

    test_escape(&tests, false);
}

/// TestEscapeAfterPattern tests when #escape= is found after a pattern in the
/// .stignore file.
#[test]
fn test_escape_after_pattern() {
    let suffixes = ["pattern\n", "pattern/\n", "pattern/**\n"];

    let mut tests = Vec::new();

    for (pattern, match_, _) in backslash_tests() {
        for prefix in ESCAPE_PREFIXES {
            for suffix in suffixes {
                tests.push(EscapeTest {
                    // Use a different character, as it should be ignored,
                    // so test against the backslashTests.
                    pattern: format!("{prefix}{suffix}{ESCAPE_PREFIX_EQUAL}\u{241B}\n{pattern}"),
                    match_,
                    want: false,
                });
            }
        }
    }

    test_escape(&tests, false);
}

/// TestEscapeDoubled tests when #escape= is found more than once.
#[test]
fn test_escape_doubled() {
    let suffixes = ["#escape\n", "#escape=\n", "#escape=\\\n", "#escape=|\n"];

    let mut tests = Vec::new();

    for (pattern, match_, _) in backslash_tests() {
        for suffix in suffixes {
            tests.push(EscapeTest {
                pattern: format!("{ESCAPE_PREFIX_EQUAL}\\\n{suffix}{pattern}"),
                match_,
                want: false,
            });
        }
    }

    test_escape(&tests, false);
}

const TEST_ESCAPE_FILES: &[(&str, &str)] = &[("escape-excludes", "dir4\n")];

fn test_escape(tests: &[EscapeTest], no_errors: bool) {
    for (i, test) in tests.iter().enumerate() {
        let test_fs = fs::new_filesystem(
            &fs::FILESYSTEM_TYPE_FAKE,
            &format!("{}?content=true&nostfolder=true", rand::string(32)),
            &[],
        );

        for (name, content) in TEST_ESCAPE_FILES {
            let _ = fs::write_file(&*test_fs, name, content.as_bytes(), FileMode(0o666));
        }
        let pats = new(&test_fs);

        let res = parse(&pats, &test.pattern, ".stignore");
        if no_errors {
            if let Err(err) = res {
                panic!("{:?}: err={err} (test {})", test.pattern, i + 1);
            }
        } else {
            assert!(
                res.is_err(),
                "{:?}: got nil, want error (test {})",
                test.pattern,
                i + 1
            );
            continue;
        }

        let got = pats.match_(test.match_).is_ignored();
        assert_eq!(
            got,
            test.want,
            "{:<20?}: {:<20?}: got {got}, want {} (test {})",
            test.pattern,
            test.match_,
            test.want,
            i + 1
        );
    }
}

/// TestIgnoreThroughSymlink verifies that an ignore file can be loaded when
/// it is itself a symlink pointing at the real file. This exercises the
/// SkipDefaultOpenFlags path, as our normal Open enforces O_NOFOLLOW. We use
/// a real filesystem here because the fake one does not implement the
/// O_NOFOLLOW semantics that make this distinction meaningful.
#[test]
fn test_ignore_through_symlink() {
    let dir = tempfile::tempdir().unwrap();
    let test_fs = fs::new_filesystem(
        &fs::FILESYSTEM_TYPE_BASIC,
        dir.path().to_str().unwrap(),
        &[],
    );

    // The real ignore file lives under a different name, and .stignore is a
    // symlink pointing at it.
    fs::write_file(&*test_fs, "real-ignores", b"bfile\n", FileMode(0o666)).unwrap();
    test_fs.create_symlink("real-ignores", ".stignore").unwrap();

    let pats = new(&test_fs);
    pats.load(".stignore").unwrap();

    assert!(pats.match_("bfile").is_ignored(), "bfile should be ignored");
    assert!(
        !pats.match_("afile").is_ignored(),
        "afile should not be ignored"
    );
}
