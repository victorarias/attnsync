//! `path` and `path/filepath` against outputs printed by Go 1.27.
//! Each table row is what Go returned for the same input.

// Rows are Go-printed tables.
#![allow(clippy::type_complexity)]

use attnsync_go as go;
use go::{filepath, path};

#[test]
fn filepath_lexical_functions_match_go() {
    // (path, Clean, Base, Dir, Ext, IsAbs, IsLocal, Split dir, Split file)
    let rows: &[(&str, &str, &str, &str, &str, bool, bool, &str, &str)] = &[
        ("", ".", ".", ".", "", false, false, "", ""),
        (".", ".", ".", ".", ".", false, true, "", "."),
        ("..", "..", "..", ".", ".", false, false, "", ".."),
        ("/", "/", "/", "/", "", true, false, "/", ""),
        ("//", "/", "/", "/", "", true, false, "//", ""),
        ("///a", "/a", "a", "/", "", true, false, "///", "a"),
        ("a/b/../c", "a/c", "c", "a", "", false, true, "a/b/../", "c"),
        ("/../a", "/a", "a", "/", "", true, false, "/../", "a"),
        (
            "a//b/./c/",
            "a/b/c",
            "c",
            "a/b/c",
            "",
            false,
            true,
            "a//b/./c/",
            "",
        ),
        (
            "../../a/b",
            "../../a/b",
            "b",
            "../../a",
            "",
            false,
            false,
            "../../a/",
            "b",
        ),
        (
            "abc/def/../../..",
            "..",
            "..",
            ".",
            ".",
            false,
            false,
            "abc/def/../../",
            "..",
        ),
        (
            "/abc/../../x",
            "/x",
            "x",
            "/",
            "",
            true,
            false,
            "/abc/../../",
            "x",
        ),
        ("a/../..", "..", "..", ".", ".", false, false, "a/../", ".."),
        (
            "./a/./b/", "a/b", "b", "a/b", "", false, true, "./a/./b/", "",
        ),
        (
            "x/.../y", "x/.../y", "y", "x/...", "", false, true, "x/.../", "y",
        ),
        (
            "a/b/c/../../../..",
            "..",
            "..",
            ".",
            ".",
            false,
            false,
            "a/b/c/../../../",
            "..",
        ),
        ("/.", "/", ".", "/", ".", true, false, "/", "."),
        ("/..", "/", "..", "/", ".", true, false, "/", ".."),
        (
            "//a//b//", "/a/b", "b", "/a/b", "", true, false, "//a//b//", "",
        ),
        ("a\\b", "a\\b", "a\\b", ".", "", false, true, "", "a\\b"),
        ("~/x", "~/x", "x", "~", "", false, true, "~/", "x"),
        ("a", "a", "a", ".", "", false, true, "", "a"),
        ("a/", "a", "a", "a", "", false, true, "a/", ""),
        ("/a", "/a", "a", "/", "", true, false, "/", "a"),
        ("a/b", "a/b", "b", "a", "", false, true, "a/", "b"),
        ("a/b/", "a/b", "b", "a/b", "", false, true, "a/b/", ""),
        (
            "a.txt", "a.txt", "a.txt", ".", ".txt", false, true, "", "a.txt",
        ),
        (
            "a/b.c.d", "a/b.c.d", "b.c.d", "a", ".d", false, true, "a/", "b.c.d",
        ),
        (
            ".bashrc", ".bashrc", ".bashrc", ".", ".bashrc", false, true, "", ".bashrc",
        ),
        ("a/.b", "a/.b", ".b", "a", ".b", false, true, "a/", ".b"),
        ("a/b.", "a/b.", "b.", "a", ".", false, true, "a/", "b."),
        ("x/./y", "x/y", "y", "x", "", false, true, "x/./", "y"),
        (
            "abc/./../def",
            "def",
            "def",
            ".",
            "",
            false,
            true,
            "abc/./../",
            "def",
        ),
        (
            "abc//def//ghi",
            "abc/def/ghi",
            "ghi",
            "abc/def",
            "",
            false,
            true,
            "abc//def//",
            "ghi",
        ),
        ("abc/..", ".", "..", "abc", ".", false, true, "abc/", ".."),
        ("../..", "../..", "..", "..", ".", false, false, "../", ".."),
        (
            "../../abc",
            "../../abc",
            "abc",
            "../..",
            "",
            false,
            false,
            "../../",
            "abc",
        ),
        (
            "/abc/..", "/", "..", "/abc", ".", true, false, "/abc/", "..",
        ),
        (
            "a/b/c/./../../g",
            "a/g",
            "g",
            "a",
            "",
            false,
            true,
            "a/b/c/./../../",
            "g",
        ),
        (
            "a/./b/../c/./",
            "a/c",
            ".",
            "a/c",
            "",
            false,
            true,
            "a/./b/../c/./",
            "",
        ),
        (
            "\u{65e5}/x\u{8a9e}.txt",
            "\u{65e5}/x\u{8a9e}.txt",
            "x\u{8a9e}.txt",
            "\u{65e5}",
            ".txt",
            false,
            true,
            "\u{65e5}/",
            "x\u{8a9e}.txt",
        ),
    ];
    for &(p, clean, base, dir, ext, abs, local, sd, sf) in rows {
        assert_eq!(filepath::clean(p), clean, "Clean({p:?})");
        assert_eq!(filepath::base(p), base, "Base({p:?})");
        assert_eq!(filepath::dir(p), dir, "Dir({p:?})");
        assert_eq!(filepath::ext(p), ext, "Ext({p:?})");
        assert_eq!(filepath::is_abs(p), abs, "IsAbs({p:?})");
        assert_eq!(filepath::is_local(p), local, "IsLocal({p:?})");
        assert_eq!(filepath::split(p), (sd, sf), "Split({p:?})");
    }
}

#[test]
fn path_lexical_functions_match_go() {
    // (path, Clean, Base, Dir, Ext, IsAbs, Split dir, Split file)
    let rows: &[(&str, &str, &str, &str, &str, bool, &str, &str)] = &[
        ("", ".", ".", ".", "", false, "", ""),
        (".", ".", ".", ".", ".", false, "", "."),
        ("..", "..", "..", ".", ".", false, "", ".."),
        ("/", "/", "/", "/", "", true, "/", ""),
        ("//", "/", "/", "/", "", true, "//", ""),
        ("///a", "/a", "a", "/", "", true, "///", "a"),
        ("a/b/../c", "a/c", "c", "a", "", false, "a/b/../", "c"),
        ("/../a", "/a", "a", "/", "", true, "/../", "a"),
        (
            "a//b/./c/",
            "a/b/c",
            "c",
            "a/b/c",
            "",
            false,
            "a//b/./c/",
            "",
        ),
        (
            "../../a/b",
            "../../a/b",
            "b",
            "../../a",
            "",
            false,
            "../../a/",
            "b",
        ),
        (
            "abc/def/../../..",
            "..",
            "..",
            ".",
            ".",
            false,
            "abc/def/../../",
            "..",
        ),
        ("/abc/../../x", "/x", "x", "/", "", true, "/abc/../../", "x"),
        ("a/../..", "..", "..", ".", ".", false, "a/../", ".."),
        ("./a/./b/", "a/b", "b", "a/b", "", false, "./a/./b/", ""),
        ("x/.../y", "x/.../y", "y", "x/...", "", false, "x/.../", "y"),
        (
            "a/b/c/../../../..",
            "..",
            "..",
            ".",
            ".",
            false,
            "a/b/c/../../../",
            "..",
        ),
        ("/.", "/", ".", "/", ".", true, "/", "."),
        ("/..", "/", "..", "/", ".", true, "/", ".."),
        ("//a//b//", "/a/b", "b", "/a/b", "", true, "//a//b//", ""),
        ("a\\b", "a\\b", "a\\b", ".", "", false, "", "a\\b"),
        ("~/x", "~/x", "x", "~", "", false, "~/", "x"),
        ("a", "a", "a", ".", "", false, "", "a"),
        ("a/", "a", "a", "a", "", false, "a/", ""),
        ("/a", "/a", "a", "/", "", true, "/", "a"),
        ("a/b", "a/b", "b", "a", "", false, "a/", "b"),
        ("a/b/", "a/b", "b", "a/b", "", false, "a/b/", ""),
        ("a.txt", "a.txt", "a.txt", ".", ".txt", false, "", "a.txt"),
        (
            "a/b.c.d", "a/b.c.d", "b.c.d", "a", ".d", false, "a/", "b.c.d",
        ),
        (
            ".bashrc", ".bashrc", ".bashrc", ".", ".bashrc", false, "", ".bashrc",
        ),
        ("a/.b", "a/.b", ".b", "a", ".b", false, "a/", ".b"),
        ("a/b.", "a/b.", "b.", "a", ".", false, "a/", "b."),
        ("x/./y", "x/y", "y", "x", "", false, "x/./", "y"),
        (
            "abc/./../def",
            "def",
            "def",
            ".",
            "",
            false,
            "abc/./../",
            "def",
        ),
        (
            "abc//def//ghi",
            "abc/def/ghi",
            "ghi",
            "abc/def",
            "",
            false,
            "abc//def//",
            "ghi",
        ),
        ("abc/..", ".", "..", "abc", ".", false, "abc/", ".."),
        ("../..", "../..", "..", "..", ".", false, "../", ".."),
        (
            "../../abc",
            "../../abc",
            "abc",
            "../..",
            "",
            false,
            "../../",
            "abc",
        ),
        ("/abc/..", "/", "..", "/abc", ".", true, "/abc/", ".."),
        (
            "a/b/c/./../../g",
            "a/g",
            "g",
            "a",
            "",
            false,
            "a/b/c/./../../",
            "g",
        ),
        (
            "a/./b/../c/./",
            "a/c",
            ".",
            "a/c",
            "",
            false,
            "a/./b/../c/./",
            "",
        ),
        (
            "\u{65e5}/x\u{8a9e}.txt",
            "\u{65e5}/x\u{8a9e}.txt",
            "x\u{8a9e}.txt",
            "\u{65e5}",
            ".txt",
            false,
            "\u{65e5}/",
            "x\u{8a9e}.txt",
        ),
    ];
    for &(p, clean, base, dir, ext, abs, sd, sf) in rows {
        assert_eq!(path::clean(p), clean, "Clean({p:?})");
        assert_eq!(path::base(p), base, "Base({p:?})");
        assert_eq!(path::dir(p), dir, "Dir({p:?})");
        assert_eq!(path::ext(p), ext, "Ext({p:?})");
        assert_eq!(path::is_abs(p), abs, "IsAbs({p:?})");
        assert_eq!(path::split(p), (sd, sf), "Split({p:?})");
    }
}

#[test]
fn join_matches_go() {
    // (elements, filepath.Join, path.Join)
    let rows: &[(&[&str], &str, &str)] = &[
        (&[], "", ""),
        (&[""], "", ""),
        (&["", ""], "", ""),
        (&["a", "b"], "a/b", "a/b"),
        (&["a", ""], "a", "a"),
        (&["", "b"], "b", "b"),
        (&["/", "a"], "/a", "/a"),
        (&["/", "/a"], "/a", "/a"),
        (&["a/", "b"], "a/b", "a/b"),
        (&["a", "../b"], "b", "b"),
        (&["", ".."], "..", ".."),
        (&["a", "/b"], "a/b", "a/b"),
        (&["a", "b", "../../.."], "..", ".."),
        (&["", "", "a"], "a", "a"),
        (&["/", ""], "/", "/"),
        (&["a", "b/c", "d/"], "a/b/c/d", "a/b/c/d"),
        (&["..", "a"], "../a", "../a"),
    ];
    for &(elems, fp, p) in rows {
        assert_eq!(filepath::join(elems), fp, "filepath.Join({elems:?})");
        assert_eq!(path::join(elems), p, "path.Join({elems:?})");
    }
}

#[test]
fn rel_matches_go() {
    // (base, target, result, error)
    let rows: &[(&str, &str, &str, Option<&str>)] = &[
        ("a/b", "a/b", ".", None),
        ("a/b/.", "a/b", ".", None),
        ("a/b", "a/b/.", ".", None),
        ("./a/b", "a/b", ".", None),
        ("a/b", "./a/b", ".", None),
        ("ab/cd", "ab/cde", "../cde", None),
        ("ab/cd", "ab/c", "../c", None),
        ("a/b", "a/b/c/d", "c/d", None),
        ("a/b", "a/b/../c", "../c", None),
        ("a/b/../c", "a/b", "../b", None),
        ("a/b/c", "a/c/d", "../../c/d", None),
        ("a/b", "c/d", "../../c/d", None),
        ("a/b/c/d", "a/b", "../..", None),
        ("a/b/c/d", "a/b/", "../..", None),
        ("a/b/c/d/", "a/b", "../..", None),
        ("a/b/c/d/", "a/b/", "../..", None),
        ("../../a/b", "../../a/b/c/d", "c/d", None),
        ("/a/b", "/a/b", ".", None),
        ("/a/b/.", "/a/b", ".", None),
        ("/a/b", "/a/b/.", ".", None),
        ("/ab/cd", "/ab/cde", "../cde", None),
        ("/ab/cd", "/ab/c", "../c", None),
        ("/a/b", "/a/b/c/d", "c/d", None),
        ("/a/b", "/a/b/../c", "../c", None),
        ("/a/b/../c", "/a/b", "../b", None),
        ("/a/b/c", "/a/c/d", "../../c/d", None),
        ("/a/b", "/c/d", "../../c/d", None),
        ("/a/b/c/d", "/a/b", "../..", None),
        ("/a/b/c/d", "/a/b/", "../..", None),
        ("/a/b/c/d/", "/a/b", "../..", None),
        ("/a/b/c/d/", "/a/b/", "../..", None),
        ("/../../a/b", "/../../a/b/c/d", "c/d", None),
        (".", "a/b", "a/b", None),
        (".", "..", "..", None),
        ("..", ".", "", Some("Rel: can't make . relative to ..")),
        ("..", "a", "", Some("Rel: can't make a relative to ..")),
        (
            "../..",
            "..",
            "",
            Some("Rel: can't make .. relative to ../.."),
        ),
        ("a", "../a", "../../a", None),
        ("/", "/a", "a", None),
        ("a", "/a", "", Some("Rel: can't make /a relative to a")),
        ("/a", "a", "", Some("Rel: can't make a relative to /a")),
        ("..", "../..", "..", None),
        ("../a", "b", "", Some("Rel: can't make b relative to ../a")),
        ("", "", ".", None),
        ("", "a", "a", None),
        ("/", "/", ".", None),
    ];
    for &(base, targ, want, want_err) in rows {
        match filepath::rel(base, targ) {
            Ok(got) => {
                assert_eq!(want_err, None, "Rel({base:?}, {targ:?}) = {got:?}");
                assert_eq!(got, want, "Rel({base:?}, {targ:?})");
            }
            Err(e) => assert_eq!(
                Some(e.to_string().as_str()),
                want_err,
                "Rel({base:?}, {targ:?})"
            ),
        }
    }
}

#[test]
fn match_matches_go() {
    // (pattern, name, filepath.Match, its error, path.Match, its error)
    let rows: &[(&str, &str, bool, Option<&str>, bool, Option<&str>)] = &[
        ("abc", "abc", true, None, true, None),
        ("*", "abc", true, None, true, None),
        ("*c", "abc", true, None, true, None),
        ("a*", "a", true, None, true, None),
        ("a*", "abc", true, None, true, None),
        ("a*", "ab/c", false, None, false, None),
        ("a*/b", "abc/b", true, None, true, None),
        ("a*/b", "a/c/b", false, None, false, None),
        ("a*b*c*d*e*/f", "axbxcxdxe/f", true, None, true, None),
        ("a*b*c*d*e*/f", "axbxcxdxexxx/f", true, None, true, None),
        ("a*b*c*d*e*/f", "axbxcxdxe/xxx/f", false, None, false, None),
        ("a*b*c*d*e*/f", "axbxcxdxexxx/fff", false, None, false, None),
        ("a*b?c*x", "abxbbxdbxebxczzx", true, None, true, None),
        ("a*b?c*x", "abxbbxdbxebxczzy", false, None, false, None),
        ("ab[c]", "abc", true, None, true, None),
        ("ab[b-d]", "abc", true, None, true, None),
        ("ab[e-g]", "abc", false, None, false, None),
        ("ab[^c]", "abc", false, None, false, None),
        ("ab[^b-d]", "abc", false, None, false, None),
        ("ab[^e-g]", "abc", true, None, true, None),
        ("a\\*b", "a*b", true, None, true, None),
        ("a\\*b", "ab", false, None, false, None),
        ("a?b", "a\u{263a}b", true, None, true, None),
        ("a[^a]b", "a\u{263a}b", true, None, true, None),
        ("a???b", "a\u{263a}b", false, None, false, None),
        ("a[^a][^a][^a]b", "a\u{263a}b", false, None, false, None),
        ("[a-\u{3b6}]*", "\u{3b1}", true, None, true, None),
        ("*[a-\u{3b6}]", "A", false, None, false, None),
        ("a?b", "a/b", false, None, false, None),
        ("a*b", "a/b", false, None, false, None),
        ("[\\]a]", "]", true, None, true, None),
        ("[\\-]", "-", true, None, true, None),
        ("[x\\-]", "x", true, None, true, None),
        ("[x\\-]", "-", true, None, true, None),
        ("[x\\-]", "z", false, None, false, None),
        ("[\\-x]", "x", true, None, true, None),
        ("[\\-x]", "-", true, None, true, None),
        ("[\\-x]", "a", false, None, false, None),
        (
            "[]a]",
            "]",
            false,
            Some("syntax error in pattern"),
            false,
            Some("syntax error in pattern"),
        ),
        (
            "[-]",
            "-",
            false,
            Some("syntax error in pattern"),
            false,
            Some("syntax error in pattern"),
        ),
        (
            "[x-]",
            "x",
            false,
            Some("syntax error in pattern"),
            false,
            Some("syntax error in pattern"),
        ),
        (
            "[x-]",
            "-",
            false,
            Some("syntax error in pattern"),
            false,
            Some("syntax error in pattern"),
        ),
        (
            "[x-]",
            "z",
            false,
            Some("syntax error in pattern"),
            false,
            Some("syntax error in pattern"),
        ),
        (
            "[-x]",
            "x",
            false,
            Some("syntax error in pattern"),
            false,
            Some("syntax error in pattern"),
        ),
        (
            "[-x]",
            "-",
            false,
            Some("syntax error in pattern"),
            false,
            Some("syntax error in pattern"),
        ),
        (
            "[-x]",
            "a",
            false,
            Some("syntax error in pattern"),
            false,
            Some("syntax error in pattern"),
        ),
        (
            "\\",
            "a",
            false,
            Some("syntax error in pattern"),
            false,
            Some("syntax error in pattern"),
        ),
        (
            "[a-b-c]",
            "a",
            false,
            Some("syntax error in pattern"),
            false,
            Some("syntax error in pattern"),
        ),
        (
            "[",
            "a",
            false,
            Some("syntax error in pattern"),
            false,
            Some("syntax error in pattern"),
        ),
        (
            "[^",
            "a",
            false,
            Some("syntax error in pattern"),
            false,
            Some("syntax error in pattern"),
        ),
        (
            "[^bc",
            "a",
            false,
            Some("syntax error in pattern"),
            false,
            Some("syntax error in pattern"),
        ),
        (
            "a[",
            "a",
            false,
            Some("syntax error in pattern"),
            false,
            Some("syntax error in pattern"),
        ),
        (
            "a[",
            "ab",
            false,
            Some("syntax error in pattern"),
            false,
            Some("syntax error in pattern"),
        ),
        (
            "a[",
            "x",
            false,
            Some("syntax error in pattern"),
            false,
            Some("syntax error in pattern"),
        ),
        (
            "a/b[",
            "x",
            false,
            Some("syntax error in pattern"),
            false,
            Some("syntax error in pattern"),
        ),
        ("*x", "xxx", true, None, true, None),
        (
            "*.sync-conflict-????????-??????*",
            "foo.sync-conflict-20240101-120000-ABC",
            true,
            None,
            true,
            None,
        ),
        ("[0-9][0-9]-x", "12-x", true, None, true, None),
    ];
    let flat = |r: Result<bool, go::errors::Error>| match r {
        Ok(b) => (b, None),
        Err(e) => (false, Some(e.to_string())),
    };
    for &(pat, name, fok, ferr, pok, perr) in rows {
        assert_eq!(
            flat(filepath::is_match(pat, name)),
            (fok, ferr.map(String::from)),
            "filepath.Match({pat:?}, {name:?})"
        );
        assert_eq!(
            flat(path::is_match(pat, name)),
            (pok, perr.map(String::from)),
            "path.Match({pat:?}, {name:?})"
        );
    }
    let err = filepath::is_match("[", "x").unwrap_err();
    assert!(go::errors::is(&err, &filepath::ERR_BAD_PATTERN));
}

/// A scratch directory under the system temp dir, removed when dropped.
struct Scratch(std::path::PathBuf);

impl Scratch {
    fn new(name: &str) -> Scratch {
        let dir = std::env::temp_dir().join(format!("attnsync-go-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        Scratch(dir)
    }

    fn path(&self, rel: &str) -> String {
        self.0.join(rel).to_str().unwrap().to_string()
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[test]
fn eval_symlinks_resolves_links_like_go() {
    let s = Scratch::new("evalsymlinks");
    std::fs::create_dir_all(s.path("real/sub")).unwrap();
    std::os::unix::fs::symlink("real", s.path("rel-link")).unwrap();
    std::os::unix::fs::symlink(s.path("real/sub"), s.path("abs-link")).unwrap();
    std::os::unix::fs::symlink("../../real", s.path("real/sub/up")).unwrap();
    // The scratch dir itself may sit behind a symlink (macOS /var -> /private/var).
    let root = filepath::eval_symlinks(&s.path("")).unwrap();

    assert_eq!(
        filepath::eval_symlinks(&s.path("rel-link/sub")).unwrap(),
        format!("{root}/real/sub")
    );
    assert_eq!(
        filepath::eval_symlinks(&s.path("abs-link/..")).unwrap(),
        format!("{root}/real")
    );
    assert_eq!(
        filepath::eval_symlinks(&s.path("real/sub/up/sub/./")).unwrap(),
        format!("{root}/real/sub")
    );

    let missing = filepath::eval_symlinks(&s.path("real/nope")).unwrap_err();
    assert!(go::errors::is_not_exist(&missing), "{missing}");
    assert_eq!(
        missing.to_string(),
        format!("lstat {root}/real/nope: no such file or directory")
    );
}

#[test]
fn glob_lists_matches_sorted() {
    let s = Scratch::new("glob");
    for f in ["b.txt", "a.txt", "c.log", "d/e.txt", "f/e.txt"] {
        let p = s.path(f);
        std::fs::create_dir_all(filepath::dir(&p)).unwrap();
        std::fs::write(&p, "").unwrap();
    }
    assert_eq!(
        filepath::glob(&s.path("*.txt")).unwrap(),
        vec![s.path("a.txt"), s.path("b.txt")]
    );
    assert_eq!(
        filepath::glob(&s.path("*/e.txt")).unwrap(),
        vec![s.path("d/e.txt"), s.path("f/e.txt")]
    );
    assert_eq!(
        filepath::glob(&s.path("c.log")).unwrap(),
        vec![s.path("c.log")]
    );
    assert!(filepath::glob(&s.path("nothing")).unwrap().is_empty());
    assert!(filepath::glob(&s.path("[")).is_err());
}

#[test]
fn abs_joins_the_working_directory() {
    let wd = std::env::current_dir().unwrap();
    assert_eq!(
        filepath::abs("x/../y").unwrap(),
        format!("{}/y", wd.to_str().unwrap())
    );
    assert_eq!(filepath::abs("/a/./b/").unwrap(), "/a/b");
}
