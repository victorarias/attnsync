// Conversion of lib/fs/util_test.go. The benchmarks are not converted.

use go::errors::{self, Error};

use crate::basicfs::{
    ERR_INVALID_FILENAME_WINDOWS_RESERVED_CHAR, ERR_INVALID_FILENAME_WINDOWS_RESERVED_NAME,
    ERR_INVALID_FILENAME_WINDOWS_SPACE_PERIOD,
};
use crate::util::{common_prefix, sanitize_path, windows_invalid_filename};

#[test]
fn test_common_prefix() {
    let test = |first: &str, second: &str, expect: &str| {
        let res = common_prefix(first, second);
        assert_eq!(res, expect, "CommonPrefix({first:?}, {second:?})");
    };

    test("/Audrius/Downloads", "/Audrius/Docs", "/Audrius");
    test("/Audrius\\Downloads", "/Audrius\\Docs", "/");
    test("/Audrius-a/Downloads", "/Audrius-b/Docs", "/");
    test("Audrius\\Downloads", "Audrius\\Docs", ""); // Windows separators
    test("Audrius/Downloads", "Audrius/Docs", "Audrius");
    test("Audrius-a\\Downloads", "Audrius-b\\Docs", "");
    test("/Audrius/Downloads", "Audrius/Docs", "");
    test("/", "/", "/");
    test("Audrius", "Audrius", "Audrius");
    test(".", ".", ".");
}

#[test]
fn test_windows_invalid_filename() {
    let cases: Vec<(&str, Option<&Error>)> = vec![
        ("asdf.txt", None),
        ("nul", Some(&*ERR_INVALID_FILENAME_WINDOWS_RESERVED_NAME)),
        (
            "nul.txt",
            Some(&*ERR_INVALID_FILENAME_WINDOWS_RESERVED_NAME),
        ),
        (
            "nul.jpg.txt",
            Some(&*ERR_INVALID_FILENAME_WINDOWS_RESERVED_NAME),
        ),
        ("some.nul.jpg", None),
        (
            "foo>bar.txt",
            Some(&*ERR_INVALID_FILENAME_WINDOWS_RESERVED_CHAR),
        ),
        (
            "foo \\bar.txt",
            Some(&*ERR_INVALID_FILENAME_WINDOWS_SPACE_PERIOD),
        ),
        (
            "foo.\\bar.txt",
            Some(&*ERR_INVALID_FILENAME_WINDOWS_SPACE_PERIOD),
        ),
        ("foo.d\\bar.txt", None),
        ("foo.d\\bar .txt", None),
        ("foo.d\\bar. txt", None),
    ];

    for (name, want) in cases {
        let err = windows_invalid_filename(name).err();
        match (&err, want) {
            (None, None) => {}
            (Some(err), Some(want)) if errors::is(err, want) => {}
            _ => panic!("For {name:?}, got {err:?}, expected {want:?}"),
        }
    }
}

#[test]
fn test_sanitize_path() {
    // Go passes arbitrary bytes; a Rust caller holding bytes converts them
    // lossily, which turns invalid UTF-8 into U+FFFD just as Go's range over
    // a string does.
    let cases: &[(&[u8], &str)] = &[
        (b"", ""),
        (b"foo", "foo"),
        (b"\\*/foo\\?/bar[{!@$%^&*#()}]", "foo bar ()"),
        ("Räksmörgås".as_bytes(), "Räksmörgås"),
        ("Räk \\/ smörgås".as_bytes(), "Räk smörgås"),
        ("هذا هو *\x07?اسم الملف".as_bytes(), "هذا هو اسم الملف"),
        (b"../foo.txt", ".. foo.txt"),
        (b"  \t \n filename in  \t space\r", "filename in space"),
        (b"\xe4\xbd\xa0\xff\xe5\xa5\xbd", "你 好"),
        (b"\x00 foo", "foo"),
    ];

    for &(input, expected) in cases {
        let input = String::from_utf8_lossy(input);
        let res = sanitize_path(&input);
        assert_eq!(res, expected, "SanitizePath({input:?})");
    }
}

/// Fuzz test: SanitizePath must always return strings of printable UTF-8
/// characters when fed random data.
///
/// Note that space is considered printable, but other whitespace runes are not.
#[test]
fn test_sanitize_path_fuzz() {
    let mut buf = [0u8; 128];

    for _ in 0..100 {
        rand::read(&mut buf).unwrap();
        let path = sanitize_path(&String::from_utf8_lossy(&buf));
        for c in path.chars() {
            assert!(
                go::strconv::is_print(c),
                "non-printable rune {c:?} in sanitized path"
            );
        }
    }
}
