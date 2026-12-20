// Conversion of lib/osutil/replacingwriter_test.go.

use std::io::Write;

use crate::replacingwriter::ReplacingWriter;

const TESTCASES: &[(u8, &[u8], &str, &str)] = &[
    (b'\n', b"\r\n", "", ""),
    (b'\n', b"\r\n", "foo", "foo"),
    (b'\n', b"\r\n", "foo\n", "foo\r\n"),
    (b'\n', b"\r\n", "foo\nbar", "foo\r\nbar"),
    (b'\n', b"\r\n", "foo\nbar\nbaz", "foo\r\nbar\r\nbaz"),
    (b'\n', b"\r\n", "\nbar", "\r\nbar"),
    (b'o', b"xlr", "\nfoo", "\nfxlrxlr"),
    (b'o', b"", "\nfoo", "\nf"), // Go's nil
    (b'f', b"", "\nfoo", "\noo"),
];

#[test]
fn test_replacing_writer() {
    for &(from, to, a, b) in TESTCASES {
        let mut w = ReplacingWriter {
            writer: Vec::new(),
            from,
            to: to.to_vec(),
        };
        write!(w, "{a}").unwrap();
        assert_eq!(String::from_utf8(w.writer).unwrap(), b);
    }
}
