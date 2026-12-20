// Conversion of lib/config/compression_test.go.

use crate::{COMPRESSION_ALWAYS, COMPRESSION_METADATA, COMPRESSION_NEVER, Compression};

#[test]
fn test_compression_marshal() {
    let u_testcases = [
        ("true", COMPRESSION_METADATA),
        ("false", COMPRESSION_NEVER),
        ("never", COMPRESSION_NEVER),
        ("metadata", COMPRESSION_METADATA),
        ("always", COMPRESSION_ALWAYS),
        ("whatever", COMPRESSION_METADATA),
    ];

    let m_testcases = [
        ("never", COMPRESSION_NEVER),
        ("metadata", COMPRESSION_METADATA),
        ("always", COMPRESSION_ALWAYS),
    ];

    let mut c = Compression::default();
    for (s, tc) in u_testcases {
        c.unmarshal_text(s.as_bytes()).unwrap();
        assert_eq!(c, tc, "{s} unmarshalled to {}, not {}", c.0, tc.0);
    }

    for (s, c) in m_testcases {
        let bs = c.marshal_text().unwrap();
        assert_eq!(
            String::from_utf8(bs).unwrap(),
            s,
            "{} marshalled wrong",
            c.0
        );
    }
}
