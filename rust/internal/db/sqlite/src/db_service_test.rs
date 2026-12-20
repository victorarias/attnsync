// Conversion of internal/db/sqlite/db_service_test.go.

use std::fmt::Write as _;

use crate::db_service::blob_ranges;

#[test]
fn test_blob_range() {
    let exp = "
hash < x'249249'
hash >= x'249249' AND hash < x'492492'
hash >= x'492492' AND hash < x'6db6db'
hash >= x'6db6db' AND hash < x'924924'
hash >= x'924924' AND hash < x'b6db6d'
hash >= x'b6db6d' AND hash < x'db6db6'
hash >= x'db6db6'
	";

    let ranges = blob_ranges(7);
    let mut buf = String::new();
    for r in &ranges {
        let _ = writeln!(buf, "{}", r.sql("hash"));
    }

    assert_eq!(buf.trim(), exp.trim(), "unexpected output");
}
