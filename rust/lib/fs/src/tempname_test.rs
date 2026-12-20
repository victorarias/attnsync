// Conversion of lib/fs/tempname_test.go. The benchmarks are not converted.

use crate::tempname::temp_name;

#[test]
fn test_long_temp_filename() {
    let filename = "l".repeat(300);
    let t_file = temp_name(&filename);
    assert!((10..=160).contains(&t_file.len()), "Invalid long filename");
    assert!(
        temp_name("short").ends_with("short.tmp"),
        "Invalid short filename {}",
        temp_name("short")
    );
}
