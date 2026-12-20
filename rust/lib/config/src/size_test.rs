// Conversion of lib/config/size_test.go.

use crate::size::{check_available_space, format_si};
use crate::{Size, parse_size};

#[derive(Default)]
struct TestStruct {
    size: Size,
}

structutil::structutil!(TestStruct {
    defaults { size = "10%" }
});

#[test]
fn test_size_defaults() {
    let mut x = TestStruct::default();

    structutil::set_defaults(&mut x);

    assert!(x.size.percentage(), "not percentage");
    assert_eq!(x.size.value, 10.0, "not ten");
}

#[test]
fn test_parse_size() {
    struct Case {
        r#in: &'static str,
        ok: bool,
        val: f64,
        pct: bool,
    }
    let c = |r#in, ok, val, pct| Case { r#in, ok, val, pct };
    let cases = [
        // We accept upper case SI units
        c("5K", true, 5e3, false), // even when they should be lower case
        c("4 M", true, 4e6, false),
        c("3G", true, 3e9, false),
        c("2 T", true, 2e12, false),
        // We accept lower case SI units out of user friendliness
        c("1 k", true, 1e3, false),
        c("2m", true, 2e6, false),
        c("3 g", true, 3e9, false),
        c("4t", true, 4e12, false),
        // Fractions are OK
        c("123.456 k", true, 123.456e3, false),
        c("0.1234 m", true, 0.1234e6, false),
        c("3.45 g", true, 3.45e9, false),
        // We don't parse negative numbers
        c("-1", false, 0.0, false),
        c("-1k", false, 0.0, false),
        c("-0.45g", false, 0.0, false),
        // We accept various unit suffixes on the unit prefix
        c("100 KBytes", true, 100e3, false),
        c("100 Kbps", true, 100e3, false),
        c("100 MAU", true, 100e6, false),
        // Percentages are OK
        c("1%", true, 1.0, true),
        c("200%", true, 200.0, true),  // even large ones
        c("200K%", true, 200e3, true), // even with prefixes, although this makes no sense
        c("2.34%", true, 2.34, true),  // fractions are A-ok
        // The empty string is a valid zero
        c("", true, 0.0, false),
        c("  ", true, 0.0, false),
        // Just numbers are fine too
        c("0", true, 0.0, false),
        c("3", true, 3.0, false),
        c("34.3", true, 34.3, false),
    ];

    let mut failures = Vec::new();
    for tc in cases {
        let size = parse_size(tc.r#in);

        if !tc.ok {
            if size.is_ok() {
                failures.push(format!(
                    "Unexpected nil error in UnmarshalText({:?})",
                    tc.r#in
                ));
            }
            continue;
        }

        let size = match size {
            Ok(size) => size,
            Err(err) => {
                failures.push(format!(
                    "Unexpected error in UnmarshalText({:?}): {err}",
                    tc.r#in
                ));
                continue;
            }
        };
        if size.base_value() > tc.val * 1.001 || size.base_value() < tc.val * 0.999 {
            // Allow 0.1% slop due to floating point multiplication
            failures.push(format!(
                "Incorrect value in UnmarshalText({:?}): {}, wanted {}",
                tc.r#in,
                size.base_value(),
                tc.val
            ));
        }
        if size.percentage() != tc.pct {
            failures.push(format!(
                "Incorrect percentage bool in UnmarshalText({:?}): {}, wanted {}",
                tc.r#in,
                size.percentage(),
                tc.pct
            ));
        }
    }
    assert!(failures.is_empty(), "{failures:#?}");
}

#[test]
fn test_format_si() {
    let cases: [(u64, &str); 6] = [
        (0, "0 "), // space for unit
        (999, "999 "),
        (1000, "1.0 K"),
        (1023 * 1000, "1.0 M"),
        (5 * 1000 * 1000 * 1000, "5.0 G"),
        (50000 * 1000 * 1000 * 1000 * 1000, "50000.0 T"),
    ];

    for (bytes, result) in cases {
        let res = format_si(bytes);
        assert_eq!(
            res, result,
            "formatSI({bytes}) => {res:?}, expected {result:?}"
        );
    }
}

#[test]
fn test_check_available_size() {
    let cases: [(u64, u64, u64, &str, bool); 8] = [
        (10, 100_000_000, 1_000_000_000, "1%", true),
        (10_000, 1000, 1_000_000_000, "1%", false),
        (100, 1000, 1_000_000_000, "1%", false),
        (1_000_000_000, 1 << 62, 1 << 63, "1%", true),
        (10, 100_000_000, 1_000_000_000, "1M", true),
        (10_000, 1000, 1_000_000_000, "1M", false),
        (100, 1000, 1_000_000_000, "1M", false),
        (1_000_000_000, 1 << 62, 1 << 63, "1M", true),
    ];

    for (req, free, total, min_free, ok) in cases {
        let min_free =
            parse_size(min_free).unwrap_or_else(|err| panic!("Failed to parse {min_free}: {err}"));
        let usage = fs::Usage { free, total };
        let err = check_available_space(req, &min_free, usage);
        println!("{err:?}");
        assert_eq!(
            err.is_ok(),
            ok,
            "checkAvailableSpace({req}, {min_free}, {usage}) == {err:?}, expected {ok}"
        );
    }
}
