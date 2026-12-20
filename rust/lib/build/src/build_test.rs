use crate::build::{ALLOWED_VERSION_EXP, VERSION_EXTRA_ALLOWED_CHARS, filter_string};

#[test]
fn test_allowed_versions() {
    let testcases = [
        ("v0.13.0", true),
        ("v0.12.11+22-gabcdef0", true),
        ("v0.13.0-beta0", true),
        ("v0.13.0-beta47", true),
        ("v0.13.0-beta47+1-gabcdef0", true),
        ("v0.13.0-beta.0", true),
        ("v0.13.0-beta.47", true),
        ("v0.13.0-beta.0+1-gabcdef0", true),
        ("v0.13.0-beta.47+1-gabcdef0", true),
        ("v0.13.0-some-weird-but-allowed-tag", true),
        ("v0.13.0-allowed.to.do.this", true),
        ("v0.13.0+not.allowed.to.do.this", false),
        ("v1.27.0+xyz", true),
        ("v1.27.0-abc.1+xyz", true),
        ("v1.0.0+45", true),
        ("v1.0.0-noupgrade", true),
        ("v1.0.0+noupgrade", true),
    ];

    for (i, (ver, allowed)) in testcases.iter().enumerate() {
        let got = ALLOWED_VERSION_EXP.is_match(ver);
        assert_eq!(
            got, *allowed,
            "{i}: incorrect result {got} != {allowed} for {ver:?}"
        );
    }
}

#[test]
fn test_filter_string() {
    let cases = [
        ("abcba", "abc", "abcba"),
        ("abcba", "ab", "abba"),
        ("abcba", "c", "c"),
        ("abcba", "!", ""),
        ("Foo (v1.5)", VERSION_EXTRA_ALLOWED_CHARS, "Foo v1.5"),
    ];

    for (i, (input, filter, output)) in cases.iter().enumerate() {
        let out = filter_string(input, filter);
        assert_eq!(out, *output, "{i}: {out:?} != {output:?}");
    }
}
