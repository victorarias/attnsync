// Conversion of lib/ignore/ignoreresult/ignoreresult_test.go.

use crate as ignoreresult;

#[test]
fn test_flag_can_skip_dir() {
    // Verify that CanSkipDir() means that something is both ignored and can
    // be skipped as a directory, so that it's legitimate to say
    // Match(...).CanSkipDir() instead of having to create a temporary
    // variable and check both Match(...).IsIgnored() and
    // Match(...).CanSkipDir().

    let cases = [
        (ignoreresult::R(0), false),
        (ignoreresult::NOT_IGNORED, false),
        (ignoreresult::NOT_IGNORED.with_skip_dir(), false),
        (ignoreresult::IGNORED, false),
        (ignoreresult::IGNORE_AND_SKIP, true),
    ];

    for (res, can_skip_dir) in cases {
        assert_eq!(
            res.can_skip_dir(),
            can_skip_dir,
            "{res}.CanSkipDir() != {can_skip_dir}"
        );
    }
}
