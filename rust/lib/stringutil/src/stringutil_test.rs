// Conversion of lib/stringutil/stringutil_test.go.

use crate::unique_trimmed_strings;

#[test]
fn test_unique_strings() {
    let tests: Vec<(Vec<&str>, Vec<&str>)> = vec![
        (vec!["a", "b"], vec!["a", "b"]),
        (vec!["a", "a"], vec!["a"]),
        (vec!["a", "a", "a", "a"], vec!["a"]),
        (vec![], vec![]),
        (
            vec!["       a     ", "     a  ", "b        ", "    b"],
            vec!["a", "b"],
        ),
    ];

    for (input, expected) in tests {
        let result = unique_trimmed_strings(&input);
        assert_eq!(result, expected, "{result:?} != {expected:?}");
    }
}
