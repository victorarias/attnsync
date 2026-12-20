use crate::match_test::go_index;
use crate::*;

#[test]
fn test_contains_index() {
    let tests: Vec<(&str, bool, &str, i64, Vec<usize>)> = vec![
        ("ab", false, "abc", 0, vec![2, 3]),
        ("ab", false, "fffabfff", 0, vec![5, 6, 7, 8]),
        ("ab", true, "abc", 0, vec![0]),
        ("ab", true, "fffabfff", 0, vec![0, 1, 2, 3]),
    ];
    for (id, (prefix, not, fixture, exp_index, exp_segments)) in tests.into_iter().enumerate() {
        let p = new_contains(prefix, not);
        let (index, segments) = go_index(p.index(fixture.as_bytes()));
        assert_eq!(
            index, exp_index,
            "#{id} unexpected index: exp: {exp_index}, act: {index}"
        );
        assert_eq!(
            segments, exp_segments,
            "#{id} unexpected segments: exp: {exp_segments:?}, act: {segments:?}"
        );
    }
}
