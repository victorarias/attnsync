use crate::match_test::go_index;
use crate::*;

#[test]
fn test_prefix_suffix_index() {
    let tests: Vec<(&str, &str, &str, i64, Vec<usize>)> = vec![
        ("a", "c", "abc", 0, vec![3]),
        ("f", "f", "fffabfff", 0, vec![1, 2, 3, 6, 7, 8]),
        ("ab", "bc", "abc", 0, vec![3]),
    ];
    for (id, (prefix, suffix, fixture, exp_index, exp_segments)) in tests.into_iter().enumerate() {
        let p = new_prefix_suffix(prefix, suffix);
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
