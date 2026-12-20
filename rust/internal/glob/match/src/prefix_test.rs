use crate::match_test::go_index;
use crate::*;

#[test]
fn test_prefix_index() {
    let tests: Vec<(&str, &str, i64, Vec<usize>)> = vec![
        ("ab", "abc", 0, vec![2, 3]),
        ("ab", "fffabfff", 3, vec![2, 3, 4, 5]),
    ];
    for (id, (prefix, fixture, exp_index, exp_segments)) in tests.into_iter().enumerate() {
        let p = new_prefix(prefix);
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
