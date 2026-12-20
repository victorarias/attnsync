use crate::match_test::go_index;
use crate::*;

#[test]
#[allow(clippy::type_complexity)]
fn test_prefix_any_index() {
    let tests: Vec<(&str, Vec<char>, &str, i64, Vec<usize>)> = vec![
        ("ab", vec!['.'], "ab", 0, vec![2]),
        ("ab", vec!['.'], "abc", 0, vec![2, 3]),
        ("ab", vec!['.'], "qw.abcd.efg", 3, vec![2, 3, 4]),
    ];
    for (id, (prefix, separators, fixture, exp_index, exp_segments)) in
        tests.into_iter().enumerate()
    {
        let p = new_prefix_any(prefix, separators);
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
