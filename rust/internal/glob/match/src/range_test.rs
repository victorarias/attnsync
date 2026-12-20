use crate::match_test::go_index;
use crate::*;

#[test]
#[allow(clippy::type_complexity)]
fn test_range_index() {
    let tests: Vec<(char, char, bool, &str, i64, Vec<usize>)> = vec![
        ('a', 'z', false, "abc", 0, vec![1]),
        ('a', 'c', false, "abcd", 0, vec![1]),
        ('a', 'c', true, "abcd", 3, vec![1]),
    ];
    for (id, (lo, hi, not, fixture, exp_index, exp_segments)) in tests.into_iter().enumerate() {
        let p = new_range(lo, hi, not);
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
