use crate::match_test::go_index;
use crate::*;

#[test]
fn test_max_index() {
    let tests: Vec<(i64, &str, i64, Vec<usize>)> = vec![
        (3, "abc", 0, vec![0, 1, 2, 3]),
        (3, "abcdef", 0, vec![0, 1, 2, 3]),
    ];
    for (id, (limit, fixture, exp_index, exp_segments)) in tests.into_iter().enumerate() {
        let p = new_max(limit);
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
