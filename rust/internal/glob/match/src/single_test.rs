use crate::match_test::go_index;
use crate::*;

#[test]
fn test_single_index() {
    let tests: Vec<(Vec<char>, &str, i64, Vec<usize>)> = vec![
        (vec!['.'], ".abc", 1, vec![1]),
        (vec!['.'], ".", -1, vec![]),
    ];
    for (id, (separators, fixture, exp_index, exp_segments)) in tests.into_iter().enumerate() {
        let p = new_single(separators);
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
