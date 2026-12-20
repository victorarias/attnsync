use crate::match_test::go_index;
use crate::*;

#[test]
fn test_super_index() {
    let tests: Vec<(&str, i64, Vec<usize>)> = vec![("abc", 0, vec![0, 1, 2, 3]), ("", 0, vec![0])];
    for (id, (fixture, exp_index, exp_segments)) in tests.into_iter().enumerate() {
        let p = new_super();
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
