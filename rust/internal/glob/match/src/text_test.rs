use crate::match_test::go_index;
use crate::*;

#[test]
fn test_text_index() {
    let tests: Vec<(&str, &str, i64, Vec<usize>)> =
        vec![("b", "abc", 1, vec![1]), ("f", "abcd", -1, vec![])];
    for (id, (text, fixture, exp_index, exp_segments)) in tests.into_iter().enumerate() {
        let p = new_text(text);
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
