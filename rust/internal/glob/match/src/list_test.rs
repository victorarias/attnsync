use crate::match_test::go_index;
use crate::*;

#[test]
#[allow(clippy::type_complexity)]
fn test_list_index() {
    let tests: Vec<(Vec<char>, bool, &str, i64, Vec<usize>)> = vec![
        ("ab".chars().collect(), false, "abc", 0, vec![1]),
        ("ab".chars().collect(), true, "fffabfff", 0, vec![1]),
    ];
    for (id, (list, not, fixture, exp_index, exp_segments)) in tests.into_iter().enumerate() {
        let p = new_list(list, not);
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
