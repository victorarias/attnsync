use crate::match_test::go_index;
use crate::*;

#[test]
fn test_any_of_index() {
    let tests: Vec<(Matchers, &str, i64, Vec<usize>)> = vec![
        (
            Matchers(vec![
                new_any(vec![]).into(),
                new_text("b").into(),
                new_text("c").into(),
            ]),
            "abc",
            0,
            vec![0, 1, 2, 3],
        ),
        (
            Matchers(vec![new_prefix("b").into(), new_suffix("c").into()]),
            "abc",
            0,
            vec![3],
        ),
        (
            Matchers(vec![
                new_list("[def]".chars().collect(), false).into(),
                new_list("[abc]".chars().collect(), false).into(),
            ]),
            "abcdef",
            0,
            vec![1],
        ),
    ];
    for (id, (matchers, fixture, exp_index, exp_segments)) in tests.into_iter().enumerate() {
        let every_of = new_any_of(matchers.0);
        let (index, segments) = go_index(every_of.index(fixture.as_bytes()));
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
