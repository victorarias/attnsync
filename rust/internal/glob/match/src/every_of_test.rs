use crate::match_test::go_index;
use crate::*;

#[test]
fn test_every_of_index() {
    let tests: Vec<(Matchers, &str, i64, Vec<usize>)> = vec![
        (
            Matchers(vec![
                new_any(vec![]).into(),
                new_text("b").into(),
                new_text("c").into(),
            ]),
            "dbc",
            -1,
            vec![],
        ),
        (
            Matchers(vec![
                new_any(vec![]).into(),
                new_prefix("b").into(),
                new_suffix("c").into(),
            ]),
            "abc",
            1,
            vec![2],
        ),
    ];
    for (id, (matchers, fixture, exp_index, exp_segments)) in tests.into_iter().enumerate() {
        let every_of = new_every_of(matchers.0);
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
