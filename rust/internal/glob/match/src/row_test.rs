use crate::match_test::go_index;
use crate::*;

#[test]
fn test_row_index() {
    let tests: Vec<(Matchers, i64, &str, i64, Vec<usize>)> = vec![
        (
            Matchers(vec![
                new_text("abc").into(),
                new_text("def").into(),
                new_single(vec![]).into(),
            ]),
            7,
            "qweabcdefghij",
            3,
            vec![7],
        ),
        (
            Matchers(vec![
                new_text("abc").into(),
                new_text("def").into(),
                new_single(vec![]).into(),
            ]),
            7,
            "abcd",
            -1,
            vec![],
        ),
    ];
    for (id, (matchers, length, fixture, exp_index, exp_segments)) in tests.into_iter().enumerate()
    {
        let p = new_row(length, matchers.0);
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
