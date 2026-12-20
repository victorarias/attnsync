use crate::r#match::append_merge;

/// Go's `(int, []int)` from an `index` result: `-1, nil` for None.
pub(crate) fn go_index(r: Option<(usize, Vec<usize>)>) -> (i64, Vec<usize>) {
    r.map_or((-1, Vec::new()), |(i, s)| (i as i64, s))
}

#[test]
fn test_append_merge() {
    let tests: Vec<([Vec<usize>; 2], Vec<usize>)> = vec![
        ([vec![0, 6, 7], vec![0, 1, 3]], vec![0, 1, 3, 6, 7]),
        (
            [vec![0, 1, 3, 6, 7], vec![0, 1, 10]],
            vec![0, 1, 3, 6, 7, 10],
        ),
    ];
    for (id, ([a, b], exp)) in tests.into_iter().enumerate() {
        let act = append_merge(a, &b);
        assert_eq!(
            act, exp,
            "#{id} merge sort segments unexpected:\nact: {act:?}\nexp:{exp:?}"
        );
    }
}
