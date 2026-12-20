use crate::*;

#[test]
fn test_btree() {
    let tests: Vec<(BTree, &str, bool)> = vec![
        (
            new_btree(
                new_text("abc").into(),
                Some(new_super().into()),
                Some(new_super().into()),
            ),
            "abc",
            true,
        ),
        (
            new_btree(
                new_text("a").into(),
                Some(new_single(vec![]).into()),
                Some(new_single(vec![]).into()),
            ),
            "aaa",
            true,
        ),
        (
            new_btree(new_text("b").into(), Some(new_single(vec![]).into()), None),
            "bbb",
            false,
        ),
        (
            new_btree(
                new_text("c").into(),
                Some(new_btree(new_single(vec![]).into(), Some(new_super().into()), None).into()),
                None,
            ),
            "abc",
            true,
        ),
    ];
    for (id, (tree, s, exp)) in tests.into_iter().enumerate() {
        let act = tree.is_match(s.as_bytes());
        assert_eq!(act, exp, "#{id} match {s:?} error: act: {act}; exp: {exp}");
    }
}
