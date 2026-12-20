use ast::{Kind, Node, Value};
use r#match::Matcher;

use crate::compiler::{common_children, compile_matchers, minimize_matchers};
use crate::*;

const SEPARATORS: [char; 1] = ['.'];

#[test]
fn test_common_children() {
    let tests: Vec<(Vec<Node>, Vec<Node>, Vec<Node>)> = vec![
        (
            vec![ast::new_node(
                Kind::Nothing,
                None,
                vec![
                    ast::new_node(
                        Kind::Text,
                        Some(Value::Text(ast::Text { text: "a".into() })),
                        vec![],
                    ),
                    ast::new_node(
                        Kind::Text,
                        Some(Value::Text(ast::Text { text: "z".into() })),
                        vec![],
                    ),
                    ast::new_node(
                        Kind::Text,
                        Some(Value::Text(ast::Text { text: "c".into() })),
                        vec![],
                    ),
                ],
            )],
            vec![],
            vec![],
        ),
        (
            vec![
                ast::new_node(
                    Kind::Nothing,
                    None,
                    vec![
                        ast::new_node(
                            Kind::Text,
                            Some(Value::Text(ast::Text { text: "a".into() })),
                            vec![],
                        ),
                        ast::new_node(
                            Kind::Text,
                            Some(Value::Text(ast::Text { text: "z".into() })),
                            vec![],
                        ),
                        ast::new_node(
                            Kind::Text,
                            Some(Value::Text(ast::Text { text: "c".into() })),
                            vec![],
                        ),
                    ],
                ),
                ast::new_node(
                    Kind::Nothing,
                    None,
                    vec![
                        ast::new_node(
                            Kind::Text,
                            Some(Value::Text(ast::Text { text: "a".into() })),
                            vec![],
                        ),
                        ast::new_node(
                            Kind::Text,
                            Some(Value::Text(ast::Text { text: "b".into() })),
                            vec![],
                        ),
                        ast::new_node(
                            Kind::Text,
                            Some(Value::Text(ast::Text { text: "c".into() })),
                            vec![],
                        ),
                    ],
                ),
            ],
            vec![ast::new_node(
                Kind::Text,
                Some(Value::Text(ast::Text { text: "a".into() })),
                vec![],
            )],
            vec![ast::new_node(
                Kind::Text,
                Some(Value::Text(ast::Text { text: "c".into() })),
                vec![],
            )],
        ),
        (
            vec![
                ast::new_node(
                    Kind::Nothing,
                    None,
                    vec![
                        ast::new_node(
                            Kind::Text,
                            Some(Value::Text(ast::Text { text: "a".into() })),
                            vec![],
                        ),
                        ast::new_node(
                            Kind::Text,
                            Some(Value::Text(ast::Text { text: "b".into() })),
                            vec![],
                        ),
                        ast::new_node(
                            Kind::Text,
                            Some(Value::Text(ast::Text { text: "c".into() })),
                            vec![],
                        ),
                        ast::new_node(
                            Kind::Text,
                            Some(Value::Text(ast::Text { text: "d".into() })),
                            vec![],
                        ),
                    ],
                ),
                ast::new_node(
                    Kind::Nothing,
                    None,
                    vec![
                        ast::new_node(
                            Kind::Text,
                            Some(Value::Text(ast::Text { text: "a".into() })),
                            vec![],
                        ),
                        ast::new_node(
                            Kind::Text,
                            Some(Value::Text(ast::Text { text: "b".into() })),
                            vec![],
                        ),
                        ast::new_node(
                            Kind::Text,
                            Some(Value::Text(ast::Text { text: "c".into() })),
                            vec![],
                        ),
                        ast::new_node(
                            Kind::Text,
                            Some(Value::Text(ast::Text { text: "c".into() })),
                            vec![],
                        ),
                        ast::new_node(
                            Kind::Text,
                            Some(Value::Text(ast::Text { text: "d".into() })),
                            vec![],
                        ),
                    ],
                ),
            ],
            vec![
                ast::new_node(
                    Kind::Text,
                    Some(Value::Text(ast::Text { text: "a".into() })),
                    vec![],
                ),
                ast::new_node(
                    Kind::Text,
                    Some(Value::Text(ast::Text { text: "b".into() })),
                    vec![],
                ),
            ],
            vec![
                ast::new_node(
                    Kind::Text,
                    Some(Value::Text(ast::Text { text: "c".into() })),
                    vec![],
                ),
                ast::new_node(
                    Kind::Text,
                    Some(Value::Text(ast::Text { text: "d".into() })),
                    vec![],
                ),
            ],
        ),
        (
            vec![
                ast::new_node(
                    Kind::Nothing,
                    None,
                    vec![
                        ast::new_node(
                            Kind::Text,
                            Some(Value::Text(ast::Text { text: "a".into() })),
                            vec![],
                        ),
                        ast::new_node(
                            Kind::Text,
                            Some(Value::Text(ast::Text { text: "b".into() })),
                            vec![],
                        ),
                        ast::new_node(
                            Kind::Text,
                            Some(Value::Text(ast::Text { text: "c".into() })),
                            vec![],
                        ),
                    ],
                ),
                ast::new_node(
                    Kind::Nothing,
                    None,
                    vec![
                        ast::new_node(
                            Kind::Text,
                            Some(Value::Text(ast::Text { text: "a".into() })),
                            vec![],
                        ),
                        ast::new_node(
                            Kind::Text,
                            Some(Value::Text(ast::Text { text: "b".into() })),
                            vec![],
                        ),
                        ast::new_node(
                            Kind::Text,
                            Some(Value::Text(ast::Text { text: "b".into() })),
                            vec![],
                        ),
                        ast::new_node(
                            Kind::Text,
                            Some(Value::Text(ast::Text { text: "c".into() })),
                            vec![],
                        ),
                    ],
                ),
            ],
            vec![
                ast::new_node(
                    Kind::Text,
                    Some(Value::Text(ast::Text { text: "a".into() })),
                    vec![],
                ),
                ast::new_node(
                    Kind::Text,
                    Some(Value::Text(ast::Text { text: "b".into() })),
                    vec![],
                ),
            ],
            vec![ast::new_node(
                Kind::Text,
                Some(Value::Text(ast::Text { text: "c".into() })),
                vec![],
            )],
        ),
        (
            vec![
                ast::new_node(
                    Kind::Nothing,
                    None,
                    vec![
                        ast::new_node(
                            Kind::Text,
                            Some(Value::Text(ast::Text { text: "a".into() })),
                            vec![],
                        ),
                        ast::new_node(
                            Kind::Text,
                            Some(Value::Text(ast::Text { text: "d".into() })),
                            vec![],
                        ),
                    ],
                ),
                ast::new_node(
                    Kind::Nothing,
                    None,
                    vec![
                        ast::new_node(
                            Kind::Text,
                            Some(Value::Text(ast::Text { text: "a".into() })),
                            vec![],
                        ),
                        ast::new_node(
                            Kind::Text,
                            Some(Value::Text(ast::Text { text: "d".into() })),
                            vec![],
                        ),
                    ],
                ),
                ast::new_node(
                    Kind::Nothing,
                    None,
                    vec![
                        ast::new_node(
                            Kind::Text,
                            Some(Value::Text(ast::Text { text: "a".into() })),
                            vec![],
                        ),
                        ast::new_node(
                            Kind::Text,
                            Some(Value::Text(ast::Text { text: "e".into() })),
                            vec![],
                        ),
                    ],
                ),
            ],
            vec![ast::new_node(
                Kind::Text,
                Some(Value::Text(ast::Text { text: "a".into() })),
                vec![],
            )],
            vec![],
        ),
    ];
    for (i, (nodes, exp_left, exp_right)) in tests.into_iter().enumerate() {
        let (left, right) = common_children(&nodes);
        assert!(
            nodes_equal(&left, &exp_left),
            "[{i}] left, right := commonChildren(); left = {left:?}; want {exp_left:?}"
        );
        assert!(
            nodes_equal(&right, &exp_right),
            "[{i}] left, right := commonChildren(); right = {right:?}; want {exp_right:?}"
        );
    }
}

fn nodes_equal(a: &[Node], b: &[Node]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    for (i, av) in a.iter().enumerate() {
        if !av.equal(&b[i]) {
            return false;
        }
    }
    true
}

#[test]
fn test_glue_matchers() {
    let tests: Vec<(Vec<Matcher>, Matcher)> = vec![
        (
            vec![
                r#match::new_super().into(),
                r#match::new_single(vec![]).into(),
            ],
            r#match::new_min(1).into(),
        ),
        (
            vec![
                r#match::new_any(SEPARATORS.to_vec()).into(),
                r#match::new_single(SEPARATORS.to_vec()).into(),
            ],
            Matcher::EveryOf(r#match::EveryOf {
                matchers: r#match::Matchers(vec![
                    r#match::new_min(1).into(),
                    r#match::new_contains(&String::from_iter(SEPARATORS), true).into(),
                ]),
            }),
        ),
        (
            vec![
                r#match::new_single(vec![]).into(),
                r#match::new_single(vec![]).into(),
                r#match::new_single(vec![]).into(),
            ],
            Matcher::EveryOf(r#match::EveryOf {
                matchers: r#match::Matchers(vec![
                    r#match::new_min(3).into(),
                    r#match::new_max(3).into(),
                ]),
            }),
        ),
        (
            vec![
                r#match::new_list(vec!['a'], true).into(),
                r#match::new_any(vec!['a']).into(),
            ],
            Matcher::EveryOf(r#match::EveryOf {
                matchers: r#match::Matchers(vec![
                    r#match::new_min(1).into(),
                    r#match::new_contains("a", true).into(),
                ]),
            }),
        ),
    ];
    for (id, (input, exp)) in tests.into_iter().enumerate() {
        let act = match compile_matchers(&input) {
            Ok(act) => act,
            Err(err) => panic!("#{id} convert matchers error: {err}"),
        };

        assert_eq!(
            act, exp,
            "#{id} unexpected convert matchers result:\nact: {act:?};\nexp: {exp:?}"
        );
    }
}

#[test]
fn test_compile_matchers() {
    let tests: Vec<(Vec<Matcher>, Matcher)> = vec![
        (
            vec![
                r#match::new_super().into(),
                r#match::new_single(SEPARATORS.to_vec()).into(),
                r#match::new_text("c").into(),
            ],
            r#match::new_btree(
                r#match::new_text("c").into(),
                Some(
                    r#match::new_btree(
                        r#match::new_single(SEPARATORS.to_vec()).into(),
                        Some(r#match::new_super().into()),
                        None,
                    )
                    .into(),
                ),
                None,
            )
            .into(),
        ),
        (
            vec![
                r#match::new_any(vec![]).into(),
                r#match::new_text("c").into(),
                r#match::new_any(vec![]).into(),
            ],
            r#match::new_btree(
                r#match::new_text("c").into(),
                Some(r#match::new_any(vec![]).into()),
                Some(r#match::new_any(vec![]).into()),
            )
            .into(),
        ),
        (
            vec![
                r#match::new_range('a', 'c', true).into(),
                r#match::new_list(vec!['z', 't', 'e'], false).into(),
                r#match::new_text("c").into(),
                r#match::new_single(vec![]).into(),
            ],
            r#match::new_row(
                4,
                vec![
                    r#match::new_range('a', 'c', true).into(),
                    r#match::new_list(vec!['z', 't', 'e'], false).into(),
                    r#match::new_text("c").into(),
                    r#match::new_single(vec![]).into(),
                ],
            )
            .into(),
        ),
    ];
    for (id, (input, exp)) in tests.into_iter().enumerate() {
        let act = match compile_matchers(&input) {
            Ok(act) => act,
            Err(err) => panic!("#{id} convert matchers error: {err}"),
        };

        assert_eq!(
            act, exp,
            "#{id} unexpected convert matchers result:\nact: {act:?}\nexp: {exp:?}"
        );
    }
}

#[test]
fn test_convert_matchers() {
    let tests: Vec<(Vec<Matcher>, Vec<Matcher>)> = vec![
        (
            vec![
                r#match::new_range('a', 'c', true).into(),
                r#match::new_list(vec!['z', 't', 'e'], false).into(),
                r#match::new_text("c").into(),
                r#match::new_single(vec![]).into(),
                r#match::new_any(vec![]).into(),
            ],
            vec![
                r#match::new_row(
                    4,
                    vec![
                        r#match::new_range('a', 'c', true).into(),
                        r#match::new_list(vec!['z', 't', 'e'], false).into(),
                        r#match::new_text("c").into(),
                        r#match::new_single(vec![]).into(),
                    ],
                )
                .into(),
                r#match::new_any(vec![]).into(),
            ],
        ),
        (
            vec![
                r#match::new_range('a', 'c', true).into(),
                r#match::new_list(vec!['z', 't', 'e'], false).into(),
                r#match::new_text("c").into(),
                r#match::new_single(vec![]).into(),
                r#match::new_any(vec![]).into(),
                r#match::new_single(vec![]).into(),
                r#match::new_single(vec![]).into(),
                r#match::new_any(vec![]).into(),
            ],
            vec![
                r#match::new_row(
                    3,
                    vec![
                        r#match::new_range('a', 'c', true).into(),
                        r#match::new_list(vec!['z', 't', 'e'], false).into(),
                        r#match::new_text("c").into(),
                    ],
                )
                .into(),
                r#match::new_min(3).into(),
            ],
        ),
    ];
    for (id, (input, exp)) in tests.into_iter().enumerate() {
        let act = minimize_matchers(input);
        assert_eq!(
            act, exp,
            "#{id} unexpected convert matchers 2 result:\nact: {act:?}\nexp: {exp:?}"
        );
    }
}

#[test]
fn test_compiler() {
    let tests: Vec<(Node, Matcher, Vec<char>)> = vec![
        (
            ast::new_node(
                Kind::Pattern,
                None,
                vec![ast::new_node(
                    Kind::Text,
                    Some(Value::Text(ast::Text { text: "abc".into() })),
                    vec![],
                )],
            ),
            r#match::new_text("abc").into(),
            vec![],
        ),
        (
            ast::new_node(
                Kind::Pattern,
                None,
                vec![ast::new_node(Kind::Any, None, vec![])],
            ),
            r#match::new_any(SEPARATORS.to_vec()).into(),
            SEPARATORS.to_vec(),
        ),
        (
            ast::new_node(
                Kind::Pattern,
                None,
                vec![ast::new_node(Kind::Any, None, vec![])],
            ),
            r#match::new_super().into(),
            vec![],
        ),
        (
            ast::new_node(
                Kind::Pattern,
                None,
                vec![ast::new_node(Kind::Super, None, vec![])],
            ),
            r#match::new_super().into(),
            vec![],
        ),
        (
            ast::new_node(
                Kind::Pattern,
                None,
                vec![ast::new_node(Kind::Single, None, vec![])],
            ),
            r#match::new_single(SEPARATORS.to_vec()).into(),
            SEPARATORS.to_vec(),
        ),
        (
            ast::new_node(
                Kind::Pattern,
                None,
                vec![ast::new_node(
                    Kind::Range,
                    Some(Value::Range(ast::Range {
                        lo: 'a',
                        hi: 'z',
                        not: true,
                    })),
                    vec![],
                )],
            ),
            r#match::new_range('a', 'z', true).into(),
            vec![],
        ),
        (
            ast::new_node(
                Kind::Pattern,
                None,
                vec![ast::new_node(
                    Kind::List,
                    Some(Value::List(ast::List {
                        chars: "abc".into(),
                        not: true,
                    })),
                    vec![],
                )],
            ),
            r#match::new_list(vec!['a', 'b', 'c'], true).into(),
            vec![],
        ),
        (
            ast::new_node(
                Kind::Pattern,
                None,
                vec![
                    ast::new_node(Kind::Any, None, vec![]),
                    ast::new_node(Kind::Single, None, vec![]),
                    ast::new_node(Kind::Single, None, vec![]),
                    ast::new_node(Kind::Single, None, vec![]),
                ],
            ),
            Matcher::EveryOf(r#match::EveryOf {
                matchers: r#match::Matchers(vec![
                    r#match::new_min(3).into(),
                    r#match::new_contains(&String::from_iter(SEPARATORS), true).into(),
                ]),
            }),
            SEPARATORS.to_vec(),
        ),
        (
            ast::new_node(
                Kind::Pattern,
                None,
                vec![
                    ast::new_node(Kind::Any, None, vec![]),
                    ast::new_node(Kind::Single, None, vec![]),
                    ast::new_node(Kind::Single, None, vec![]),
                    ast::new_node(Kind::Single, None, vec![]),
                ],
            ),
            r#match::new_min(3).into(),
            vec![],
        ),
        (
            ast::new_node(
                Kind::Pattern,
                None,
                vec![
                    ast::new_node(Kind::Any, None, vec![]),
                    ast::new_node(
                        Kind::Text,
                        Some(Value::Text(ast::Text { text: "abc".into() })),
                        vec![],
                    ),
                    ast::new_node(Kind::Single, None, vec![]),
                ],
            ),
            r#match::new_btree(
                r#match::new_row(
                    4,
                    vec![
                        r#match::new_text("abc").into(),
                        r#match::new_single(SEPARATORS.to_vec()).into(),
                    ],
                )
                .into(),
                Some(r#match::new_any(SEPARATORS.to_vec()).into()),
                None,
            )
            .into(),
            SEPARATORS.to_vec(),
        ),
        (
            ast::new_node(
                Kind::Pattern,
                None,
                vec![
                    ast::new_node(
                        Kind::Text,
                        Some(Value::Text(ast::Text { text: "/".into() })),
                        vec![],
                    ),
                    ast::new_node(
                        Kind::AnyOf,
                        None,
                        vec![
                            ast::new_node(
                                Kind::Text,
                                Some(Value::Text(ast::Text { text: "z".into() })),
                                vec![],
                            ),
                            ast::new_node(
                                Kind::Text,
                                Some(Value::Text(ast::Text { text: "ab".into() })),
                                vec![],
                            ),
                        ],
                    ),
                    ast::new_node(Kind::Super, None, vec![]),
                ],
            ),
            r#match::new_btree(
                r#match::new_text("/").into(),
                None,
                Some(
                    r#match::new_btree(
                        r#match::new_any_of(vec![
                            r#match::new_text("z").into(),
                            r#match::new_text("ab").into(),
                        ])
                        .into(),
                        None,
                        Some(r#match::new_super().into()),
                    )
                    .into(),
                ),
            )
            .into(),
            SEPARATORS.to_vec(),
        ),
        (
            ast::new_node(
                Kind::Pattern,
                None,
                vec![
                    ast::new_node(Kind::Super, None, vec![]),
                    ast::new_node(Kind::Single, None, vec![]),
                    ast::new_node(
                        Kind::Text,
                        Some(Value::Text(ast::Text { text: "abc".into() })),
                        vec![],
                    ),
                    ast::new_node(Kind::Single, None, vec![]),
                ],
            ),
            r#match::new_btree(
                r#match::new_row(
                    5,
                    vec![
                        r#match::new_single(SEPARATORS.to_vec()).into(),
                        r#match::new_text("abc").into(),
                        r#match::new_single(SEPARATORS.to_vec()).into(),
                    ],
                )
                .into(),
                Some(r#match::new_super().into()),
                None,
            )
            .into(),
            SEPARATORS.to_vec(),
        ),
        (
            ast::new_node(
                Kind::Pattern,
                None,
                vec![
                    ast::new_node(Kind::Any, None, vec![]),
                    ast::new_node(
                        Kind::Text,
                        Some(Value::Text(ast::Text { text: "abc".into() })),
                        vec![],
                    ),
                ],
            ),
            r#match::new_suffix("abc").into(),
            vec![],
        ),
        (
            ast::new_node(
                Kind::Pattern,
                None,
                vec![
                    ast::new_node(
                        Kind::Text,
                        Some(Value::Text(ast::Text { text: "abc".into() })),
                        vec![],
                    ),
                    ast::new_node(Kind::Any, None, vec![]),
                ],
            ),
            r#match::new_prefix("abc").into(),
            vec![],
        ),
        (
            ast::new_node(
                Kind::Pattern,
                None,
                vec![
                    ast::new_node(
                        Kind::Text,
                        Some(Value::Text(ast::Text { text: "abc".into() })),
                        vec![],
                    ),
                    ast::new_node(Kind::Any, None, vec![]),
                    ast::new_node(
                        Kind::Text,
                        Some(Value::Text(ast::Text { text: "def".into() })),
                        vec![],
                    ),
                ],
            ),
            r#match::new_prefix_suffix("abc", "def").into(),
            vec![],
        ),
        (
            ast::new_node(
                Kind::Pattern,
                None,
                vec![
                    ast::new_node(Kind::Any, None, vec![]),
                    ast::new_node(Kind::Any, None, vec![]),
                    ast::new_node(Kind::Any, None, vec![]),
                    ast::new_node(
                        Kind::Text,
                        Some(Value::Text(ast::Text { text: "abc".into() })),
                        vec![],
                    ),
                    ast::new_node(Kind::Any, None, vec![]),
                    ast::new_node(Kind::Any, None, vec![]),
                ],
            ),
            r#match::new_contains("abc", false).into(),
            vec![],
        ),
        (
            ast::new_node(
                Kind::Pattern,
                None,
                vec![
                    ast::new_node(Kind::Any, None, vec![]),
                    ast::new_node(Kind::Any, None, vec![]),
                    ast::new_node(Kind::Any, None, vec![]),
                    ast::new_node(
                        Kind::Text,
                        Some(Value::Text(ast::Text { text: "abc".into() })),
                        vec![],
                    ),
                    ast::new_node(Kind::Any, None, vec![]),
                    ast::new_node(Kind::Any, None, vec![]),
                ],
            ),
            r#match::new_btree(
                r#match::new_text("abc").into(),
                Some(r#match::new_any(SEPARATORS.to_vec()).into()),
                Some(r#match::new_any(SEPARATORS.to_vec()).into()),
            )
            .into(),
            SEPARATORS.to_vec(),
        ),
        (
            ast::new_node(
                Kind::Pattern,
                None,
                vec![
                    ast::new_node(Kind::Super, None, vec![]),
                    ast::new_node(Kind::Single, None, vec![]),
                    ast::new_node(
                        Kind::Text,
                        Some(Value::Text(ast::Text { text: "abc".into() })),
                        vec![],
                    ),
                    ast::new_node(Kind::Super, None, vec![]),
                    ast::new_node(Kind::Single, None, vec![]),
                ],
            ),
            r#match::new_btree(
                r#match::new_text("abc").into(),
                Some(r#match::new_min(1).into()),
                Some(r#match::new_min(1).into()),
            )
            .into(),
            vec![],
        ),
        (
            ast::new_node(
                Kind::Pattern,
                None,
                vec![ast::new_node(
                    Kind::Text,
                    Some(Value::Text(ast::Text { text: "abc".into() })),
                    vec![],
                )],
            ),
            r#match::new_text("abc").into(),
            vec![],
        ),
        (
            ast::new_node(
                Kind::Pattern,
                None,
                vec![ast::new_node(
                    Kind::AnyOf,
                    None,
                    vec![ast::new_node(
                        Kind::Pattern,
                        None,
                        vec![ast::new_node(
                            Kind::AnyOf,
                            None,
                            vec![ast::new_node(
                                Kind::Pattern,
                                None,
                                vec![ast::new_node(
                                    Kind::Text,
                                    Some(Value::Text(ast::Text { text: "abc".into() })),
                                    vec![],
                                )],
                            )],
                        )],
                    )],
                )],
            ),
            r#match::new_text("abc").into(),
            vec![],
        ),
        (
            ast::new_node(
                Kind::Pattern,
                None,
                vec![ast::new_node(
                    Kind::AnyOf,
                    None,
                    vec![
                        ast::new_node(
                            Kind::Pattern,
                            None,
                            vec![
                                ast::new_node(
                                    Kind::Text,
                                    Some(Value::Text(ast::Text { text: "abc".into() })),
                                    vec![],
                                ),
                                ast::new_node(Kind::Single, None, vec![]),
                            ],
                        ),
                        ast::new_node(
                            Kind::Pattern,
                            None,
                            vec![
                                ast::new_node(
                                    Kind::Text,
                                    Some(Value::Text(ast::Text { text: "abc".into() })),
                                    vec![],
                                ),
                                ast::new_node(
                                    Kind::List,
                                    Some(Value::List(ast::List {
                                        chars: "def".into(),
                                        not: false,
                                    })),
                                    vec![],
                                ),
                            ],
                        ),
                        ast::new_node(
                            Kind::Pattern,
                            None,
                            vec![ast::new_node(
                                Kind::Text,
                                Some(Value::Text(ast::Text { text: "abc".into() })),
                                vec![],
                            )],
                        ),
                        ast::new_node(
                            Kind::Pattern,
                            None,
                            vec![ast::new_node(
                                Kind::Text,
                                Some(Value::Text(ast::Text { text: "abc".into() })),
                                vec![],
                            )],
                        ),
                    ],
                )],
            ),
            r#match::new_btree(
                r#match::new_text("abc").into(),
                None,
                Some(Matcher::AnyOf(r#match::AnyOf {
                    matchers: r#match::Matchers(vec![
                        r#match::new_single(vec![]).into(),
                        r#match::new_list(vec!['d', 'e', 'f'], false).into(),
                        r#match::new_nothing().into(),
                    ]),
                })),
            )
            .into(),
            vec![],
        ),
        (
            ast::new_node(
                Kind::Pattern,
                None,
                vec![
                    ast::new_node(
                        Kind::Range,
                        Some(Value::Range(ast::Range {
                            lo: 'a',
                            hi: 'z',
                            not: false,
                        })),
                        vec![],
                    ),
                    ast::new_node(
                        Kind::Range,
                        Some(Value::Range(ast::Range {
                            lo: 'a',
                            hi: 'x',
                            not: true,
                        })),
                        vec![],
                    ),
                    ast::new_node(Kind::Any, None, vec![]),
                ],
            ),
            r#match::new_btree(
                r#match::new_row(
                    2,
                    vec![
                        r#match::new_range('a', 'z', false).into(),
                        r#match::new_range('a', 'x', true).into(),
                    ],
                )
                .into(),
                None,
                Some(r#match::new_super().into()),
            )
            .into(),
            vec![],
        ),
        (
            ast::new_node(
                Kind::Pattern,
                None,
                vec![ast::new_node(
                    Kind::AnyOf,
                    None,
                    vec![
                        ast::new_node(
                            Kind::Pattern,
                            None,
                            vec![
                                ast::new_node(
                                    Kind::Text,
                                    Some(Value::Text(ast::Text { text: "abc".into() })),
                                    vec![],
                                ),
                                ast::new_node(
                                    Kind::List,
                                    Some(Value::List(ast::List {
                                        chars: "abc".into(),
                                        not: false,
                                    })),
                                    vec![],
                                ),
                                ast::new_node(
                                    Kind::Text,
                                    Some(Value::Text(ast::Text { text: "ghi".into() })),
                                    vec![],
                                ),
                            ],
                        ),
                        ast::new_node(
                            Kind::Pattern,
                            None,
                            vec![
                                ast::new_node(
                                    Kind::Text,
                                    Some(Value::Text(ast::Text { text: "abc".into() })),
                                    vec![],
                                ),
                                ast::new_node(
                                    Kind::List,
                                    Some(Value::List(ast::List {
                                        chars: "def".into(),
                                        not: false,
                                    })),
                                    vec![],
                                ),
                                ast::new_node(
                                    Kind::Text,
                                    Some(Value::Text(ast::Text { text: "ghi".into() })),
                                    vec![],
                                ),
                            ],
                        ),
                    ],
                )],
            ),
            r#match::new_row(
                7,
                vec![
                    r#match::new_text("abc").into(),
                    Matcher::AnyOf(r#match::AnyOf {
                        matchers: r#match::Matchers(vec![
                            r#match::new_list(vec!['a', 'b', 'c'], false).into(),
                            r#match::new_list(vec!['d', 'e', 'f'], false).into(),
                        ]),
                    }),
                    r#match::new_text("ghi").into(),
                ],
            )
            .into(),
            vec![],
        ),
    ];
    for (id, (ast, result, sep)) in tests.into_iter().enumerate() {
        let m = match compile(&ast, &sep) {
            Ok(m) => m,
            Err(err) => panic!("compilation error: {err}"),
        };

        assert_eq!(
            m, result,
            "[{id}] Compile():\nexp: {result:?}\nact: {m:?}\n"
        );
    }
}
