use lexer::{Token, TokenType};

use crate::*;

struct StubLexer {
    tokens: Vec<Token>,
    pos: usize,
}

impl Lexer for StubLexer {
    fn next(&mut self) -> Token {
        if self.pos == self.tokens.len() {
            return tok(TokenType::Eof, "");
        }
        let ret = self.tokens[self.pos].clone();
        self.pos += 1;
        ret
    }
}

fn tok(r#type: TokenType, raw: &str) -> Token {
    Token {
        r#type,
        raw: raw.to_string(),
    }
}

#[test]
fn test_parse_string() {
    let tests: Vec<(Vec<Token>, Node)> = vec![
        // pattern: "abc"
        (
            vec![tok(TokenType::Text, "abc"), tok(TokenType::Eof, "")],
            new_node(
                Kind::Pattern,
                None,
                vec![new_node(
                    Kind::Text,
                    Some(Value::Text(Text { text: "abc".into() })),
                    vec![],
                )],
            ),
        ),
        // pattern: "a*c"
        (
            vec![
                tok(TokenType::Text, "a"),
                tok(TokenType::Any, "*"),
                tok(TokenType::Text, "c"),
                tok(TokenType::Eof, ""),
            ],
            new_node(
                Kind::Pattern,
                None,
                vec![
                    new_node(
                        Kind::Text,
                        Some(Value::Text(Text { text: "a".into() })),
                        vec![],
                    ),
                    new_node(Kind::Any, None, vec![]),
                    new_node(
                        Kind::Text,
                        Some(Value::Text(Text { text: "c".into() })),
                        vec![],
                    ),
                ],
            ),
        ),
        // pattern: "a**c"
        (
            vec![
                tok(TokenType::Text, "a"),
                tok(TokenType::Super, "**"),
                tok(TokenType::Text, "c"),
                tok(TokenType::Eof, ""),
            ],
            new_node(
                Kind::Pattern,
                None,
                vec![
                    new_node(
                        Kind::Text,
                        Some(Value::Text(Text { text: "a".into() })),
                        vec![],
                    ),
                    new_node(Kind::Super, None, vec![]),
                    new_node(
                        Kind::Text,
                        Some(Value::Text(Text { text: "c".into() })),
                        vec![],
                    ),
                ],
            ),
        ),
        // pattern: "a?c"
        (
            vec![
                tok(TokenType::Text, "a"),
                tok(TokenType::Single, "?"),
                tok(TokenType::Text, "c"),
                tok(TokenType::Eof, ""),
            ],
            new_node(
                Kind::Pattern,
                None,
                vec![
                    new_node(
                        Kind::Text,
                        Some(Value::Text(Text { text: "a".into() })),
                        vec![],
                    ),
                    new_node(Kind::Single, None, vec![]),
                    new_node(
                        Kind::Text,
                        Some(Value::Text(Text { text: "c".into() })),
                        vec![],
                    ),
                ],
            ),
        ),
        // pattern: "[!a-z]"
        (
            vec![
                tok(TokenType::RangeOpen, "["),
                tok(TokenType::Not, "!"),
                tok(TokenType::RangeLo, "a"),
                tok(TokenType::RangeBetween, "-"),
                tok(TokenType::RangeHi, "z"),
                tok(TokenType::RangeClose, "]"),
                tok(TokenType::Eof, ""),
            ],
            new_node(
                Kind::Pattern,
                None,
                vec![new_node(
                    Kind::Range,
                    Some(Value::Range(Range {
                        lo: 'a',
                        hi: 'z',
                        not: true,
                    })),
                    vec![],
                )],
            ),
        ),
        // pattern: "[az]"
        (
            vec![
                tok(TokenType::RangeOpen, "["),
                tok(TokenType::Text, "az"),
                tok(TokenType::RangeClose, "]"),
                tok(TokenType::Eof, ""),
            ],
            new_node(
                Kind::Pattern,
                None,
                vec![new_node(
                    Kind::List,
                    Some(Value::List(List {
                        chars: "az".into(),
                        not: false,
                    })),
                    vec![],
                )],
            ),
        ),
        // pattern: "{a,z}"
        (
            vec![
                tok(TokenType::TermsOpen, "{"),
                tok(TokenType::Text, "a"),
                tok(TokenType::Separator, ","),
                tok(TokenType::Text, "z"),
                tok(TokenType::TermsClose, "}"),
                tok(TokenType::Eof, ""),
            ],
            new_node(
                Kind::Pattern,
                None,
                vec![new_node(
                    Kind::AnyOf,
                    None,
                    vec![
                        new_node(
                            Kind::Pattern,
                            None,
                            vec![new_node(
                                Kind::Text,
                                Some(Value::Text(Text { text: "a".into() })),
                                vec![],
                            )],
                        ),
                        new_node(
                            Kind::Pattern,
                            None,
                            vec![new_node(
                                Kind::Text,
                                Some(Value::Text(Text { text: "z".into() })),
                                vec![],
                            )],
                        ),
                    ],
                )],
            ),
        ),
        // pattern: "/{z,ab}*"
        (
            vec![
                tok(TokenType::Text, "/"),
                tok(TokenType::TermsOpen, "{"),
                tok(TokenType::Text, "z"),
                tok(TokenType::Separator, ","),
                tok(TokenType::Text, "ab"),
                tok(TokenType::TermsClose, "}"),
                tok(TokenType::Any, "*"),
                tok(TokenType::Eof, ""),
            ],
            new_node(
                Kind::Pattern,
                None,
                vec![
                    new_node(
                        Kind::Text,
                        Some(Value::Text(Text { text: "/".into() })),
                        vec![],
                    ),
                    new_node(
                        Kind::AnyOf,
                        None,
                        vec![
                            new_node(
                                Kind::Pattern,
                                None,
                                vec![new_node(
                                    Kind::Text,
                                    Some(Value::Text(Text { text: "z".into() })),
                                    vec![],
                                )],
                            ),
                            new_node(
                                Kind::Pattern,
                                None,
                                vec![new_node(
                                    Kind::Text,
                                    Some(Value::Text(Text { text: "ab".into() })),
                                    vec![],
                                )],
                            ),
                        ],
                    ),
                    new_node(Kind::Any, None, vec![]),
                ],
            ),
        ),
        // pattern: "{a,{x,y},?,[a-z],[!qwe]}"
        (
            vec![
                tok(TokenType::TermsOpen, "{"),
                tok(TokenType::Text, "a"),
                tok(TokenType::Separator, ","),
                tok(TokenType::TermsOpen, "{"),
                tok(TokenType::Text, "x"),
                tok(TokenType::Separator, ","),
                tok(TokenType::Text, "y"),
                tok(TokenType::TermsClose, "}"),
                tok(TokenType::Separator, ","),
                tok(TokenType::Single, "?"),
                tok(TokenType::Separator, ","),
                tok(TokenType::RangeOpen, "["),
                tok(TokenType::RangeLo, "a"),
                tok(TokenType::RangeBetween, "-"),
                tok(TokenType::RangeHi, "z"),
                tok(TokenType::RangeClose, "]"),
                tok(TokenType::Separator, ","),
                tok(TokenType::RangeOpen, "["),
                tok(TokenType::Not, "!"),
                tok(TokenType::Text, "qwe"),
                tok(TokenType::RangeClose, "]"),
                tok(TokenType::TermsClose, "}"),
                tok(TokenType::Eof, ""),
            ],
            new_node(
                Kind::Pattern,
                None,
                vec![new_node(
                    Kind::AnyOf,
                    None,
                    vec![
                        new_node(
                            Kind::Pattern,
                            None,
                            vec![new_node(
                                Kind::Text,
                                Some(Value::Text(Text { text: "a".into() })),
                                vec![],
                            )],
                        ),
                        new_node(
                            Kind::Pattern,
                            None,
                            vec![new_node(
                                Kind::AnyOf,
                                None,
                                vec![
                                    new_node(
                                        Kind::Pattern,
                                        None,
                                        vec![new_node(
                                            Kind::Text,
                                            Some(Value::Text(Text { text: "x".into() })),
                                            vec![],
                                        )],
                                    ),
                                    new_node(
                                        Kind::Pattern,
                                        None,
                                        vec![new_node(
                                            Kind::Text,
                                            Some(Value::Text(Text { text: "y".into() })),
                                            vec![],
                                        )],
                                    ),
                                ],
                            )],
                        ),
                        new_node(
                            Kind::Pattern,
                            None,
                            vec![new_node(Kind::Single, None, vec![])],
                        ),
                        new_node(
                            Kind::Pattern,
                            None,
                            vec![new_node(
                                Kind::Range,
                                Some(Value::Range(Range {
                                    lo: 'a',
                                    hi: 'z',
                                    not: false,
                                })),
                                vec![],
                            )],
                        ),
                        new_node(
                            Kind::Pattern,
                            None,
                            vec![new_node(
                                Kind::List,
                                Some(Value::List(List {
                                    chars: "qwe".into(),
                                    not: true,
                                })),
                                vec![],
                            )],
                        ),
                    ],
                )],
            ),
        ),
    ];
    for (id, (tokens, tree)) in tests.into_iter().enumerate() {
        let mut lexer = StubLexer { tokens, pos: 0 };
        let result = parse(&mut lexer);
        let result = match result {
            Ok(result) => result,
            Err(err) => panic!("[{id}] unexpected error: {err}"),
        };
        assert_eq!(
            tree, result,
            "[{id}] Parse():\nact:\t{result}\nexp:\t{tree}\n"
        );
    }
}
