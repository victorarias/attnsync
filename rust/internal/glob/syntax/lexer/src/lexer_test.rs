use crate::*;

fn tok(r#type: TokenType, raw: &str) -> Token {
    Token {
        r#type,
        raw: raw.to_string(),
    }
}

#[test]
fn test_lex_good() {
    let tests: Vec<(&str, Vec<Token>)> = vec![
        ("", vec![tok(TokenType::Eof, "")]),
        (
            "hello",
            vec![tok(TokenType::Text, "hello"), tok(TokenType::Eof, "")],
        ),
        (
            "/{rate,[0-9]]}*",
            vec![
                tok(TokenType::Text, "/"),
                tok(TokenType::TermsOpen, "{"),
                tok(TokenType::Text, "rate"),
                tok(TokenType::Separator, ","),
                tok(TokenType::RangeOpen, "["),
                tok(TokenType::RangeLo, "0"),
                tok(TokenType::RangeBetween, "-"),
                tok(TokenType::RangeHi, "9"),
                tok(TokenType::RangeClose, "]"),
                tok(TokenType::Text, "]"),
                tok(TokenType::TermsClose, "}"),
                tok(TokenType::Any, "*"),
                tok(TokenType::Eof, ""),
            ],
        ),
        (
            "hello,world",
            vec![tok(TokenType::Text, "hello,world"), tok(TokenType::Eof, "")],
        ),
        (
            "hello\\,world",
            vec![tok(TokenType::Text, "hello,world"), tok(TokenType::Eof, "")],
        ),
        (
            "hello\\{world",
            vec![tok(TokenType::Text, "hello{world"), tok(TokenType::Eof, "")],
        ),
        (
            "hello?",
            vec![
                tok(TokenType::Text, "hello"),
                tok(TokenType::Single, "?"),
                tok(TokenType::Eof, ""),
            ],
        ),
        (
            "hellof*",
            vec![
                tok(TokenType::Text, "hellof"),
                tok(TokenType::Any, "*"),
                tok(TokenType::Eof, ""),
            ],
        ),
        (
            "hello**",
            vec![
                tok(TokenType::Text, "hello"),
                tok(TokenType::Super, "**"),
                tok(TokenType::Eof, ""),
            ],
        ),
        (
            "[日-語]",
            vec![
                tok(TokenType::RangeOpen, "["),
                tok(TokenType::RangeLo, "日"),
                tok(TokenType::RangeBetween, "-"),
                tok(TokenType::RangeHi, "語"),
                tok(TokenType::RangeClose, "]"),
                tok(TokenType::Eof, ""),
            ],
        ),
        (
            "[!日-語]",
            vec![
                tok(TokenType::RangeOpen, "["),
                tok(TokenType::Not, "!"),
                tok(TokenType::RangeLo, "日"),
                tok(TokenType::RangeBetween, "-"),
                tok(TokenType::RangeHi, "語"),
                tok(TokenType::RangeClose, "]"),
                tok(TokenType::Eof, ""),
            ],
        ),
        (
            "[日本語]",
            vec![
                tok(TokenType::RangeOpen, "["),
                tok(TokenType::Text, "日本語"),
                tok(TokenType::RangeClose, "]"),
                tok(TokenType::Eof, ""),
            ],
        ),
        (
            "[!日本語]",
            vec![
                tok(TokenType::RangeOpen, "["),
                tok(TokenType::Not, "!"),
                tok(TokenType::Text, "日本語"),
                tok(TokenType::RangeClose, "]"),
                tok(TokenType::Eof, ""),
            ],
        ),
        (
            "{a,b}",
            vec![
                tok(TokenType::TermsOpen, "{"),
                tok(TokenType::Text, "a"),
                tok(TokenType::Separator, ","),
                tok(TokenType::Text, "b"),
                tok(TokenType::TermsClose, "}"),
                tok(TokenType::Eof, ""),
            ],
        ),
        (
            "/{z,ab}*",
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
        ),
        (
            "{[!日-語],*,?,{a,b,\\c}}",
            vec![
                tok(TokenType::TermsOpen, "{"),
                tok(TokenType::RangeOpen, "["),
                tok(TokenType::Not, "!"),
                tok(TokenType::RangeLo, "日"),
                tok(TokenType::RangeBetween, "-"),
                tok(TokenType::RangeHi, "語"),
                tok(TokenType::RangeClose, "]"),
                tok(TokenType::Separator, ","),
                tok(TokenType::Any, "*"),
                tok(TokenType::Separator, ","),
                tok(TokenType::Single, "?"),
                tok(TokenType::Separator, ","),
                tok(TokenType::TermsOpen, "{"),
                tok(TokenType::Text, "a"),
                tok(TokenType::Separator, ","),
                tok(TokenType::Text, "b"),
                tok(TokenType::Separator, ","),
                tok(TokenType::Text, "c"),
                tok(TokenType::TermsClose, "}"),
                tok(TokenType::TermsClose, "}"),
                tok(TokenType::Eof, ""),
            ],
        ),
    ];
    for (id, (pattern, items)) in tests.iter().enumerate() {
        let mut lexer = new_lexer(pattern);
        for (i, exp) in items.iter().enumerate() {
            let act = lexer.next();
            assert_eq!(
                act.r#type, exp.r#type,
                "#{} {:?}: wrong {}-th item type: exp: {:?}; act: {:?}\n\t({} vs {})",
                id, pattern, i, exp.r#type, act.r#type, exp, act
            );
            assert_eq!(
                act.raw, exp.raw,
                "#{} {:?}: wrong {}-th item contents: exp: {:?}; act: {:?}\n\t({} vs {})",
                id, pattern, i, exp.raw, act.raw, exp, act
            );
        }
    }
}
