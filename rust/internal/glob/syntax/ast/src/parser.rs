use go::errors::{self, Error};
use lexer::{Token, TokenType};

use crate::ast::{Kind, List, Node, Range, Text, Value, insert, new_node};

pub trait Lexer {
    fn next(&mut self) -> Token;
}

impl Lexer for lexer::Lexer {
    fn next(&mut self) -> Token {
        lexer::Lexer::next(self)
    }
}

/// Go's `*Node` that each parse function inserts into and returns. Without
/// a parent link, it is the root and the path of child indexes from the
/// root to that node; Go's `tree.Parent` is `parent()`.
struct Tree {
    root: Node,
    path: Vec<usize>,
}

impl Tree {
    fn node(&mut self) -> &mut Node {
        let mut n = &mut self.root;
        for &i in &self.path {
            n = &mut n.children[i];
        }
        n
    }

    /// Moves to the parent; the root has none (Go dereferences nil).
    fn parent(&mut self) {
        self.path
            .pop()
            .expect("parser: the root node has no parent");
    }

    /// Moves to the node's last child, the one just inserted.
    fn last_child(&mut self) {
        let i = self.node().children.len() - 1;
        self.path.push(i);
    }
}

struct ParseFn(fn(&mut Tree, &mut dyn Lexer) -> Result<Option<ParseFn>, Error>);

pub fn parse(lexer: &mut dyn Lexer) -> Result<Node, Error> {
    let mut tree = Tree {
        root: new_node(Kind::Pattern, None, vec![]),
        path: Vec::new(),
    };

    let mut parser = Some(ParseFn(parser_main));
    while let Some(ParseFn(p)) = parser {
        parser = p(&mut tree, lexer)?;
    }

    Ok(tree.root)
}

// Go wraps this switch in a `for` loop that every case returns from.
fn parser_main(tree: &mut Tree, lex: &mut dyn Lexer) -> Result<Option<ParseFn>, Error> {
    let token = lex.next();
    match token.r#type {
        TokenType::Eof => Ok(None),

        TokenType::Error => Err(errors::new(token.raw)),

        TokenType::Text => {
            insert(
                tree.node(),
                vec![new_node(
                    Kind::Text,
                    Some(Value::Text(Text { text: token.raw })),
                    vec![],
                )],
            );
            Ok(Some(ParseFn(parser_main)))
        }

        TokenType::Any => {
            insert(tree.node(), vec![new_node(Kind::Any, None, vec![])]);
            Ok(Some(ParseFn(parser_main)))
        }

        TokenType::Super => {
            insert(tree.node(), vec![new_node(Kind::Super, None, vec![])]);
            Ok(Some(ParseFn(parser_main)))
        }

        TokenType::Single => {
            insert(tree.node(), vec![new_node(Kind::Single, None, vec![])]);
            Ok(Some(ParseFn(parser_main)))
        }

        TokenType::RangeOpen => Ok(Some(ParseFn(parser_range))),

        TokenType::TermsOpen => {
            let a = new_node(Kind::AnyOf, None, vec![]);
            insert(tree.node(), vec![a]);
            tree.last_child();

            let p = new_node(Kind::Pattern, None, vec![]);
            insert(tree.node(), vec![p]);
            tree.last_child();

            Ok(Some(ParseFn(parser_main)))
        }

        TokenType::Separator => {
            let p = new_node(Kind::Pattern, None, vec![]);
            tree.parent();
            insert(tree.node(), vec![p]);
            tree.last_child();

            Ok(Some(ParseFn(parser_main)))
        }

        TokenType::TermsClose => {
            tree.parent();
            tree.parent();
            Ok(Some(ParseFn(parser_main)))
        }

        _ => Err(errors::new(format!("unexpected token: {token}"))),
    }
}

fn parser_range(tree: &mut Tree, lex: &mut dyn Lexer) -> Result<Option<ParseFn>, Error> {
    let mut not = false;
    let mut lo = '\0';
    let mut hi = '\0';
    let mut chars = String::new();
    loop {
        let token = lex.next();
        match token.r#type {
            TokenType::Eof => return Err(errors::new("unexpected end")),

            TokenType::Error => return Err(errors::new(token.raw)),

            TokenType::Not => not = true,

            TokenType::RangeLo => {
                let (r, w) = decode_rune_in_string(&token.raw);
                if token.raw.len() > w {
                    return Err(errors::new("unexpected length of lo character"));
                }
                lo = r;
            }

            TokenType::RangeBetween => {
                //
            }

            TokenType::RangeHi => {
                let (r, w) = decode_rune_in_string(&token.raw);
                if token.raw.len() > w {
                    return Err(errors::new("unexpected length of lo character"));
                }

                hi = r;

                if hi < lo {
                    return Err(errors::new(format!(
                        "hi character '{hi}' should be greater than lo '{lo}'"
                    )));
                }
            }

            TokenType::Text => chars = token.raw,

            TokenType::RangeClose => {
                let is_range = lo != '\0' && hi != '\0';
                let is_chars = !chars.is_empty();

                if is_chars == is_range {
                    return Err(errors::new("could not parse range"));
                }

                if is_range {
                    insert(
                        tree.node(),
                        vec![new_node(
                            Kind::Range,
                            Some(Value::Range(Range { lo, hi, not })),
                            vec![],
                        )],
                    );
                } else {
                    insert(
                        tree.node(),
                        vec![new_node(
                            Kind::List,
                            Some(Value::List(List { chars, not })),
                            vec![],
                        )],
                    );
                }

                return Ok(Some(ParseFn(parser_main)));
            }

            _ => {}
        }
    }
}

/// utf8.DecodeRuneInString: (RuneError, 0) for an empty string.
fn decode_rune_in_string(s: &str) -> (char, usize) {
    s.chars()
        .next()
        .map_or(('\u{FFFD}', 0), |r| (r, r.len_utf8()))
}
