use go::errors::{self, Error};

use crate::token::{Token, TokenType};

const CHAR_ANY: char = '*';
const CHAR_COMMA: char = ',';
const CHAR_SINGLE: char = '?';
const CHAR_ESCAPE: char = '\\';
const CHAR_RANGE_OPEN: char = '[';
const CHAR_RANGE_CLOSE: char = ']';
const CHAR_TERMS_OPEN: char = '{';
const CHAR_TERMS_CLOSE: char = '}';
const CHAR_RANGE_NOT: char = '!';
const CHAR_RANGE_BETWEEN: char = '-';

const SPECIALS: [u8; 7] = [
    CHAR_ANY as u8,
    CHAR_SINGLE as u8,
    CHAR_ESCAPE as u8,
    CHAR_RANGE_OPEN as u8,
    CHAR_RANGE_CLOSE as u8,
    CHAR_TERMS_OPEN as u8,
    CHAR_TERMS_CLOSE as u8,
];

pub fn special(c: u8) -> bool {
    SPECIALS.contains(&c)
}

#[derive(Debug, Default)]
struct Tokens(Vec<Token>);

impl Tokens {
    fn shift(&mut self) -> Token {
        self.0.remove(0)
    }

    fn push(&mut self, v: Token) {
        self.0.push(v);
    }

    fn empty(&self) -> bool {
        self.0.is_empty()
    }
}

/// utf8.RuneError, U+FFFD.
const RUNE_ERROR: char = '\u{FFFD}';

const EOF: char = '\0';

#[derive(Debug)]
pub struct Lexer {
    data: String,
    pos: usize,
    err: Option<Error>,

    tokens: Tokens,
    terms_level: i64,

    last_rune: char,
    last_rune_size: usize,
    has_rune: bool,
}

pub fn new_lexer(source: &str) -> Lexer {
    Lexer {
        data: source.to_string(),
        pos: 0,
        err: None,
        tokens: Tokens(Vec::with_capacity(4)),
        terms_level: 0,
        last_rune: EOF,
        last_rune_size: 0,
        has_rune: false,
    }
}

fn token(r#type: TokenType, raw: impl Into<String>) -> Token {
    Token {
        r#type,
        raw: raw.into(),
    }
}

impl Lexer {
    #[allow(clippy::should_implement_trait)]
    pub fn next(&mut self) -> Token {
        if let Some(err) = &self.err {
            return token(TokenType::Error, err.to_string());
        }
        if !self.tokens.empty() {
            return self.tokens.shift();
        }

        self.fetch_item();
        self.next()
    }

    fn peek(&mut self) -> (char, usize) {
        if self.pos == self.data.len() {
            return (EOF, 0);
        }

        // pos only ever moves by whole runes, so it is on a char boundary.
        let r = self.data[self.pos..].chars().next().unwrap_or(RUNE_ERROR);
        if r == RUNE_ERROR {
            self.errorf("could not read rune");
            return (EOF, 0);
        }

        (r, r.len_utf8())
    }

    fn read(&mut self) -> char {
        if self.has_rune {
            self.has_rune = false;
            self.seek(self.last_rune_size as isize);
            return self.last_rune;
        }

        let (r, s) = self.peek();
        self.seek(s as isize);

        self.last_rune = r;
        self.last_rune_size = s;

        r
    }

    fn seek(&mut self, w: isize) {
        self.pos = self
            .pos
            .checked_add_signed(w)
            .expect("lexer: seek before the start of the input");
    }

    fn unread(&mut self) {
        if self.has_rune {
            self.errorf("could not unread rune");
            return;
        }
        self.seek(-(self.last_rune_size as isize));
        self.has_rune = true;
    }

    fn errorf(&mut self, f: &str) {
        self.err = Some(errors::new(f));
    }

    fn in_terms(&self) -> bool {
        self.terms_level > 0
    }

    fn terms_enter(&mut self) {
        self.terms_level += 1;
    }

    fn terms_leave(&mut self) {
        self.terms_level -= 1;
    }

    fn fetch_item(&mut self) {
        let r = self.read();
        if r == EOF {
            self.tokens.push(token(TokenType::Eof, ""));
        } else if r == CHAR_TERMS_OPEN {
            self.terms_enter();
            self.tokens.push(token(TokenType::TermsOpen, r));
        } else if r == CHAR_COMMA && self.in_terms() {
            self.tokens.push(token(TokenType::Separator, r));
        } else if r == CHAR_TERMS_CLOSE && self.in_terms() {
            self.tokens.push(token(TokenType::TermsClose, r));
            self.terms_leave();
        } else if r == CHAR_RANGE_OPEN {
            self.tokens.push(token(TokenType::RangeOpen, r));
            self.fetch_range();
        } else if r == CHAR_SINGLE {
            self.tokens.push(token(TokenType::Single, r));
        } else if r == CHAR_ANY {
            if self.read() == CHAR_ANY {
                self.tokens.push(token(TokenType::Super, format!("{r}{r}")));
            } else {
                self.unread();
                self.tokens.push(token(TokenType::Any, r));
            }
        } else {
            self.unread();

            let breakers: &[char] = if self.in_terms() {
                &IN_TERMS_BREAKERS
            } else {
                &IN_TEXT_BREAKERS
            };
            self.fetch_text(breakers);
        }
    }

    fn fetch_range(&mut self) {
        let mut want_hi = false;
        let mut want_close = false;
        let mut seen_not = false;
        loop {
            let r = self.read();
            if r == EOF {
                self.errorf("unexpected end of input");
                return;
            }

            if want_close {
                if r != CHAR_RANGE_CLOSE {
                    self.errorf("expected close range character");
                } else {
                    self.tokens.push(token(TokenType::RangeClose, r));
                }
                return;
            }

            if want_hi {
                self.tokens.push(token(TokenType::RangeHi, r));
                want_close = true;
                continue;
            }

            if !seen_not && r == CHAR_RANGE_NOT {
                self.tokens.push(token(TokenType::Not, r));
                seen_not = true;
                continue;
            }

            let (n, w) = self.peek();
            if n == CHAR_RANGE_BETWEEN {
                self.seek(w as isize);
                self.tokens.push(token(TokenType::RangeLo, r));
                self.tokens.push(token(TokenType::RangeBetween, n));
                want_hi = true;
                continue;
            }

            self.unread(); // unread first peek and fetch as text
            self.fetch_text(&[CHAR_RANGE_CLOSE]);
            want_close = true;
        }
    }

    fn fetch_text(&mut self, breakers: &[char]) {
        let mut data = String::new();
        let mut escaped = false;

        loop {
            let r = self.read();
            if r == EOF {
                break;
            }

            if !escaped {
                if r == CHAR_ESCAPE {
                    escaped = true;
                    continue;
                }

                if runes::index_rune(breakers, r).is_some() {
                    self.unread();
                    break;
                }
            }

            escaped = false;
            data.push(r);
        }

        if !data.is_empty() {
            self.tokens.push(token(TokenType::Text, data));
        }
    }
}

const IN_TEXT_BREAKERS: [char; 4] = [CHAR_SINGLE, CHAR_ANY, CHAR_RANGE_OPEN, CHAR_TERMS_OPEN];
const IN_TERMS_BREAKERS: [char; 6] = [
    CHAR_SINGLE,
    CHAR_ANY,
    CHAR_RANGE_OPEN,
    CHAR_TERMS_OPEN,
    CHAR_TERMS_CLOSE,
    CHAR_COMMA,
];
