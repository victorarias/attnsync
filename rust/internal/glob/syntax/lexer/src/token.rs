use std::fmt;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TokenType {
    Eof,
    Error,
    Text,
    Char,
    Any,
    Super,
    Single,
    Not,
    Separator,
    RangeOpen,
    RangeClose,
    RangeLo,
    RangeHi,
    RangeBetween,
    TermsOpen,
    TermsClose,
}

impl fmt::Display for TokenType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            TokenType::Eof => "eof",

            TokenType::Error => "error",

            TokenType::Text => "text",

            TokenType::Char => "char",

            TokenType::Any => "any",

            TokenType::Super => "super",

            TokenType::Single => "single",

            TokenType::Not => "not",

            TokenType::Separator => "separator",

            TokenType::RangeOpen => "range_open",

            TokenType::RangeClose => "range_close",

            TokenType::RangeLo => "range_lo",

            TokenType::RangeHi => "range_hi",

            TokenType::RangeBetween => "range_between",

            TokenType::TermsOpen => "terms_open",

            TokenType::TermsClose => "terms_close",
        })
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct Token {
    pub r#type: TokenType,
    pub raw: String,
}

impl fmt::Display for Token {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}<{}>", self.r#type, go::strconv::quote(&self.raw))
    }
}
