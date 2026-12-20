# glob/syntax/lexer (attnsync-glob-syntax-lexer): where it differs from Go

All files are converted, with the test.

- `TokenType` is an enum (`TokenType::Eof` for Go's `EOF`); Go's `"undef"`
  string for an out-of-range value cannot occur. `Token.Type` is `r#type`.
- Go's unexported `lexer` type, returned by `NewLexer`, is `pub struct Lexer`
  with private fields; `new_lexer` builds it and `next` reads a token.
- The pattern is `&str`. Go reports "could not read rune" for invalid UTF-8
  and for a literal U+FFFD (both decode as `RuneError`); only the second can
  reach this lexer, and it gives the same error.
- `errorf` takes the message only: every call in Go passes a constant.
