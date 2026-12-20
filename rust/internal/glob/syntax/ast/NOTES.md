# glob/syntax/ast (attnsync-glob-syntax-ast): where it differs from Go

All files are converted, with the test.

- **`Node` has no `Parent` field.** Only the parser follows it (a separator
  moves to the parent, a closing `}` to the grandparent). The parser keeps
  the root and the path of child indexes to the node it is filling (`Tree`
  in `parser.rs`), so the tree is a plain owned value with derived
  `Clone` and `PartialEq`. `Insert` therefore only appends.
- `Value interface{}` is `Option<Value>`, an enum of the three types Go puts
  there (`List`, `Range`, `Text`). Their `Display` prints Go's `%v` of the
  struct (`{false abc}`, runes as numbers in `Range`), so `Node`'s `Display`
  is Go's `String()`.
- `Kind` is an enum (`Kind::Pattern` for `KindPattern`); Go's `""` string
  for an out-of-range value cannot occur.
- `parserMain` has no `for` loop and no trailing "unknown error": every case
  of Go's loop returns, so neither is reachable (clippy rejects a loop that
  never loops). A parse function returns only the next function; the cursor
  moves in place.
- `Parse` takes `&mut dyn Lexer`; `Lexer` is implemented here for
  `lexer::Lexer` (Go satisfies the interface implicitly).
