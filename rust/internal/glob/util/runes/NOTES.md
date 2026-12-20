# glob/util/runes (attnsync-glob-util-runes): where it differs from Go

All of `runes.go` and its tests are converted. Benchmarks are not.

- A rune slice is `&[char]`.
- Functions that return Go's `-1` for "not found" (`Index`, `LastIndex`,
  `IndexAny`, `IndexRune`, `IndexLastRune`) return `Option<usize>`, as
  `go::strings::index_any` does.
- `Min` returns `Option<char>`: Go returns `rune(-1)` for an empty slice,
  which a `char` cannot hold. `Max` of an empty slice is `'\0'` as in Go.
- `LastIndex` keeps Go's loop bound (`i >= ln`), so a match that starts at
  index 0 of a longer slice is not found, as in Go.
