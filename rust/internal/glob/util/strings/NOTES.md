# glob/util/strings (attnsync-glob-util-strings): where it differs from Go

All of `strings.go` is converted (it has no tests).

- The string is `&[u8]`, a Go string's bytes: the matchers hand it substrings
  cut at byte offsets that can fall inside a rune (see
  `internal/glob/match/NOTES.md`). The result is `Option<usize>` for Go's `-1`.
- `strings.IndexRune` is written out as `index_rune` over the decoded runes,
  which gives Go's result for every rune, `utf8.RuneError` included.
- `LastIndexAnyRunes` keeps Go's non-ASCII branch as it is: it searches `s`
  rather than `sub` each time, so it returns the first occurrence, and it
  slices `sub` past its end (a panic) exactly where Go does.
- **Module `utf8` is not in Go's package.** It holds `decode_rune`
  (`utf8.DecodeRune`), `char_indices` (Go's `for i, r := range s` on a
  string, an invalid byte reading as `RuneError` one byte wide) and
  `RUNE_ERROR`, which this crate and `attnsync-glob-match` need. They belong in the
  shared `go` crate as `go::utf8`; this task could not edit that crate. When
  `go::utf8` exists, delete this module and point both crates at it.
