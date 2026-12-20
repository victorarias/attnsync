# glob (attnsync-glob): where it differs from Go

`glob.go` and its tests are converted. Benchmarks and the regexp constants
only they use are not.

- `Glob` is a trait (`is_match(&str)`, Go's `Match`) with `Display` as a
  supertrait, since Go's `%s` of a compiled glob prints the matcher (the test
  failure message does). `compile` returns `Arc<dyn Glob>`; the separators
  are `&[char]` (Go's variadic `...rune`): `glob::compile(line, &['/'])`.
  The crate depends on `attnsync-glob-match` to implement `Glob` for `Matcher`.
- `must_compile` panics with the error's text.

## Parity with Go

The matchers work on bytes so that their results match Go's on every input
(see `internal/glob/match/NOTES.md`). Checked on 2026-12-20 against the Go
package: every pattern of up to three pieces from `a ö * ** ? [a-ö] [!a]
{a,ö} {ö,a?} / b 日` (1837 patterns), compiled with no separator and with
`/`, matched against every string of up to four characters from `a ö / b 日`
(781 inputs). All 2,869,394 results were identical, including the 140
pattern/separator lines where Go's matcher panics on some input (for example
`a?{ö,a?}` against `a日`, a slice past the end in `Row`); Rust panics on the
same inputs. The Go driver and the comparison were scratch files, not
committed.
