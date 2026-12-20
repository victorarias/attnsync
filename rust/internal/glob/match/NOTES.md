# glob/match (attnsync-glob-match): where it differs from Go

Every file is converted, with every test. Benchmarks, the benchmark-only
`fakeMatcher` and the `match/debug` package (Graphviz output, used only in
the compiler test's failure messages) are not.

- **`Matcher` is an enum, not a trait.** Go's interface has exactly the
  types of this package behind it, the compiler type-switches on them
  (`optimizeMatcher`, `glueMatchersAsEvery`) and its tests compare whole
  trees with `reflect.DeepEqual`. `enum Matcher` has one variant per type
  (`Matcher::Text(Text)` …) and `From` for each, so `new_text("a").into()`
  is a `Matcher`; the type switch is a `match` and `DeepEqual` is the
  derived `PartialEq`. Each type keeps its own methods in its own file.
- Methods: `Match` is `is_match` (`match` is a keyword, as in
  `go::filepath::is_match`), `Index` is `index`, `Len` is `len` (an `i64`,
  `-1` for no fixed length, as in Go), `String` is `Display`.
- **The input is `&[u8]`, a Go string's bytes, not `&str`.** `BTree` cuts
  its input at offsets computed from rune counts (`offsetLimit`), and `Row`
  reports its length in runes as a byte length, so Go slices strings inside
  a rune and reads the pieces as `utf8.RuneError`. `&str` cannot be sliced
  there. Decoding goes through `strings::utf8` (see that crate's NOTES), and
  `strings.Index`/`LastIndex` are `memchr::memmem::find`/`rfind`. The
  results match Go's, panics included: see `internal/glob/NOTES.md`.
- `Index` returns `Option<(usize, Vec<usize>)>`; Go's `-1, nil` is `None`.
- Segment lists are owned `Vec`s. Go's `sync.Pool`s of segment slices, their
  sizing helpers (`toPowerOfTwo`, `getTableIndex`, the `cache*` constants),
  `releaseSegments` and the unused `SomePool` interface are not converted:
  the pools only save allocations. `acquire_segments` allocates, and the
  shared one-element slices (`segments0`, `segmentsByRuneLength`) are fresh
  `vec![n]`s.
- `AnyOf.Add` and `EveryOf.Add` return nothing (Go's always return a nil
  error). `Matchers` is a newtype over `Vec<Matcher>` that derefs to it.
- `BTree` holds `Box<Matcher>` and `Option<Box<Matcher>>` for its nil-able
  `Left` and `Right`; `new_btree` takes `Option<Matcher>` for them.
- `super.rs` is declared `#[path = "super.rs"] mod super_;` because `super`
  cannot name a module.
- Go behaviour kept as it is: `Row`'s one segment is its rune count;
  `EveryOf.Len` is `-1` for any non-empty list; `Row.matchAll` adds
  `RuneLen(RuneError)` (3) for an invalid byte and can slice past the end, a
  panic in both languages (for example `a?{ö,a?}` against `a日`).
