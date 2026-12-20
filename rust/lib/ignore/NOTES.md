# ignore (attnsync-ignore): where it differs from Go

`ignore.go` and `ignore_test.go` are converted (`ignoreresult` is its own
crate). Every Go test passes except `TestBadPatterns`, which Go skips ("to
fix: bad pattern not happening") and is `#[ignore]` here with the same
reason. The Windows-only tests return early as Go's skip; `TestEscapePipe`
returns early because the default escape character is `\` on Linux and
macOS. Benchmarks are not converted.

## API

- `New(fs, opts...)` is `new(Arc<dyn Filesystem>, Vec<Option>) -> Arc<Matcher>`.
  `Option` is Go's name (`Box<dyn FnOnce(&mut Matcher) + Send>`); inside
  `ignore.rs` it shadows std's `Option`, which is written out there.
- `Match` is `match_` (`match` is a keyword). `Matcher` also implements
  `fs::Matcher`, as Go's `*Matcher` satisfies that interface for watches.
- `Parse` takes `&mut dyn std::io::Read`; `ParseMemory` takes `&[String]`.
  `Lines`/`Patterns` return owned `Vec<String>`. `String()` is `Display`
  (`Matcher/[p1 p2]@0x…`).
- `ChangeDetector` is a trait taking the filesystem as `&Arc<dyn Filesystem>`;
  `remember` and `reset` take `&mut self` (the matcher's lock serializes
  them). `WithChangeDetector` takes a `Box<dyn ChangeDetector>`, so there is
  no nil detector to fall back from.
- The default detector keys on the filesystem's identity (the `Arc`
  pointer) and the name, as Go compares interface values.
- `ParseError` is an `ErrorValue` that unwraps to its inner error;
  `is_parse_error` is Go's `IsParseError`.
- `WriteIgnores` is `write_ignores(&Arc<dyn Filesystem>, path, &[String])`,
  through `osutil::create_atomic_filesystem` and `line_endings_writer`.

## Behaviour

- Lines are split as `bufio.Scanner` with `ScanLines` does (\n or \r\n,
  no empty last line, "bufio.Scanner: token too long" for a line of 64 KiB or
  more), over the whole input read at once. Bytes that are not UTF-8 become
  U+FFFD; Go keeps them as bytes in its strings.
- `defaultEscapeChar` is a constant `\`: Go only switches it to `|` where
  the path separator is a backslash (Windows).
