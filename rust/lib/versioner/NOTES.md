# versioner (attnsync-versioner): where it differs from Go

All of `lib/versioner` is converted (`debug`, `empty_dir_tracker`,
`external`, `simple`, `staggered`, `trashcan`, `util`, `versioner`), and
every Go test passes.

## API

- `Versioner` is a trait (`Send + Sync`); `new(&cfg)` returns
  `Result<Arc<dyn Versioner>, Error>`, wrapped with the error context as in Go.
  `get_versions` returns `HashMap<String, Vec<FileVersion>>`; `restore` takes a
  `go::time::Time`; `clean` takes `&Context`.
- Exported names: `new`, `Versioner`, `FileVersion` (serde with Go's JSON
  names `versionTime`, `modTime`, `size`), `ERR_RESTORATION_NOT_SUPPORTED`,
  `ERR_DIRECTORY`, `TIME_FORMAT`, `DEFAULT_PATH`, `tag_filename`,
  `untag_filename`.
- Go fills the `factories` map from each file's `init`. Rust has no `init`,
  so `FACTORIES` in `versioner.rs` lists the four registrations.
- The constructors (`new_simple` …) return the concrete types, which
  `FACTORIES` boxes as `Arc<dyn Versioner>`; Go's tests type-assert instead.
- `fileTagger` and the `toRemove` callbacks are `&dyn Fn`. The trash can's
  restore tagger keeps its state in a `RefCell` (Go's closure mutates a
  captured variable).

## Behaviour

- `external`: Go's `go-shellquote` is the `shell-words` crate. They split
  the same way except that shell-words treats a word starting with `#` as the
  start of a comment, which shellquote does not. A split error reads
  "command is invalid: missing closing quote" (shellquote names the
  unterminated quote kind).
- `external`: the placeholder map is replaced in a fixed order
  (filesystem, folder path, file path); Go's map order is random.
- `external`: `CombinedOutput` is written out (stdout and stderr through one
  pipe, stdin from the null device). Error texts follow Go's: `exec: "name":
  executable file not found in $PATH`, `fork/exec name: …`, `exit status N`.
  A command killed by a signal reads "signal: N" where Go prints the
  signal's name.
- `external`: Go appends `ExitError.Stderr` to the error, but under
  `CombinedOutput` that field is never set, so the branch is left out.
- The "instantiated %#v" debug lines print a `Debug` rendering in which
  filesystems appear as their type and URI. Debug lines that print a
  filesystem with `%v` print its URI.
- Go's `select { case <-ctx.Done(): … default: }` inside walks is
  `if let Some(err) = ctx.err()`, which is the same check.
- Overflowing `time.Duration` arithmetic on absurd `cleanoutDays` wraps, as
  it does in Go.

## Tests

- `TestExternal` and `TestExternalNoCommand` use a temporary directory
  instead of `./testdata` (the Rust tests run in parallel). They run Go's
  `_external_test/external.sh` in place.
- `TestPathTildes` needs `HOME` set, and changing the environment while other
  tests run is unsound in Rust. `test_path_tildes` therefore runs the body,
  `path_tildes_child` (`#[ignore]`), in a child process of the test binary
  with `HOME` set to a temporary directory. The child does nothing unless the
  parent's marker variable is set, so `--ignored` never touches the real home.
- `TestSimpleVersioningVersionCount` keeps Go's one-second sleeps (the
  versions are named by the second). Go skips it under `-short`; there is
  no such flag here, so it always runs.
