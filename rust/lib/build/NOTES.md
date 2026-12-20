# build (attnsync-build): where it differs from Go

`build.go`, `parse.go` and `runtimeos.gen.go` are converted with their
tests.

- **Not converted.** `tags_race.go` (adds the `race` tag under Go's race
  detector; Rust has none) and `runtimeos.sh` (the generator of
  `runtimeos.gen.go`; `runtimeos_gen.rs` is written out by hand with `cfg!`).
- `Version`, `Host`, `User`, `Stamp` and `Tags` are Go `-ldflags -X`
  variables. Here they are constants read at compile time from
  `ST_BUILD_VERSION`, `ST_BUILD_HOST`, `ST_BUILD_USER`, `ST_BUILD_STAMP` and
  `ST_BUILD_TAGS`, with Go's defaults when unset. `Date`, `IsRelease`,
  `IsCandidate`, `IsBeta` and `Extra` are computed once by `build_data()`
  (Go's `init`), which exits the process on a malformed version as Go does.
- `runtime.Version()` has no counterpart: `runtime_version()` is `"rust"`,
  so `LongVersion` reads `(rust linux-amd64)`. `goos()`/`goarch()` map Rust's
  target names to Go's (`macos`→`darwin`, `x86_64`→`amd64`,
  `aarch64`→`arm64`) so the user agent and long version keep Go's form.
- `extraTags` is a `Mutex<Vec<String>>` behind `add_tag`.
- The version regexps use ASCII classes where Go's `\d`/`\s` are ASCII
  already.
