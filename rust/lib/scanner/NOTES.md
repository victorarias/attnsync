# scanner (attnsync-scanner): where it differs from Go

Every `.go` file is converted (`doc.go` is the crate doc comment in
`lib.rs`). Every Go test passes; `TestBlocksizeHysteresis` is
`#[ignore]` because it hashes 2.5 GB (Go skips it with `-short`): 79 s in a
debug build, 1.4 s with `cargo test --release -p attnsync-scanner -- --ignored`,
where it passes. Benchmarks are not converted.

## Hashes match Go

`blocks_test.rs` has one test Go does not: `test_hashes_match_go`. A
throwaway Go program (not committed) built against this repository wrote
files of 0, 1, 4, 1000, 128 KiB - 1, 128 KiB, 128 KiB + 1, 384 KiB + 17 and
2 MiB + 5 bytes of a fixed LCG byte stream, hashed each with
`scanner.HashFile` on a basic filesystem at `protocol.BlockSize(size)`, and
ran `scanner.Blocks` over a 3 MiB + 3 byte stream with 256 KiB and 1 MiB
blocks, with and without a size hint. It printed every block's offset, size
and SHA-256 and the `BlocksHash` into `testdata/go_hashes.txt`; the Rust
test regenerates the same data and must print the same text. (`lib/scanner`
has no `testdata` directory in this tree.)

## API

- `Config` is `Default`; Go's nil-able fields are `Option`s
  (`filesystem`, `matcher: Option<Arc<ignore::Matcher>>`, `current_filer`,
  `event_logger`, `xattr_filter`, `logger`). `walk` panics without a
  filesystem, as Go does; using a missing event logger panics where Go
  dereferences nil.
- `walk` and `walk_without_hashing` return a `Receiver<ScanResult>` that
  disconnects when the scan is done (Go closes the channel).
- `CurrentFiler::current_file` returns `Option<FileInfo>` for Go's
  `(FileInfo, bool)`.
- `XattrFilter` is a re-export of `fs::XattrFilter`: Go declares an
  identical interface (with `int` sizes), which Rust's nominal traits cannot
  share with fs. `create_file_info` takes `Option<&dyn XattrFilter>`; a
  missing filter panics only if extended attributes are read, as Go's nil
  would.
- `Counter` is a trait; `blocks`/`hash_file` take `Option<&dyn Counter>`
  (nil is a no-op counter) and `&mut dyn Read` for Go's `io.Reader`.
  Block sizes are `i64`.
- `SHA256OfNothing` is the `SHA256_OF_NOTHING` array.

## Behaviour

- go-metrics' `StandardEWMA` (the one-minute EWMA behind the progress rate)
  is written out in `walk.rs`; its rate sits behind a mutex instead of
  atomics.
- The 32 KiB copy buffer and the SHA-256 state are allocated per call; Go
  pools them in `sync.Pool`s.
- The `FolderScanProgress` payload is a `serde_json::Value` object with
  Go's keys (`folder`, `current`, `total`, `rate`), the type the events
  crate gives a decoded `map[string]any`. The `Failure` payload is a
  `String`.
- Go's `utf8.ValidString(path)` check cannot fail: paths are `&str`, and
  the fs layer skips names that are not UTF-8. `errUTF8Invalid` is kept.
- `walkWithoutHashing` forwards with a plain send; where Go would block
  forever once nobody receives, the send here fails and the file is dropped.

## Tests

- `TestNormalization` drops the non-UTF-8 name `"5-\xCD\xE2"` (it cannot be
  a Rust path), so one name is invalid instead of two.
- `TestWalkSymlinkUnix` builds its symlink in a temporary directory instead
  of `./_symlinks`.
- `TestSkipIgnoredDirs` and `TestIncludedSubdir` each use a fake
  filesystem of their own instead of the shared root `""`, since Rust runs
  tests in parallel. `TestIssue1507`'s matcher gets a fake filesystem it
  never touches (Go passes nil).
- `fakeCurrentFiler` is a map copied into each walk. The virtual
  filesystems implement every `Filesystem` method, forwarding the ones Go
  gets from the embedded interface (a nil one panics, as in Go).
