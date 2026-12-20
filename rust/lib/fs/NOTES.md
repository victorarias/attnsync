# fs (attnsync-fs): where it differs from Go

Converted from `lib/fs`: the `Filesystem` interface and its layers (basic,
fake, case-checking, mtime, walk, log, error), watching over `internal/notify`,
copy ranges, xattrs, ownership, temp names and path helpers. Linux and macOS.

## Not converted

- Windows, BSD and Solaris files: `basicfs_windows.go`,
  `basicfs_fileinfo_windows.go`, `basicfs_lstat_windows.go`,
  `basicfs_platformdata_windows.go`, `basicfs_copy_range_duplicateextents.go`
  (Windows only, so `COPY_RANGE_METHOD_DUPLICATE_EXTENTS` has no
  implementation and `copy_range` answers ENOTSUP for it),
  `basicfs_xattr_bsdish.go`, `basicfs_xattr_unsupported.go`,
  `basicfs_watch_unsupported.go` (darwin without cgo or with kqueue),
  `basicfs_watch_eventtypes_{fen,kqueue,readdcw,other}.go`.
  `basicfs_windows_test.go` likewise. macOS builds as darwin with cgo and
  without kqueue (FSEvents); its code is **unrun**, checked only with
  `cargo clippy -p attnsync-fs --all-targets --target aarch64-apple-darwin`.
- `errorFilesystem.SyncDir`: no interface has it and nothing calls it.
- `fakeFS` counters are kept, but `resetCounters`/`reportMetricsPerOp`/
  `reportMetricsPer` serve only the benchmarks and are not converted.
- Benchmarks (`BenchmarkWalkCaseFakeFS100k`, `BenchmarkUnicodeLowercase`,
  `BenchmarkTempName*`, `BenchmarkWindowsInvalidFilename*`) and Windows-only
  tests (`testWalkTraverseDirJunct`, `testWalkInfiniteRecursion`,
  `TestWatchWinRoot`, `TestWatchIssue4877`, the Windows cases of
  `TestRooted`, `TestCommonPrefix`, `TestIsParent`).
- `TestStressCaseFS` is `#[ignore]`d: it runs 10 s and Go skips it under
  `-short`. It passes with `cargo test -p attnsync-fs -- --ignored`.

## Added

- `os.rs`: Go's `os`/`os/user` behaviour the basic filesystem needs
  (`Stat`/`Lstat` mode translation, `Mkdir`/`MkdirAll`/`Remove`/
  `RemoveAll`/`Rename` with Go's error ops and paths, `Chtimes` with
  UTIME_OMIT for zero times, `OpenFile` with O_CLOEXEC, `Readdirnames`,
  `LookupId`/`LookupGroupId`), because `go` has no `os` module.
- `mathrand.rs`: Go's `math/rand` source and `Rand` (seeded stream,
  `Int63`, `Int31n`, `Int63n`, `Intn`, `Read`), because fakefs content and
  generated trees must match Go's byte for byte. A candidate for `go`.
- `fakefs_test.rs` has one test Go lacks, `test_fake_fs_matches_go_generation`:
  a receipt that `files=4&seed=7&sizeavg=300000` yields the same names,
  sizes, mtimes and bytes as Go's fakeFS (values printed by Go).

## Names and types

- Interfaces are traits used as `Arc<dyn …>`: `Filesystem`, `File`,
  `FileInfo`, `Matcher`, `XattrFilter`, `Option` (named as in Go, so refer
  to it as `fs::Option`), `Database` (Go's unexported `database`, public so
  `internal/db` can implement it).
- Keyword clashes: `Type()` is `type_()`, `Matcher.Match` is `match_`,
  `Event.Type` is `type_`.
- `FileMode(pub u32)`, `EventType(pub i64)`, `CopyRangeMethod(pub i32)` are
  newtypes with Go's `String()` as `Display`. `FilesystemType` wraps a
  `Cow<'static, str>` so the constants are `const`.
- `MtimeFSOption` is a struct around Go's `func(*mtimeFS)`.
- `WalkFunc` is `dyn FnMut(&str, Option<Arc<dyn FileInfo>>, Option<Error>)
  -> Result<(), Error>`; Go's `SkipDir` is `SKIP_DIR`.
- `File` methods take `&self` (files are shared as `Arc`); `&dyn File`
  implements `std::io::Read`/`Write`/`Seek`. `read` at EOF is `Err(EOF)`
  as in Go; the `io::Read` adapter turns it into `Ok(0)`.
- Results lose Go's count on error (`(n, err)` becomes `Err(err)`).
- `FileInfo::sys()` of a basic file is the `std::fs::Metadata`.
- `unwrap_filesystem` downcasts through `underlying()` (a hidden trait
  method each wrapper implements) instead of Go's type assertions.

## Behaviour

- `Watch`: Go never closes the returned channels. Here both disconnect when
  the watch ends (after its one error was received, or once `ctx` is done),
  so a receive error means "stopped". The fakefs `watch=held` watch returns
  channels that never deliver or disconnect, like Go's.
- `init()` registrations (filesystem factories, copy-range methods) are
  `LazyLock` tables.
- The 2Q cache under `caseCache` is a port of hashicorp's `TwoQueueCache` over
  the `lru` crate, guarded by the case cache's one mutex (Go has two locks).
- Names that are not valid UTF-8 cannot be a Rust `&str`: `DirNames` and
  xattr listing skip them, `ReadSymlink` of such a target fails with EILSEQ,
  and Go's UTF-8 checks in the watch filter are vacuous. `SanitizePath` takes
  `&str`; a caller holding bytes converts lossily (invalid bytes become
  U+FFFD, which sanitizes to a space, as Go's rune loop does).
- `RemoveAll` uses `std::fs::remove_dir_all` for the recursive part after
  Go's first `Remove`; errors read "unlinkat".
- Xattr reads allocate per call; Go's buffer pool is dropped.
- `Usage` uses `statfs(2)` directly instead of gopsutil.
- `logfs` records the caller with `#[track_caller]`; its `layers` field is
  kept but unused.
- fakefs `content=true` grows a file with zeros on write past its end and on
  truncate (Go reslices the content slice; `TestReadWriteContent` expects
  the same zeros).
- `BasicFile` reports Go's op names (`read`, `write`, `seek`, …) and
  `ERR_CLOSED` after `close`.

## Tests

- Go's `TestMain` shares one `testdata` directory under the package; each
  watch test here makes its own temporary directory, and `backendBuffer = 10`
  is set when one is made.
- The watch tests keep Go's own sleeps (`sleepMs` in `TestModifyFile`,
  `TestTruncateFileOnly`, `TestWatchSymlinkedRoot` and the overflow helper);
  none were added.
- `TestMtimeFS` swaps `chtimes`, so the field is a `RwLock`.
