# Converting the sync engine to Rust

This tree is a file-for-file conversion of the Go packages that `lib/attnsync` reaches
(`go list -deps ./lib/attnsync`, 39 packages), converted from commit `fa01d3530`
(`main`, past tag `v0.1.13`). Improvement waits until attn's daemon converts. A reviewer
holds each `.rs` beside its `.go`. The rules extend attn's trial rules (seed `s-zbm7n0`,
`conversion-rules.md`); where they differ, this file governs here.

## Layout

| Go | Rust |
|---|---|
| package `lib/protocol` | crate `rust/lib/protocol`, package name `st-protocol` |
| file `lib/protocol/bep_hello.go` | `rust/lib/protocol/src/bep_hello.rs` (`mod bep_hello;` in `lib.rs`, items re-exported with `pub use`) |
| test `lib/protocol/bep_hello_test.go` | `rust/lib/protocol/src/bep_hello_test.rs`, `#[cfg(test)] mod bep_hello_test;` |
| `import "…/lib/protocol"` | dependency key `protocol = { package = "st-protocol", path = … }`, so code reads `protocol::DeviceID` |
| `lib/protocol/testdata` | read in place: `concat!(env!("CARGO_MANIFEST_DIR"), "/../../../lib/protocol/testdata")` |
| `*.sql`, embedded files | `include_str!`/`include_bytes!` of the Go file, never a copy |
| a test-only mock package (`lib/protocol/mocks`) | `src/mocks/` in the same crate behind cargo feature `mocks`; dependents enable it in `[dev-dependencies]` |
| external Go library | crates.io equivalent (table below), or a port under `rust/third_party/` |

`lib.rs` holds only `mod` lines and `pub use` re-exports, plus the package doc comment.

## Platforms

attn ships on linux and macOS. Convert `_unix`, `_linux`, `_darwin` and platform-neutral
files, with `#[cfg(unix)]`, `#[cfg(target_os = "linux")]`, `#[cfg(target_os = "macos")]`.
Do not convert files built only for windows, android, ios, the BSDs, solaris, illumos,
aix or plan9, nor the `fen`, `kqueue` and `readdcw` watcher backends. Where Go picks a
file by build tag such as `race` or `noassert`, take the default build.

## Shared runtime: crate `go` (`rust/go`)

Go's standard library behaviour that has no exact std equivalent lives in one crate,
`go` (package `st-go`), so every package converts the same construct the same way.
Read its `lib.rs` before converting. Do not write a second version of anything in it;
if it lacks something many packages need, add it there with a test.

| Go | Rust |
|---|---|
| `error` | `go::errors::Error` (cheap clone). `nil` error is `Option`/`Result` |
| `errors.New` at package level (sentinel) | `pub static ERR_X: LazyLock<Error> = LazyLock::new(|| errors::new("…"));` |
| `fmt.Errorf("…: %w", err)` | `go::errorf!(err; "…: {}", err)` (wraps: `is`/`as` see through it) |
| `fmt.Errorf` without `%w` | `go::errors::new(format!(…))` |
| `errors.Is`, `errors.As`, `errors.Join`, `errors.Unwrap` | `go::errors::is`, `as_ref::<T>`, `join`, `unwrap` |
| a type implementing `error` | a type implementing `go::errors::ErrorValue`, boxed with `Error::from_value` |
| `os.IsNotExist`, `fs.ErrNotExist` … | `go::errors::is(&e, &go::errors::ERR_NOT_EXIST)`; an `io::Error` converted with `From` keeps its kind and matches |
| `context.Context` | `go::context::Context` (clone): `background()`, `with_cancel`, `with_timeout`, `with_deadline`, `without_cancel`, `after_func`, `.done()`, `.err()` |
| `chan T`, `make(chan T, n)` | `crossbeam_channel` (re-exported as `go::chan`): `bounded(n)`; unbuffered is `bounded(0)` |
| `select { … }` | `crossbeam_channel::select!`; `default:` is `default =>`; `ctx.Done()` is `recv(ctx.done())` |
| `close(ch)` by the only sender | drop the `Sender` |
| `chan struct{}` closed as a broadcast | `go::sync::Done` (`close()`, `chan()` for select, `is_closed()`) |
| `time.NewTimer`, `time.NewTicker`, `time.After` | `go::time::Timer`, `crossbeam_channel::tick`, `crossbeam_channel::after` |
| `time.Time` kept, compared or serialized | `go::time::Time` (Go semantics: zero value, `Unix`, `UnixNano`, `Format` layouts in use) |
| `time.Time` used only for elapsed time | `std::time::Instant` |
| `time.Duration` | `std::time::Duration`; where Go can go negative, `go::time::Duration` is not offered: clamp at the use and say so in a comment |
| `sync.Mutex` + fields | `Mutex<Inner>` holding exactly those fields (`parking_lot` is allowed) |
| `sync.RWMutex` | `RwLock<Inner>` |
| `sync.WaitGroup`, `sync.Once`, `sync.OnceValue` | `go::sync::WaitGroup`, `std::sync::Once`/`OnceLock` |
| `sync/atomic` | `std::sync::atomic` |
| `go f()` | `std::thread::Builder::new().name(…).spawn(f)`; no async runtime |
| `defer` | a drop guard (`go::defer!`) or explicit calls |
| `recover()` | `std::panic::catch_unwind` |
| `log/slog` | `go::slog` (`Logger`, `Level`, `Attr`, `Handler`); `slog.Info("m", "k", v)` is `logger.info("m", &[go::attr!("k", v)])` |
| `path`, `path/filepath` on strings | `go::path`, `go::filepath` (Go's `Clean`, `Join`, `Rel`, `Base`, `Dir`, `Ext`, `Split`, `IsAbs`, `IsLocal`, `Match`), never `std::path` for name logic |
| `strings.*`, `bytes.*` without a std twin | `go::strings` |
| `unicode/norm` | `unicode-normalization` crate |
| `iter.Seq[T]`, `iter.Seq2[T, error]` | push style, as in Go: `go::iter::Seq<'a, T>` = `Box<dyn FnOnce(&mut dyn FnMut(T) -> bool) + 'a>` |
| `reflect` | write out what the reflection computes; for struct tags such as `default:"…"`, keep the tag value beside the field (an attribute macro or a table next to the struct) |
| `int` / `int64` / `uint64` | `i64` / `i64` / `u64`; `usize` only for local lengths and indexes |
| interface | trait `: Send + Sync`, held as `Arc<dyn Trait>` |
| pointer to a shared struct | `Arc<T>`, methods take `&self`, mutation behind the struct's locks |
| struct value types | `#[derive(Clone, Debug, Default, PartialEq)]` |
| embedded struct | a field named after the embedded type, with the methods callers use delegated |
| Go string index/slice | byte offsets on `&str`; slice only at char boundaries or use `as_bytes()` |
| `panic` | `panic!` |

## External Go libraries

| Go | Rust |
|---|---|
| `google.golang.org/protobuf` + `internal/gen/*` | `prost`, generated from `proto/` at build time with `protox` (no `protoc`) |
| `pierrec/lz4/v4` | `lz4_flex` (block format) |
| `mattn/go-sqlite3`, `jmoiron/sqlx` | `rusqlite` with `bundled` |
| `thejerf/suture/v4` | `rust/third_party/suture`: a port of the parts in use |
| `hashicorp/golang-lru/v2` | `lru` |
| `miscreant` (AES-SIV) | `aes-siv` |
| `x/crypto/{chacha20poly1305,hkdf,scrypt,bcrypt}` | `chacha20poly1305`, `hkdf`, `scrypt`, `bcrypt` |
| `crypto/sha256` | `sha2` |
| `x/sys/unix` | `libc` |
| `shirou/gopsutil/disk` | `libc::statvfs` |
| `kballard/go-shellquote` | `shell-words` |
| `jackpal/gateway`, `wlynxg/anet` | write out the used function |
| `rcrowley/go-metrics` | write out the used part |
| `encoding/xml`, `encoding/json` | `quick-xml` with `serde`, `serde_json`; field names, attributes and omission exactly as Go writes them |

## Tests

Convert each package's `_test.go` with the package, test for test, same names in
snake case. `t.Run` subtests become loops that name the case in the assertion message.
Benchmarks and fuzz targets are not converted. A Go test that cannot be converted
(it needs a Go-only facility) is listed in the package's `NOTES.md` with the reason.
Tests wait on real signals, never sleeps added by the conversion; where the Go test
sleeps, the Rust test may sleep the same.

## Each package is done when

1. Every in-scope `.go` file has its `.rs`, and every exported Go identifier used by
   other packages exists with its snake case or CamelCase type name.
2. `cargo test -p st-<pkg>` passes, with `cargo clippy -p st-<pkg>` free of errors.
3. `NOTES.md` in the crate lists anything not converted and every place the Rust
   deliberately differs, with the reason. No other deviations.
