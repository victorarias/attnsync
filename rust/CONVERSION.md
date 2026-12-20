# Converting the sync engine to Rust

This tree is a file-for-file conversion of the Go packages that `lib/attnsync` reaches
(`go list -deps ./lib/attnsync`, 39 packages), converted from commit `fa01d3530`
(`main`, past tag `v0.1.13`). Improvement waits until attn's daemon converts. A reviewer
holds each `.rs` beside its `.go`. The rules extend attn's trial rules (seed `s-zbm7n0`,
`conversion-rules.md`); where they differ, this file governs here.

## Layout

| Go | Rust |
|---|---|
| package `lib/protocol` | crate `rust/lib/protocol`, package name `attnsync-protocol` |
| file `lib/protocol/bep_hello.go` | `rust/lib/protocol/src/bep_hello.rs` (`mod bep_hello;` in `lib.rs`, items re-exported with `pub use`) |
| test `lib/protocol/bep_hello_test.go` | `rust/lib/protocol/src/bep_hello_test.rs`, `#[cfg(test)] mod bep_hello_test;` |
| `import "…/lib/protocol"` | dependency key `protocol = { package = "attnsync-protocol", path = … }`, so code reads `protocol::DeviceID` |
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
`go` (package `attnsync-go`), so every package converts the same construct the same way.
Read its `lib.rs` before converting. Do not write a second version of anything in it;
if it lacks something many packages need, add it there with a test.

| Go | Rust |
|---|---|
| `error` | `go::errors::Error` (cheap clone; `==` is identity). `nil` error is `Option`/`Result` |
| `errors.New` at package level (sentinel) | `pub static ERR_X: LazyLock<Error> = LazyLock::new(|| errors::new("…"));` |
| `fmt.Errorf("…: %w", err)` | `go::errorf!(err; "…: {}", err)` (wraps: `is`/`as_ref` see through it); several `%w`: `errorf!(a, b; …)` |
| `fmt.Errorf` without `%w` | `go::errors::new(format!(…))` |
| `errors.Is`, `errors.As`, `errors.Join`, `errors.Unwrap` | `go::errors::is`, `as_ref::<T>`, `join`, `unwrap` |
| a type implementing `error` | a type implementing `go::errors::ErrorValue` (`unwrap`, `unwrap_multi`, `is` overridable), boxed with `Error::from_value` |
| `fs.ErrNotExist`, `ErrExist`, `ErrPermission`, `ErrClosed`, `ErrInvalid`, `errors.ErrUnsupported` | `go::errors::ERR_NOT_EXIST` …, matched with `errors::is` |
| `os.IsNotExist`, `os.IsExist`, `os.IsPermission` | `go::errors::is_not_exist`, `is_exist`, `is_permission` (Go's `os` rules: no unwrapping past one `PathError`) |
| `io.EOF`, `io.ErrUnexpectedEOF`, `io.ErrShortWrite` | `go::errors::EOF`, `ERR_UNEXPECTED_EOF`, `ERR_SHORT_WRITE` |
| `*os.PathError`, `*os.LinkError`, `*os.SyscallError`, `syscall.Errno` | `go::errors::PathError`, `LinkError`, `SyscallError`, `Errno` (Go's texts). An `io::Error` converts with `Error::from`: an OS error becomes `Errno`, so `is(&e, &ERR_NOT_EXIST)` holds |
| `context.Context` | `go::context::Context` (clone): `background()`, `todo()`, `with_cancel`/`with_timeout`/`with_deadline` → `(Context, CancelFunc)` (`.cancel()`), `without_cancel`, `after_func` (→ `.stop()`), `.done()`, `.err()`, `.deadline()`; no `WithValue` |
| `context.Canceled`, `context.DeadlineExceeded` | `go::context::CANCELED`, `DEADLINE_EXCEEDED` |
| `chan T`, `make(chan T, n)` | `crossbeam_channel` (re-exported as `go::chan`): `bounded(n)`; unbuffered is `bounded(0)` |
| `select { … }` | `go::chan::select!`; `default:` is `default =>`; `ctx.Done()` is `recv(ctx.done())` |
| `close(ch)` by the only sender | drop the `Sender` |
| `chan struct{}` closed as a broadcast | `go::sync::Done` (`close()`, `chan()` for select, `is_closed()`, `wait()`) |
| `time.NewTimer`, `t.Stop()`, `t.Reset(d)`, `<-t.C` | `go::time::Timer::new(d)`, `.stop()`, `.reset(d)`, `recv(t.c())` (Go 1.23 semantics: no stale value after stop/reset) |
| `time.AfterFunc(d, f)` | `go::time::after_func(d, f)` (→ `Timer`; `stop`/`reset` as above) |
| `time.NewTicker`, `time.After` | `go::chan::tick` (`ticker.Stop()` is dropping it), `go::chan::after` |
| `time.Time` kept, compared or serialized | `go::time::Time` (`Copy`; `Default` is the zero time): `now()`, `unix(s, ns)`, `date(…)`, `parse`, `parse_in_location`, `.format(layout)`, `.unix()`, `.unix_nano()`, `.truncate`, `.add`, `.sub`, `.equal`/`.before`/`.after`, `.marshal_binary()`/`unmarshal_binary`, `.marshal_json()`/`unmarshal_json`, serde as RFC 3339; `Display` is Go's `String()` |
| `time.UTC`, `time.Local`, `time.FixedZone` | `go::time::UTC`, `LOCAL`, `fixed_zone(name, offset)`; layout constants `RFC3339`, `RFC3339_NANO`, `DATE_TIME` … |
| `time.Time` used only for elapsed time | `std::time::Instant` |
| `time.Duration` | `std::time::Duration`. Where Go can go negative, use the `i64`-nanosecond forms: `Time::sub_nanos`, `add_nanos`, `go::time::format_duration_nanos`, `parse_duration` (→ `i64`); `d.String()` is `go::time::format_duration(d)` |
| `sync.Mutex` + fields | `Mutex<Inner>` holding exactly those fields (`parking_lot` is allowed) |
| `sync.RWMutex` | `RwLock<Inner>` |
| `sync.WaitGroup` | `go::sync::WaitGroup` (clone shares it): `add`, `done`, `wait`; `wg.Go(f)` is `wg.go("thread name", f)` |
| `sync.Once`, `sync.OnceValue` | `std::sync::Once`/`OnceLock` |
| `sync/atomic` | `std::sync::atomic` |
| `go f()` | `std::thread::Builder::new().name(…).spawn(f)`; no async runtime |
| `defer` | a drop guard (`go::defer!(stmt)`, runs at scope end in reverse order) or explicit calls |
| `recover()` | `std::panic::catch_unwind` |
| `log/slog` | `go::slog` (`Logger`, `Level`, `Attr`, `Value`, `Record`, `Handler`, `LogValuer`, `DiscardHandler`); `slog.Info("m", "k", v)` is `logger.info("m", &[go::attr!("k", v)])`, `slog.Group` is `slog::group(k, vec![…])`, `*Context` variants take `&ctx`; a record's source is a `std::panic::Location` (file, line), not a PC |
| `fmt` `%q` of a string, `%v` of a float, `strconv.Quote`, `strconv.Atoi` | `go::strconv::quote`, `format_float_g`, `quote`, `atoi` (Go's `NumError` texts) |
| `path`, `path/filepath` on strings | `go::path`, `go::filepath` (Go's `clean`, `join(&[…])`, `rel`, `base`, `dir`, `ext`, `split`, `is_abs`, `is_local`, `is_match` for `Match`, `abs`, `eval_symlinks`, `glob`, `split_list`, `SKIP_DIR`, `SKIP_ALL`), never `std::path` for name logic |
| `strings.*`, `bytes.*` without a std twin | `go::strings` (`equal_fold`, `to_lower`, `to_upper`, `trim`/`trim_left`/`trim_right` with a cutset, `trim_space`, `fields`, `index_any`, `last_index_any`, `contains_any`, `count`, `split`, `split_n`) |
| `unicode/norm` | `unicode-normalization` crate |
| `iter.Seq[T]`, `iter.Seq2[T, error]` | push style, as in Go: `go::iter::Seq<'a, T>` = `Box<dyn FnOnce(&mut dyn FnMut(T) -> bool) + 'a>`, `Seq2<'a, K, V>`; `iter::from_iter`, `iter::collect` |
| `reflect` | write out what the reflection computes; for struct tags such as `default:"…"`, keep the tag value beside the field (an attribute macro or a table next to the struct) |
| `int` / `int64` / `uint64` | `i64` / `i64` / `u64`; `usize` only for local lengths and indexes |
| interface | trait `: Send + Sync`, held as `Arc<dyn Trait>` |
| pointer to a shared struct | `Arc<T>`, methods take `&self`, mutation behind the struct's locks |
| struct value types | `#[derive(Clone, Debug, Default, PartialEq)]` |
| embedded struct | a field named after the embedded type, with the methods callers use delegated |
| Go string index/slice | byte offsets on `&str`; slice only at char boundaries or use `as_bytes()` |
| `panic` | `panic!` |

Deviations of `go` from Go are listed in `rust/go/NOTES.md`.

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
