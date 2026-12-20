# osutil (attnsync-osutil): where it differs from Go

Converted from `lib/osutil` for Linux and macOS.

## Not converted

- Windows and other platforms: `filenames_windows.go`, `hidden_windows.go`,
  `lowprio_windows.go`, `lowprio_noop.go` (iOS), `rlimit_windows.go`.
  `lowprio_unix.go` is the macOS `set_low_priority`; it and
  `filenames_darwin.rs` are **unrun**, checked only with
  `cargo clippy -p attnsync-osutil --all-targets --target aarch64-apple-darwin`.
- `BenchmarkTraversesSymlink`.

## Differences

- `LineEndingsWriter` is the identity on these platforms and is generic
  (`line_endings_writer<W: Write>(w: W) -> W`); the Windows wrapping is not
  converted.
- `ReplacingWriter::write` returns the input bytes consumed, counting each
  replaced byte once, as `io::Write` requires. Go counts a replacement only
  when `To` is non-empty and fully written, which with an empty `To` falls
  short of the input and would make `write_all` resend bytes.
- `TolerantMultiWriter` and `ReplacingWriter` return an error instead of
  Go's `(n, err)` pair; `TolerantMultiWriter`'s error is Go's
  `errors.Join` carried inside the `io::Error`.
- `maximize_open_file_limit` returns `Result<i64, Error>`; Go also returns
  the old limit when `Setrlimit` fails.
- `set_low_priority` on Linux reads the priority with the raw
  `getpriority` system call, as Go's `syscall.Getpriority` does (kernel
  values 40..1), and sets nice 11 with `setpriority`, exactly what Go's code
  does despite its comment about niceness 9.
- `ip_from_string` returns `Option<IpAddr>` (`None` is Go's nil IP); an
  IPv4-mapped IPv6 address comes back as IPv4, as Go prints it.
  `ip_from_addr` takes a `SocketAddr` (Go's TCP and UDP cases); Go's
  fallback for other `net.Addr` types has no counterpart.
- `get_interface_addrs` returns `netutil::IpNet`s.
- `AtomicWriter` has inherent `write`/`close` with Go's semantics and also
  implements `io::Write`.
- `TEMP_PREFIX` is a `const` (Go's `var`, never assigned).

## Tests

- `TestCreateAtomicCreate` uses a temporary directory instead of
  `./testdata`.
- `TestTempFilePermissions` checks `temp_file` (what `create_atomic` uses)
  under a zero umask; Go checks `os.CreateTemp`, which the comment there
  names but `CreateAtomic` no longer calls.
- `TestTolerantMultiWriter` checks the count through the successful writer,
  since the Rust writer returns the error alone.
