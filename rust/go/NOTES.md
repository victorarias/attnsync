# go (attnsync-go): where it differs from Go

This crate is not a conversion of a Go package; it stands in for the parts of
Go's standard library the engine uses. Every behaviour below that a caller
can observe was checked against Go 1.27.3 (tables in `tests/`, printed by a
Go program with `TZ=Europe/Stockholm`). What differs, and why:

## time

- `Time` has no monotonic clock reading. `Display` (Go's `String()`) never
  prints Go's ` m=+0.000…` suffix. Measure elapsed time with `Instant`.
- Locations are UTC, Local and fixed zones only; there is no `LoadLocation`
  (nothing in scope calls it). Local zone data comes from the C library
  (`localtime_r` after `tzset`, so `TZ` and `/etc/localtime` as in Go).
- Parsing a zone abbreviation (layout `MST`) looks the name up in the local
  zone at the parsed time and half a year either side, not through the whole
  zone table as Go's `lookupName` does.
- Durations are `std::time::Duration`, which cannot be negative. Go's
  negative durations appear as `i64` nanoseconds: `Time::sub_nanos`,
  `Time::add_nanos`, `format_duration_nanos`, `parse_duration`.
  `Time::sub` saturates at zero.
- `UnmarshalBinary`, `UnmarshalJSON` and `UnmarshalText` are free functions
  returning a `Time` (Go mutates a `*Time`).
- `Timer::c()` delivers an `Instant`, not a `Time`. The `Timer` from
  `after_func` has a channel that never delivers (Go's is nil).

## strconv, strings

- `strconv::is_print` (and so `quote`) knows controls, spaces, format
  characters, private use and noncharacters, but has no table of unassigned
  code points: Go escapes an unassigned code point as `\u…`, this prints it.
- Case mapping and folding use Rust's Unicode tables, which can be a Unicode
  version apart from Go's for recently assigned characters.

## slog

- A `Record` carries the caller's `std::panic::Location` (file, line,
  column) instead of a program counter, so a handler can print the source
  file and line but not the function name.
- `Logger` methods take `&[Attr]`; Go's alternating key/value arguments
  are written as `attr!`s. There is no default logger and no text or JSON
  handler: `internal/slogutil` owns those.

## errors, context, sync

- `Error` equality is identity (an `Arc` pointer), as Go compares error
  values; two `Errno`s compare by number.
- `errors::as_ref::<T>` finds a concrete type only; Go's `errors.As` into an
  interface type has no equivalent.
- A std `io::Error` becomes an `Errno` when it carries an OS error, so the
  Go texts and `is` rules apply; other kinds become `IoError`, matched to
  the sentinels by kind.
- `Context` has no values (`WithValue` is unused in scope).
- `Done::close` may be called more than once (closing a closed Go channel
  panics).
- `WaitGroup::go` takes a thread name, since every thread is named.

## path, filepath

- Unix only (linux, macOS), as the engine ships: no volume names, `/`
  separator. `Match` is `is_match` (`match` is a keyword).
- `glob` skips directory entries whose names are not UTF-8; `eval_symlinks`
  and `abs` return an error for a non-UTF-8 link target or working
  directory. Go handles such names as bytes.
