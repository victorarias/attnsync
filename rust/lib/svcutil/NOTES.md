# svcutil (attnsync-svcutil): where it differs from Go

The package has no tests in Go. Checked by hand: fatal/no-restart errors
match through `errors::is`/`as_ref`, `as_service` strips context errors,
`call_with_context` returns on cancel.

- `AsFatalErr` returns a `FatalErr` value (Go `*FatalErr`); convert it with
  `.into()` for an `Error`. When `err` already holds a `FatalErr`, that
  one is returned as a copy (Go returns the same pointer).
- `NoRestartErr(err)` takes `Option<Error>` for Go's possibly-nil error.
- `ExitStatus` is an `i64` newtype; Go's constants are `EXIT_SUCCESS` ….
- `ServiceWithError` is `suture::Service + Display` with
  `error() -> Option<Error>`. `AsService` takes `Fn(Context) -> Result<(), Error>`
  (Go passes a method value), and its `Display`/`name()` is Go's
  `String()`, the pointer printed by Rust's `{:p}`.
- `SpecWithDebugLogger`/`SpecWithInfoLogger` take `Option<&Logger>` for
  Go's variadic loggers. As in Go, `SpecWithDebugLogger` ignores them and
  logs to `slogutil::logger(None)`, the discard logger.
- `infoEventHook` matches the suture `Event` enum exhaustively, so Go's
  "Unknown suture supervisor event" default branch has no Rust counterpart.
- `CallWithContext` needs a `'static + Send` function, since the thread it
  runs on outlives the call when the context ends first (as the goroutine
  does in Go).
