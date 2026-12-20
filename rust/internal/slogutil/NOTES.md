# slogutil (attnsync-slogutil): where it differs from Go

All files are converted; the one test (`TestFormattingHandler`) passes.

- **Package from the source file, not the function.** Go's handler reads the
  caller's function name from the record's PC (`funcNameToPkg`) to find the
  package and type. A Rust record carries only a `std::panic::Location`
  (see `go/NOTES.md`), so `file_to_pkg` takes the crate directory holding
  the caller's file, after its last `lib/` or `internal/` and before
  `src/` (`lib/model/src/folder.rs` is `model`,
  `internal/db/sqlite/src/db.rs` is `db/sqlite`). Package names match Go's
  for every converted package except `src/mocks/` modules, which log as
  their crate (Go: `events/mocks`). There is no type name, so the debug-level
  `log.type` attribute is never written; `log.src.file` and `log.src.line`
  are.
- `register_package`, `new_adapter`, `Adapter::debugln`/`debugf` find
  their caller through `#[track_caller]` instead of counting stack frames.
  A package-level `var l = slogutil.NewAdapter(…)` becomes a
  `LazyLock<Adapter>`, so the package's description is registered on first
  use rather than at program start (`package_descrs` lists only packages
  that have logged through their adapter).
- `Logger(loggers ...*slog.Logger)` is `logger(Option<&Logger>)`;
  `Adapter(logger)` is `adapter(Option<&Logger>)`.
- `Debugln(vals ...any)` is `debugln(&[&dyn Display])` (operands joined
  by one space, then trimmed, as `fmt.Sprintln` + `TrimSpace`);
  `Debugf(format, vals...)` is `debugf(format_args!(…))`, which formats
  only when debug is enabled. Values print with their Rust `Display`.
- `Error(err any)` takes an `ErrorArg`: `Error`, `&Error`,
  `Option<Error>`, `Option<&Error>` or `&Option<Error>`; `None` gives the
  empty attribute as Go's nil does. `Map` returns `Vec<Attr>` (Go `[]any`).
- `Expensive` takes `Fn() -> slog::Value` (Go `func() any`) and converts
  into a `Value` that resolves when the record is handled.
- `LineRecorder` is public (Go's `lineRecorder` is unexported) because the
  exported `GLOBAL_RECORDER`/`ERROR_RECORDER` statics have its type.
  `Since` returns a copy of the lines.
- The global formatter's mutable fields sit behind locks: `set_line_format`
  writes under a lock where Go assigns the struct field unsynchronized.
- `Line::write_to` takes `&mut dyn std::io::Write` and returns the byte
  count as `i64`. `Line::marshal_json` returns a `String`, with Go's key
  order and `encoding/json` HTML escaping.
- `FormattingHandler::with_group("")` returns an equal new handler (Go
  returns the same one); `Logger::with_group` never calls it with "".
