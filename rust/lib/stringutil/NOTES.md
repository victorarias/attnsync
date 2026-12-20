# stringutil (attnsync-stringutil): where it differs from Go

- `UniqueTrimmedStrings` takes any `&[impl AsRef<str>]` and returns an
  empty `Vec` for empty input (Go returns an empty non-nil slice for a nil
  one too, so only the type differs).
- `NiceDurationString` takes a `std::time::Duration`, which cannot be
  negative; Go's negative durations never reach it in scope (it formats a
  retry delay). Rounding is Go's `Duration.Round`, written out in `round`.
- The Go test table case `{nil, nil}` is an empty input here.
