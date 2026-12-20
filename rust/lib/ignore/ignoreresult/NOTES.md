# ignoreresult (attnsync-ignore-ignoreresult): where it differs from Go

- `R` is a `u8` newtype; Go's constants are `NOT_IGNORED`, `IGNORED`,
  `IGNORED_DELETABLE`, `IGNORE_AND_SKIP`. `String()` is `Display`.
- `ignoreresult_foldcase.go` (Go: windows, darwin, ios) builds on macOS and
  `ignoreresult_nofoldcase.go` everywhere else, which in scope is linux.
