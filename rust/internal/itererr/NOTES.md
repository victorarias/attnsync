# itererr (attnsync-itererr): where it differs from Go

The package has no tests in Go.

- The iterators are `go::iter::Seq`/`Seq2`; Go's `errFn func() error` is any
  `FnOnce() -> Result<(), Error>`, and `Map`/`Map2` return it boxed as
  `ErrFn`. Callers destructure the database's `(Seq, ErrFn)` pair where Go
  passes the two results straight through.
- `Collect` returns `Result<Vec<T>, Error>`: the items are dropped when the
  error function fails (every caller in scope discards them on error).
- `Zip` yields `Result<T, Error>` instead of Go's `Seq2[T, error]` pair with
  a zero `T` beside the error.
- After the consumer of `Zip` stops early, a later error is not yielded;
  Go yields it anyway, which its runtime reports as a panic.
- `Map2`'s map function returns `Result<(B, C), Error>` for Go's
  `(B, C, error)`.
