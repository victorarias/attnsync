# db (attnsync-db): where it differs from Go

Converted from `internal/db`.

## Differences

- The `DB` and `KV` interfaces are traits with snake_case methods.
  `(value, ok, err)` returns are `Result<Option<T>, Error>`. Iterators are
  `(go::iter::Seq<T>, ErrFn)` pairs, as `itererr` uses.
- `DB::service` returns `Arc<dyn DBService>`; `start_maintenance` returns
  a `Receiver<Result<(), Error>>` (Go's `<-chan error`, nil being
  `Ok(())`).
- `UpdateOption` is a boxed `Fn(&mut UpdateOptions)`.
- `ERR_NO_ROWS` lives here: it stands in for `database/sql.ErrNoRows`,
  which `typed.go` tests for and the sqlite crate returns.
- `Typed` derives `Clone` (Go passes `*Typed`); its getters return
  `Option` for a missing key.
- `Counts::String` is `Display`.

## Tests

- `typed_test.go` is in package `db_test` and opens a sqlite database, so
  it is the integration test `tests/typed_test.rs`; its parallel subtests
  run as scoped threads.
