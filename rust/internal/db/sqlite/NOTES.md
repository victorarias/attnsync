# sqlite (attnsync-db-sqlite): where it differs from Go

Converted from `internal/db/sqlite` on rusqlite 0.42 with the `bundled`
feature (SQLite 3.54.1, built with `SQLITE_ENABLE_DBSTAT_VTAB`). The SQL
schema and migration scripts are not copied: `build.rs` embeds every file
under `internal/db/sqlite/sql` with `include_str!`, replacing Go's
`embed.FS`. The SQL statements in the code are Go's text, unchanged.

## Not converted

- `db_open_nocgo.go` (the modernc.org driver) and its `build.AddTag`:
  rusqlite is the only driver.
- `fileToUriPath` and the `file:` URI: rusqlite opens the plain path with
  `SQLITE_OPEN_READ_WRITE | CREATE | FULL_MUTEX`, so no URI escaping or
  Windows drive fixups are needed (`TestOpenSpecialName` covers `#`, `?`
  and `&` in paths).
- `db_bench_test.go`: the `Benchmark*` functions and the two
  `LONG_TEST`-gated `TestBenchmark*` size reports.
- The `cleanup()` hook in `iterStructs`: no type in the package has one.

## Differences

- `database/sql` + `sqlx` are replaced by `sqldb.rs`, a small pool with
  the same limits (`max_open` blocks further callers, at most `max_idle`
  connections are kept) and `Tx` (`BEGIN IMMEDIATE`, Go's
  `_txlock=immediate`; rolls back on drop unless committed). Each new
  connection gets the driver's settings in mattn's order: `busy_timeout =
  5000`, `foreign_keys = 1`, `locking_mode = NORMAL`,
  `recursive_triggers = 1`, `synchronous = 1`, then the connect hook's
  `temp_store = MEMORY`. The `pragmas` passed to `open_base` run once
  through the pool, as Go's `sqlDB.Exec` does.
- Prepared statements: Go keeps a map of `sqlx.Stmt`; Rust keeps the map
  of expanded SQL text and prepares through rusqlite's per-connection
  statement cache, sized 256 (the package has 55 distinct statement texts).
- Template expansion supports only `{{.Name}}` actions, the only kind in
  the SQL; a missing key expands to `<no value>` as `text/template` does.
- Iterators are lazy and hold one pooled connection until finished, as Go's
  `rows` do. They are `go::iter::Seq<'static, T>` with an `ErrFn`, and are
  not `Send` (`itererr` uses `Rc`).
- `(value, ok, err)` returns are `Result<Option<T>, Error>`.
- `Option` is `DBOption` (a boxed `Fn(&mut OpenSettings)`): the options
  set the logger and delete retention before the `DB` exists, as `DB` is
  built with `Arc::new_cyclic` so `DB::service` can hand the service an
  `Arc<DB>`. `open` and `open_for_migration` return `Arc<DB>`.
- `wrap!` takes the prefix from the Rust function name with underscores
  removed and lower-cased, so `get_folder_db` gives `getfolderdb` as Go's
  `getFolderDB` does. Inside a closure it names the enclosing function where
  Go says `func1`.
- Error texts from SQLite come through rusqlite and differ in wording from
  mattn's. "No rows" is `db::ERR_NO_ROWS` (database/sql's `ErrNoRows`
  text), compared with `errors::is`.
- `slices_sort.rs` ports Go's `slices.SortFunc` (pdqsort). The global
  version is chosen by sorting with a comparison that is not a total order
  (concurrent version vectors); the same algorithm keeps the same winner
  as Go on the same rows.
- Go's package `init()` (registering the log package) is `debug::init`,
  run once by `open` and `open_for_migration`.
- `Service::serve` computes the first wait in signed nanoseconds, since
  `std::time::Duration` cannot go negative.

## Tests

- Go's `t.Parallel` subtests run as scoped threads within one test.
- `TestErrorWrap`'s nil case is dropped: `wrap!` is only called on an
  error.
- `genFile` needs `internal/timeutil.StrictlyMonotonicNanos`, which has no
  crate; the test module has a copy (an atomic compare-and-swap of
  max(now, previous+1)).
- `TestMtimePairs` logs a mismatch without failing, as Go does.
- `db_real_index_test.rs` is new and runs only with `ATTNSYNC_REAL_INDEX`
  set to a copy of an index directory written by the Go engine; it prints
  the folders, per-device sequences, index IDs, local and need counts, a
  walk of every file, global counts and sampled files with versions and
  block hashes (to `ATTNSYNC_REAL_INDEX_OUT` if set). Run against a copy of
  the attn notebook index (schema 6), its output matched byte for byte the
  same summary printed by the Go package from another copy.
