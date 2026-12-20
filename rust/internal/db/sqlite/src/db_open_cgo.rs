// Conversion of internal/db/sqlite/db_open_cgo.go: how each connection is
// opened and set up. Go registers a mattn/go-sqlite3 driver with the DSN
// options `_fk=true&_rt=true&_sync=1&_txlock=immediate` and a connect hook;
// here every new pooled connection runs the same pragmas, in the order the
// Go driver runs them (busy timeout first, its default of 5000 ms). The
// `_txlock=immediate` option is `Tx::begin`'s `BEGIN IMMEDIATE`.

use go::errors::Error;
use rusqlite::{Connection, OpenFlags};

use crate::sqldb::sql_err;

/// Each connection keeps its prepared statements. The package has 55
/// statement texts plus a few LIMIT/OFFSET variants, so this is a tripwire
/// far past what a connection uses, as Go keeps every statement prepared.
const STATEMENT_CACHE_CAPACITY: usize = 256;

const CONNECTION_PRAGMAS: &[&str] = &[
    "PRAGMA busy_timeout = 5000;",    // the driver's default _busy_timeout
    "PRAGMA foreign_keys = 1;",       // _fk=true
    "PRAGMA locking_mode = NORMAL;",  // the driver always sets it
    "PRAGMA recursive_triggers = 1;", // _rt=true
    "PRAGMA synchronous = 1;",        // _sync=1
    "PRAGMA temp_store=MEMORY",       // the connect hook
];

pub(crate) fn open_conn(path: &str) -> Result<Connection, Error> {
    let conn = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_WRITE
            | OpenFlags::SQLITE_OPEN_CREATE
            | OpenFlags::SQLITE_OPEN_FULL_MUTEX,
    )
    .map_err(sql_err)?;
    conn.set_prepared_statement_cache_capacity(STATEMENT_CACHE_CAPACITY);
    for pragma in CONNECTION_PRAGMAS {
        conn.execute_batch(pragma).map_err(sql_err)?;
    }
    Ok(conn)
}
