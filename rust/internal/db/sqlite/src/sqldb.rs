//! Stand-in for the parts of Go's `database/sql` and `jmoiron/sqlx` this
//! package uses, over rusqlite: a connection pool with Go's open and idle
//! limits, dedicated connections, transactions, cached statements and
//! scanning rows into structs. Not a conversion of a Go file; see NOTES.md.

use std::fmt;
use std::ops::Deref;
use std::sync::{Arc, LazyLock};

use go::errors::{self, Error, ErrorValue};
use parking_lot::{Condvar, Mutex};
use rusqlite::types::{ToSqlOutput, ValueRef};
use rusqlite::{Connection, Params, Row, Statement, ToSql};

use crate::db_open_cgo::open_conn;

/// Go's `sql.ErrConnDone`/closed-database error text.
pub(crate) static ERR_DB_CLOSED: LazyLock<Error> =
    LazyLock::new(|| errors::new("sql: database is closed"));

/// A rusqlite error as a Go error. Its text is SQLite's message, as the Go
/// driver's errors print.
pub(crate) struct SqlError(pub(crate) rusqlite::Error);

impl fmt::Display for SqlError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.0, f)
    }
}

impl ErrorValue for SqlError {}

/// Converts a rusqlite error; no rows becomes `db::ERR_NO_ROWS` (Go's
/// `sql.ErrNoRows`).
pub(crate) fn sql_err(e: rusqlite::Error) -> Error {
    match e {
        rusqlite::Error::QueryReturnedNoRows => db::ERR_NO_ROWS.clone(),
        e => Error::from_value(SqlError(e)),
    }
}

/// Anything `wrap!` accepts as an error.
pub(crate) trait IntoError {
    fn into_error(self) -> Error;
}

impl IntoError for Error {
    fn into_error(self) -> Error {
        self
    }
}

impl IntoError for rusqlite::Error {
    fn into_error(self) -> Error {
        sql_err(self)
    }
}

impl IntoError for prost::DecodeError {
    fn into_error(self) -> Error {
        errors::new(format!("proto: {self}"))
    }
}

/// Go's `*sqlx.DB`: a pool of connections to one database file. Cloning
/// shares the pool.
#[derive(Clone)]
pub(crate) struct SqlDB(Arc<PoolInner>);

struct PoolInner {
    path: String,
    max_open: usize,
    max_idle: usize,
    state: Mutex<PoolState>,
    cond: Condvar,
}

struct PoolState {
    idle: Vec<Connection>,
    open: usize,
    closed: bool,
}

impl SqlDB {
    /// Go's `sql.Open` plus `SetMaxOpenConns` and `SetMaxIdleConns`. No
    /// connection is made until one is needed.
    pub(crate) fn open(path: &str, max_open_conns: usize, max_idle_conns: usize) -> SqlDB {
        SqlDB(Arc::new(PoolInner {
            path: path.to_string(),
            max_open: max_open_conns,
            max_idle: max_idle_conns,
            state: Mutex::new(PoolState {
                idle: Vec::new(),
                open: 0,
                closed: false,
            }),
            cond: Condvar::new(),
        }))
    }

    /// Go's `db.Conn(ctx)`: a connection for the caller alone, returned to
    /// the pool when dropped. Waits while all connections are in use.
    pub(crate) fn conn(&self) -> Result<Conn, Error> {
        let p = &self.0;
        let mut st = p.state.lock();
        loop {
            if st.closed {
                return Err(ERR_DB_CLOSED.clone());
            }
            if let Some(c) = st.idle.pop() {
                return Ok(Conn {
                    db: self.clone(),
                    conn: Some(c),
                });
            }
            if st.open < p.max_open {
                st.open += 1;
                drop(st);
                return match open_conn(&p.path) {
                    Ok(c) => Ok(Conn {
                        db: self.clone(),
                        conn: Some(c),
                    }),
                    Err(err) => {
                        p.state.lock().open -= 1;
                        p.cond.notify_one();
                        Err(err)
                    }
                };
            }
            p.cond.wait(&mut st);
        }
    }

    fn put(&self, c: Connection) {
        let p = &self.0;
        let mut st = p.state.lock();
        if st.closed || st.idle.len() >= p.max_idle {
            st.open -= 1;
            drop(st);
            drop(c);
        } else {
            st.idle.push(c);
            drop(st);
        }
        p.cond.notify_one();
    }

    /// Go's `db.Close()`: closes the idle connections; connections in use
    /// close when they are returned.
    pub(crate) fn close(&self) -> Result<(), Error> {
        let p = &self.0;
        let idle = {
            let mut st = p.state.lock();
            st.closed = true;
            let idle = std::mem::take(&mut st.idle);
            st.open -= idle.len();
            idle
        };
        p.cond.notify_all();
        let mut first = None;
        for c in idle {
            if let Err((_, e)) = c.close()
                && first.is_none()
            {
                first = Some(sql_err(e));
            }
        }
        match first {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }

    /// Go's `db.Beginx()`: a transaction on a pooled connection.
    pub(crate) fn begin(&self) -> Result<Tx<Conn>, Error> {
        Tx::begin(self.conn()?)
    }

    /// Go's `db.Exec(query, args...)`.
    pub(crate) fn exec(&self, query: &str, params: impl Params) -> Result<usize, Error> {
        let conn = self.conn()?;
        let mut st = conn.prepare(query).map_err(sql_err)?;
        exec_stmt(&conn, &mut st, params).map_err(sql_err)
    }

    /// Go's `db.Get(&dest, query, args...)`.
    pub(crate) fn get<T: FromRow>(&self, query: &str, params: impl Params) -> Result<T, Error> {
        let conn = self.conn()?;
        let mut st = conn.prepare(query).map_err(sql_err)?;
        get_stmt(&mut st, params)
    }

    /// Go's `db.Queryx(query, args...)`, run when iterated.
    pub(crate) fn queryx(&self, query: &str, params: Vec<Box<dyn ToSql>>) -> Query {
        Query {
            db: self.clone(),
            query: Arc::from(query),
            params,
            cached: false,
        }
    }

    /// A statement for the query, prepared (and cached) on whichever
    /// connection runs it.
    pub(crate) fn stmt(&self, query: Arc<str>) -> Stmt {
        Stmt {
            db: self.clone(),
            query,
        }
    }
}

/// A connection taken from the pool (Go's `*sql.Conn`); dropping it is
/// Go's `conn.Close()`, which returns it to the pool.
pub(crate) struct Conn {
    db: SqlDB,
    conn: Option<Connection>,
}

impl Deref for Conn {
    type Target = Connection;
    fn deref(&self) -> &Connection {
        self.conn.as_ref().unwrap()
    }
}

impl Drop for Conn {
    fn drop(&mut self) {
        if let Some(c) = self.conn.take() {
            self.db.put(c);
        }
    }
}

/// A transaction, begun with `BEGIN IMMEDIATE` (the driver's
/// `_txlock=immediate`), on a pooled connection or a borrowed one.
/// Dropping it without commit rolls it back.
pub(crate) struct Tx<C: Deref<Target = Connection>> {
    conn: C,
}

impl<C: Deref<Target = Connection>> Tx<C> {
    pub(crate) fn begin(conn: C) -> Result<Tx<C>, Error> {
        conn.execute_batch("BEGIN IMMEDIATE").map_err(sql_err)?;
        Ok(Tx { conn })
    }

    pub(crate) fn commit(self) -> Result<(), Error> {
        self.conn.execute_batch("COMMIT").map_err(sql_err)
    }

    /// Go's `tx.Exec(query, args...)`.
    pub(crate) fn exec(&self, query: &str, params: impl Params) -> Result<usize, Error> {
        let mut st = self.conn.prepare(query).map_err(sql_err)?;
        exec_stmt(&self.conn, &mut st, params).map_err(sql_err)
    }

    /// Go's `tx.Get(&dest, query, args...)`.
    pub(crate) fn get<T: FromRow>(&self, query: &str, params: impl Params) -> Result<T, Error> {
        let mut st = self.conn.prepare(query).map_err(sql_err)?;
        get_stmt(&mut st, params)
    }
}

impl<C: Deref<Target = Connection>> Deref for Tx<C> {
    type Target = Connection;
    fn deref(&self) -> &Connection {
        &self.conn
    }
}

impl<C: Deref<Target = Connection>> Drop for Tx<C> {
    fn drop(&mut self) {
        if !self.conn.is_autocommit() {
            let _ = self.conn.execute_batch("ROLLBACK");
        }
    }
}

/// Go's `*sqlx.Stmt` from `baseDB.stmt`: the query is prepared once per
/// connection and kept in that connection's statement cache.
pub(crate) struct Stmt {
    db: SqlDB,
    query: Arc<str>,
}

impl Stmt {
    pub(crate) fn exec(&self, params: impl Params) -> Result<usize, Error> {
        let conn = self.db.conn()?;
        let mut st = conn.prepare_cached(&self.query).map_err(sql_err)?;
        exec_stmt(&conn, &mut st, params).map_err(sql_err)
    }

    pub(crate) fn get<T: FromRow>(&self, params: impl Params) -> Result<T, Error> {
        let conn = self.db.conn()?;
        let mut st = conn.prepare_cached(&self.query).map_err(sql_err)?;
        get_stmt(&mut st, params)
    }

    pub(crate) fn select<T: FromRow>(&self, params: impl Params) -> Result<Vec<T>, Error> {
        let conn = self.db.conn()?;
        let mut st = conn.prepare_cached(&self.query).map_err(sql_err)?;
        select_stmt(&mut st, params)
    }

    /// Go's `stmt.Queryx(args...)`; the query runs when iterated (see
    /// `iter_structs`).
    pub(crate) fn queryx(&self, params: Vec<Box<dyn ToSql>>) -> Query {
        Query {
            db: self.db.clone(),
            query: self.query.clone(),
            params,
            cached: true,
        }
    }
}

/// A query to run when its rows are iterated.
pub(crate) struct Query {
    db: SqlDB,
    query: Arc<str>,
    params: Vec<Box<dyn ToSql>>,
    cached: bool,
}

impl Query {
    /// Runs the query on a pooled connection, calling `f` for each row
    /// until it returns false. The connection is held for the duration.
    pub(crate) fn for_each(
        &self,
        f: &mut dyn FnMut(&Row<'_>) -> Result<bool, Error>,
    ) -> Result<(), Error> {
        let conn = self.db.conn()?;
        let mut cached;
        let mut plain;
        let st: &mut Statement<'_> = if self.cached {
            cached = conn.prepare_cached(&self.query).map_err(sql_err)?;
            &mut cached
        } else {
            plain = conn.prepare(&self.query).map_err(sql_err)?;
            &mut plain
        };
        let mut rows = st
            .query(rusqlite::params_from_iter(self.params.iter()))
            .map_err(sql_err)?;
        while let Some(row) = rows.next().map_err(sql_err)? {
            if !f(row)? {
                break;
            }
        }
        Ok(())
    }
}

/// Executes a statement as the Go driver does: one step, where a returned
/// row (from a PRAGMA) is not an error. Returns the rows changed.
pub(crate) fn exec_stmt(
    conn: &Connection,
    st: &mut Statement<'_>,
    params: impl Params,
) -> rusqlite::Result<usize> {
    let mut rows = st.query(params)?;
    rows.next()?;
    drop(rows);
    Ok(conn.changes() as usize)
}

/// sqlx's `Get`: the first row, or `ERR_NO_ROWS`.
pub(crate) fn get_stmt<T: FromRow>(
    st: &mut Statement<'_>,
    params: impl Params,
) -> Result<T, Error> {
    let mut rows = st.query(params).map_err(sql_err)?;
    match rows.next().map_err(sql_err)? {
        Some(row) => T::from_row(row).map_err(sql_err),
        None => Err(db::ERR_NO_ROWS.clone()),
    }
}

/// sqlx's `Select`: all rows.
pub(crate) fn select_stmt<T: FromRow>(
    st: &mut Statement<'_>,
    params: impl Params,
) -> Result<Vec<T>, Error> {
    let mut rows = st.query(params).map_err(sql_err)?;
    let mut res = Vec::new();
    while let Some(row) = rows.next().map_err(sql_err)? {
        res.push(T::from_row(row).map_err(sql_err)?);
    }
    Ok(res)
}

/// sqlx's struct and scalar scanning: a value read from a row, struct
/// fields by (lower case) column name, scalars from the first column.
pub(crate) trait FromRow: Sized {
    fn from_row(row: &Row<'_>) -> rusqlite::Result<Self>;
}

macro_rules! scalar_from_row {
    ($($t:ty),*) => {
        $(impl FromRow for $t {
            fn from_row(row: &Row<'_>) -> rusqlite::Result<Self> {
                row.get(0)
            }
        })*
    };
}

scalar_from_row!(i64, bool, String, Vec<u8>, Option<String>, Option<i64>);

impl FromRow for (i64, i64) {
    fn from_row(row: &Row<'_>) -> rusqlite::Result<Self> {
        Ok((row.get(0)?, row.get(1)?))
    }
}

/// Owned query arguments for `queryx`: `args![a, b]`.
macro_rules! args {
    ($($a:expr),* $(,)?) => {
        ::std::vec![$(::std::boxed::Box::new($a) as ::std::boxed::Box<dyn ::rusqlite::ToSql>),*]
    };
}
pub(crate) use args;

/// Text bound as the bytes given, which need not be UTF-8: Go binds its
/// strings, which are bytes, as TEXT.
pub(crate) struct TextBytes(pub(crate) Vec<u8>);

impl ToSql for TextBytes {
    fn to_sql(&self) -> rusqlite::Result<ToSqlOutput<'_>> {
        Ok(ToSqlOutput::Borrowed(ValueRef::Text(&self.0)))
    }
}
