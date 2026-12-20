// Conversion of internal/db/sqlite/db_prepared.go.

use std::ops::Deref;

use go::errors::Error;
use rusqlite::CachedStatement;

use crate::db_update::wrap;
use crate::sqldb::{Conn, Tx};

/// A transaction that prepares each query once. The statements live in the
/// connection's statement cache, so they outlive the transaction there (Go
/// closes them at commit or rollback).
pub(crate) struct TxPreparedStmts {
    pub(crate) tx: Tx<Conn>,
}

impl TxPreparedStmts {
    pub(crate) fn preparex(&self, query: &str) -> Result<CachedStatement<'_>, Error> {
        self.tx.prepare_cached(query).map_err(|err| wrap!(err))
    }

    pub(crate) fn commit(self) -> Result<(), Error> {
        self.tx.commit()
    }
}

impl Deref for TxPreparedStmts {
    type Target = Tx<Conn>;
    fn deref(&self) -> &Tx<Conn> {
        &self.tx
    }
}
