// Conversion of internal/db/sqlite/db_kv.go.

use std::cell::RefCell;
use std::rc::Rc;

use db::{ErrFn, KV, KeyValue};
use go::errors::Error;
use go::iter::Seq;

use crate::basedb::BaseDB;
use crate::db_open::DB;
use crate::db_update::wrap;
use crate::folderdb_open::FolderDB;
use crate::sqldb::{TextBytes, args, sql_err};
use crate::util::prefix_end;

impl BaseDB {
    pub(crate) fn get_kv(&self, key: &str) -> Result<Vec<u8>, Error> {
        self.stmt(
            "
		SELECT value FROM kv
		WHERE key = ?
	",
        )
        .get([key])
        .map_err(|err| wrap!(err))
    }

    pub(crate) fn put_kv(&self, key: &str, val: &[u8]) -> Result<(), Error> {
        let _update = self.update_lock.lock();
        self.stmt(
            "
		INSERT OR REPLACE INTO kv (key, value)
		VALUES (?, ?)
	",
        )
        .exec(rusqlite::params![key, val])
        .map(|_| ())
        .map_err(|err| wrap!(err))
    }

    pub(crate) fn delete_kv(&self, key: &str) -> Result<(), Error> {
        let _update = self.update_lock.lock();
        self.stmt(
            "
		DELETE FROM kv WHERE key = ?
	",
        )
        .exec([key])
        .map(|_| ())
        .map_err(|err| wrap!(err))
    }

    pub(crate) fn prefix_kv(&self, prefix: &str) -> (Seq<'static, KeyValue>, ErrFn<'static>) {
        let rows = if prefix.is_empty() {
            self.stmt("SELECT key, value FROM kv").queryx(args![])
        } else {
            let end = prefix_end(prefix);
            self.stmt(
                "
			SELECT key, value FROM kv
			WHERE key >= ? AND key < ?
		",
            )
            .queryx(args![prefix.to_string(), TextBytes(end)])
        };

        let err: Rc<RefCell<Option<Error>>> = Rc::new(RefCell::new(None));
        let seq_err = err.clone();
        (
            Box::new(move |yield_: &mut dyn FnMut(KeyValue) -> bool| {
                let res = rows.for_each(&mut |row| {
                    let key: String = row.get(0).map_err(sql_err)?;
                    let val: Vec<u8> = row.get(1).map_err(sql_err)?;
                    Ok(yield_(KeyValue { key, value: val }))
                });
                if let Err(e) = res {
                    *seq_err.borrow_mut() = Some(e);
                }
            }),
            Box::new(move || match err.borrow_mut().take() {
                Some(e) => Err(e),
                None => Ok(()),
            }),
        )
    }
}

impl KV for DB {
    fn get_kv(&self, key: &str) -> Result<Vec<u8>, Error> {
        BaseDB::get_kv(self, key)
    }
    fn put_kv(&self, key: &str, val: &[u8]) -> Result<(), Error> {
        BaseDB::put_kv(self, key, val)
    }
    fn delete_kv(&self, key: &str) -> Result<(), Error> {
        BaseDB::delete_kv(self, key)
    }
    fn prefix_kv(&self, prefix: &str) -> (Seq<'_, KeyValue>, ErrFn<'_>) {
        BaseDB::prefix_kv(self, prefix)
    }
}

impl KV for FolderDB {
    fn get_kv(&self, key: &str) -> Result<Vec<u8>, Error> {
        BaseDB::get_kv(self, key)
    }
    fn put_kv(&self, key: &str, val: &[u8]) -> Result<(), Error> {
        BaseDB::put_kv(self, key, val)
    }
    fn delete_kv(&self, key: &str) -> Result<(), Error> {
        BaseDB::delete_kv(self, key)
    }
    fn prefix_kv(&self, prefix: &str) -> (Seq<'_, KeyValue>, ErrFn<'_>) {
        BaseDB::prefix_kv(self, prefix)
    }
}
