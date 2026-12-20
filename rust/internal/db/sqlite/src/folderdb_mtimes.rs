// Conversion of internal/db/sqlite/folderdb_mtimes.go.

use go::errors::Error;
use go::time::Time;
use rusqlite::params;

use crate::db_update::wrap;
use crate::folderdb_open::FolderDB;

impl FolderDB {
    pub(crate) fn get_mtime(&self, name: &str) -> (Time, Time) {
        let res = self
            .stmt(
                "
		SELECT m.ondisk, m.virtual FROM mtimes m
		WHERE m.name = ?
	",
            )
            .get::<(i64, i64)>([name]);
        match res {
            Err(_) => (Time::default(), Time::default()),
            Ok((ondisk, virtual_)) => (go::time::unix(0, ondisk), go::time::unix(0, virtual_)),
        }
    }

    pub(crate) fn put_mtime(&self, name: &str, ondisk: Time, virtual_: Time) -> Result<(), Error> {
        let _update = self.update_lock.lock();
        self.stmt(
            "
		INSERT OR REPLACE INTO mtimes (name, ondisk, virtual)
		VALUES (?, ?, ?)
	",
        )
        .exec(params![name, ondisk.unix_nano(), virtual_.unix_nano()])
        .map(|_| ())
        .map_err(|err| wrap!(err))
    }

    pub(crate) fn delete_mtime(&self, name: &str) -> Result<(), Error> {
        let _update = self.update_lock.lock();
        self.stmt(
            "
		DELETE FROM mtimes
		WHERE name = ?
	",
        )
        .exec([name])
        .map(|_| ())
        .map_err(|err| wrap!(err))
    }
}
