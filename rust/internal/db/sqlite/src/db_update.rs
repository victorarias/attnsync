// Conversion of internal/db/sqlite/db_update.go.

use go::errors::Error;

use crate::db_folderdb::ERR_NO_SUCH_FOLDER;
use crate::db_open::DB;

impl DB {
    pub(crate) fn drop_folder(&self, folder: &str) -> Result<(), Error> {
        let mut folder_dbs = self.folder_dbs.write();
        let _update = self.update_lock.lock();
        let res = self
            .stmt(
                "
		DELETE FROM folders
		WHERE folder_id = ?
	",
            )
            .exec([folder]);
        if let Some(fdb) = folder_dbs.remove(folder) {
            let _ = fdb.close();
            let _ = std::fs::remove_file(&fdb.path);
            let _ = std::fs::remove_file(format!("{}-wal", fdb.path));
            let _ = std::fs::remove_file(format!("{}-shm", fdb.path));
        }
        res.map(|_| ()).map_err(|err| wrap!(err))
    }

    pub(crate) fn list_folders(&self) -> Result<Vec<String>, Error> {
        self.stmt(
            "
		SELECT folder_id FROM folders
		ORDER BY folder_id
	",
        )
        .select([])
        .map_err(|err| wrap!(err))
    }

    /// cleanDroppedFolders removes old database files for folders that no longer
    /// exist in the main database.
    pub(crate) fn clean_dropped_folders(&self) -> Result<(), Error> {
        // All expected folder databeses.
        let names: Vec<String> = self
            .stmt("SELECT database_name FROM folders")
            .select([])
            .map_err(|err| wrap!(err))?;

        // All folder database files on disk.
        let files = go::filepath::glob(&go::filepath::join(&[self.path_base.as_str(), "folder.*"]))
            .map_err(|err| wrap!(err))?;

        // Any files that don't match a name in the database are removed.
        for file in files {
            let base = go::filepath::base(&file);
            let in_db = names.iter().any(|name| base.starts_with(name.as_str()));
            if !in_db {
                if std::fs::remove_file(&file).is_err() {
                    slogutil::logger(Some(&self.sl)).warn(
                        "Failed to remove database file for old, dropped folder",
                        &[slogutil::file_path(base)],
                    );
                } else {
                    slogutil::logger(Some(&self.sl)).info(
                        "Cleaned out database file for old, dropped folder",
                        &[slogutil::file_path(base)],
                    );
                }
            }
        }
        Ok(())
    }

    /// startFolderDatabases loads all existing folder databases, thus causing
    /// migrations to apply.
    pub(crate) fn start_folder_databases(&self) -> Result<(), Error> {
        let ids = self.list_folders().map_err(|err| wrap!(err))?;
        for id in ids {
            if let Err(err) = self.get_folder_db(&id, false)
                && !go::errors::is(&err, &ERR_NO_SUCH_FOLDER)
            {
                return Err(wrap!(err));
            }
        }
        Ok(())
    }
}

/// The name of the function a `wrap!` is in, from the type name of an item
/// declared there.
macro_rules! function_name {
    () => {{
        fn f() {}
        fn type_name_of<T>(_: T) -> &'static str {
            ::std::any::type_name::<T>()
        }
        let name = type_name_of(f);
        &name[..name.len() - 3]
    }};
}
pub(crate) use function_name;

/// wrap returns the error wrapped with the calling function name and
/// optional extra context strings as prefix: `wrap!(err)`,
/// `wrap!(err, "context", ...)`. It takes a Go error or a rusqlite error.
macro_rules! wrap {
    ($err:expr $(,)?) => {
        $crate::db_update::wrap_error(
            $crate::db_update::function_name!(),
            $crate::sqldb::IntoError::into_error($err),
            &[],
        )
    };
    ($err:expr, $($ctx:expr),+ $(,)?) => {
        $crate::db_update::wrap_error(
            $crate::db_update::function_name!(),
            $crate::sqldb::IntoError::into_error($err),
            &[$(::std::convert::AsRef::<str>::as_ref(&$ctx)),+],
        )
    };
}
pub(crate) use wrap;

/// The function half of `wrap!`. Go names the caller by
/// `runtime.FuncForPC`, lower cased, after the last dot; here the Rust
/// path's last segment that is not a closure, without underscores, so
/// `get_folder_db` reads as Go's `getfolderdb`.
pub(crate) fn wrap_error(caller: &str, err: Error, context: &[&str]) -> Error {
    let mut name = caller;
    while let Some(stripped) = name.strip_suffix("::{{closure}}") {
        name = stripped;
    }
    let name = name.rsplit("::").next().unwrap_or("error");
    let prefix: String = name
        .chars()
        .filter(|c| *c != '_')
        .collect::<String>()
        .to_lowercase();
    let prefix = if prefix.is_empty() {
        "error".to_string()
    } else {
        prefix
    };

    if !context.is_empty() {
        let extra = context
            .iter()
            .map(|c| c.trim())
            .collect::<Vec<_>>()
            .join(", ");
        return go::errorf!(err; "{} ({}): {}", prefix, extra, err);
    }

    go::errorf!(err; "{}: {}", prefix, err)
}
