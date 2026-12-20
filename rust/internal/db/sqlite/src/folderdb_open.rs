// Conversion of internal/db/sqlite/folderdb_open.go.

use std::ops::Deref;
use std::time::Duration;

use go::errors::Error;
use go::slog::Logger;
use protocol::{DeviceID, LOCAL_DEVICE_ID};

use crate::basedb::{APPLICATION_ID_FOLDER, BaseDB, open_base};
use crate::db_open::{MAX_IDLE_CONNS, MAX_OPEN_CONNS};
use crate::db_update::wrap;

pub struct FolderDB {
    base_db: BaseDB,

    pub(crate) folder_id: String,

    pub(crate) local_device_idx: i64,
    pub(crate) delete_retention: Duration,
}

impl Deref for FolderDB {
    type Target = BaseDB;
    fn deref(&self) -> &BaseDB {
        &self.base_db
    }
}

#[allow(dead_code)] // used by tests in Go, as here
pub(crate) fn open_folder_db(
    folder: &str,
    path: &str,
    delete_retention: Duration,
) -> Result<FolderDB, Error> {
    open_folder_db_with_logger(folder, path, delete_retention, None)
}

pub(crate) fn open_folder_db_with_logger(
    folder: &str,
    path: &str,
    delete_retention: Duration,
    logger: Option<&Logger>,
) -> Result<FolderDB, Error> {
    let pragmas = vec![
        "journal_mode = WAL".to_string(),
        "optimize = 0x10002".to_string(),
        "auto_vacuum = INCREMENTAL".to_string(),
        format!("application_id = {APPLICATION_ID_FOLDER}"),
    ];
    let schemas = ["sql/schema/common/*", "sql/schema/folder/*"];
    let migrations = ["sql/migrations/common/*", "sql/migrations/folder/*"];

    let base = open_base(
        path,
        *MAX_OPEN_CONNS,
        MAX_IDLE_CONNS,
        &pragmas,
        &schemas,
        &migrations,
        logger,
    )?;

    let mut fdb = FolderDB {
        folder_id: folder.to_string(),
        base_db: base,
        local_device_idx: 0,
        delete_retention,
    };

    let _ = fdb.put_kv("folderID", folder.as_bytes());

    // Touch device IDs that should always exist and have a low index
    // numbers, and will never change
    fdb.local_device_idx = fdb.device_idx_locked(LOCAL_DEVICE_ID).unwrap_or(0);
    fdb.base_db
        .tpl_input
        .insert("LocalDeviceIdx", fdb.local_device_idx.to_string());

    Ok(fdb)
}

/// Open the database with options suitable for the migration inserts. This
/// is not a safe mode of operation for normal processing, use only for bulk
/// inserts with a close afterwards.
pub(crate) fn open_folder_db_for_migration(
    folder: &str,
    path: &str,
    delete_retention: Duration,
) -> Result<FolderDB, Error> {
    let pragmas = vec![
        "journal_mode = OFF".to_string(),
        "foreign_keys = 0".to_string(),
        "synchronous = 0".to_string(),
        "locking_mode = EXCLUSIVE".to_string(),
        format!("application_id = {APPLICATION_ID_FOLDER}"),
    ];
    let schemas = ["sql/schema/common/*", "sql/schema/folder/*"];

    let base = open_base(path, 1, 1, &pragmas, &schemas, &[], None)?;

    let mut fdb = FolderDB {
        folder_id: folder.to_string(),
        base_db: base,
        local_device_idx: 0,
        delete_retention,
    };

    // Touch device IDs that should always exist and have a low index
    // numbers, and will never change
    fdb.local_device_idx = fdb.device_idx_locked(LOCAL_DEVICE_ID).unwrap_or(0);
    fdb.base_db
        .tpl_input
        .insert("LocalDeviceIdx", fdb.local_device_idx.to_string());

    Ok(fdb)
}

impl FolderDB {
    pub(crate) fn device_idx_locked(&self, device_id: DeviceID) -> Result<i64, Error> {
        let dev_str = device_id.to_string();
        self.stmt(
            "
		INSERT INTO devices(device_id)
		VALUES (?)
		ON CONFLICT(device_id) DO UPDATE
			SET device_id = excluded.device_id
		RETURNING idx
	",
        )
        .get([dev_str])
        .map_err(|err| wrap!(err))
    }
}
