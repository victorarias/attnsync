// Conversion of internal/db/sqlite/folderdb_counts.go.

use db::Counts;
use go::errors::Error;
use protocol::{
    DeviceID, FILE_INFO_TYPE_DIRECTORY, FILE_INFO_TYPE_FILE, FILE_INFO_TYPE_SYMLINK, FileInfoType,
    FlagLocal, LOCAL_DEVICE_ID,
};
use rusqlite::Row;

use crate::db_update::wrap;
use crate::folderdb_open::FolderDB;
use crate::sqldb::FromRow;

#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct CountsRow {
    pub(crate) r#type: FileInfoType,
    pub(crate) count: i64,
    pub(crate) size: i64,
    pub(crate) deleted: bool,
    pub(crate) local_flags: FlagLocal,
}

impl FromRow for CountsRow {
    fn from_row(row: &Row<'_>) -> rusqlite::Result<Self> {
        Ok(CountsRow {
            r#type: FileInfoType(row.get::<_, i64>("type")? as i32),
            count: row.get("count")?,
            size: row.get("size")?,
            deleted: row.get("deleted")?,
            local_flags: FlagLocal(row.get::<_, i64>("local_flags")? as u32),
        })
    }
}

impl FolderDB {
    pub(crate) fn count_local(&self, device: DeviceID) -> Result<Counts, Error> {
        let res: Vec<CountsRow> = self
            .stmt(
                "
		SELECT s.type, s.count, s.size, s.local_flags, s.deleted FROM counts s
		INNER JOIN devices d ON d.idx = s.device_idx
		WHERE d.device_id = ? AND s.local_flags & {{.FlagLocalIgnored}} = 0
	",
            )
            .select([device.to_string()])
            .map_err(|err| wrap!(err))?;
        Ok(summarize_counts(&res))
    }

    pub(crate) fn count_need(&self, device: DeviceID) -> Result<Counts, Error> {
        if device == LOCAL_DEVICE_ID {
            return self.need_size_local();
        }
        self.need_size_remote(device)
    }

    pub(crate) fn count_global(&self) -> Result<Counts, Error> {
        let res: Vec<CountsRow> = self
            .stmt(
                "
		SELECT s.type, s.count, s.size, s.local_flags, s.deleted FROM counts s
		WHERE s.local_flags & {{.FlagLocalGlobal}} != 0 AND s.local_flags & {{.LocalInvalidFlags}} = 0
	",
            )
            .select([])
            .map_err(|err| wrap!(err))?;
        Ok(summarize_counts(&res))
    }

    pub(crate) fn count_receive_only_changed(&self) -> Result<Counts, Error> {
        let res: Vec<CountsRow> = self
            .stmt(
                "
		SELECT s.type, s.count, s.size, s.local_flags, s.deleted FROM counts s
		WHERE local_flags & {{.FlagLocalReceiveOnly}} != 0
	",
            )
            .select([])
            .map_err(|err| wrap!(err))?;
        Ok(summarize_counts(&res))
    }

    fn need_size_local(&self) -> Result<Counts, Error> {
        // The need size for the local device is the sum of entries with the
        // need bit set.
        let res: Vec<CountsRow> = self
            .stmt(
                "
		SELECT s.type, s.count, s.size, s.local_flags, s.deleted FROM counts s
		WHERE s.local_flags & {{.FlagLocalNeeded}} != 0
	",
            )
            .select([])
            .map_err(|err| wrap!(err))?;
        Ok(summarize_counts(&res))
    }

    fn need_size_remote(&self, device: DeviceID) -> Result<Counts, Error> {
        // See neededGlobalFilesRemote for commentary as that is the same query without summing
        let res: Vec<CountsRow> = self
            .stmt(
                "
		SELECT g.type, count(*) as count, sum(g.size) as size, g.local_flags, g.deleted FROM files g
		WHERE g.local_flags & {{.FlagLocalGlobal}} != 0 AND NOT g.deleted AND g.local_flags & {{.LocalInvalidFlags}} = 0 AND NOT EXISTS (
			SELECT 1 FROM FILES f
			INNER JOIN devices d ON d.idx = f.device_idx
			WHERE f.name_idx = g.name_idx AND f.version_idx = g.version_idx AND d.device_id = ?
		)
		GROUP BY g.type, g.local_flags, g.deleted

		UNION ALL

		SELECT g.type, count(*) as count, sum(g.size) as size, g.local_flags, g.deleted FROM files g
		WHERE g.local_flags & {{.FlagLocalGlobal}} != 0 AND g.deleted AND g.local_flags & {{.LocalInvalidFlags}} = 0 AND EXISTS (
			SELECT 1 FROM FILES f
			INNER JOIN devices d ON d.idx = f.device_idx
			WHERE f.name_idx = g.name_idx AND d.device_id = ? AND NOT f.deleted AND f.local_flags & {{.LocalInvalidFlags}} = 0
		)
		GROUP BY g.type, g.local_flags, g.deleted
	",
            )
            .select([device.to_string(), device.to_string()])
            .map_err(|err| wrap!(err))?;

        Ok(summarize_counts(&res))
    }
}

pub(crate) fn summarize_counts(res: &[CountsRow]) -> Counts {
    let mut c = Counts {
        device_id: LOCAL_DEVICE_ID,
        ..Default::default()
    };
    for r in res {
        if r.deleted {
            c.deleted += r.count;
        } else if r.r#type == FILE_INFO_TYPE_FILE {
            c.files += r.count;
            c.bytes += r.size;
        } else if r.r#type == FILE_INFO_TYPE_DIRECTORY {
            c.directories += r.count;
            c.bytes += r.size;
        } else if r.r#type == FILE_INFO_TYPE_SYMLINK {
            c.symlinks += r.count;
            c.bytes += r.size;
        }
    }
    c
}
