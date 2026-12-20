// Conversion of internal/db/sqlite/folderdb_global.go.

use db::{ErrFn, FileMetadata};
use go::errors::Error;
use go::iter::Seq;
use protocol::{DeviceID, FileInfo};

use crate::db_update::wrap;
use crate::folderdb_open::FolderDB;
use crate::sqldb::{TextBytes, args};
use crate::util::{IndirectFI, iter_structs, prefix_end};

impl FolderDB {
    pub(crate) fn get_global_file(&self, file: &str) -> Result<Option<FileInfo>, Error> {
        let file = osutil::normalized_filename(file);

        let res = self
            .stmt(
                "
		SELECT fi.fiprotobuf, bl.blprotobuf FROM fileinfos fi
		INNER JOIN files f on fi.sequence = f.sequence
		LEFT JOIN blocklists bl ON bl.blocklist_hash = f.blocklist_hash
		INNER JOIN file_names n ON f.name_idx = n.idx
		WHERE n.name = ? AND f.local_flags & {{.FlagLocalGlobal}} != 0
	",
            )
            .get::<IndirectFI>([file]);
        let ind = match res {
            Err(err) if go::errors::is(&err, &db::ERR_NO_ROWS) => return Ok(None),
            Err(err) => return Err(wrap!(err)),
            Ok(ind) => ind,
        };
        let fi = ind.file_info().map_err(|err| wrap!(err))?;
        Ok(Some(fi))
    }

    pub(crate) fn get_global_availability(&self, file: &str) -> Result<Vec<DeviceID>, Error> {
        let file = osutil::normalized_filename(file);

        let res = self
            .stmt(
                "
		SELECT d.device_id FROM files f
		INNER JOIN devices d ON d.idx = f.device_idx
		INNER JOIN files g ON g.version_idx = f.version_idx AND g.name_idx = f.name_idx
		INNER JOIN file_names n ON f.name_idx = n.idx
		WHERE n.name = ? AND g.local_flags & {{.FlagLocalGlobal}} != 0 AND f.device_idx != {{.LocalDeviceIdx}}
		ORDER BY d.device_id
	",
            )
            .select::<String>([file]);
        let dev_strs = match res {
            Err(err) if go::errors::is(&err, &db::ERR_NO_ROWS) => return Ok(Vec::new()),
            Err(err) => return Err(wrap!(err)),
            Ok(v) => v,
        };

        let mut devs = Vec::with_capacity(dev_strs.len());
        for s in dev_strs {
            let d = protocol::device_id_from_string(&s).map_err(|err| wrap!(err))?;
            devs.push(d);
        }

        Ok(devs)
    }

    pub(crate) fn all_global_files(&self) -> (Seq<'static, FileMetadata>, ErrFn<'static>) {
        let (it, err_fn) = iter_structs::<FileMetadata>(
            self.stmt(
                "
		SELECT f.sequence, n.name, f.type, f.modified as modnanos, f.size, f.deleted, f.local_flags as localflags FROM files f
		INNER JOIN file_names n ON f.name_idx = n.idx
		WHERE f.local_flags & {{.FlagLocalGlobal}} != 0
		ORDER BY n.name
	",
            )
            .queryx(args![]),
        );
        itererr::map(it, err_fn, |mut m: FileMetadata| {
            m.name = osutil::native_filename(&m.name);
            Ok(m)
        })
    }

    pub(crate) fn all_global_files_prefix(
        &self,
        prefix: &str,
    ) -> (Seq<'static, FileMetadata>, ErrFn<'static>) {
        if prefix.is_empty() {
            return self.all_global_files();
        }

        let prefix = osutil::normalized_filename(prefix);
        let end = prefix_end(&prefix);

        let (it, err_fn) = iter_structs::<FileMetadata>(
            self.stmt(
                "
		SELECT f.sequence, n.name, f.type, f.modified as modnanos, f.size, f.deleted, f.local_flags as localflags FROM files f
		INNER JOIN file_names n ON f.name_idx = n.idx
		WHERE n.name >= ? AND n.name < ? AND f.local_flags & {{.FlagLocalGlobal}} != 0
		ORDER BY n.name
	",
            )
            .queryx(args![prefix, TextBytes(end)]),
        );
        itererr::map(it, err_fn, |mut m: FileMetadata| {
            m.name = osutil::native_filename(&m.name);
            Ok(m)
        })
    }

    pub(crate) fn all_needed_global_files(
        &self,
        device: DeviceID,
        order: config::PullOrder,
        limit: i64,
        offset: i64,
    ) -> (Seq<'static, FileInfo>, ErrFn<'static>) {
        let mut select_opts = match order {
            config::PULL_ORDER_RANDOM => "ORDER BY RANDOM()",
            config::PULL_ORDER_ALPHABETIC => "ORDER BY n.name ASC",
            config::PULL_ORDER_SMALLEST_FIRST => "ORDER BY g.size ASC",
            config::PULL_ORDER_LARGEST_FIRST => "ORDER BY g.size DESC",
            config::PULL_ORDER_OLDEST_FIRST => "ORDER BY g.modified ASC",
            config::PULL_ORDER_NEWEST_FIRST => "ORDER BY g.modified DESC",
            _ => "",
        }
        .to_string();

        if limit > 0 {
            select_opts += &format!(" LIMIT {limit}");
        }
        if offset > 0 {
            select_opts += &format!(" OFFSET {offset}");
        }

        if device == protocol::LOCAL_DEVICE_ID {
            return self.needed_global_files_local(&select_opts);
        }

        self.needed_global_files_remote(device, &select_opts)
    }

    fn needed_global_files_local(
        &self,
        select_opts: &str,
    ) -> (Seq<'static, FileInfo>, ErrFn<'static>) {
        // Select all the non-ignored files with the need bit set.
        let (it, err_fn) = iter_structs::<IndirectFI>(
            self.stmt(
                &(String::from(
                    "
		SELECT fi.fiprotobuf, bl.blprotobuf, n.name, g.size, g.modified FROM fileinfos fi
		INNER JOIN files g on fi.sequence = g.sequence
		LEFT JOIN blocklists bl ON bl.blocklist_hash = g.blocklist_hash
		INNER JOIN file_names n ON g.name_idx = n.idx
		WHERE g.local_flags & {{.FlagLocalIgnored}} = 0 AND g.local_flags & {{.FlagLocalNeeded}} != 0
	",
                ) + select_opts),
            )
            .queryx(args![]),
        );
        itererr::map(it, err_fn, IndirectFI::file_info)
    }

    fn needed_global_files_remote(
        &self,
        device: DeviceID,
        select_opts: &str,
    ) -> (Seq<'static, FileInfo>, ErrFn<'static>) {
        // Select:
        //
        // - all the valid, non-deleted global files that don't have a
        //   corresponding remote file with the same version.
        //
        // - all the valid, deleted global files that have a corresponding
        //   non-deleted and valid remote file (of any version)

        let (it, err_fn) = iter_structs::<IndirectFI>(
            self.stmt(
                &(String::from(
                    "
		SELECT fi.fiprotobuf, bl.blprotobuf, n.name, g.size, g.modified FROM fileinfos fi
		INNER JOIN files g on fi.sequence = g.sequence
		LEFT JOIN blocklists bl ON bl.blocklist_hash = g.blocklist_hash
		INNER JOIN file_names n ON g.name_idx = n.idx
		WHERE g.local_flags & {{.FlagLocalGlobal}} != 0 AND NOT g.deleted AND g.local_flags & {{.LocalInvalidFlags}} = 0 AND NOT EXISTS (
			SELECT 1 FROM FILES f
			INNER JOIN devices d ON d.idx = f.device_idx
			WHERE f.name_idx = g.name_idx AND f.version_idx = g.version_idx AND d.device_id = ?
		)

		UNION ALL

		SELECT fi.fiprotobuf, bl.blprotobuf, n.name, g.size, g.modified FROM fileinfos fi
		INNER JOIN files g on fi.sequence = g.sequence
		LEFT JOIN blocklists bl ON bl.blocklist_hash = g.blocklist_hash
		INNER JOIN file_names n ON g.name_idx = n.idx
		WHERE g.local_flags & {{.FlagLocalGlobal}} != 0 AND g.deleted AND g.local_flags & {{.LocalInvalidFlags}} = 0 AND EXISTS (
			SELECT 1 FROM FILES f
			INNER JOIN devices d ON d.idx = f.device_idx
			WHERE f.name_idx = g.name_idx AND d.device_id = ? AND NOT f.deleted AND f.local_flags & {{.LocalInvalidFlags}} = 0
		)
	",
                ) + select_opts),
            )
            .queryx(args![device.to_string(), device.to_string()]),
        );
        itererr::map(it, err_fn, IndirectFI::file_info)
    }
}
