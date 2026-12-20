// Conversion of internal/db/sqlite/folderdb_local.go.

use std::io::Write;

use base64::Engine;
use db::{BlockMapEntry, ErrFn, FileMetadata};
use go::errors::Error;
use go::iter::Seq;
use protocol::{DeviceID, FileInfo, FileInfoType, LOCAL_DEVICE_ID};
use rusqlite::Row;
use tabwriter::TabWriter;

use crate::db_update::wrap;
use crate::folderdb_counts::CountsRow;
use crate::folderdb_open::FolderDB;
use crate::sqldb::{FromRow, TextBytes, args};
use crate::util::{DbVector, IndirectFI, iter_structs, prefix_end};

impl FolderDB {
    pub(crate) fn get_device_file(
        &self,
        device: DeviceID,
        file: &str,
    ) -> Result<Option<FileInfo>, Error> {
        let file = osutil::normalized_filename(file);

        let res = self
            .stmt(
                "
		SELECT fi.fiprotobuf, bl.blprotobuf FROM fileinfos fi
		INNER JOIN files f on fi.sequence = f.sequence
		LEFT JOIN blocklists bl ON bl.blocklist_hash = f.blocklist_hash
		INNER JOIN devices d ON f.device_idx = d.idx
		INNER JOIN file_names n ON f.name_idx = n.idx
		WHERE d.device_id = ? AND n.name = ?
	",
            )
            .get::<IndirectFI>([device.to_string(), file]);
        let ind = match res {
            Err(err) if go::errors::is(&err, &db::ERR_NO_ROWS) => return Ok(None),
            Err(err) => return Err(wrap!(err)),
            Ok(ind) => ind,
        };
        let fi = ind.file_info().map_err(|err| wrap!(err, "indirect"))?;
        Ok(Some(fi))
    }

    pub(crate) fn all_local_files(
        &self,
        device: DeviceID,
    ) -> (Seq<'static, FileInfo>, ErrFn<'static>) {
        let (it, err_fn) = iter_structs::<IndirectFI>(
            self.stmt(
                "
		SELECT fi.fiprotobuf, bl.blprotobuf FROM fileinfos fi
		INNER JOIN files f on fi.sequence = f.sequence
		LEFT JOIN blocklists bl ON bl.blocklist_hash = f.blocklist_hash
		INNER JOIN devices d ON d.idx = f.device_idx
		WHERE d.device_id = ?
	",
            )
            .queryx(args![device.to_string()]),
        );
        itererr::map(it, err_fn, IndirectFI::file_info)
    }

    pub(crate) fn all_local_files_by_sequence(
        &self,
        device: DeviceID,
        start_seq: i64,
        limit: i64,
    ) -> (Seq<'static, FileInfo>, ErrFn<'static>) {
        let mut limit_str = String::new();
        if limit > 0 {
            limit_str = format!(" LIMIT {limit}");
        }
        let (it, err_fn) = iter_structs::<IndirectFI>(
            self.stmt(
                &(String::from(
                    "
		SELECT fi.fiprotobuf, bl.blprotobuf FROM fileinfos fi
		INNER JOIN files f on fi.sequence = f.sequence
		LEFT JOIN blocklists bl ON bl.blocklist_hash = f.blocklist_hash
		INNER JOIN devices d ON d.idx = f.device_idx
		WHERE d.device_id = ? AND f.sequence >= ?
		ORDER BY f.sequence",
                ) + &limit_str),
            )
            .queryx(args![device.to_string(), start_seq]),
        );
        itererr::map(it, err_fn, IndirectFI::file_info)
    }

    pub(crate) fn all_local_files_with_prefix(
        &self,
        device: DeviceID,
        prefix: &str,
    ) -> (Seq<'static, FileInfo>, ErrFn<'static>) {
        if prefix.is_empty() {
            return self.all_local_files(device);
        }

        let prefix = osutil::normalized_filename(prefix);
        let end = prefix_end(&prefix);

        let (it, err_fn) = iter_structs::<IndirectFI>(self.sql.queryx(
            "
		SELECT fi.fiprotobuf, bl.blprotobuf FROM fileinfos fi
		INNER JOIN files f on fi.sequence = f.sequence
		LEFT JOIN blocklists bl ON bl.blocklist_hash = f.blocklist_hash
		INNER JOIN devices d ON d.idx = f.device_idx
		INNER JOIN file_names n ON f.name_idx = n.idx
		WHERE d.device_id = ? AND n.name >= ? AND n.name < ?
	",
            args![device.to_string(), prefix, TextBytes(end)],
        ));
        itererr::map(it, err_fn, IndirectFI::file_info)
    }

    pub(crate) fn all_local_files_with_blocks_hash(
        &self,
        h: &[u8],
    ) -> (Seq<'static, FileMetadata>, ErrFn<'static>) {
        iter_structs::<FileMetadata>(
            self.stmt(
                "
		SELECT f.sequence, n.name, f.type, f.modified as modnanos, f.size, f.deleted, f.local_flags as localflags FROM files f
		INNER JOIN file_names n ON f.name_idx = n.idx
		WHERE f.device_idx = {{.LocalDeviceIdx}} AND f.blocklist_hash = ?
	",
            )
            .queryx(args![h.to_vec()]),
        )
    }

    pub(crate) fn all_local_blocks_with_hash(
        &self,
        hash: &[u8],
    ) -> (Seq<'static, BlockMapEntry>, ErrFn<'static>) {
        // We involve the files table in this select because deletion of blocks
        // & blocklists is deferred (garbage collected) while the files list is
        // not. This filters out blocks that are in fact deleted.
        iter_structs::<BlockMapEntry>(
            self.stmt(
                "
		SELECT f.blocklist_hash as blocklisthash, b.idx as blockindex, b.offset, b.size, n.name as filename FROM files f
		INNER JOIN file_names n ON f.name_idx = n.idx
		LEFT JOIN blocks b ON f.blocklist_hash = b.blocklist_hash
		WHERE f.device_idx = {{.LocalDeviceIdx}} AND b.hash = ?
	",
            )
            .queryx(args![hash.to_vec()]),
        )
    }

    pub(crate) fn list_devices_for_folder(&self) -> Result<Vec<DeviceID>, Error> {
        let res: Vec<String> = self
            .stmt(
                "
		SELECT DISTINCT d.device_id FROM counts s
		INNER JOIN devices d ON d.idx = s.device_idx
		WHERE s.count > 0 AND s.device_idx != {{.LocalDeviceIdx}}
		ORDER BY d.device_id
	",
            )
            .select([])
            .map_err(|err| wrap!(err))?;

        let mut devs = Vec::with_capacity(res.len());
        for s in res {
            devs.push(protocol::device_id_from_string(&s).map_err(|err| wrap!(err))?);
        }
        Ok(devs)
    }

    pub(crate) fn debug_counts(&self, out: &mut dyn Write) -> Result<(), Error> {
        struct DeviceCountsRow {
            counts_row: CountsRow,

            device_id: String,
        }
        impl FromRow for DeviceCountsRow {
            fn from_row(row: &Row<'_>) -> rusqlite::Result<Self> {
                Ok(DeviceCountsRow {
                    counts_row: CountsRow::from_row(row)?,
                    device_id: row.get("deviceid")?,
                })
            }
        }

        let res: Vec<DeviceCountsRow> = self
            .stmt(
                "
		SELECT d.device_id as deviceid, s.type, s.count, s.size, s.local_flags, s.deleted FROM counts s
		INNER JOIN devices d ON d.idx = s.device_idx
	",
            )
            .select([])
            .map_err(|err| wrap!(err))?;

        let mut tw = TabWriter::new(out).minwidth(2).padding(2);
        let _ = writeln!(tw, "DEVICE\tTYPE\tFLAGS\tDELETED\tCOUNT\tSIZE");
        for row in res {
            let _ = writeln!(
                tw,
                "{}\t{}\t{}\t{}\t{}\t{}",
                short_device(&row.device_id),
                short_type(row.counts_row.r#type),
                row.counts_row.local_flags.human_string(),
                del_map(row.counts_row.deleted),
                row.counts_row.count,
                row.counts_row.size
            );
        }
        tw.flush().map_err(Error::from)
    }

    pub(crate) fn debug_file_pattern(&self, out: &mut dyn Write, name: &str) -> Result<(), Error> {
        struct HashFileMetadata {
            file_metadata: FileMetadata,

            version: DbVector,
            blocklist_hash: Vec<u8>,
            device_id: String,
        }
        impl FromRow for HashFileMetadata {
            fn from_row(row: &Row<'_>) -> rusqlite::Result<Self> {
                Ok(HashFileMetadata {
                    file_metadata: FileMetadata::from_row(row)?,
                    version: row.get("version")?,
                    blocklist_hash: row
                        .get::<_, Option<Vec<u8>>>("blocklisthash")?
                        .unwrap_or_default(),
                    device_id: row.get("deviceid")?,
                })
            }
        }
        let name = format!("%{name}%");
        let (it, err_fn) = iter_structs::<HashFileMetadata>(
            self.stmt(
                "
		SELECT f.sequence, n.name, f.type, f.modified as modnanos, f.size, f.deleted, f.local_flags as localflags, v.version, f.blocklist_hash as blocklisthash, d.device_id as deviceid FROM files f
		INNER JOIN devices d ON d.idx = f.device_idx
		INNER JOIN file_names n ON n.idx = f.name_idx
		INNER JOIN file_versions v ON v.idx = f.version_idx
		WHERE n.name LIKE ?
		ORDER BY n.name, f.device_idx
	",
            )
            .queryx(args![name]),
        );
        let res = itererr::zip(it, err_fn);

        let mut tw = TabWriter::new(out).minwidth(2).padding(2);
        let _ = writeln!(
            tw,
            "DEVICE\tTYPE\tNAME\tSEQUENCE\tDELETED\tMODIFIED\tSIZE\tFLAGS\tVERSION\tBLOCKLIST"
        );
        let mut ret: Result<(), Error> = Ok(());
        res(&mut |row| {
            let row = match row {
                Ok(row) => row,
                Err(err) => {
                    ret = Err(err);
                    return false;
                }
            };
            let m = &row.file_metadata;
            let _ = writeln!(
                tw,
                "{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}",
                short_device(&row.device_id),
                short_type(m.r#type),
                m.name,
                m.sequence,
                del_map(m.deleted),
                m.mod_time().utc().format(go::time::RFC3339_NANO),
                m.size,
                m.local_flags.human_string(),
                row.version.0.human_string(),
                short_hash(&row.blocklist_hash)
            );
            true
        });
        ret?;
        tw.flush().map_err(Error::from)
    }
}

fn del_map(deleted: bool) -> &'static str {
    if deleted { "del" } else { "---" }
}

fn short_device(s: &str) -> String {
    if let Ok(dev) = protocol::device_id_from_string(s)
        && dev == LOCAL_DEVICE_ID
    {
        return "-local-".to_string();
    }
    s.split_once('-').map_or(s, |(short, _)| short).to_string()
}

fn short_type(t: FileInfoType) -> String {
    let s = t.to_string();
    s.strip_prefix("FILE_INFO_TYPE_").unwrap_or(&s).to_string()
}

fn short_hash(bs: &[u8]) -> String {
    if bs.is_empty() {
        return "-nil-".to_string();
    }
    base64::engine::general_purpose::STANDARD_NO_PAD.encode(bs)[..8].to_string()
}
