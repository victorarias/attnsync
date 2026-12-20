// Conversion of internal/db/sqlite/folderdb_indexid.go.

use std::collections::HashMap;

use data_encoding::{HEXLOWER, HEXLOWER_PERMISSIVE};
use go::errors::{self, Error};
use protocol::{DeviceID, IndexID, LOCAL_DEVICE_ID};
use rusqlite::{Row, params};

use crate::db_update::wrap;
use crate::folderdb_open::FolderDB;
use crate::sqldb::{FromRow, args};
use crate::util::iter_structs;

impl FolderDB {
    pub(crate) fn get_index_id(&self, device: DeviceID) -> Result<IndexID, Error> {
        // Try a fast read-only query to begin with. If it does not find the ID
        // we'll do the full thing under a lock.
        if let Ok(index_id) = self
            .stmt(
                "
		SELECT i.index_id FROM indexids i
		INNER JOIN devices d ON d.idx  = i.device_idx
		WHERE d.device_id = ?
	",
            )
            .get::<String>([device.to_string()])
            && !index_id.is_empty()
        {
            return index_id_from_hex(&index_id).map_err(|err| wrap!(err, "select"));
        }
        if device != LOCAL_DEVICE_ID {
            // For non-local devices we do not create the index ID, so return
            // zero anyway if we don't have one.
            return Ok(IndexID(0));
        }

        let _update = self.update_lock.lock();

        // We are now operating only for the local device ID

        let index_id = match self
            .stmt(
                "
		SELECT index_id FROM indexids WHERE device_idx = {{.LocalDeviceIdx}}
	",
            )
            .get::<String>([])
        {
            Ok(id) => id,
            Err(err) if errors::is(&err, &db::ERR_NO_ROWS) => String::new(),
            Err(err) => return Err(wrap!(err, "select local")),
        };

        if index_id.is_empty() {
            // Generate a new index ID. Some trickiness in the query as we need
            // to find the max sequence of local files if there already exist
            // any.
            let id = protocol::new_index_id();
            self.stmt(
                "
			INSERT INTO indexids (device_idx, index_id, sequence)
				SELECT {{.LocalDeviceIdx}}, ?, COALESCE(MAX(sequence), 0) FROM files
				WHERE device_idx = {{.LocalDeviceIdx}}
			ON CONFLICT DO UPDATE SET index_id = ?
		",
            )
            .exec([index_id_to_hex(id), index_id_to_hex(id)])
            .map_err(|err| wrap!(err, "insert"))?;
            return Ok(id);
        }

        index_id_from_hex(&index_id)
    }

    pub(crate) fn set_index_id(&self, device: DeviceID, id: IndexID) -> Result<(), Error> {
        let _update = self.update_lock.lock();

        let device_idx = self
            .device_idx_locked(device)
            .map_err(|err| wrap!(err, "device idx"))?;

        self.stmt(
            "
		INSERT OR REPLACE INTO indexids (device_idx, index_id, sequence) values (?, ?, 0)
	",
        )
        .exec(params![device_idx, index_id_to_hex(id)])
        .map_err(|err| wrap!(err, "insert"))?;
        Ok(())
    }

    pub(crate) fn drop_all_index_ids(&self) -> Result<(), Error> {
        let _update = self.update_lock.lock();
        self.stmt("DELETE FROM indexids")
            .exec([])
            .map(|_| ())
            .map_err(|err| wrap!(err))
    }

    pub(crate) fn get_device_sequence(&self, device: DeviceID) -> Result<i64, Error> {
        let res = self
            .stmt(
                "
		SELECT sequence FROM indexids i
		INNER JOIN devices d ON d.idx = i.device_idx
		WHERE d.device_id = ?
	",
            )
            .get::<Option<i64>>([device.to_string()]);
        match res {
            Err(err) if errors::is(&err, &db::ERR_NO_ROWS) => Ok(0),
            Err(err) => Err(wrap!(err)),
            Ok(None) => Ok(0),
            Ok(Some(seq)) => Ok(seq),
        }
    }

    pub(crate) fn remote_sequences(&self) -> Result<HashMap<DeviceID, i64>, Error> {
        struct Row_ {
            device: String,
            seq: i64,
        }
        impl FromRow for Row_ {
            fn from_row(row: &Row<'_>) -> rusqlite::Result<Self> {
                Ok(Row_ {
                    device: row.get("device")?,
                    seq: row.get("seq")?,
                })
            }
        }

        let (it, err_fn) = iter_structs::<Row_>(
            self.stmt(
                "
		SELECT d.device_id AS device, i.sequence AS seq FROM indexids i
		INNER JOIN devices d ON d.idx = i.device_idx
		WHERE i.device_idx != {{.LocalDeviceIdx}}
	",
            )
            .queryx(args![]),
        );

        let mut res = HashMap::new();
        let mut ret: Result<(), Error> = Ok(());
        itererr::zip(it, err_fn)(&mut |row| {
            let row = match row {
                Ok(row) => row,
                Err(err) => {
                    ret = Err(wrap!(err));
                    return false;
                }
            };
            match protocol::device_id_from_string(&row.device) {
                Ok(dev) => {
                    res.insert(dev, row.seq);
                    true
                }
                Err(err) => {
                    ret = Err(wrap!(err, "device ID"));
                    false
                }
            }
        });
        ret?;
        Ok(res)
    }
}

pub(crate) fn index_id_from_hex(s: &str) -> Result<IndexID, Error> {
    let bs = HEXLOWER_PERMISSIVE.decode(s.as_bytes()).map_err(|err| {
        errors::new(format!(
            "indexIDFromHex: {}: encoding/hex: {}",
            go::strconv::quote(s),
            err
        ))
    })?;
    let mut id = IndexID::default();
    if let Err(err) = id.unmarshal(&bs) {
        return Err(go::errorf!(err; "indexIDFromHex: {}: {}", go::strconv::quote(s), err));
    }
    Ok(id)
}

pub(crate) fn index_id_to_hex(i: IndexID) -> String {
    let bs = i.marshal().unwrap_or_default();
    HEXLOWER.encode(&bs)
}
