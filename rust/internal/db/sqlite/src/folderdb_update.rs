// Conversion of internal/db/sqlite/folderdb_update.go.

use std::cmp::Ordering;

use db::UpdateOptions;
use go::errors::{self, Error};
use go::slog::Attr;
use prost::Message;
use protocol::{
    BlockInfo, DeviceID, FLAG_LOCAL_GLOBAL, FLAG_LOCAL_NEEDED, FileInfo, FlagLocal, LOCAL_DEVICE_ID,
};
use rusqlite::{Row, ToSql, params, params_from_iter};

use crate::basedb::UpdateState;
use crate::db_open::DB;
use crate::db_prepared::TxPreparedStmts;
use crate::db_update::wrap;
use crate::folderdb_open::FolderDB;
use crate::slices_sort::sort_func;
use crate::sqldb::{FromRow, exec_stmt, get_stmt, select_stmt};
use crate::util::DbVector;

// Arbitrarily chosen values for checkpoint frequency....
const UPDATE_POINTS_PER_FILE: i64 = 100;
const UPDATE_POINTS_PER_BLOCK: i64 = 1;
const UPDATE_POINTS_THRESHOLD: i64 = 250_000;

impl FolderDB {
    pub(crate) fn update(
        &self,
        device: DeviceID,
        fs: &[FileInfo],
        options: UpdateOptions,
    ) -> Result<(), Error> {
        let mut state = self.update_lock.lock();

        let device_idx = self.device_idx_locked(device).map_err(|err| wrap!(err))?;

        let tx = self.sql.begin().map_err(|err| wrap!(err))?;
        let txp = TxPreparedStmts { tx };

        {
            let mut insert_name_stmt = txp
                .preparex(
                    "
		INSERT INTO file_names(name)
		VALUES (?)
		ON CONFLICT(name) DO UPDATE
			SET name = excluded.name
		RETURNING idx
	",
                )
                .map_err(|err| wrap!(err, "prepare insert name"))?;

            let mut insert_version_stmt = txp
                .preparex(
                    "
		INSERT INTO file_versions (version)
		VALUES (?)
		ON CONFLICT(version) DO UPDATE
			SET version = excluded.version
		RETURNING idx
	",
                )
                .map_err(|err| wrap!(err, "prepare insert version"))?;

            let mut insert_file_stmt = txp
                .preparex(
                    "
		INSERT OR REPLACE INTO files (device_idx, remote_sequence, type, modified, size, deleted, local_flags, blocklist_hash, name_idx, version_idx)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		RETURNING sequence
	",
                )
                .map_err(|err| wrap!(err, "prepare insert file"))?;

            let mut insert_file_info_stmt = txp
                .preparex(
                    "
		INSERT INTO fileinfos (sequence, fiprotobuf)
		VALUES (?, ?)
	",
                )
                .map_err(|err| wrap!(err, "prepare insert fileinfo"))?;

            let mut insert_block_list_stmt = txp
                .preparex(
                    "
		INSERT OR IGNORE INTO blocklists (blocklist_hash, blprotobuf)
		VALUES (?, ?)
	",
                )
                .map_err(|err| wrap!(err, "prepare insert blocklist"))?;

            let mut prev_remote_seq: i64 = 0;
            for (i, f) in fs.iter().enumerate() {
                let mut f = f.clone();
                f.name = osutil::normalized_filename(&f.name);

                let blockshash: Option<Vec<u8>> = if !f.blocks.is_empty() {
                    f.blocks_hash = protocol::blocks_hash(&f.blocks);
                    Some(f.blocks_hash.clone())
                } else {
                    f.blocks_hash = Vec::new();
                    None
                };

                // Insert the file.
                //
                // If it is a remote file, set remote_sequence otherwise leave it at
                // null. Returns the new local sequence.
                let mut remote_seq: Option<i64> = None;
                if device != LOCAL_DEVICE_ID {
                    if i > 0 && f.sequence == prev_remote_seq {
                        return Err(errors::new(format!(
                            "duplicate remote sequence number {prev_remote_seq}"
                        )));
                    }
                    prev_remote_seq = f.sequence;
                    remote_seq = Some(f.sequence);
                }

                let name_idx: i64 = get_stmt(&mut insert_name_stmt, [&f.name])
                    .map_err(|err| wrap!(err, "insert name"))?;

                let version_idx: i64 = get_stmt(&mut insert_version_stmt, [f.version.to_string()])
                    .map_err(|err| wrap!(err, "insert version"))?;

                let local_seq: i64 = get_stmt(
                    &mut insert_file_stmt,
                    params![
                        device_idx,
                        remote_seq,
                        f.r#type.0,
                        f.mod_time().unix_nano(),
                        f.size,
                        f.is_deleted(),
                        f.local_flags.0,
                        blockshash,
                        name_idx,
                        version_idx
                    ],
                )
                .map_err(|err| wrap!(err, "insert file"))?;

                if !f.blocks.is_empty() {
                    // Indirect the block list
                    let blocks = sliceutil::map(&f.blocks, BlockInfo::to_wire);
                    let bs = dbproto::BlockList { blocks }.encode_to_vec();
                    exec_stmt(
                        &txp.tx,
                        &mut insert_block_list_stmt,
                        params![f.blocks_hash, bs],
                    )
                    .map_err(|err| wrap!(err, "insert blocklist"))?;
                    if device == LOCAL_DEVICE_ID && !options.skip_block_index {
                        // Insert all blocks
                        self.insert_blocks_locked(&txp, &f.blocks_hash, &f.blocks)
                            .map_err(|err| wrap!(err, "insert blocks"))?;
                    }

                    f.blocks = Vec::new();
                }

                // Insert the fileinfo
                if device == LOCAL_DEVICE_ID {
                    f.sequence = local_seq;
                }
                let bs = f.to_wire(true).encode_to_vec();
                exec_stmt(&txp.tx, &mut insert_file_info_stmt, params![local_seq, bs])
                    .map_err(|err| wrap!(err, "insert fileinfo"))?;

                // Update global and need
                self.recalc_global_for_file(&txp, &f.name)
                    .map_err(|err| wrap!(err))?;
            }
        }

        txp.commit().map_err(|err| wrap!(err))?;

        self.periodic_checkpoint_locked(&mut state, fs);
        Ok(())
    }

    pub(crate) fn drop_device(&self, device: DeviceID) -> Result<(), Error> {
        if device == LOCAL_DEVICE_ID {
            panic!("bug: cannot drop local device");
        }

        let _update = self.update_lock.lock();

        let tx = self.sql.begin().map_err(|err| wrap!(err))?;
        let txp = TxPreparedStmts { tx };

        // Drop the device, which cascades to delete all files etc for it
        txp.exec(
            "DELETE FROM devices WHERE device_id = ?",
            [device.to_string()],
        )
        .map_err(|err| wrap!(err))?;

        // Recalc the globals for all affected folders
        self.recalc_global_for_folder(&txp)
            .map_err(|err| wrap!(err))?;

        txp.commit().map_err(|err| wrap!(err))
    }

    pub(crate) fn drop_all_files(&self, device: DeviceID) -> Result<(), Error> {
        let _update = self.update_lock.lock();

        // This is a two part operation, first dropping all the files and then
        // recalculating the global state for the entire folder.

        let device_idx = self.device_idx_locked(device).map_err(|err| wrap!(err))?;

        let tx = self.sql.begin().map_err(|err| wrap!(err))?;
        let txp = TxPreparedStmts { tx };

        txp.exec(
            "
		UPDATE indexids SET sequence = 0
		WHERE device_idx = ?
	",
            [device_idx],
        )
        .map_err(|err| wrap!(err))?;

        // Drop all the file entries

        let n = txp
            .exec(
                "
		DELETE FROM files
		WHERE device_idx = ?
	",
                [device_idx],
            )
            .map_err(|err| wrap!(err))?;
        if n == 0 {
            // The delete affected no rows, so we don't need to redo the entire
            // global/need calculation.
            return txp.commit().map_err(|err| wrap!(err));
        }

        // Recalc global for the entire folder

        self.recalc_global_for_folder(&txp)
            .map_err(|err| wrap!(err))?;
        txp.commit().map_err(|err| wrap!(err))
    }

    pub(crate) fn drop_files_named(&self, device: DeviceID, names: &[String]) -> Result<(), Error> {
        let names: Vec<String> = names
            .iter()
            .map(|n| osutil::normalized_filename(n))
            .collect();

        let _update = self.update_lock.lock();

        let device_idx = self.device_idx_locked(device).map_err(|err| wrap!(err))?;

        let tx = self.sql.begin().map_err(|err| wrap!(err))?;
        let txp = TxPreparedStmts { tx };

        // Drop the named files

        // sqlx.In expands the IN (?) to one placeholder per name, and
        // refuses an empty list.
        if names.is_empty() {
            return Err(wrap!(errors::new("empty slice passed to 'in' query")));
        }
        let query = format!(
            "
		DELETE FROM files
		WHERE device_idx = ? AND name_idx IN (
			SELECT idx FROM file_names WHERE name IN ({})
		)
	",
            vec!["?"; names.len()].join(", ")
        );
        let mut args: Vec<&dyn ToSql> = vec![&device_idx];
        args.extend(names.iter().map(|n| n as &dyn ToSql));
        txp.exec(&query, params_from_iter(args))
            .map_err(|err| wrap!(err))?;

        // Recalc globals for the named files

        for name in &names {
            self.recalc_global_for_file(&txp, name)
                .map_err(|err| wrap!(err))?;
        }

        txp.commit().map_err(|err| wrap!(err))
    }

    fn block_index_empty(&self) -> Result<bool, Error> {
        let exists: bool = self
            .sql
            .get("SELECT EXISTS (SELECT 1 FROM blocks LIMIT 1)", [])
            .map_err(|err| wrap!(err))?;
        Ok(!exists)
    }

    pub(crate) fn drop_block_index(&self) -> Result<(), Error> {
        let _update = self.update_lock.lock();

        let empty = self.block_index_empty()?;
        if empty {
            return Ok(());
        }

        self.sql
            .exec("DELETE FROM blocks", [])
            .map_err(|err| wrap!(err))?;

        self.vacuum_and_optimize()
    }

    pub(crate) fn populate_block_index(&self) -> Result<(), Error> {
        let _update = self.update_lock.lock();

        let empty = self.block_index_empty()?;
        if !empty {
            return Ok(());
        }

        let tx = self.sql.begin().map_err(|err| wrap!(err))?;
        let txp = TxPreparedStmts { tx };

        {
            // Iterate all local files that have a blocklist
            let mut st = txp
                .prepare(
                    "
		SELECT f.blocklist_hash, bl.blprotobuf FROM files f
		INNER JOIN blocklists bl ON bl.blocklist_hash = f.blocklist_hash
		WHERE f.device_idx = ? AND f.blocklist_hash IS NOT NULL
	",
                )
                .map_err(|err| wrap!(err))?;
            let mut rows = st
                .query([self.local_device_idx])
                .map_err(|err| wrap!(err))?;

            while let Some(row) = rows.next().map_err(|err| wrap!(err))? {
                let blocklist_hash: Vec<u8> = row.get(0).map_err(|err| wrap!(err))?;
                let bl_protobuf: Vec<u8> = row.get(1).map_err(|err| wrap!(err))?;

                let bl = dbproto::BlockList::decode(bl_protobuf.as_slice())
                    .map_err(|err| wrap!(err, "unmarshal blocklist"))?;

                let blocks: Vec<BlockInfo> = bl
                    .blocks
                    .iter()
                    .map(protocol::block_info_from_wire)
                    .collect();

                self.insert_blocks_locked(&txp, &blocklist_hash, &blocks)
                    .map_err(|err| wrap!(err, "insert blocks"))?;
            }
        }

        txp.commit().map_err(|err| wrap!(err))
    }

    fn insert_blocks_locked(
        &self,
        tx: &TxPreparedStmts,
        blocklist_hash: &[u8],
        blocks: &[BlockInfo],
    ) -> Result<(), Error> {
        if blocks.is_empty() {
            return Ok(());
        }

        // Very large block lists (>8000 blocks) result in "too many variables"
        // error. Chunk it to a reasonable size. (sqlx's NamedExec of a slice
        // writes one VALUES tuple per element.)
        for (c, chunk) in blocks.chunks(1000).enumerate() {
            let query = format!(
                "
			INSERT OR IGNORE INTO blocks (hash, blocklist_hash, idx, offset, size)
			VALUES {}
		",
                vec!["(?, ?, ?, ?, ?)"; chunk.len()].join(", ")
            );
            let idxs: Vec<i64> = (0..chunk.len()).map(|j| (c * 1000 + j) as i64).collect();
            let mut args: Vec<&dyn ToSql> = Vec::with_capacity(chunk.len() * 5);
            for (b, idx) in chunk.iter().zip(&idxs) {
                args.push(&b.hash);
                args.push(&blocklist_hash);
                args.push(idx);
                args.push(&b.offset);
                args.push(&b.size);
            }
            tx.exec(&query, params_from_iter(args))
                .map_err(|err| wrap!(err))?;
        }
        Ok(())
    }

    fn recalc_global_for_folder(&self, txp: &TxPreparedStmts) -> Result<(), Error> {
        // Select files where there is no global, those are the ones we need to
        // recalculate.
        let mut names_stmt = txp
            .preparex(
                "
		SELECT n.name FROM files f
		INNER JOIN file_names n ON n.idx = f.name_idx
		WHERE NOT EXISTS (
			SELECT 1 FROM files g
			WHERE g.name_idx = f.name_idx AND g.local_flags & ? != 0
		)
		GROUP BY n.name
	",
            )
            .map_err(|err| wrap!(err))?;
        let mut rows = names_stmt
            .query([FLAG_LOCAL_GLOBAL.0])
            .map_err(|err| wrap!(err))?;
        while let Some(row) = rows.next().map_err(|err| wrap!(err))? {
            let name: String = row.get(0).map_err(|err| wrap!(err))?;
            self.recalc_global_for_file(txp, &name)
                .map_err(|err| wrap!(err))?;
        }
        Ok(())
    }

    fn recalc_global_for_file(&self, txp: &TxPreparedStmts, file: &str) -> Result<(), Error> {
        let mut sel_stmt = txp
            .preparex(
                "
		SELECT n.name, f.device_idx, f.sequence, f.modified, v.version, f.deleted, f.local_flags FROM files f
		INNER JOIN file_versions v ON v.idx = f.version_idx
		INNER JOIN file_names n ON n.idx = f.name_idx
		WHERE n.name = ?
	",
            )
            .map_err(|err| wrap!(err, "prepare select"))?;
        let mut es: Vec<FileRow> = select_stmt(&mut sel_stmt, [file]).map_err(|err| wrap!(err))?;
        drop(sel_stmt);
        if es.is_empty() {
            // shouldn't happen
            return Ok(());
        }

        // Sort the entries; the global entry is at the head of the list
        sort_func(&mut es, FileRow::compare);

        // The global version is the first one in the list that is not invalid,
        // or just the first one in the list if all are invalid.
        let glob_idx = es.iter().position(|e| !e.is_invalid()).unwrap_or(0);
        let mut global = es[glob_idx].clone();

        // We "have" the file if the position in the list of versions is at the
        // global version or better, or if the version is the same as the global
        // file (we might be further down the list due to invalid flags), or if
        // the global is deleted and we don't have it at all...
        let local_idx = es
            .iter()
            .position(|e| e.device_idx == self.local_device_idx);
        let has_local = match local_idx {
            Some(local_idx) => {
                local_idx <= glob_idx // have a better or equal version
                    || es[local_idx].version.0.equal(&global.version.0) // have an equal version but invalid/ignored
            }
            None => global.deleted, // missing it, but the global is also deleted
        };

        // Set the global flag on the global entry. Set the need flag if the
        // local device needs this file, unless it's invalid.
        global.local_flags |= FLAG_LOCAL_GLOBAL;
        if has_local || global.is_invalid() {
            global.local_flags &= !FLAG_LOCAL_NEEDED;
        } else {
            global.local_flags |= FLAG_LOCAL_NEEDED;
        }
        let mut up_stmt = txp
            .preparex(
                "
		UPDATE files SET local_flags = ?
		WHERE device_idx = ? AND sequence = ?
	",
            )
            .map_err(|err| wrap!(err))?;
        exec_stmt(
            &txp.tx,
            &mut up_stmt,
            params![global.local_flags.0, global.device_idx, global.sequence],
        )
        .map_err(|err| wrap!(err))?;
        drop(up_stmt);

        // Clear the need and global flags on all other entries
        let mut up_stmt = txp
            .preparex(
                "
		UPDATE files SET local_flags = local_flags & ?
		WHERE name_idx = (SELECT idx FROM file_names WHERE name = ?) AND sequence != ? AND local_flags & ? != 0
	",
            )
            .map_err(|err| wrap!(err, "prepare update"))?;
        exec_stmt(
            &txp.tx,
            &mut up_stmt,
            params![
                (!(FLAG_LOCAL_NEEDED | FLAG_LOCAL_GLOBAL)).0,
                global.name,
                global.sequence,
                (FLAG_LOCAL_NEEDED | FLAG_LOCAL_GLOBAL).0
            ],
        )
        .map_err(|err| wrap!(err))?;

        Ok(())
    }
}

impl DB {
    pub(crate) fn folder_idx_locked(&self, folder_id: &str) -> Result<i64, Error> {
        self.stmt(
            "
		INSERT OR IGNORE INTO folders(folder_id)
		VALUES (?)
	",
        )
        .exec([folder_id])
        .map_err(|err| wrap!(err))?;
        self.stmt(
            "
		SELECT idx FROM folders
		WHERE folder_id = ?
	",
        )
        .get([folder_id])
        .map_err(|err| wrap!(err))
    }
}

#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct FileRow {
    pub(crate) name: String,
    pub(crate) version: DbVector,
    pub(crate) device_idx: i64,
    pub(crate) sequence: i64,
    pub(crate) modified: i64,
    pub(crate) size: i64,
    pub(crate) local_flags: FlagLocal,
    pub(crate) deleted: bool,
}

impl FromRow for FileRow {
    fn from_row(row: &Row<'_>) -> rusqlite::Result<Self> {
        Ok(FileRow {
            name: row.get("name")?,
            version: row.get("version")?,
            device_idx: row.get("device_idx")?,
            sequence: row.get("sequence")?,
            modified: row.get("modified")?,
            // Not selected; Go leaves it zero.
            size: 0,
            local_flags: FlagLocal(row.get::<_, i64>("local_flags")? as u32),
            deleted: row.get("deleted")?,
        })
    }
}

impl FileRow {
    pub(crate) fn compare(&self, other: &FileRow) -> Ordering {
        use protocol::Ordering as V;
        // From FileInfo.WinsConflict
        let vc = self.version.0.compare(&other.version.0);
        match vc {
            V::Equal => {
                if self.is_invalid() != other.is_invalid() {
                    if self.is_invalid() {
                        return Ordering::Greater;
                    }
                    return Ordering::Less;
                }

                // Compare the device ID index, lower is better. This is only
                // deterministic to the extent that LocalDeviceID will always be the
                // lowest one, order between remote devices is random (and
                // irrelevant).
                self.device_idx.cmp(&other.device_idx)
            }
            V::Greater => Ordering::Less,   // we are newer
            V::Lesser => Ordering::Greater, // we are older
            V::ConcurrentGreater | V::ConcurrentLesser => {
                // there is a conflict
                if self.is_invalid() != other.is_invalid() {
                    if self.is_invalid() {
                        // we are invalid, we lose
                        return Ordering::Greater;
                    }
                    return Ordering::Less; // they are invalid, we win
                }
                let d = self.modified.cmp(&other.modified);
                if d != Ordering::Equal {
                    return d.reverse(); // positive d means we were newer, so we win (negative return)
                }
                if vc == V::ConcurrentGreater {
                    return Ordering::Less; // we have a better device ID, we win
                }
                Ordering::Greater // they win
            }
        }
    }

    pub(crate) fn is_invalid(&self) -> bool {
        self.local_flags.is_invalid()
    }
}

impl FolderDB {
    fn periodic_checkpoint_locked(&self, state: &mut UpdateState, fs: &[FileInfo]) {
        // Induce periodic checkpoints. We add points for each file and block,
        // and checkpoint when we've written more than a threshold of points.
        // This ensures we do not go too long without a checkpoint, while also
        // not doing it incessantly for every update.
        state.update_points += UPDATE_POINTS_PER_FILE * fs.len() as i64;
        for f in fs {
            state.update_points += f.blocks.len() as i64 * UPDATE_POINTS_PER_BLOCK;
        }
        if state.update_points > UPDATE_POINTS_THRESHOLD {
            let l = slogutil::logger(Some(&self.sl));
            let conn = match self.sql.conn() {
                Ok(c) => c,
                Err(err) => {
                    l.debug(
                        "Connection error",
                        &[
                            Attr::new("db", self.base_name.as_str()),
                            slogutil::error(err),
                        ],
                    );
                    return;
                }
            };
            if let Err(err) = conn.execute_batch("PRAGMA journal_size_limit = 8388608") {
                l.debug(
                    "PRAGMA journal_size_limit error",
                    &[
                        Attr::new("db", self.base_name.as_str()),
                        slogutil::error(wrap!(err)),
                    ],
                );
            }

            // Every 50th checkpoint becomes a truncate, in an effort to bring
            // down the size now and then.
            let mut checkpoint_type = "RESTART";
            if state.checkpoints_count > 50 {
                checkpoint_type = "TRUNCATE";
            }
            let cmd = format!("PRAGMA wal_checkpoint({checkpoint_type})");
            let row = conn.query_row(&cmd, [], |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, i64>(2)?,
                ))
            });

            let mut res = 0;
            match row {
                Err(err) => {
                    l.debug(
                        "Command error",
                        &[
                            Attr::new("db", self.base_name.as_str()),
                            Attr::new("cmd", cmd.as_str()),
                            slogutil::error(wrap!(err)),
                        ],
                    );
                }
                Ok((r, modified, moved)) => {
                    res = r;
                    l.debug(
                        "Checkpoint result",
                        &[
                            Attr::new("db", self.base_name.as_str()),
                            Attr::new("checkpointscount", state.checkpoints_count),
                            Attr::new("updatepoints", state.update_points),
                            Attr::new("res", res),
                            Attr::new("modified", modified),
                            Attr::new("moved", moved),
                        ],
                    );
                }
            }

            // Reset the truncate counter when a truncate succeeded. If it
            // failed, we'll keep trying it until we succeed. Increase it faster
            // when we fail to checkpoint, as it's more likely the WAL is
            // growing and will need truncation when we get out of this state.
            if res == 1 {
                state.checkpoints_count += 10;
            } else if res == 0 && checkpoint_type == "TRUNCATE" {
                state.checkpoints_count = 0;
            } else {
                state.checkpoints_count += 1;
            }
            state.update_points = 0;
        }
    }
}
