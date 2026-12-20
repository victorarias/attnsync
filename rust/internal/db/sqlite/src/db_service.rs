// Conversion of internal/db/sqlite/db_service.go.

use std::fmt::Write as _;
use std::sync::Arc;
use std::time::{Duration, Instant};

use db::{DBService, KV, Typed};
use go::chan::{Receiver, Sender, bounded, select};
use go::context::Context;
use go::errors::Error;
use go::slog::{Attr, Value};
use go::time::{Time, Timer};
use protocol::LOCAL_DEVICE_ID;
use rusqlite::Connection;

use crate::db_open::DB;
use crate::db_update::wrap;
use crate::folderdb_open::FolderDB;
use crate::sqldb::{SqlDB, Tx};

const INTERNAL_META_PREFIX: &str = "dbsvc";
const LAST_MAINT_KEY: &str = "lastMaint";
const LAST_SUCCESSFUL_GC_SEQ_KEY: &str = "lastSuccessfulGCSeq";

const GC_MIN_CHUNKS: i64 = 5;
const GC_CHUNK_SIZE: i64 = 100_000; // approximate number of rows to process in a single gc query
const GC_MAX_RUNTIME: Duration = Duration::from_secs(5 * 60); // max time to spend on gc, per table, per run

impl DB {
    pub fn service(&self, maintenance_interval: Duration) -> Arc<dyn DBService> {
        Arc::new(new_service(self.arc(), maintenance_interval))
    }
}

pub struct Service {
    sdb: Arc<DB>,
    maintenance_interval: Duration,
    internal_meta: Typed,
    start_tx: Sender<Sender<Result<(), Error>>>,
    start_rx: Receiver<Sender<Result<(), Error>>>,
}

pub(crate) fn new_service(sdb: Arc<DB>, maintenance_interval: Duration) -> Service {
    let (start_tx, start_rx) = bounded(0);
    Service {
        internal_meta: db::new_typed(sdb.clone() as Arc<dyn KV>, INTERNAL_META_PREFIX),
        sdb,
        maintenance_interval,
        start_tx,
        start_rx,
    }
}

impl DBService for Service {
    fn start_maintenance(&self) -> Receiver<Result<(), Error>> {
        let (finish_tx, finish_rx) = bounded(1);
        let _ = self.start_tx.try_send(finish_tx);
        finish_rx
    }

    fn last_maintenance_time(&self) -> Time {
        self.internal_meta
            .time(LAST_MAINT_KEY)
            .ok()
            .flatten()
            .unwrap_or_default()
    }
}

impl suture::Service for Service {
    fn serve(&self, ctx: Context) -> Result<(), Error> {
        // Run periodic maintenance
        // Figure out when we last ran maintenance and schedule accordingly. If
        // it was never, do it now.
        let last_maint = self.last_maintenance_time();
        let next_maint = last_maint.add(self.maintenance_interval);
        let wait_nanos = next_maint.sub_nanos(&go::time::now());
        let wait = if wait_nanos < 0 {
            Duration::from_secs(60)
        } else {
            Duration::from_nanos(wait_nanos as u64)
        };
        let l = slogutil::logger(Some(&self.sdb.sl));
        l.debug_context(&ctx, "Next periodic run due", &[Attr::new("after", wait)]);
        let timer = Timer::new(wait);

        if self.maintenance_interval.is_zero() {
            timer.stop();
        }

        loop {
            let finish_chan: Option<Sender<Result<(), Error>>>;
            select! {
                recv(ctx.done()) -> _ => {
                    return Err(ctx.err().unwrap_or_else(|| go::context::CANCELED.clone()));
                }
                recv(timer.c()) -> _ => {
                    finish_chan = None;
                }
                recv(self.start_rx) -> msg => {
                    finish_chan = msg.ok();
                }
            }

            let res = self.periodic(&ctx);
            if let Some(finish_chan) = finish_chan {
                let _ = finish_chan.send(res.clone());
            }

            res.map_err(|err| wrap!(err))?;

            if !self.maintenance_interval.is_zero() {
                timer.reset(self.maintenance_interval);
                l.debug_context(
                    &ctx,
                    "Next periodic run due",
                    &[Attr::new("after", self.maintenance_interval)],
                );
            }

            let _ = self.internal_meta.put_time(LAST_MAINT_KEY, go::time::now());
        }
    }

    fn name(&self) -> String {
        format!("sqlite.service@{:p}", self)
    }
}

impl Service {
    pub(crate) fn periodic(&self, ctx: &Context) -> Result<(), Error> {
        let l = slogutil::logger(Some(&self.sdb.sl));
        let t0 = Instant::now();
        l.debug_context(ctx, "Periodic start", &[]);

        let t1 = Instant::now();
        go::defer!(l.debug_context(
            ctx,
            "Periodic done in",
            &[Attr::new("t1", t1.elapsed()), Attr::new("t0t1", t1 - t0)],
        ));

        {
            let _update = self.sdb.update_lock.lock();
            tidy(ctx, &self.sdb.sql)?;
        }

        self.sdb
            .for_each_folder(&mut |fdb| {
                // Get the current device sequence, for comparison in the next step.
                let seq = fdb
                    .get_device_sequence(LOCAL_DEVICE_ID)
                    .map_err(|err| wrap!(err))?;
                // Get the last successful GC sequence. If it's the same as the
                // current sequence, nothing has changed and we can skip the GC
                // entirely.
                let meta = db::new_typed(fdb.clone() as Arc<dyn KV>, INTERNAL_META_PREFIX);
                let prev = meta
                    .int64(LAST_SUCCESSFUL_GC_SEQ_KEY)
                    .map_err(|err| wrap!(err))?
                    .unwrap_or(0);
                if seq == prev {
                    l.debug_context(
                        ctx,
                        "Skipping unnecessary GC",
                        &[
                            Attr::new("folder", fdb.folder_id.as_str()),
                            Attr::new("fdb", fdb.base_name.as_str()),
                        ],
                    );
                    return Ok(());
                }

                // Run the GC steps, in a block to hold the update lock.
                {
                    let _update = fdb.update_lock.lock();

                    garbage_collect_old_deleted_locked(ctx, fdb).map_err(|err| wrap!(err))?;
                    garbage_collect_names_and_versions(ctx, fdb).map_err(|err| wrap!(err))?;
                    garbage_collect_blocklists_and_blocks_locked(ctx, fdb)
                        .map_err(|err| wrap!(err))?;
                    tidy(ctx, &fdb.sql).map_err(|err| wrap!(err))?;
                }

                // Update the successful GC sequence.
                meta.put_int64(LAST_SUCCESSFUL_GC_SEQ_KEY, seq)
                    .map_err(|err| wrap!(err))
            })
            .map_err(|err| wrap!(err))
    }
}

fn tidy(_ctx: &Context, db: &SqlDB) -> Result<(), Error> {
    let conn = db.conn().map_err(|err| wrap!(err))?;
    let _ = conn.execute_batch("ANALYZE");
    let _ = conn.execute_batch("PRAGMA optimize");
    let _ = conn.execute_batch("PRAGMA incremental_vacuum");
    let _ = conn.execute_batch("PRAGMA journal_size_limit = 8388608");
    let _ = conn.execute_batch("PRAGMA wal_checkpoint(TRUNCATE)");
    Ok(())
}

fn garbage_collect_names_and_versions(ctx: &Context, fdb: &FolderDB) -> Result<(), Error> {
    let l = slogutil::logger(Some(&fdb.sl)).with(&[
        Attr::new("folder", fdb.folder_id.as_str()),
        Attr::new("fdb", fdb.base_name.as_str()),
    ]);

    let aff = fdb
        .stmt(
            "
		DELETE FROM file_names
		WHERE NOT EXISTS (SELECT 1 FROM files f WHERE f.name_idx = idx)
	",
        )
        .exec([])
        .map_err(|err| wrap!(err, "delete names"))?;
    l.debug_context(
        ctx,
        "Removed old file names",
        &[Attr::new("affected", aff as i64)],
    );

    let aff = fdb
        .stmt(
            "
		DELETE FROM file_versions
		WHERE NOT EXISTS (SELECT 1 FROM files f WHERE f.version_idx = idx)
	",
        )
        .exec([])
        .map_err(|err| wrap!(err, "delete versions"))?;
    l.debug_context(
        ctx,
        "Removed old file versions",
        &[Attr::new("affected", aff as i64)],
    );

    Ok(())
}

fn garbage_collect_old_deleted_locked(ctx: &Context, fdb: &FolderDB) -> Result<(), Error> {
    let l = slogutil::logger(Some(&fdb.sl)).with(&[
        Attr::new("folder", fdb.folder_id.as_str()),
        Attr::new("fdb", fdb.base_name.as_str()),
    ]);
    if fdb.delete_retention.is_zero() {
        slogutil::logger(Some(&fdb.sl)).debug_context(
            ctx,
            "Delete retention is infinite, skipping cleanup",
            &[],
        );
        return Ok(());
    }

    // Remove deleted files that are marked as not needed (we have processed
    // them) and they were deleted more than MaxDeletedFileAge ago.
    l.debug_context(
        ctx,
        "Forgetting deleted files",
        &[Attr::new("retention", fdb.delete_retention)],
    );
    let cutoff = go::time::now().add_nanos(-(fdb.delete_retention.as_nanos() as i64));
    let aff = fdb
        .stmt(
            "
		DELETE FROM files
		WHERE deleted AND modified < ? AND local_flags & {{.FlagLocalNeeded}} == 0
	",
        )
        .exec([cutoff.unix_nano()])
        .map_err(|err| wrap!(err))?;
    l.debug_context(
        ctx,
        "Removed old deleted file records",
        &[Attr::new("affected", aff as i64)],
    );
    Ok(())
}

fn garbage_collect_blocklists_and_blocks_locked(
    ctx: &Context,
    fdb: &FolderDB,
) -> Result<(), Error> {
    // Remove all blocklists not referred to by any files and, by extension,
    // any blocks not referred to by a blocklist. This is an expensive
    // operation when run normally, especially if there are a lot of blocks
    // to collect.
    //
    // We make this orders of magnitude faster by disabling foreign keys for
    // the transaction and doing the cleanup manually. This requires using
    // an explicit connection and disabling foreign keys before starting the
    // transaction. We make sure to clean up on the way out.

    let conn = fdb.sql.conn().map_err(|err| wrap!(err))?;
    let conn: &Connection = &conn;

    conn.execute_batch("PRAGMA foreign_keys = 0")
        .map_err(|err| wrap!(err))?;
    go::defer!({
        let _ = conn.execute_batch("PRAGMA foreign_keys = 1");
    });

    let tx = Tx::begin(conn).map_err(|err| wrap!(err))?;

    // Both blocklists and blocks refer to blocklists_hash from the files table.
    for table in ["blocklists", "blocks"] {
        // Count the number of rows
        let rows: i64 = tx
            .get(&format!("SELECT count(*) FROM {table}"), [])
            .map_err(|err| wrap!(err))?;

        let chunks = GC_MIN_CHUNKS.max(rows / GC_CHUNK_SIZE);
        let l = slogutil::logger(Some(&fdb.sl)).with(&[
            Attr::new("folder", fdb.folder_id.as_str()),
            Attr::new("fdb", fdb.base_name.as_str()),
            Attr::new("table", table),
            Attr::new("rows", rows),
            Attr::new("chunks", chunks),
        ]);

        // Process rows in chunks up to a given time limit. We always use at
        // least gcMinChunks chunks, then increase the number as the number of rows
        // exceeds gcMinChunks*gcChunkSize.
        let t0 = Instant::now();
        for (i, br) in random_blob_ranges(chunks as usize).iter().enumerate() {
            if t0.elapsed() > GC_MAX_RUNTIME {
                l.info_context(
                    ctx,
                    "GC was interrupted due to exceeding time limit",
                    &[
                        Attr::new("processed", i as i64),
                        Attr::new("runtime", t0.elapsed()),
                    ],
                );
                break;
            }

            // The limit column must be an indexed column with a mostly random distribution of blobs.
            // That's the blocklist_hash column for blocklists, and the hash column for blocks.
            let mut limit_column = format!("{table}.blocklist_hash");
            if table == "blocks" {
                limit_column = "blocks.hash".to_string();
            }

            let q = format!(
                "
				DELETE FROM {}
				WHERE {} AND NOT EXISTS (
					SELECT 1 FROM files WHERE files.blocklist_hash = {}.blocklist_hash
				)",
                table,
                br.sql(&limit_column),
                table
            );

            let res = tx
                .exec(&q, [])
                .map_err(|err| wrap!(err, format!("delete from {table}")))?;
            l.debug_context(
                ctx,
                "GC query result",
                &[
                    Attr::new("processed", i as i64),
                    Attr::new("runtime", t0.elapsed()),
                    Attr::new(
                        "result",
                        slogutil::expensive(move || {
                            Value::group(vec![Attr::new("rows", res as i64)])
                        }),
                    ),
                ],
            );
        }
    }

    tx.commit().map_err(|err| wrap!(err))
}

/// blobRange defines a range for blob searching. A range is open ended if
/// start or end is nil.
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct BlobRange {
    start: Option<Vec<u8>>,
    end: Option<Vec<u8>>,
}

impl BlobRange {
    /// SQL returns the SQL where clause for the given range, e.g.
    /// `column >= x'49249248' AND column < x'6db6db6c'`
    pub(crate) fn sql(&self, name: &str) -> String {
        let mut sb = String::new();
        if let Some(start) = &self.start {
            let _ = write!(sb, "{name} >= x'{}'", hex(start));
        }
        if self.start.is_some() && self.end.is_some() {
            sb.push_str(" AND ");
        }
        if let Some(end) = &self.end {
            let _ = write!(sb, "{name} < x'{}'", hex(end));
        }
        sb
    }
}

fn hex(bs: &[u8]) -> String {
    data_encoding::HEXLOWER.encode(bs)
}

/// randomBlobRanges returns n blobRanges in random order
fn random_blob_ranges(n: usize) -> Vec<BlobRange> {
    let mut ranges = blob_ranges(n);
    rand::shuffle(&mut ranges);
    ranges
}

/// blobRanges returns n blobRanges
pub(crate) fn blob_ranges(n: usize) -> Vec<BlobRange> {
    // We use three byte (24 bit) prefixes to get fairly granular ranges and easy bit
    // conversions.
    let range_size = (1usize << 24) / n;
    let mut ranges = Vec::with_capacity(n);
    let mut prev: Option<Vec<u8>> = None;
    for i in 0..n {
        let mut pref = None;
        if i < n - 1 {
            let end = (i + 1) * range_size;
            pref = Some(int_to_blob(end));
        }
        ranges.push(BlobRange {
            start: prev,
            end: pref.clone(),
        });
        prev = pref;
    }
    ranges
}

fn int_to_blob(n: usize) -> Vec<u8> {
    let pref = (n as u32).to_be_bytes();
    // first byte is always zero and not part of the range
    pref[1..].to_vec()
}
