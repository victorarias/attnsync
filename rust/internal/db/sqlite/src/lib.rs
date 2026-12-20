//! Conversion of `internal/db/sqlite`: the SQLite index database (a main database of folders and one database per folder of files, blocks, counts, index IDs and mtimes), on rusqlite.

mod basedb;
mod db_folderdb;
mod db_kv;
mod db_open;
mod db_open_cgo;
mod db_prepared;
mod db_service;
mod db_stats;
mod db_update;
mod debug;
mod folderdb_counts;
mod folderdb_global;
mod folderdb_indexid;
mod folderdb_local;
mod folderdb_mtimes;
mod folderdb_open;
mod folderdb_update;
mod slices_sort;
mod sqldb;
mod util;

#[cfg(test)]
mod db_global_test;
#[cfg(test)]
mod db_indexid_test;
#[cfg(test)]
mod db_local_test;
#[cfg(test)]
mod db_mtimes_test;
#[cfg(test)]
mod db_real_index_test;
#[cfg(test)]
mod db_service_test;
#[cfg(test)]
mod db_test;
#[cfg(test)]
mod util_test;

pub use db_open::{
    DB, DBOption, OpenSettings, open, open_for_migration, with_delete_retention, with_logger,
};
pub use db_service::Service;
pub use db_stats::{DatabaseStatistics, TableStatistics};
