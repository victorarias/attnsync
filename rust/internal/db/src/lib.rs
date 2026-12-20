//! Conversion of `internal/db`: the database interface (files, counts, index IDs, mtimes, a key-value store) and the typed and observed stores built on it.

mod counts;
mod interface;
mod observed;
mod typed;

pub use counts::Counts;
pub use interface::{
    BlockMapEntry, DB, DBService, ErrFn, FileMetadata, KV, KeyValue, UpdateOption, UpdateOptions,
    with_skip_block_index,
};
pub use observed::{ObservedDB, ObservedDevice, ObservedFolder, PendingFolder, new_observed_db};
pub use typed::{ERR_NO_ROWS, Typed, new_misc_db, new_typed};
