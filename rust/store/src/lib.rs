//! Per-folder SQLite store for attnsync (`paths`, `agreed`, `meta`, `intents`,
//! `accepted`, `offers` — schema v1).
//!
//! Production runs SQLite's native OS VFS on one dedicated OS thread per folder
//! ([`DbBackend::Native`]). The simulation runs SQLite inline on its single
//! runtime thread through a minimal VFS (`sqlite3_io_methods.iVersion = 1`)
//! backed by [`VfsDisk`] ([`DbBackend::Vfs`]), so every database write, sync,
//! truncate, and delete goes through the simulation's crash, torn-write, and
//! power-loss faults.

mod foreign;
mod panics;
mod schema;
mod store;
mod types;
mod vfs;

pub use foreign::read_copy;
pub use panics::{catch, catch_in, caught, is_catching, panic_message};
pub use schema::CURRENT_SCHEMA_VERSION;
pub use store::Store;
pub use types::{
    AcceptedOp, AgreedBatch, AgreedRow, AgreedStamp, AgreedTermMode, EntryKind, FolderMeta, Frozen,
    Hash, Intent, IntentCompletion, IntentOp, NewIntent, NfcPath, NotedOffer, OfferedChange,
    PathRow, Role, StoreError, Written,
};
pub use vfs::{DbBackend, VfsAccess, VfsDisk, VfsFile};
