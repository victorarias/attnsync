//! Conversion of `lib/attnsync`: the embeddable sync engine attn drives over a caller-owned, already authenticated byte stream.

mod attnsync;

#[cfg(test)]
mod attnsync_test;
#[cfg(test)]
mod dropped_folder_test;
#[cfg(test)]
mod import_test;
#[cfg(test)]
mod pull_shutdown_test;
#[cfg(test)]
mod real_index_test;
#[cfg(test)]
mod snapshot_order_test;

pub use attnsync::{
    Conn, Engine, FolderSnapshot, FolderState, UnixAddr, VERSION, configuration, is_conflict, new,
};
