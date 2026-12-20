//! Conversion of `lib/scanner`: a file system scanner and hasher.
//!
//! Package scanner implements a file system scanner and hasher.

mod blockqueue;
mod blocks;
mod debug;
mod walk;

#[cfg(test)]
mod blocks_test;
#[cfg(test)]
mod virtualfs_test;
#[cfg(test)]
mod walk_test;

pub use blockqueue::hash_file;
pub use blocks::{Counter, SHA256_OF_NOTHING, blocks, validate};
pub use walk::{
    Config, CurrentFiler, ScanResult, XattrFilter, create_file_info, walk, walk_without_hashing,
};
