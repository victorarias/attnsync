//! Conversion of `lib/versioner`: file versioning (simple, staggered, trash can and external) and restoring versions.

mod debug;
mod empty_dir_tracker;
#[cfg(test)]
mod empty_dir_tracker_test;
mod external;
#[cfg(test)]
mod external_test;
mod simple;
#[cfg(test)]
mod simple_test;
mod staggered;
#[cfg(test)]
mod staggered_test;
mod trashcan;
#[cfg(test)]
mod trashcan_test;
mod util;
mod versioner;

pub use util::{DEFAULT_PATH, ERR_DIRECTORY, tag_filename, untag_filename};
pub use versioner::{
    ERR_RESTORATION_NOT_SUPPORTED, FileVersion, TIME_FORMAT, Versioner, new,
};
