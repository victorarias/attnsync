//! Conversion of `lib/stats`: per-device (last seen, last connection duration) and per-folder (last file, last scan) statistics kept in a `db::Typed` namespace.

mod device;
mod folder;

#[cfg(test)]
mod stats_test;

pub use device::{DeviceStatistics, DeviceStatisticsReference, new_device_statistics_reference};
pub use folder::{
    FolderStatistics, FolderStatisticsReference, LastFile, new_folder_statistics_reference,
};
