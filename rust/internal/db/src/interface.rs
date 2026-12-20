// Conversion of internal/db/interface.go.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use go::chan::Receiver;
use go::errors::Error;
use go::iter::Seq;
use go::time::Time;
use protocol::{
    DeviceID, FILE_INFO_TYPE_DIRECTORY, FLAG_LOCAL_RECEIVE_ONLY, FileInfo, FileInfoType, FlagLocal,
    IndexID, LOCAL_CONFLICT_FLAGS,
};

/// Go's `func() error` returned beside an iterator: how the iteration
/// ended. The same type as `itererr::ErrFn`.
pub type ErrFn<'a> = Box<dyn FnOnce() -> Result<(), Error> + 'a>;

pub trait DBService: suture::Service {
    /// Starts maintenance asynchronously, if not already running
    /// Returns a channel that will receive the result when the requested maintenance finishes
    fn start_maintenance(&self) -> Receiver<Result<(), Error>>;

    /// Returns the last time database maintenance completed
    /// This will return time zero when database maintenance has never completed successfully.
    fn last_maintenance_time(&self) -> Time;
}

/// UpdateOption modifies the behavior of a DB Update call.
pub type UpdateOption = Box<dyn Fn(&mut UpdateOptions) + Send + Sync>;

/// UpdateOptions holds options for a DB Update call.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct UpdateOptions {
    pub skip_block_index: bool,
}

/// WithSkipBlockIndex skips inserting individual blocks into the block
/// index (the "blocks" table). Blocklists are still stored.
pub fn with_skip_block_index() -> UpdateOption {
    Box::new(|o: &mut UpdateOptions| {
        o.skip_block_index = true;
    })
}

pub trait DB: KV {
    /// Create a service that performs database maintenance periodically (no
    /// more often than the requested interval)
    fn service(&self, maintenance_interval: Duration) -> Arc<dyn DBService>;

    // Basics
    fn update(
        &self,
        folder: &str,
        device: DeviceID,
        fs: &[FileInfo],
        opts: &[UpdateOption],
    ) -> Result<(), Error>;
    fn close(&self) -> Result<(), Error>;

    // Single files
    fn get_device_file(
        &self,
        folder: &str,
        device: DeviceID,
        file: &str,
    ) -> Result<Option<FileInfo>, Error>;
    fn get_global_availability(&self, folder: &str, file: &str) -> Result<Vec<DeviceID>, Error>;
    fn get_global_file(&self, folder: &str, file: &str) -> Result<Option<FileInfo>, Error>;

    // File iterators
    //
    // n.b. there is a slight inconsistency in the return types where some
    // return a FileInfo iterator and some a FileMetadata iterator. The
    // latter is more lightweight, and the discrepancy depends on how the
    // functions tend to be used. We can introduce more variations as
    // required.
    fn all_global_files(&self, folder: &str) -> (Seq<'_, FileMetadata>, ErrFn<'_>);
    fn all_global_files_prefix(
        &self,
        folder: &str,
        prefix: &str,
    ) -> (Seq<'_, FileMetadata>, ErrFn<'_>);
    fn all_local_files(&self, folder: &str, device: DeviceID) -> (Seq<'_, FileInfo>, ErrFn<'_>);
    fn all_local_files_by_sequence(
        &self,
        folder: &str,
        device: DeviceID,
        start_seq: i64,
        limit: i64,
    ) -> (Seq<'_, FileInfo>, ErrFn<'_>);
    fn all_local_files_with_prefix(
        &self,
        folder: &str,
        device: DeviceID,
        prefix: &str,
    ) -> (Seq<'_, FileInfo>, ErrFn<'_>);
    fn all_local_files_with_blocks_hash(
        &self,
        folder: &str,
        h: &[u8],
    ) -> (Seq<'_, FileMetadata>, ErrFn<'_>);
    fn all_needed_global_files(
        &self,
        folder: &str,
        device: DeviceID,
        order: config::PullOrder,
        limit: i64,
        offset: i64,
    ) -> (Seq<'_, FileInfo>, ErrFn<'_>);
    fn all_local_blocks_with_hash(
        &self,
        folder: &str,
        hash: &[u8],
    ) -> (Seq<'_, BlockMapEntry>, ErrFn<'_>);

    // Block index management
    fn drop_block_index(&self, folder: &str) -> Result<(), Error>;
    fn populate_block_index(&self, folder: &str) -> Result<(), Error>;

    // Cleanup
    fn drop_all_files(&self, folder: &str, device: DeviceID) -> Result<(), Error>;
    fn drop_folder_device(&self, folder: &str, device: DeviceID) -> Result<(), Error>;
    fn drop_device(&self, device: DeviceID) -> Result<(), Error>;
    fn drop_files_named(
        &self,
        folder: &str,
        device: DeviceID,
        names: &[String],
    ) -> Result<(), Error>;
    fn drop_folder(&self, folder: &str) -> Result<(), Error>;

    // Various metadata
    fn get_device_sequence(&self, folder: &str, device: DeviceID) -> Result<i64, Error>;
    fn list_folders(&self) -> Result<Vec<String>, Error>;
    fn list_devices_for_folder(&self, folder: &str) -> Result<Vec<DeviceID>, Error>;
    fn remote_sequences(&self, folder: &str) -> Result<HashMap<DeviceID, i64>, Error>;

    // Counts
    fn count_global(&self, folder: &str) -> Result<Counts, Error>;
    fn count_local(&self, folder: &str, device: DeviceID) -> Result<Counts, Error>;
    fn count_need(&self, folder: &str, device: DeviceID) -> Result<Counts, Error>;
    fn count_receive_only_changed(&self, folder: &str) -> Result<Counts, Error>;

    // Index IDs
    fn drop_all_index_ids(&self) -> Result<(), Error>;
    fn get_index_id(&self, folder: &str, device: DeviceID) -> Result<IndexID, Error>;
    fn set_index_id(&self, folder: &str, device: DeviceID, id: IndexID) -> Result<(), Error>;

    // MtimeFS
    fn delete_mtime(&self, folder: &str, name: &str) -> Result<(), Error>;
    fn get_mtime(&self, folder: &str, name: &str) -> (Time, Time);
    fn put_mtime(
        &self,
        folder: &str,
        name: &str,
        ondisk: Time,
        virtual_: Time,
    ) -> Result<(), Error>;
}

/// Generic KV store
pub trait KV: Send + Sync {
    fn get_kv(&self, key: &str) -> Result<Vec<u8>, Error>;
    fn put_kv(&self, key: &str, val: &[u8]) -> Result<(), Error>;
    fn delete_kv(&self, key: &str) -> Result<(), Error>;
    fn prefix_kv(&self, prefix: &str) -> (Seq<'_, KeyValue>, ErrFn<'_>);
}

use crate::Counts;

#[derive(Clone, Debug, Default, PartialEq)]
pub struct BlockMapEntry {
    pub blocklist_hash: Vec<u8>,
    pub offset: i64,
    pub block_index: i64,
    pub size: i64,
    pub file_name: String,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct KeyValue {
    pub key: String,
    pub value: Vec<u8>,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct FileMetadata {
    pub name: String,
    pub sequence: i64,
    pub mod_nanos: i64,
    pub size: i64,
    pub local_flags: FlagLocal,
    pub r#type: FileInfoType,
    pub deleted: bool,
}

impl FileMetadata {
    pub fn mod_time(&self) -> Time {
        go::time::unix(0, self.mod_nanos)
    }

    pub fn is_receive_only_changed(&self) -> bool {
        self.local_flags & FLAG_LOCAL_RECEIVE_ONLY != FlagLocal(0)
    }

    pub fn is_directory(&self) -> bool {
        self.r#type == FILE_INFO_TYPE_DIRECTORY
    }

    pub fn should_conflict(&self) -> bool {
        self.local_flags & LOCAL_CONFLICT_FLAGS != FlagLocal(0)
    }

    pub fn is_invalid(&self) -> bool {
        self.local_flags.is_invalid()
    }
}
