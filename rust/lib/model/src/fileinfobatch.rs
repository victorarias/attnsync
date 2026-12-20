// Conversion of lib/model/fileinfobatch.go.

use go::errors::Error;
use protocol::FileInfo;

/// How many files to send in each Index/IndexUpdate message.
pub const MAX_BATCH_SIZE_FILES: usize = 1000;
/// How many blocks to send in each Index/IndexUpdate message.
pub const MAX_BATCH_SIZE_BLOCKS: usize = 5000;

/// The batch's flush function: Go's `func([]protocol.FileInfo) error`.
pub type FlushFn = Box<dyn FnMut(&[FileInfo]) -> Result<(), Error> + Send>;

/// FileInfoBatch is a utility to do file operations on the database in suitably
/// sized batches.
pub struct FileInfoBatch {
    pub(crate) infos: Vec<FileInfo>,
    pub(crate) nblocks: usize,
    pub(crate) flush_fn: Option<FlushFn>,
    pub(crate) error: Option<Error>,
}

pub fn new_file_info_batch(fn_: Option<FlushFn>) -> FileInfoBatch {
    FileInfoBatch {
        infos: Vec::new(),
        nblocks: 0,
        flush_fn: fn_,
        error: None,
    }
}

impl FileInfoBatch {
    pub fn set_flush_func(&mut self, fn_: FlushFn) {
        self.flush_fn = Some(fn_);
    }

    pub fn append(&mut self, f: FileInfo) {
        if self.error.is_some() {
            panic!("bug: calling append on a failed batch");
        }
        if self.infos.capacity() == 0 {
            self.infos.reserve(MAX_BATCH_SIZE_FILES);
        }
        self.nblocks += f.blocks.len();
        self.infos.push(f);
    }

    pub fn full(&self) -> bool {
        self.infos.len() >= MAX_BATCH_SIZE_FILES || self.nblocks >= MAX_BATCH_SIZE_BLOCKS
    }

    pub fn flush_if_full(&mut self) -> Result<(), Error> {
        if let Some(err) = &self.error {
            return Err(err.clone());
        }
        if self.full() {
            return self.flush();
        }
        Ok(())
    }

    pub fn flush(&mut self) -> Result<(), Error> {
        if let Some(err) = &self.error {
            return Err(err.clone());
        }
        if self.infos.is_empty() {
            return Ok(());
        }
        let flush_fn = self
            .flush_fn
            .as_mut()
            .expect("FileInfoBatch flushed without a flush function");
        if let Err(err) = flush_fn(&self.infos) {
            self.error = Some(err.clone());
            return Err(err);
        }
        self.reset();
        Ok(())
    }

    pub fn reset(&mut self) {
        self.infos = Vec::new();
        self.error = None;
        self.nblocks = 0;
    }
}
