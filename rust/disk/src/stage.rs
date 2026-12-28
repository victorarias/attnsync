//! Staging: a new file, folder or symlink is written whole in `<folder>/.attn/stage/`, and
//! what is in it is durable, before one call puts it at its path.

use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::SystemTime;

use attnsync_store::{EntryKind, Hash, Written};
use tokio::sync::Notify;

use crate::swap::SwapError;
use crate::{Disk, DiskFile, FileType, Meta, is_special_file_error};

const MIN_FREE_PERCENT: u128 = 1;

/// Receipt: the Notebook has ~35,000 files, so three times that many leftover
/// stage names means the stage folder is broken.
const MAX_STAGE_NAME_ATTEMPTS: usize = 100_000;

/// Gives out the names in `.attn/stage/`. None is ever given twice, so a writer
/// that outlives its folder cannot touch the file of another.
#[derive(Debug)]
pub struct StageAllocator {
    open: u128,
    last: AtomicU64,
    unused: Arc<Unused>,
}

impl StageAllocator {
    /// For one opening of the folder: `open` is a random number of its own. A count
    /// in the table would start again when someone deletes the table.
    pub fn new(open: u128) -> Self {
        Self {
            open,
            last: AtomicU64::new(0),
            unused: Arc::default(),
        }
    }

    fn next_name(&self) -> String {
        let last = self.last.fetch_add(1, Ordering::Relaxed);
        format!("stage-{:032x}-{}", self.open, last + 1)
    }

    /// Waits for a file that nobody will put at its path any more.
    pub(crate) async fn next_unused(&self) -> PathBuf {
        loop {
            if let Some(abs) = self.unused.files.lock().expect("unused stage files").pop() {
                return abs;
            }
            self.unused.added.notified().await;
        }
    }
}

#[derive(Debug, Default)]
struct Unused {
    files: Mutex<Vec<PathBuf>>,
    added: Notify,
}

/// A file in the stage that only its holder knows of. Dropped, it tells the
/// folder to remove the file.
#[derive(Debug)]
struct StageGuard {
    abs: PathBuf,
    unused: Option<Arc<Unused>>,
}

impl StageGuard {
    /// The file is gone, or an intent is about to name it.
    fn release(&mut self) {
        self.unused = None;
    }
}

impl Drop for StageGuard {
    fn drop(&mut self) {
        if let Some(unused) = self.unused.take() {
            let abs = std::mem::take(&mut self.abs);
            unused.files.lock().expect("unused stage files").push(abs);
            unused.added.notify_one();
        }
    }
}

/// A finished file in the stage, for one apply of the folder that staged it.
#[derive(Debug)]
pub struct StagedFile {
    name: String,
    guard: StageGuard,
    open: u128,
    hash: Hash,
    exec: bool,
    inode: u64,
    written: Written,
}

impl StagedFile {
    pub(crate) fn abs(&self) -> &Path {
        &self.guard.abs
    }
}

pub struct StageWriter<D: Disk> {
    disk: D,
    stage_dir: PathBuf,
    name: String,
    guard: StageGuard,
    open: u128,
    file: Option<D::File>,
    hasher: blake3::Hasher,
    written: u64,
}

impl<D: Disk> StageWriter<D> {
    pub async fn begin(
        disk: D,
        stage_dir: PathBuf,
        alloc: &StageAllocator,
        expected_size: u64,
    ) -> Result<Self, SwapError> {
        check_free_space(&disk, &stage_dir, expected_size).await?;
        let (name, guard, file) = create_unique_stage_file(&disk, &stage_dir, alloc).await?;
        Ok(Self {
            disk,
            stage_dir,
            name,
            guard,
            open: alloc.open,
            file: Some(file),
            hasher: blake3::Hasher::new(),
            written: 0,
        })
    }

    pub async fn write_chunk(&mut self, bytes: &[u8]) -> Result<(), SwapError> {
        if bytes.is_empty() {
            return Ok(());
        }
        let f = self
            .file
            .as_mut()
            .ok_or_else(|| SwapError::InvalidArgument("stage writer already finished".into()))?;
        f.write_at(self.written, bytes).await?;
        self.hasher.update(bytes);
        self.written = self
            .written
            .checked_add(bytes.len() as u64)
            .ok_or_else(|| SwapError::InvalidArgument("staged file size overflow".into()))?;
        Ok(())
    }

    pub async fn finish(
        mut self,
        expected_hash: Hash,
        exec: bool,
        mtime: SystemTime,
    ) -> Result<StagedFile, SwapError> {
        let actual = Hash(*self.hasher.finalize().as_bytes());
        if actual != expected_hash {
            self.abort().await;
            return Err(SwapError::HashMismatch {
                expected: expected_hash,
                actual,
            });
        }
        let mut f = self
            .file
            .take()
            .ok_or_else(|| SwapError::InvalidArgument("stage writer already finished".into()))?;
        let meta = f.meta().await?;
        let mode = with_exec(meta.mode, exec);
        if mode != meta.mode {
            self.disk.set_mode(&self.guard.abs, mode).await?;
        }
        self.disk.set_mtime(&self.guard.abs, mtime).await?;
        // Not its name in the stage. If a power loss takes that, the intent reads as not made,
        // and the file is fetched again.
        f.sync().await?;
        drop(f);
        Ok(StagedFile {
            name: self.name,
            guard: self.guard,
            open: self.open,
            hash: actual,
            exec,
            inode: meta.inode,
            written: Written {
                size: self.written,
                mtime,
            },
        })
    }

    /// Aborts a partial download before it ever entered an intent or user path.
    pub async fn abort(mut self) {
        self.file.take();
        let _ = self.disk.remove_file(&self.guard.abs).await;
        self.guard.release();
        let _ = self.disk.sync_dir(&self.stage_dir).await;
    }
}

#[derive(Debug)]
pub enum StagedContent {
    StagedFile(StagedFile),
    Bytes {
        bytes: Vec<u8>,
        hash: Hash,
        exec: bool,
        mtime: SystemTime,
    },
    Folder,
    Symlink {
        target: String,
    },
}

pub async fn check_free_space<D: Disk>(disk: &D, dir: &Path, needed: u64) -> Result<(), SwapError> {
    let sp = disk.free_space(dir).await?;
    let rem = sp.available.saturating_sub(needed);
    if sp.total > 0 && u128::from(rem) * 100 < u128::from(sp.total) * MIN_FREE_PERCENT {
        return Err(SwapError::LowDiskSpace {
            available: sp.available,
            total: sp.total,
            needed,
        });
    }
    Ok(())
}

/// `mode` with the executable bit that the entry must have. The x bits change
/// only if that bit does, and then only where the r bit is set. The owner can
/// always read the file, because the engine must.
fn with_exec(mode: u32, exec: bool) -> u32 {
    let mode = mode | 0o400;
    if exec == (mode & 0o100 != 0) {
        mode
    } else if exec {
        mode | ((mode & 0o444) >> 2)
    } else {
        mode & !0o111
    }
}

/// Gives a staged file the permissions of the file that it will replace.
pub(crate) async fn keep_mode_of<D: Disk>(
    disk: &D,
    replaced: &Meta,
    staged: &PreparedStage,
) -> Result<(), SwapError> {
    let EntryKind::File { exec, .. } = staged.kind else {
        return Ok(());
    };
    if replaced.file_type != FileType::File {
        return Ok(());
    }
    let mut f = disk.open(&staged.stage_abs).await?;
    let mode = with_exec(replaced.mode, exec);
    if f.meta().await?.mode != mode {
        disk.set_mode(&staged.stage_abs, mode).await?;
        f.sync().await?;
    }
    Ok(())
}

pub(crate) struct PreparedStage {
    pub(crate) stage_name: String,
    pub(crate) stage_abs: PathBuf,
    pub(crate) inode: u64,
    pub(crate) kind: EntryKind,
    pub(crate) written: Written,
}

impl PreparedStage {
    fn file(mut staged: StagedFile) -> Self {
        staged.guard.release();
        Self {
            stage_name: staged.name,
            stage_abs: std::mem::take(&mut staged.guard.abs),
            inode: staged.inode,
            kind: EntryKind::File {
                hash: staged.hash,
                exec: staged.exec,
            },
            written: staged.written,
        }
    }
}

pub(crate) async fn prepare_stage<D: Disk>(
    disk: &D,
    stage_dir: &Path,
    alloc: &StageAllocator,
    content: StagedContent,
) -> Result<PreparedStage, SwapError> {
    match content {
        StagedContent::StagedFile(staged) => {
            if staged.open != alloc.open {
                return Err(SwapError::InvalidArgument(format!(
                    "{} was staged for another folder, or before this one opened",
                    staged.name
                )));
            }
            Ok(PreparedStage::file(staged))
        }
        StagedContent::Bytes {
            bytes,
            hash,
            exec,
            mtime,
        } => {
            let mut w = StageWriter::begin(
                disk.clone(),
                stage_dir.to_path_buf(),
                alloc,
                bytes.len() as u64,
            )
            .await?;
            w.write_chunk(&bytes).await?;
            Ok(PreparedStage::file(w.finish(hash, exec, mtime).await?))
        }
        StagedContent::Folder => {
            check_free_space(disk, stage_dir, 0).await?;
            let (stage_name, stage_abs) = find_free_stage_name(disk, stage_dir, alloc).await?;
            disk.make_dir(&stage_abs).await?;
            let meta = match async {
                disk.sync_dir(stage_dir).await?;
                disk.lstat(&stage_abs).await
            }
            .await
            {
                Ok(m) => m,
                Err(e) => {
                    let _ = disk.remove_empty_dir(&stage_abs).await;
                    let _ = disk.sync_dir(stage_dir).await;
                    return Err(SwapError::Io(e));
                }
            };
            Ok(PreparedStage {
                stage_name,
                stage_abs,
                inode: meta.inode,
                kind: EntryKind::Folder,
                written: Written {
                    size: 0,
                    mtime: meta.mtime,
                },
            })
        }
        StagedContent::Symlink { target } => {
            check_free_space(disk, stage_dir, target.len() as u64).await?;
            let (stage_name, stage_abs) = find_free_stage_name(disk, stage_dir, alloc).await?;
            disk.make_symlink(Path::new(&target), &stage_abs).await?;
            let meta = match async {
                disk.sync_dir(stage_dir).await?;
                disk.lstat(&stage_abs).await
            }
            .await
            {
                Ok(m) => m,
                Err(e) => {
                    let _ = disk.remove_file(&stage_abs).await;
                    let _ = disk.sync_dir(stage_dir).await;
                    return Err(SwapError::Io(e));
                }
            };
            Ok(PreparedStage {
                stage_name,
                stage_abs,
                inode: meta.inode,
                kind: EntryKind::Symlink { target },
                written: Written {
                    size: 0,
                    mtime: meta.mtime,
                },
            })
        }
    }
}

async fn create_unique_stage_file<D: Disk>(
    disk: &D,
    stage_dir: &Path,
    alloc: &StageAllocator,
) -> Result<(String, StageGuard, D::File), SwapError> {
    for _ in 0..MAX_STAGE_NAME_ATTEMPTS {
        let name = alloc.next_name();
        let mut guard = StageGuard {
            abs: stage_dir.join(&name),
            unused: Some(alloc.unused.clone()),
        };
        match disk.create_new(&guard.abs).await {
            Ok(f) => return Ok((name, guard, f)),
            Err(e) => {
                guard.release();
                if e.kind() != io::ErrorKind::AlreadyExists {
                    return Err(SwapError::Io(e));
                }
            }
        }
    }
    Err(SwapError::Io(io::Error::new(
        io::ErrorKind::AlreadyExists,
        "exhausted stage filenames",
    )))
}

pub(crate) async fn find_free_stage_name<D: Disk>(
    disk: &D,
    stage_dir: &Path,
    alloc: &StageAllocator,
) -> Result<(String, PathBuf), SwapError> {
    for _ in 0..MAX_STAGE_NAME_ATTEMPTS {
        let name = alloc.next_name();
        let abs = stage_dir.join(&name);
        match disk.lstat(&abs).await {
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok((name, abs)),
            Ok(_) => continue,
            Err(e) if is_special_file_error(&e) => continue,
            Err(e) => return Err(SwapError::Io(e)),
        }
    }
    Err(SwapError::Io(io::Error::new(
        io::ErrorKind::AlreadyExists,
        "exhausted stage filenames",
    )))
}
