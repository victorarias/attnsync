//! Staging: a new file, folder or symlink is written whole and made durable in
//! `<folder>/.attn/stage/` before one call puts it at its path.

use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::SystemTime;

use attnsync_store::{EntryKind, Hash};

use crate::swap::SwapError;
use crate::{Disk, DiskFile, FileType, Meta, is_special_file_error};

const MIN_FREE_PERCENT: u128 = 1;

/// Receipt: the Notebook has ~35,000 files, so three times that many leftover
/// stage names means the stage folder is broken.
const MAX_STAGE_NAME_ATTEMPTS: usize = 100_000;

/// Per-folder monotonic allocator for `.attn/stage/` filenames.
#[derive(Debug, Default)]
pub struct StageAllocator(AtomicU64);

impl StageAllocator {
    pub fn new() -> Self {
        Self(AtomicU64::new(0))
    }

    pub(crate) fn next_id(&self) -> u64 {
        self.0.fetch_add(1, Ordering::Relaxed) + 1
    }
}

#[derive(Debug)]
pub struct StagedFile {
    pub stage_name: String,
    pub stage_abs: PathBuf,
    pub hash: Hash,
    pub exec: bool,
    pub inode: u64,
}

pub struct StageWriter<D: Disk> {
    disk: D,
    stage_dir: PathBuf,
    stage_name: String,
    stage_abs: PathBuf,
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
        let (stage_name, stage_abs, file) =
            create_unique_stage_file(&disk, &stage_dir, alloc).await?;
        Ok(Self {
            disk,
            stage_dir,
            stage_name,
            stage_abs,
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
            self.disk.set_mode(&self.stage_abs, mode).await?;
        }
        self.disk.set_mtime(&self.stage_abs, mtime).await?;
        f.sync().await?;
        drop(f);
        self.disk.sync_dir(&self.stage_dir).await?;
        Ok(StagedFile {
            stage_name: self.stage_name,
            stage_abs: self.stage_abs,
            hash: actual,
            exec,
            inode: meta.inode,
        })
    }

    /// Aborts a partial download before it ever entered an intent or user path.
    pub async fn abort(mut self) {
        self.file.take();
        let _ = self.disk.remove_file(&self.stage_abs).await;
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
}

pub(crate) async fn prepare_stage<D: Disk>(
    disk: &D,
    stage_dir: &Path,
    alloc: &StageAllocator,
    content: StagedContent,
) -> Result<PreparedStage, SwapError> {
    match content {
        StagedContent::StagedFile(sf) => Ok(PreparedStage {
            stage_name: sf.stage_name,
            stage_abs: sf.stage_abs,
            inode: sf.inode,
            kind: EntryKind::File {
                hash: sf.hash,
                exec: sf.exec,
            },
        }),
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
            let sf = w.finish(hash, exec, mtime).await?;
            Ok(PreparedStage {
                stage_name: sf.stage_name,
                stage_abs: sf.stage_abs,
                inode: sf.inode,
                kind: EntryKind::File {
                    hash: sf.hash,
                    exec: sf.exec,
                },
            })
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
            })
        }
    }
}

async fn create_unique_stage_file<D: Disk>(
    disk: &D,
    stage_dir: &Path,
    alloc: &StageAllocator,
) -> Result<(String, PathBuf, D::File), SwapError> {
    for _ in 0..MAX_STAGE_NAME_ATTEMPTS {
        let name = format!("stage-{}", alloc.next_id());
        let abs = stage_dir.join(&name);
        match disk.create_new(&abs).await {
            Ok(f) => return Ok((name, abs, f)),
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => continue,
            Err(e) => return Err(SwapError::Io(e)),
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
        let name = format!("stage-{}", alloc.next_id());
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
