//! Reading what is at a path: its kind and content, its exact spelling, and
//! which errors mean what. Nothing here changes the disk.

use std::future::Future;
use std::io;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::time::{SystemTime, UNIX_EPOCH};

use attnsync_store::{EntryKind, Hash, NfcPath, PathRow, Written};
use unicode_normalization::UnicodeNormalization;

use crate::ignore::IgnoreList;
use crate::scan::{conflict_fields, is_racy_ctime};
use crate::swap::SwapError;
use crate::{Disk, DiskFile, FileType, FsBehavior, Meta, is_special_file_error, is_symlink_error};

/// What is at a path. `Unreadable` covers a file that gives EACCES or EIO, a
/// special file, and a symlink whose target is not UTF-8.
pub(crate) enum EntryState {
    Absent,
    Dir { inode: u64 },
    Readable { kind: EntryKind },
    Unreadable,
}

pub(crate) async fn classify_entry<D: Disk>(disk: &D, abs: &Path) -> Result<EntryState, SwapError> {
    let meta = match disk.lstat(abs).await {
        Ok(m) => m,
        Err(e) if is_missing_or_not_dir(&e) => return Ok(EntryState::Absent),
        Err(e) if is_special_file_error(&e) => return Ok(EntryState::Unreadable),
        Err(e) => return Err(SwapError::Io(e)),
    };
    if meta.file_type == FileType::Dir {
        return Ok(EntryState::Dir { inode: meta.inode });
    }
    match read_entry_kind(disk, abs, &meta).await {
        Ok(kind) => Ok(EntryState::Readable { kind }),
        Err(SwapError::Io(e)) if is_unreadable_err(&e) => Ok(EntryState::Unreadable),
        // Someone removed or replaced it between the two calls, so what
        // `lstat` saw is gone.
        Err(SwapError::Io(e))
            if is_missing_or_not_dir(&e) || e.kind() == io::ErrorKind::IsADirectory =>
        {
            Ok(EntryState::Absent)
        }
        Err(e) => Err(e),
    }
}

/// Mostly notes are read here, and each read makes its room first.
const CHUNK: usize = 128 << 10;

pub(crate) async fn read_entry_kind<D: Disk>(
    disk: &D,
    abs: &Path,
    meta: &Meta,
) -> Result<EntryKind, SwapError> {
    match meta.file_type {
        FileType::Dir => Ok(EntryKind::Folder),
        FileType::Symlink => {
            let target = match disk.read_link(abs).await {
                // It is no symlink any more, so the one that `lstat` saw is gone.
                Err(e) if e.kind() == io::ErrorKind::InvalidInput => {
                    return Err(SwapError::Io(io::ErrorKind::NotFound.into()));
                }
                target => target?,
            };
            let s = target.to_str().ok_or_else(|| {
                SwapError::Io(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("non-UTF-8 symlink target at {}", abs.display()),
                ))
            })?;
            Ok(EntryKind::Symlink {
                target: s.to_owned(),
            })
        }
        FileType::File => {
            let mut f = disk.open(abs).await?;
            let mut hasher = blake3::Hasher::new();
            let mut offset = 0u64;
            loop {
                let chunk = f.read_at(offset, CHUNK).await?;
                if chunk.is_empty() {
                    break;
                }
                hasher.update(&chunk);
                offset = offset.checked_add(chunk.len() as u64).ok_or_else(|| {
                    SwapError::InvalidArgument("file read offset overflow".into())
                })?;
            }
            Ok(EntryKind::File {
                hash: Hash(*hasher.finalize().as_bytes()),
                exec: meta.exec,
            })
        }
    }
}

pub(crate) async fn check_exact_spelling<D: Disk>(
    disk: &D,
    root: &Path,
    rel: &NfcPath,
    beh: FsBehavior,
    check_leaf: bool,
) -> Result<Result<Option<()>, String>, SwapError> {
    if beh.case_sensitive && beh.normalization_sensitive {
        return Ok(Ok(Some(())));
    }
    let segs: Vec<&str> = rel.as_str().split('/').collect();
    let count = if check_leaf {
        segs.len()
    } else {
        segs.len().saturating_sub(1)
    };
    let mut cur_abs = root.to_path_buf();
    let mut cur_rel = String::new();
    for &seg in &segs[..count] {
        cur_abs.push(seg);
        if !cur_rel.is_empty() {
            cur_rel.push('/');
        }
        match disk.exact_name(&cur_abs).await {
            Ok(actual) => {
                let actual_nfc: String = actual.to_string_lossy().nfc().collect();
                if actual_nfc != seg {
                    cur_rel.push_str(&actual_nfc);
                    return Ok(Err(cur_rel));
                }
                cur_rel.push_str(seg);
            }
            Err(e) if is_missing_or_not_dir(&e) => return Ok(Ok(None)),
            Err(e) => return Err(SwapError::Io(e)),
        }
    }
    Ok(Ok(Some(())))
}

pub(crate) async fn entry_meta_with_exact_spelling<D: Disk>(
    disk: &D,
    root: &Path,
    rel: &NfcPath,
    beh: FsBehavior,
) -> Result<Option<Meta>, SwapError> {
    if !matches!(
        check_exact_spelling(disk, root, rel, beh, true).await?,
        Ok(Some(()))
    ) {
        return Ok(None);
    }
    match disk.lstat(&join_rel_to_root(root, rel)).await {
        Ok(m) => Ok(Some(m)),
        Err(e) if is_missing_or_not_dir(&e) || is_special_file_error(&e) => Ok(None),
        Err(e) => Err(SwapError::Io(e)),
    }
}

/// Whether the row was made from this very entry, so its hash needs no reading.
pub(crate) fn row_is_of(row: &PathRow, meta: &Meta) -> bool {
    matches!(row.kind, EntryKind::File { exec, .. } if exec == meta.exec)
        && !row.racy
        && row.inode == meta.inode
        && row.device == meta.device
        && row.size == meta.len
        && row.mtime == meta.mtime
        && row.ctime == meta.ctime
}

pub(crate) fn build_path_row(
    rel: &NfcPath,
    kind: EntryKind,
    meta: &Meta,
    op_start: SystemTime,
    now: SystemTime,
) -> PathRow {
    let (is_conflict, original) = conflict_fields(rel);
    let racy = matches!(kind, EntryKind::File { .. }) && is_racy_ctime(meta.ctime, op_start, now);
    let size = if matches!(kind, EntryKind::File { .. }) {
        meta.len
    } else {
        0
    };
    PathRow {
        path: rel.clone(),
        kind,
        size,
        mtime: meta.mtime,
        ctime: meta.ctime,
        racy,
        inode: meta.inode,
        device: meta.device,
        is_conflict,
        original,
    }
}

/// The row for `kind` at a path that holds something else by now. The next
/// scan hashes the file and finds the user's change on top of `kind`. Until then this
/// row is what other machines hear of, and they give their file the time in it.
pub(crate) fn racy_synthetic_row(
    path: &NfcPath,
    kind: EntryKind,
    written: Option<Written>,
) -> PathRow {
    let (is_conflict, original) = conflict_fields(path);
    PathRow {
        path: path.clone(),
        kind,
        size: written.map_or(0, |w| w.size),
        mtime: written.map_or(UNIX_EPOCH, |w| w.mtime),
        ctime: UNIX_EPOCH,
        racy: true,
        inode: 0,
        device: 0,
        is_conflict,
        original,
    }
}

pub(crate) fn join_rel_to_root(root: &Path, rel: &NfcPath) -> PathBuf {
    rel.as_str()
        .split('/')
        .fold(root.to_path_buf(), |acc, seg| acc.join(seg))
}

pub(crate) fn parent_of_target(root: &Path, rel: &NfcPath) -> PathBuf {
    match rel.parent() {
        Some(p) => join_rel_to_root(root, &p),
        None => root.to_path_buf(),
    }
}

/// Whether `abs` is a folder (not a symlink to one).
pub(crate) async fn folder_meta<D: Disk>(disk: &D, abs: &Path) -> Result<Option<Meta>, SwapError> {
    match disk.lstat(abs).await {
        Ok(m) if m.file_type == FileType::Dir => Ok(Some(m)),
        Ok(_) => Ok(None),
        Err(e) if is_missing_or_not_dir(&e) || is_special_file_error(&e) => Ok(None),
        Err(e) => Err(SwapError::Io(e)),
    }
}

pub(crate) type JunkPlanFuture<'a> = Pin<
    Box<
        dyn Future<Output = Result<Option<(Vec<(PathBuf, FileType)>, Vec<PathBuf>)>, SwapError>>
            + Send
            + 'a,
    >,
>;

pub(crate) fn collect_deletable_junk<'a, D: Disk>(
    disk: &'a D,
    dir_abs: &'a Path,
    ignores: &'a IgnoreList,
    beh: FsBehavior,
) -> JunkPlanFuture<'a> {
    Box::pin(async move {
        let entries = disk.read_dir(dir_abs).await?;
        let mut plan = Vec::new();
        let mut ro_dirs = Vec::new();
        for entry in entries {
            let Some(name_str) = entry.name.to_str() else {
                return Ok(None);
            };
            if !ignores.is_deletable_junk(name_str, beh) {
                return Ok(None);
            }
            let child_abs = dir_abs.join(&entry.name);
            if entry.file_type == FileType::Dir {
                if !disk.lstat(&child_abs).await?.owner_writable {
                    ro_dirs.push(child_abs.clone());
                }
                let Some((sub_plan, sub_ro)) =
                    collect_deletable_junk(disk, &child_abs, ignores, beh).await?
                else {
                    return Ok(None);
                };
                ro_dirs.extend(sub_ro);
                plan.extend(sub_plan);
            }
            plan.push((child_abs, entry.file_type));
        }
        Ok(Some((plan, ro_dirs)))
    })
}

fn is_eio(err: &io::Error) -> bool {
    err.raw_os_error() == Some(rustix::io::Errno::IO.raw_os_error())
}

pub(crate) fn is_unreadable_err(err: &io::Error) -> bool {
    matches!(
        err.kind(),
        io::ErrorKind::PermissionDenied | io::ErrorKind::InvalidData
    ) || is_eio(err)
        || is_special_file_error(err)
}

pub(crate) fn is_missing_or_not_dir(err: &io::Error) -> bool {
    matches!(
        err.kind(),
        io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
    ) || is_symlink_error(err)
}

pub(crate) fn is_exists_or_is_dir(err: &io::Error) -> bool {
    matches!(
        err.kind(),
        io::ErrorKind::AlreadyExists | io::ErrorKind::IsADirectory
    )
}

/// The call failed and changed nothing, and would fail the same way again.
pub(crate) fn is_deterministic_non_mutating_io(err: &io::Error) -> bool {
    matches!(
        err.kind(),
        io::ErrorKind::PermissionDenied
            | io::ErrorKind::InvalidInput
            | io::ErrorKind::NotFound
            | io::ErrorKind::NotADirectory
            | io::ErrorKind::IsADirectory
            | io::ErrorKind::AlreadyExists
            | io::ErrorKind::DirectoryNotEmpty
            | io::ErrorKind::CrossesDevices
    ) || is_symlink_error(err)
}
