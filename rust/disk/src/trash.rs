//! 30-day rename-only trash storage for overwritten, deleted, and displaced
//! entries.
//!
//! - **Rename-only:** never copies and unlinks. Preserves the original inode
//!   (so any program still writing through an open file descriptor writes into
//!   the trashed file, never into a lost unlinked inode) and uses no temporary
//!   files or reserved filename prefixes in trash.
//! - **Same-FS fallback:** if `trash_dir` cannot take the entry (it is on
//!   another filesystem, full, unmounted, or not a folder), the entry goes to
//!   `<root>/.attn/trash` on the folder's own filesystem, so no state of the
//!   trash stops the folder. [`prune_folder_trash`] prunes both roots.
//! - **30-day retention stamped before rename:** `set_mtime(src, now)` and
//!   `sync` run while the entry is still in stage, BEFORE `rename_noreplace`,
//!   so a crash can never leave an old mtime in trash.

use std::ffi::OsString;
use std::io;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use attnsync_kernel::MAX_SEGMENT_BYTES;
use attnsync_store::NfcPath;
use tokio_util::sync::CancellationToken;

use crate::{Disk, DiskFile, FileType, is_special_file_error, is_symlink_error};

/// Default trash retention period: 30 days (`attnsync-design-v6.md`).
pub const DEFAULT_TRASH_MAX_AGE: Duration = Duration::from_secs(30 * 24 * 3600);

/// Tripwire for disambiguation suffix attempts inside one directory.
///
/// Receipt: the entire Notebook holds ~35,000 files (`attnsync-design-v6.md`);
/// 100,000 attempts (~3× the entire Notebook colliding on a single filename in
/// the same second) matches `attnsync_kernel::conflict::MAX_CONFLICT_ATTEMPTS`.
const MAX_DISAMBIG_ATTEMPTS: u64 = 100_000;

/// Configuration for a folder's trash directory.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TrashConfig {
    pub dir: PathBuf,
    pub max_age: Duration,
}

impl TrashConfig {
    pub fn new(dir: impl Into<PathBuf>) -> Self {
        Self {
            dir: dir.into(),
            max_age: DEFAULT_TRASH_MAX_AGE,
        }
    }
}

/// Returns the on-folder same-filesystem fallback trash directory
/// (`<root>/.attn/trash`), used whenever `trash_dir` cannot take an entry.
pub fn fallback_trash_dir(root: &Path) -> PathBuf {
    root.join(".attn").join("trash")
}

/// Moves `src_abs` into `trash_dir/<rel_path>` by atomic `rename_noreplace`.
/// Stamps `mtime = now` and syncs BEFORE renaming; falls back to `fallback_dir`
/// if `trash_dir` cannot take the entry.
pub async fn move_to_trash<D: Disk>(
    disk: &D,
    src_abs: &Path,
    rel_path: &NfcPath,
    trash_dir: &Path,
    fallback_dir: Option<&Path>,
    now: SystemTime,
) -> Result<PathBuf, io::Error> {
    stamp_mtime_durable(disk, src_abs, now).await?;
    let dst = match rename_into_trash(disk, src_abs, rel_path, trash_dir, now).await {
        Ok(dst) => dst,
        Err(e) => match fallback_dir.filter(|fb| *fb != trash_dir) {
            Some(fb) => rename_into_trash(disk, src_abs, rel_path, fb, now).await?,
            None => return Err(e),
        },
    };
    // A failed sync is the caller's error and never a reason to fall back: the
    // entry has left `src_abs`.
    // The source first: see the module docs of `settle`.
    for dir in [src_abs.parent(), dst.parent()].into_iter().flatten() {
        disk.sync_dir(dir).await?;
    }
    Ok(dst)
}

/// Prunes expired entries from both `trash_dir` and `<root>/.attn/trash`.
pub async fn prune_folder_trash<D: Disk>(
    disk: &D,
    trash_dir: &Path,
    root: &Path,
    now: SystemTime,
    max_age: Duration,
    cancel: &CancellationToken,
) -> Result<usize, io::Error> {
    let mut deleted = prune_trash(disk, trash_dir, now, max_age, cancel).await?;
    let fb = fallback_trash_dir(root);
    if fb != trash_dir {
        deleted += prune_trash(disk, &fb, now, max_age, cancel).await?;
    }
    Ok(deleted)
}

/// Removes entries from `trash_dir` whose `mtime` is older than `max_age`
/// relative to `now`, cleaning up empty subdirectories without deleting
/// `trash_dir` itself. Once cancelled, it leaves the rest for the next time.
pub async fn prune_trash<D: Disk>(
    disk: &D,
    trash_dir: &Path,
    now: SystemTime,
    max_age: Duration,
    cancel: &CancellationToken,
) -> Result<usize, io::Error> {
    match disk.lstat(trash_dir).await {
        Ok(m) if m.file_type == FileType::Dir => {
            prune_dir(disk, trash_dir, now, max_age, cancel).await
        }
        Ok(_) => Ok(0),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(0),
        Err(e) => Err(e),
    }
}

async fn stamp_mtime_durable<D: Disk>(
    disk: &D,
    src_abs: &Path,
    now: SystemTime,
) -> Result<(), io::Error> {
    match disk.set_mtime(src_abs, now).await {
        Ok(()) => {}
        Err(e)
            if matches!(
                e.kind(),
                io::ErrorKind::PermissionDenied
                    | io::ErrorKind::InvalidInput
                    | io::ErrorKind::Unsupported
            ) => {}
        Err(e) => return Err(e),
    }
    match disk.lstat(src_abs).await {
        Ok(m) if m.file_type == FileType::File => match disk.open(src_abs).await {
            Ok(mut f) => f.sync().await?,
            Err(e) if e.kind() == io::ErrorKind::PermissionDenied => {}
            Err(e) => return Err(e),
        },
        Ok(m) if m.file_type == FileType::Dir => match disk.sync_dir(src_abs).await {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::PermissionDenied => {}
            Err(e) => return Err(e),
        },
        Ok(_) => {}
        Err(e) if is_special_file_error(&e) || is_symlink_error(&e) => {}
        Err(e) => return Err(e),
    }
    Ok(())
}

/// Makes the parents in `trash_dir` and renames the entry to a free name there.
/// An error means the entry is still at `src_abs`.
async fn rename_into_trash<D: Disk>(
    disk: &D,
    src_abs: &Path,
    rel_path: &NfcPath,
    trash_dir: &Path,
    now: SystemTime,
) -> Result<PathBuf, io::Error> {
    let dst_parent = ensure_trash_ancestors(disk, trash_dir, rel_path, now).await?;
    let leaf = rel_path.file_name();
    let unix_secs = unix_secs_for_suffix(now);
    for attempt in 0..MAX_DISAMBIG_ATTEMPTS {
        let dst = dst_parent.join(disambig_name(leaf, unix_secs, attempt));
        match disk.rename_noreplace(src_abs, &dst).await {
            Ok(()) => return Ok(dst),
            Err(e)
                if matches!(
                    e.kind(),
                    io::ErrorKind::AlreadyExists | io::ErrorKind::IsADirectory
                ) =>
            {
                continue;
            }
            Err(e) => return Err(e),
        }
    }
    Err(io::Error::new(
        io::ErrorKind::AlreadyExists,
        format!("exhausted trash disambiguation names for {rel_path}"),
    ))
}

fn prune_dir<'a, D: Disk>(
    disk: &'a D,
    dir: &'a Path,
    now: SystemTime,
    max_age: Duration,
    cancel: &'a CancellationToken,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<usize, io::Error>> + Send + 'a>> {
    Box::pin(async move {
        let entries = match disk.read_dir(dir).await {
            Ok(e) => e,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(0),
            Err(e) => return Err(e),
        };
        let mut deleted = 0usize;
        let mut modified = false;
        let mut lifted = false;
        for entry in entries {
            if cancel.is_cancelled() {
                break;
            }
            let child = dir.join(&entry.name);
            let is_dir = entry.file_type == FileType::Dir;
            let sub_deleted = if is_dir {
                prune_dir(disk, &child, now, max_age, cancel).await?
            } else {
                0
            };
            deleted += sub_deleted;
            let expired = match disk.lstat(&child).await {
                Ok(m) => now.duration_since(m.mtime).is_ok_and(|age| age > max_age),
                Err(e) if e.kind() == io::ErrorKind::NotFound => false,
                Err(e) => return Err(e),
            };
            if !(expired || (is_dir && sub_deleted > 0)) {
                continue;
            }
            if remove_child_with_lift(disk, dir, &child, is_dir, &mut lifted).await? {
                if !is_dir {
                    deleted += 1;
                }
                modified = true;
            }
        }
        if modified || lifted {
            disk.sync_dir(dir).await?;
        }
        Ok(deleted)
    })
}

async fn remove_child_with_lift<D: Disk>(
    disk: &D,
    dir: &Path,
    child: &Path,
    is_dir: bool,
    lifted: &mut bool,
) -> Result<bool, io::Error> {
    for _ in 0..2 {
        let res = if is_dir {
            disk.remove_empty_dir(child).await
        } else {
            disk.remove_file(child).await
        };
        match res {
            Ok(()) => return Ok(true),
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(false),
            Err(e) if is_dir && e.kind() == io::ErrorKind::DirectoryNotEmpty => return Ok(false),
            Err(e) if e.kind() == io::ErrorKind::PermissionDenied && !*lifted => {
                disk.set_writable(dir, true).await?;
                *lifted = true;
            }
            Err(e) => return Err(e),
        }
    }
    Ok(false)
}

async fn ensure_trash_ancestors<D: Disk>(
    disk: &D,
    trash_dir: &Path,
    rel_path: &NfcPath,
    now: SystemTime,
) -> Result<PathBuf, io::Error> {
    match disk.lstat(trash_dir).await {
        Ok(m) if m.file_type == FileType::Dir => {
            if !m.owner_writable {
                disk.set_writable(trash_dir, true).await?;
                disk.sync_dir(trash_dir).await?;
            }
            sync_trash_root_parent(disk, trash_dir).await?;
        }
        Ok(_) => {
            return Err(io::Error::new(
                io::ErrorKind::NotADirectory,
                format!("trash path {} is not a directory", trash_dir.display()),
            ));
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            disk.make_dir(trash_dir).await?;
            // What is in it may come from a folder that nobody else could read.
            disk.set_mode(trash_dir, 0o700).await?;
            sync_trash_root_parent(disk, trash_dir).await?;
        }
        Err(e) => return Err(e),
    }

    let Some(parent_rel) = rel_path.parent() else {
        return Ok(trash_dir.to_path_buf());
    };
    let unix_secs = unix_secs_for_suffix(now);
    let mut cur = trash_dir.to_path_buf();
    for seg in parent_rel.as_str().split('/') {
        let parent = cur.clone();
        cur.push(seg);
        match disk.make_dir(&cur).await {
            Ok(()) => disk.sync_dir(&parent).await?,
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
                let m = disk.lstat(&cur).await?;
                if m.file_type == FileType::Dir {
                    // Sync `&parent` even on `AlreadyExists` so a warm-SIGKILL
                    // between `make_dir` and `sync_dir` cannot lose `cur`.
                    disk.sync_dir(&parent).await?;
                    if !m.owner_writable {
                        disk.set_writable(&cur, true).await?;
                        disk.sync_dir(&cur).await?;
                    }
                } else {
                    move_blocking_ancestor_aside(disk, &parent, &cur, seg, unix_secs).await?;
                    disk.make_dir(&cur).await?;
                    disk.sync_dir(&parent).await?;
                }
            }
            Err(e) => return Err(e),
        }
    }
    Ok(cur)
}

async fn sync_trash_root_parent<D: Disk>(disk: &D, trash_dir: &Path) -> Result<(), io::Error> {
    if let Some(p) = trash_dir.parent().filter(|p| !p.as_os_str().is_empty()) {
        match disk.sync_dir(p).await {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::PermissionDenied => {}
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

async fn move_blocking_ancestor_aside<D: Disk>(
    disk: &D,
    parent: &Path,
    blocking_abs: &Path,
    seg: &str,
    unix_secs: i64,
) -> Result<(), io::Error> {
    for attempt in 1..=MAX_DISAMBIG_ATTEMPTS {
        let aside_abs = parent.join(disambig_name(seg, unix_secs, attempt));
        match disk.rename_noreplace(blocking_abs, &aside_abs).await {
            Ok(()) => {
                disk.sync_dir(parent).await?;
                return Ok(());
            }
            Err(e)
                if matches!(
                    e.kind(),
                    io::ErrorKind::AlreadyExists | io::ErrorKind::IsADirectory
                ) => {}
            Err(e) => return Err(e),
        }
    }
    Err(io::Error::new(
        io::ErrorKind::AlreadyExists,
        format!("cannot move aside blocking trash ancestor {seg}"),
    ))
}

fn unix_secs_for_suffix(now: SystemTime) -> i64 {
    match now.duration_since(UNIX_EPOCH) {
        Ok(d) => i64::try_from(d.as_secs()).unwrap_or(i64::MAX),
        Err(e) => -i64::try_from(e.duration().as_secs()).unwrap_or(i64::MAX),
    }
}

fn disambig_name(leaf: &str, unix_secs: i64, attempt: u64) -> OsString {
    if attempt == 0 {
        return OsString::from(leaf);
    }
    let suffix = if attempt == 1 {
        format!("-{unix_secs}")
    } else {
        format!("-{unix_secs}-{attempt}")
    };
    let (stem, ext) = match leaf.rfind('.') {
        Some(idx) if idx > 0 => (&leaf[..idx], &leaf[idx..]),
        _ => (leaf, ""),
    };
    let fixed = suffix.len() + ext.len();
    let out = if fixed >= MAX_SEGMENT_BYTES {
        format!(
            "{}{suffix}",
            truncate_utf8(leaf, MAX_SEGMENT_BYTES.saturating_sub(suffix.len()))
        )
    } else {
        format!(
            "{}{suffix}{ext}",
            truncate_utf8(stem, MAX_SEGMENT_BYTES - fixed)
        )
    };
    OsString::from(out)
}

fn truncate_utf8(s: &str, max_bytes: usize) -> &str {
    if s.len() <= max_bytes {
        return s;
    }
    let mut end = max_bytes;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    &s[..end]
}
