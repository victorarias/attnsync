//! 30-day trash storage for overwritten and deleted files and symlinks.
//!
//! Works identically when the trash directory is on the same filesystem as the
//! folder (atomic `rename_noreplace` fast path) and when it is on another
//! filesystem (copy-sync-rename-remove with `.attnsync-trash-tmp-*` staging and
//! orphan cleanup on prune).
//!
//! Key guarantees:
//! - Never overwrites an existing trashed entry (`rename_noreplace` /
//!   `make_symlink`, disambiguating collisions on `AlreadyExists` and
//!   `IsADirectory` with `-<unix_secs>-<seq>` bounded to 255 UTF-8 bytes).
//! - Always sets the trashed entry's `mtime = now` so old files and symlinks
//!   get their full 30-day retention window.
//! - Moves aside blocking file/symlink ancestors inside `trash_dir` before
//!   creating subdirectories.
//! - Never follows symlinks.
//! - [`prune_trash`] must be serialized with [`move_to_trash`] on the same
//!   `trash_dir` (enforced by `LocalFolder`'s single actor), so any leftover
//!   `.attnsync-trash-tmp-*` file seen during `prune_trash` is an orphan from a
//!   crashed cross-FS move.

use std::ffi::OsString;
use std::io;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use attnsync_kernel::MAX_SEGMENT_BYTES;
use attnsync_store::NfcPath;

use crate::{Disk, DiskFile, FileType};

/// Default trash retention period: 30 days (`attnsync-design-v6.md`).
pub const DEFAULT_TRASH_MAX_AGE: Duration = Duration::from_secs(30 * 24 * 3600);

/// Copy chunk size for cross-filesystem trash moves, aligned with `RealDisk`'s
/// measured `READ_CHUNK` (128 KiB).
const COPY_CHUNK: usize = crate::real::READ_CHUNK;

/// Engine-reserved prefix for temporary files created during cross-filesystem
/// trash copies (distinct from ordinary user files).
const TRASH_TMP_PREFIX: &str = ".attnsync-trash-tmp-";

/// Tripwire for disambiguation suffix attempts inside one directory.
///
/// Receipt: the entire Notebook holds ~35,000 files (`attnsync-design-v6.md`);
/// 100,000 attempts (~3× the entire Notebook colliding on a single filename in
/// the same second) matches `attnsync_kernel::conflict::MAX_CONFLICT_ATTEMPTS`
/// and is unreachable unless the disk layer is broken.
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

/// Returns the expected parent directory inside `trash_dir` for `rel_path`.
pub(crate) fn trash_parent_for(trash_dir: &Path, rel_path: &NfcPath) -> PathBuf {
    match rel_path.parent() {
        Some(p) => {
            let mut out = trash_dir.to_path_buf();
            for seg in p.as_str().split('/') {
                out.push(seg);
            }
            out
        }
        None => trash_dir.to_path_buf(),
    }
}

/// Moves a regular file or symlink at `src_abs` into `trash_dir/<rel_path>`,
/// preserving content and executable bit, setting `mtime = now`, and never
/// overwriting an existing entry or following symlinks.
///
/// Returns the absolute path of the created trash entry.
pub async fn move_to_trash<D: Disk>(
    disk: &D,
    src_abs: &Path,
    rel_path: &NfcPath,
    trash_dir: &Path,
    now: SystemTime,
) -> Result<PathBuf, io::Error> {
    let meta = disk.lstat(src_abs).await?;
    if meta.file_type == FileType::Dir {
        return Err(io::Error::new(
            io::ErrorKind::IsADirectory,
            format!("cannot move directory {} to trash", src_abs.display()),
        ));
    }
    let src_parent = src_abs.parent().unwrap_or_else(|| Path::new("/"));

    // Ensure `trash_dir` and all parent components of `rel_path` exist as
    // writable directories (moving aside any blocking file/symlink ancestors).
    let dst_parent = ensure_trash_ancestors(disk, trash_dir, rel_path, now).await?;
    let leaf = rel_path.file_name();
    let unix_secs = unix_secs_for_suffix(now);

    if meta.file_type == FileType::Symlink {
        // Recreate the symlink in trash (works uniformly for same-FS and
        // cross-FS) and stamp `mtime = now` with `set_mtime` (no-follow) so it
        // uses the caller's `now` clock consistently with regular files.
        let target = disk.read_link(src_abs).await?;
        let dst = place_symlink_in_trash(disk, &target, &dst_parent, leaf, unix_secs).await?;
        disk.set_mtime(&dst, now).await?;
        disk.sync_dir(&dst_parent).await?;
        disk.remove_file(src_abs).await?;
        disk.sync_dir(src_parent).await?;
        return Ok(dst);
    }

    // Regular file: try same-FS atomic `rename_noreplace` first; fall back to
    // cross-FS copy-sync-rename-remove ONLY on `CrossesDevices` (`EXDEV`).
    for attempt in 0..MAX_DISAMBIG_ATTEMPTS {
        let candidate_name = disambig_name(leaf, unix_secs, attempt);
        let dst = dst_parent.join(&candidate_name);
        match disk.rename_noreplace(src_abs, &dst).await {
            Ok(()) => {
                // Destination directory durable BEFORE syncing source directory
                // removal; also update & fsync `dst`'s inode metadata (`mtime`).
                disk.sync_dir(&dst_parent).await?;
                disk.set_mtime(&dst, now).await?;
                match disk.open(&dst).await {
                    Ok(mut f) => f.sync().await?,
                    // A `0o000` / write-only file cannot be opened `O_RDONLY`,
                    // so skip `f.sync()` only on `PermissionDenied`; propagate
                    // every real I/O or crash error.
                    Err(e) if e.kind() == io::ErrorKind::PermissionDenied => {}
                    Err(e) => return Err(e),
                }
                disk.sync_dir(src_parent).await?;
                return Ok(dst);
            }
            Err(e)
                if matches!(
                    e.kind(),
                    io::ErrorKind::AlreadyExists | io::ErrorKind::IsADirectory
                ) =>
            {
                continue;
            }
            Err(e) if e.kind() == io::ErrorKind::CrossesDevices => {
                return copy_file_cross_fs_to_trash(
                    disk,
                    src_abs,
                    src_parent,
                    meta.exec,
                    &dst_parent,
                    leaf,
                    now,
                    unix_secs,
                )
                .await;
            }
            Err(e) => return Err(e),
        }
    }

    Err(io::Error::new(
        io::ErrorKind::AlreadyExists,
        format!(
            "exhausted trash disambiguation attempts for {} in {}",
            leaf,
            dst_parent.display()
        ),
    ))
}

/// Deletes trashed files and symlinks older than `now - max_age`, sweeps
/// orphaned `.attnsync-trash-tmp-*` files from crashed cross-FS moves, and
/// removes empty subdirectories beneath `trash_dir` (never removing `trash_dir`
/// itself, never following symlinks).
///
/// Must be serialized with [`move_to_trash`] on the same `trash_dir`.
/// Returns the number of expired trashed files/symlinks deleted.
pub async fn prune_trash<D: Disk>(
    disk: &D,
    trash_dir: &Path,
    now: SystemTime,
    max_age: Duration,
) -> Result<u64, io::Error> {
    match disk.lstat(trash_dir).await {
        Ok(m) if m.file_type == FileType::Dir => {}
        Ok(_) => return Ok(0),
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(0),
        Err(e) => return Err(e),
    }
    prune_dir(disk, trash_dir, now, max_age).await
}

fn prune_dir<'a, D: Disk>(
    disk: &'a D,
    dir: &'a Path,
    now: SystemTime,
    max_age: Duration,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<u64, io::Error>> + Send + 'a>> {
    Box::pin(async move {
        let entries = match disk.read_dir(dir).await {
            Ok(e) => e,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(0),
            Err(e) => return Err(e),
        };

        let mut deleted = 0u64;
        let mut modified = false;
        let mut lifted_dir = false;

        for entry in entries {
            let child_abs = dir.join(&entry.name);
            match entry.file_type {
                FileType::Dir => {
                    deleted += prune_dir(disk, &child_abs, now, max_age).await?;
                    // Try removing the subdirectory if it is now empty.
                    match disk.remove_empty_dir(&child_abs).await {
                        Ok(()) => {
                            modified = true;
                        }
                        Err(e)
                            if matches!(
                                e.kind(),
                                io::ErrorKind::DirectoryNotEmpty | io::ErrorKind::NotFound
                            ) => {}
                        Err(e) if e.kind() == io::ErrorKind::PermissionDenied && !lifted_dir => {
                            disk.set_writable(dir, true).await?;
                            lifted_dir = true;
                            match disk.remove_empty_dir(&child_abs).await {
                                Ok(()) => modified = true,
                                Err(e2)
                                    if matches!(
                                        e2.kind(),
                                        io::ErrorKind::DirectoryNotEmpty | io::ErrorKind::NotFound
                                    ) => {}
                                Err(e2) => return Err(e2),
                            }
                        }
                        Err(e) => return Err(e),
                    }
                }
                FileType::File | FileType::Symlink => {
                    let is_tmp = entry
                        .name
                        .to_str()
                        .is_some_and(|s| s.starts_with(TRASH_TMP_PREFIX));
                    let expired = if is_tmp {
                        true
                    } else {
                        match disk.lstat(&child_abs).await {
                            Ok(m) => now.duration_since(m.mtime).is_ok_and(|age| age > max_age),
                            Err(e) if e.kind() == io::ErrorKind::NotFound => false,
                            Err(e) => return Err(e),
                        }
                    };
                    if expired {
                        match disk.remove_file(&child_abs).await {
                            Ok(()) => {
                                if !is_tmp {
                                    deleted += 1;
                                }
                                modified = true;
                            }
                            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                            Err(e)
                                if e.kind() == io::ErrorKind::PermissionDenied && !lifted_dir =>
                            {
                                disk.set_writable(dir, true).await?;
                                lifted_dir = true;
                                match disk.remove_file(&child_abs).await {
                                    Ok(()) => {
                                        if !is_tmp {
                                            deleted += 1;
                                        }
                                        modified = true;
                                    }
                                    Err(e2) if e2.kind() == io::ErrorKind::NotFound => {}
                                    Err(e2) => return Err(e2),
                                }
                            }
                            Err(e) => return Err(e),
                        }
                    }
                }
            }
        }

        if modified || lifted_dir {
            disk.sync_dir(dir).await?;
        }
        Ok(deleted)
    })
}

async fn ensure_trash_ancestors<D: Disk>(
    disk: &D,
    trash_dir: &Path,
    rel_path: &NfcPath,
    now: SystemTime,
) -> Result<PathBuf, io::Error> {
    // Ensure `trash_dir` itself exists and its entry in its parent directory is
    // durable (even if a warm-cache SIGKILL interrupted right after `make_dir`
    // before `sync_dir(parent)`).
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
            Ok(()) => {
                disk.sync_dir(&parent).await?;
            }
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
                let m = disk.lstat(&cur).await?;
                if m.file_type == FileType::Dir {
                    // Sync `&parent` even on `AlreadyExists`: a prior warm-cache
                    // SIGKILL between `make_dir(&cur)` and `sync_dir(&parent)`
                    // leaves `cur` present in page cache but NOT durable in
                    // `parent`, which would lose any file moved into `cur` on a
                    // subsequent power loss.
                    disk.sync_dir(&parent).await?;
                    if !m.owner_writable {
                        disk.set_writable(&cur, true).await?;
                        disk.sync_dir(&cur).await?;
                    }
                } else {
                    // Blocking file or symlink at ancestor path: move it aside
                    // without overwriting anything, then create the directory.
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
    if let Some(p) = trash_dir.parent()
        && !p.as_os_str().is_empty()
    {
        match disk.sync_dir(p).await {
            Ok(()) => {}
            // System mount parents like `/tmp` or non-readable parents may
            // return `PermissionDenied` on `sync_dir`; propagate all real I/O
            // or crash errors.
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
        let aside_name = disambig_name(seg, unix_secs, attempt);
        let aside_abs = parent.join(&aside_name);
        match disk.rename_noreplace(blocking_abs, &aside_abs).await {
            Ok(()) => {
                disk.sync_dir(parent).await?;
                return Ok(());
            }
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
        format!(
            "exhausted attempts moving blocking trash ancestor {}",
            blocking_abs.display()
        ),
    ))
}

async fn place_symlink_in_trash<D: Disk>(
    disk: &D,
    target: &Path,
    dst_parent: &Path,
    leaf: &str,
    unix_secs: i64,
) -> Result<PathBuf, io::Error> {
    for attempt in 0..MAX_DISAMBIG_ATTEMPTS {
        let candidate_name = disambig_name(leaf, unix_secs, attempt);
        let dst = dst_parent.join(&candidate_name);
        match disk.make_symlink(target, &dst).await {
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
        format!(
            "exhausted trash symlink disambiguation attempts for {} in {}",
            leaf,
            dst_parent.display()
        ),
    ))
}

#[allow(clippy::too_many_arguments)]
async fn copy_file_cross_fs_to_trash<D: Disk>(
    disk: &D,
    src_abs: &Path,
    src_parent: &Path,
    exec: bool,
    dst_parent: &Path,
    leaf: &str,
    now: SystemTime,
    unix_secs: i64,
) -> Result<PathBuf, io::Error> {
    // 1. Allocate unique temp file in `dst_parent` (`0o600`).
    let (tmp_abs, mut dst_file) = create_trash_tmp(disk, dst_parent).await?;

    let copy_res: io::Result<()> = async {
        let mut src_file = disk.open(src_abs).await?;
        let mut offset = 0u64;
        loop {
            let chunk = src_file.read_at(offset, COPY_CHUNK).await?;
            if chunk.is_empty() {
                break;
            }
            dst_file.write_at(offset, &chunk).await?;
            offset += chunk.len() as u64;
        }
        if exec {
            disk.set_exec(&tmp_abs, true).await?;
        }
        disk.set_mtime(&tmp_abs, now).await?;
        dst_file.sync().await?;
        Ok(())
    }
    .await;

    drop(dst_file);
    if let Err(err) = copy_res {
        let _ = disk.remove_file(&tmp_abs).await;
        let _ = disk.sync_dir(dst_parent).await;
        return Err(err);
    }

    // 2. Publish `tmp_abs` to a free destination name via `rename_noreplace`.
    let mut published = None;
    for attempt in 0..MAX_DISAMBIG_ATTEMPTS {
        let candidate_name = disambig_name(leaf, unix_secs, attempt);
        let dst = dst_parent.join(&candidate_name);
        match disk.rename_noreplace(&tmp_abs, &dst).await {
            Ok(()) => {
                published = Some(dst);
                break;
            }
            Err(e)
                if matches!(
                    e.kind(),
                    io::ErrorKind::AlreadyExists | io::ErrorKind::IsADirectory
                ) =>
            {
                continue;
            }
            Err(e) => {
                let _ = disk.remove_file(&tmp_abs).await;
                let _ = disk.sync_dir(dst_parent).await;
                return Err(e);
            }
        }
    }

    let Some(dst) = published else {
        let _ = disk.remove_file(&tmp_abs).await;
        let _ = disk.sync_dir(dst_parent).await;
        return Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            format!(
                "exhausted cross-FS trash disambiguation attempts for {} in {}",
                leaf,
                dst_parent.display()
            ),
        ));
    };

    // 3. Make destination durable BEFORE removing source!
    disk.sync_dir(dst_parent).await?;
    disk.remove_file(src_abs).await?;
    disk.sync_dir(src_parent).await?;
    Ok(dst)
}

async fn create_trash_tmp<D: Disk>(
    disk: &D,
    dst_parent: &Path,
) -> Result<(PathBuf, D::File), io::Error> {
    for seq in 1..=MAX_DISAMBIG_ATTEMPTS {
        let tmp_abs = dst_parent.join(format!("{TRASH_TMP_PREFIX}{seq}"));
        match disk.create_new(&tmp_abs).await {
            Ok(f) => return Ok((tmp_abs, f)),
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => continue,
            Err(e) => return Err(e),
        }
    }
    Err(io::Error::new(
        io::ErrorKind::AlreadyExists,
        "exhausted trash temp file sequence numbers",
    ))
}

fn unix_secs_for_suffix(now: SystemTime) -> i64 {
    match now.duration_since(UNIX_EPOCH) {
        Ok(d) => i64::try_from(d.as_secs()).unwrap_or(i64::MAX),
        Err(e) => -i64::try_from(e.duration().as_secs()).unwrap_or(i64::MAX),
    }
}

/// Returns `leaf` for `attempt == 0`, or a `<= MAX_SEGMENT_BYTES` (255) UTF-8
/// name with `-<unix_secs>-<seq>` appended for `attempt >= 1`.
fn disambig_name(leaf: &str, unix_secs: i64, attempt: u64) -> OsString {
    if attempt == 0 {
        return OsString::from(leaf);
    }
    let suffix = format!("-{unix_secs}-{attempt}");
    let budget = MAX_SEGMENT_BYTES.saturating_sub(suffix.len());
    let prefix = &leaf[..leaf.floor_char_boundary(leaf.len().min(budget))];
    let mut out = String::with_capacity(prefix.len() + suffix.len());
    out.push_str(prefix);
    out.push_str(&suffix);
    OsString::from(out)
}
