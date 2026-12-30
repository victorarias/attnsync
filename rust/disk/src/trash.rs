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

use std::collections::{BTreeMap, BTreeSet};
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

/// Per-group cache of trash ancestor directories already checked and synced
/// within one batch. Dropped when the batch ends so it needs no invalidation
/// across prunes, external deletes, or crashes.
#[derive(Default)]
pub(crate) struct TrashGroup {
    /// Trash root or ancestor directories already verified/created and parent-synced
    /// in this group.
    verified: BTreeSet<PathBuf>,
    /// Ensured `(trash_root, parent_rel)` -> `dst_parent`, with every ancestor
    /// verified and parent-synced after the child was observed to exist.
    ensured: BTreeMap<(PathBuf, Option<NfcPath>), PathBuf>,
    /// Whether an earlier rename left the source directory without a `sync_dir` yet.
    has_renames: bool,
}

impl TrashGroup {
    pub(crate) fn mark_source_synced(&mut self) {
        self.has_renames = false;
    }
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
    let mut group = TrashGroup::default();
    let dst = move_to_trash_deferred(
        disk,
        src_abs,
        rel_path,
        trash_dir,
        fallback_dir,
        now,
        &mut group,
    )
    .await?;
    // A failed sync is the caller's error and never a reason to fall back: the
    // entry has left `src_abs`.
    // The source first: see the module docs of `settle`.
    for dir in [src_abs.parent(), dst.parent()].into_iter().flatten() {
        disk.sync_dir(dir).await?;
    }
    Ok(dst)
}

/// Pre-creates and syncs trash ancestor directories for every path in `paths`
/// BEFORE any files in the group are renamed into trash:
/// - Pass 1 creates/verifies every ancestor directory across the whole group.
/// - Pass 2 syncs each unique parent directory once (shallowest-first) AFTER
///   all Pass 1 observations, so a sibling directory created concurrently in
///   the same shared trash root is durable before any rename into it.
pub(crate) async fn prepare_trash_dirs_in_group<D: Disk>(
    disk: &D,
    paths: &[&NfcPath],
    trash_dir: &Path,
    now: SystemTime,
    group: &mut TrashGroup,
) {
    let mut seen = group.verified.clone();
    let mut dirs_to_sync = BTreeSet::new();
    let mut pending = Vec::new();
    for rel_path in paths {
        let key = (trash_dir.to_path_buf(), rel_path.parent());
        if group.ensured.contains_key(&key) {
            continue;
        }
        if let Ok(dst_parent) = ensure_trash_ancestors_unsynced(
            disk,
            trash_dir,
            rel_path,
            now,
            &mut seen,
            &mut dirs_to_sync,
        )
        .await
        {
            pending.push((key, dst_parent));
        }
    }
    let mut failed = BTreeSet::new();
    for dir in dirs_to_sync {
        let res = if Some(dir.as_path()) == trash_dir.parent() {
            sync_trash_root_parent(disk, trash_dir).await
        } else {
            disk.sync_dir(&dir).await
        };
        if res.is_err() {
            failed.insert(dir);
        }
    }
    let has_failed_ancestor = |p: &Path| p.ancestors().skip(1).any(|a| failed.contains(a));
    for dir in seen {
        if !has_failed_ancestor(&dir) {
            group.verified.insert(dir);
        }
    }
    for (key, dst_parent) in pending {
        if !has_failed_ancestor(&dst_parent) {
            group.ensured.insert(key, dst_parent);
        }
    }
}

/// Like [`move_to_trash`], but shares ancestor checks/syncs across `group` and
/// leaves the post-rename `sync_dir` of `src_abs.parent()` and `dst.parent()`
/// to the caller so a group syncs each directory once (source first).
///
/// If a fallback or re-ensure needs to sync trash ancestors after earlier items
/// have already been renamed out of `src_abs.parent()`, syncs `src_abs.parent()`
/// first so no destination sync overtakes the source directory.
pub(crate) async fn move_to_trash_deferred<D: Disk>(
    disk: &D,
    src_abs: &Path,
    rel_path: &NfcPath,
    trash_dir: &Path,
    fallback_dir: Option<&Path>,
    now: SystemTime,
    group: &mut TrashGroup,
) -> Result<PathBuf, io::Error> {
    stamp_mtime_durable(disk, src_abs, now).await?;
    match rename_into_trash_in_group(disk, src_abs, rel_path, trash_dir, now, group).await {
        Ok(dst) => Ok(dst),
        Err(e) => match fallback_dir.filter(|fb| *fb != trash_dir) {
            Some(fb) => rename_into_trash_in_group(disk, src_abs, rel_path, fb, now, group).await,
            None => Err(e),
        },
    }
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

/// Makes the parents in `trash_dir` (reusing those already synced in `group`)
/// and renames the entry to a free name there. An error means the entry is
/// still at `src_abs`.
async fn rename_into_trash_in_group<D: Disk>(
    disk: &D,
    src_abs: &Path,
    rel_path: &NfcPath,
    trash_dir: &Path,
    now: SystemTime,
    group: &mut TrashGroup,
) -> Result<PathBuf, io::Error> {
    let key = (trash_dir.to_path_buf(), rel_path.parent());
    if let Some(dst_parent) = group.ensured.get(&key).cloned() {
        match rename_disambig(disk, src_abs, &dst_parent, rel_path, now).await {
            Ok(dst) => {
                group.has_renames = true;
                return Ok(dst);
            }
            Err(_) => {
                // Something removed or restricted a cached ancestor mid-group;
                // sync the source dir first if earlier renames are pending, then
                // drop this trash root's cache and re-ensure cleanly once.
                if group.has_renames
                    && let Some(src_dir) = src_abs.parent()
                {
                    disk.sync_dir(src_dir).await?;
                    group.has_renames = false;
                }
                group.ensured.retain(|(root, _), _| root != trash_dir);
                group.verified.retain(|p| !p.starts_with(trash_dir));
            }
        }
    } else if group.has_renames
        && let Some(src_dir) = src_abs.parent()
    {
        // About to sync trash ancestors (e.g. for fallback trash) while earlier
        // renames left `src_dir`: sync source first so no dest sync overtakes it.
        disk.sync_dir(src_dir).await?;
        group.has_renames = false;
    }
    let mut seen = group.verified.clone();
    let mut dirs_to_sync = BTreeSet::new();
    let dst_parent = ensure_trash_ancestors_unsynced(
        disk,
        trash_dir,
        rel_path,
        now,
        &mut seen,
        &mut dirs_to_sync,
    )
    .await?;
    for dir in dirs_to_sync {
        if Some(dir.as_path()) == trash_dir.parent() {
            sync_trash_root_parent(disk, trash_dir).await?;
        } else {
            disk.sync_dir(&dir).await?;
        }
    }
    group.verified = seen;
    group.ensured.insert(key, dst_parent.clone());
    let dst = rename_disambig(disk, src_abs, &dst_parent, rel_path, now).await?;
    group.has_renames = true;
    Ok(dst)
}

async fn rename_disambig<D: Disk>(
    disk: &D,
    src_abs: &Path,
    dst_parent: &Path,
    rel_path: &NfcPath,
    now: SystemTime,
) -> Result<PathBuf, io::Error> {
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

async fn ensure_trash_ancestors_unsynced<D: Disk>(
    disk: &D,
    trash_dir: &Path,
    rel_path: &NfcPath,
    now: SystemTime,
    verified: &mut BTreeSet<PathBuf>,
    dirs_to_sync: &mut BTreeSet<PathBuf>,
) -> Result<PathBuf, io::Error> {
    if !verified.contains(trash_dir) {
        let root_parent = trash_dir
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .map(Path::to_path_buf);
        match disk.lstat(trash_dir).await {
            Ok(m) if m.file_type == FileType::Dir => {
                if !m.owner_writable {
                    disk.set_writable(trash_dir, true).await?;
                    disk.sync_dir(trash_dir).await?;
                }
                if let Some(p) = root_parent {
                    dirs_to_sync.insert(p);
                }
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
                if let Some(p) = root_parent {
                    dirs_to_sync.insert(p);
                }
            }
            Err(e) => return Err(e),
        }
        verified.insert(trash_dir.to_path_buf());
    }

    let Some(parent_rel) = rel_path.parent() else {
        return Ok(trash_dir.to_path_buf());
    };
    let unix_secs = unix_secs_for_suffix(now);
    let mut cur = trash_dir.to_path_buf();
    for seg in parent_rel.as_str().split('/') {
        let parent = cur.clone();
        cur.push(seg);
        if verified.contains(&cur) {
            continue;
        }
        match disk.make_dir(&cur).await {
            Ok(()) => {
                dirs_to_sync.insert(parent);
            }
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
                let m = disk.lstat(&cur).await?;
                if m.file_type == FileType::Dir {
                    // Always queue `&parent` to be synced after all `make_dir` calls in
                    // this pass, so a sibling dir created by a prior crash or another
                    // folder sharing `trash_dir` is durable before any rename into it.
                    dirs_to_sync.insert(parent);
                    if !m.owner_writable {
                        disk.set_writable(&cur, true).await?;
                        disk.sync_dir(&cur).await?;
                    }
                } else {
                    move_blocking_ancestor_aside(disk, &parent, &cur, seg, unix_secs).await?;
                    disk.make_dir(&cur).await?;
                    dirs_to_sync.insert(parent);
                }
            }
            Err(e) => return Err(e),
        }
        verified.insert(cur.clone());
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
