//! Two-pass folder scanner: walks disk (never following symlinks), normalizes
//! NFD names to NFC on normalization-sensitive filesystems, detects case/form
//! collisions and unreadable entries without deleting live rows, leaves rows at
//! and under ignored paths untouched, skips re-hashing unchanged files via
//! stored `(inode, device, size, mtime, ctime, exec, racy)`, re-checks topmost
//! deleted subtrees before committing, and commits the entire scan diff in ONE
//! atomic SQLite transaction after a final health check.
//!
//! **Concurrency contract:** scans (`scan_full`, `scan_scoped`) and swap/apply
//! intents must NEVER overlap. [`Store::apply_scan_batch`] enforces this by
//! refusing commits while any intent is pending, and `LocalFolder` serializes
//! all scans and applies on a single actor.

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsString;
use std::fmt;
use std::future::Future;
use std::io;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use attnsync_clock::Clock;
use attnsync_kernel::{
    CONFLICT_MARKER, RelPath, conflict_original_path, fold_key, is_conflict_path,
};
use attnsync_store::{EntryKind, Hash, NfcPath, PathRow, Store, StoreError};
use tokio_util::sync::CancellationToken;
use unicode_normalization::{IsNormalized, UnicodeNormalization, is_nfc_quick};

use crate::entry::{is_missing_or_not_dir, row_is_of};
use crate::real::READ_CHUNK;
use crate::{
    Disk, DiskFile, FileType, FsBehavior, IgnoreList, Meta, Watch, is_special_file_error,
    is_symlink_error,
};

/// Timestamp racy window: any file whose `ctime` is within 1 second of
/// `min(scan_start, now)` (or in the future relative to `now`) is recorded with
/// `PathRow.racy = true` so the next scan re-hashes it once timestamps settle.
///
/// Depends on `ctime` alone (never `mtime`): users and tools (`tar`, `touch`,
/// cameras) legitimately set future `mtime` values, whereas POSIX `ctime` is
/// kernel-controlled and always advances on any content, mode, or `mtime` edit.
///
/// Reason: covers 1-second timestamp resolution on legacy/network/container
/// filesystems and coarse kernel timer ticks (standard racy-git 1 s margin).
pub const RACY_WINDOW: Duration = Duration::from_secs(1);

/// A larger file that somebody is writing to is not read until nobody has written to it
/// for [`RACY_WINDOW`]. Otherwise each read of it is for nothing: for 1 GiB that was
/// written in 2.6 s the scans read 6.1 GB, and took 5.5 s of CPU where one read takes
/// 0.6 s (2026-12-28, ai-sandbox). One read of a file of this size takes 10 ms, so a
/// smaller one gains little, and is with others as soon as it is saved.
const LARGE: u64 = 16 << 20;

/// Attempts to read a stable BLAKE3 hash before deferring the path to the next
/// scan via `ScanReport::unstable_paths` (1 initial read + 1 immediate retry
/// when a concurrent writer mutates the file mid-read).
const MAX_HASH_ATTEMPTS: usize = 2;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NameErrorKind {
    NonUtf8,
    NfcCollision,
    CaseOrNormCollision,
    InvalidPath,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NameError {
    pub path: String,
    pub reason: NameErrorKind,
}

#[derive(Debug)]
pub enum ScanError {
    FolderMissing(PathBuf),
    MarkerMissing(PathBuf),
    /// Another folder took the root's name since [`ScanOptions::root_id`].
    RootReplaced(PathBuf),
    Store(StoreError),
    Io(io::Error),
    Cancelled,
}

impl fmt::Display for ScanError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ScanError::FolderMissing(p) => write!(f, "folder root missing: {}", p.display()),
            ScanError::MarkerMissing(p) => write!(f, "folder marker missing: {}", p.display()),
            ScanError::RootReplaced(p) => {
                write!(f, "another folder took the name {}", p.display())
            }
            ScanError::Store(e) => write!(f, "store error during scan: {e}"),
            ScanError::Io(e) => write!(f, "I/O error during scan: {e}"),
            ScanError::Cancelled => f.write_str("scan cancelled"),
        }
    }
}

impl std::error::Error for ScanError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            ScanError::Store(e) => Some(e),
            ScanError::Io(e) => Some(e),
            _ => None,
        }
    }
}

impl From<StoreError> for ScanError {
    fn from(e: StoreError) -> Self {
        match e {
            StoreError::Cancelled => ScanError::Cancelled,
            other => ScanError::Store(other),
        }
    }
}

/// Summary of one full or scoped scan pass.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScanReport {
    pub counter: u64,
    /// The scan moved the counter: a row is new, gone, or for another content or name. New
    /// times alone do not count.
    pub has_content_changes: bool,
    pub upserts: usize,
    pub deletes: usize,
    pub hashed_files: usize,
    pub name_errors: Vec<NameError>,
    pub unreadable_paths: Vec<NfcPath>,
    /// Files skipped because they were actively changing during hashing (their
    /// existing DB row, if any, was preserved; callers should rescan before
    /// reporting "in sync").
    pub unstable_paths: Vec<NfcPath>,
    /// Large files that somebody wrote to less than [`RACY_WINDOW`] ago. Those that the
    /// scan did not read because of that are in `unstable_paths` too.
    pub being_written: Vec<NfcPath>,
    /// Those of `unstable_paths` for which the table has no row.
    pub without_row: Vec<NfcPath>,
    /// Rows whose entry is gone and that are not in [`ScanOptions::deletes`].
    pub missing: Vec<NfcPath>,
    /// Rows the table did not have before.
    pub added: Vec<NfcPath>,
    /// Every row whose entry is not what the table said, also those in `added` and the
    /// deleted ones. Those in `missing` are not here.
    pub changed: Vec<NfcPath>,
}

pub struct ScanOptions<'a> {
    pub root: &'a Path,
    pub marker_abs: &'a Path,
    pub fs_behavior: FsBehavior,
    pub ignores: &'a IgnoreList,
    /// The rows to delete if their entries are gone. The others stay, and are in
    /// [`ScanReport::missing`]. A row goes all the same if the table would not make
    /// sense with it: its entry has only changed the case or form of its name, or
    /// the folder above it is no longer one.
    pub deletes: &'a BTreeSet<NfcPath>,
    /// The device and inode of the root. The scan fails with
    /// [`ScanError::RootReplaced`], and records nothing, if another folder has
    /// its name.
    pub root_id: Option<(u64, u64)>,
    /// Told of each folder before the scan reads it, see
    /// [`Watch::follow`](crate::Watch::follow).
    pub follow: Option<&'a dyn FollowDir>,
    pub cancel: &'a CancellationToken,
}

/// [`Watch::follow`](crate::Watch::follow) of any watch.
pub trait FollowDir: Sync {
    fn follow_dir<'a>(&'a self, dir: &'a Path) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>>;
}

impl<W: Watch> FollowDir for W {
    fn follow_dir<'a>(&'a self, dir: &'a Path) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        Box::pin(self.follow(dir))
    }
}

/// [`check_folder_health`], and that the root is still the same folder.
async fn check_root<D: Disk>(disk: &D, opts: &ScanOptions<'_>) -> Result<(), ScanError> {
    check_folder_health(disk, opts.root, opts.marker_abs).await?;
    if let Some(id) = opts.root_id {
        let now = disk.lstat(opts.root).await.map_err(ScanError::Io)?;
        if (now.device, now.inode) != id {
            return Err(ScanError::RootReplaced(opts.root.to_path_buf()));
        }
    }
    Ok(())
}

/// Verifies that the folder root exists as a directory and its marker entry
/// exists. Called before every scan and before every DB commit batch so a
/// vanished mount or missing marker can never record mass deletions.
pub async fn check_folder_health<D: Disk>(
    disk: &D,
    root: &Path,
    marker_abs: &Path,
) -> Result<(), ScanError> {
    match disk.lstat(root).await {
        Ok(m) if m.file_type == FileType::Dir => {}
        Ok(_) => return Err(ScanError::FolderMissing(root.to_path_buf())),
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            return Err(ScanError::FolderMissing(root.to_path_buf()));
        }
        Err(e) => return Err(ScanError::Io(e)),
    }
    match disk.lstat(marker_abs).await {
        Ok(_) => Ok(()),
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            Err(ScanError::MarkerMissing(marker_abs.to_path_buf()))
        }
        Err(e) => Err(ScanError::Io(e)),
    }
}

/// Scans the entire folder root against `store`. It reads large files that somebody is
/// writing to as well: it can be the first scan, which must miss nothing that is there, or
/// an audit, which must say what the watcher did not report.
///
/// **Concurrency contract:** must never overlap with any swap/apply intent on
/// `store` (enforced by [`Store::apply_scan_batch`] refusing while any intent
/// is pending, and by `LocalFolder`'s serialized actor).
pub async fn scan_full<D: Disk, C: Clock>(
    disk: &D,
    clock: &C,
    store: &Store,
    opts: &ScanOptions<'_>,
) -> Result<ScanReport, ScanError> {
    check_cancel(opts.cancel)?;
    check_root(disk, opts).await?;

    let scan_start = clock.now();
    let (_, existing_rows) = store.snapshot().await?;
    let existing: BTreeMap<NfcPath, PathRow> = existing_rows
        .into_iter()
        .map(|r| (r.path.clone(), r))
        .collect();

    let mut acc = ScanAcc::new(scan_start, existing);
    walk_dir(disk, clock, opts, opts.root, None, 0, &mut acc).await?;
    commit_scan(disk, store, opts, acc).await
}

/// Scans only the specified relative subtrees/paths against `store`.
///
/// **Concurrency contract:** must never overlap with any swap/apply intent on
/// `store` (enforced by [`Store::apply_scan_batch`] refusing while any intent
/// is pending, and by `LocalFolder`'s serialized actor).
///
/// Ignored paths are filtered out before loading any store rows so ignored
/// watcher events (such as `.DS_Store` or temp files) never touch SQLite or
/// disturb live ancestor rows. For each active scope, inspects the scope's
/// parent directory for fold-key siblings (applying Linux NFD->NFC
/// normalization, collision detection, and APFS case-rename stale-row cleanup
/// symmetrically with [`scan_full`]).
///
/// It does not read a large file that somebody is writing to, unless it is in one of the
/// scopes in `read_now`, see [`scope_key`].
pub async fn scan_scoped<D: Disk, C: Clock>(
    disk: &D,
    clock: &C,
    store: &Store,
    opts: &ScanOptions<'_>,
    scopes: &[NfcPath],
    read_now: &BTreeSet<String>,
) -> Result<ScanReport, ScanError> {
    check_cancel(opts.cancel)?;
    check_root(disk, opts).await?;

    let active_scopes: Vec<NfcPath> = collapse_scopes(scopes)
        .into_iter()
        .filter(|s| !opts.ignores.is_ignored_path(s.as_str(), opts.fs_behavior))
        .collect();

    if active_scopes.is_empty() {
        let counter = store.apply_scan_batch(vec![], vec![], false).await?;
        return Ok(ScanReport {
            counter,
            has_content_changes: false,
            upserts: 0,
            deletes: 0,
            hashed_files: 0,
            name_errors: Vec::new(),
            unreadable_paths: Vec::new(),
            unstable_paths: Vec::new(),
            being_written: Vec::new(),
            without_row: Vec::new(),
            missing: Vec::new(),
            added: Vec::new(),
            changed: Vec::new(),
        });
    }

    let scan_start = clock.now();

    // Group active scopes by parent directory so each parent is read once and
    // sibling scopes share ancestor lookups cleanly.
    let mut by_parent: BTreeMap<Option<NfcPath>, Vec<NfcPath>> = BTreeMap::new();
    for scope in &active_scopes {
        by_parent
            .entry(scope.parent())
            .or_default()
            .push(scope.clone());
    }

    let mut existing = BTreeMap::new();
    let mut context_ancestors: BTreeSet<NfcPath> = BTreeSet::new();

    for (parent_opt, group) in &by_parent {
        check_cancel(opts.cancel)?;
        let wanted_folds: BTreeSet<String> =
            group.iter().map(|s| fold_key(s.file_name())).collect();

        // Load every existing DB row under `parent_opt` whose direct child name
        // shares a `fold_key` with any scoped entry (covers exact match AND
        // APFS case-rename cleanup when only the new spelling was reported).
        let parent_rows = store.list_paths(parent_opt.as_ref()).await?;
        for row in parent_rows {
            if parent_opt.as_ref() == Some(&row.path) {
                context_ancestors.insert(row.path.clone());
                existing.insert(row.path.clone(), row);
                continue;
            }
            if let Some(child_seg) = direct_child_segment(&row.path, parent_opt.as_ref())
                && wanted_folds.contains(&fold_key(child_seg))
            {
                existing.insert(row.path.clone(), row);
            }
        }

        // Load higher ancestor rows purely as context (always protected from
        // Pass-2 deletion).
        let mut anc = parent_opt.clone();
        while let Some(a) = anc {
            if context_ancestors.insert(a.clone())
                && !existing.contains_key(&a)
                && let Some(row) = store.get_path(&a).await?
            {
                existing.insert(row.path.clone(), row);
            }
            anc = a.parent();
        }
    }

    let mut acc = ScanAcc::new(scan_start, existing);
    acc.read_now = Some(read_now.clone());
    // Mark every context ancestor immediately so Pass 2 can NEVER delete one.
    for a in &context_ancestors {
        acc.present_on_disk.insert(a.clone());
    }
    let mut ensured_ancestors: BTreeSet<NfcPath> = BTreeSet::new();

    for (parent_opt, group) in &by_parent {
        check_cancel(opts.cancel)?;
        let depth = parent_opt
            .as_ref()
            .map_or(0, |p| p.as_str().matches('/').count() + 1);
        let wanted_folds: BTreeSet<String> =
            group.iter().map(|s| fold_key(s.file_name())).collect();

        // Verify ancestor chain spelling on case/norm-insensitive filesystems.
        if let Some(parent) = parent_opt
            && (!opts.fs_behavior.case_sensitive || !opts.fs_behavior.normalization_sensitive)
        {
            match exact_chain_matches(disk, opts.root, parent, opts.fs_behavior).await? {
                ChainMatch::Matches => {}
                ChainMatch::Mismatch => continue,
                ChainMatch::PermissionDenied => {
                    for s in group {
                        acc.protect_entry(s.clone(), FileType::Dir);
                        acc.unreadable_paths.push(s.clone());
                    }
                    continue;
                }
            }
        }

        let parent_abs = match parent_opt {
            Some(p) => join_rel_to_root(opts.root, p),
            None => opts.root.to_path_buf(),
        };

        let entries = match disk.read_dir(&parent_abs).await {
            Ok(e) => e,
            Err(e)
                if matches!(
                    e.kind(),
                    io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
                ) || is_symlink_error(&e) =>
            {
                // Parent vanished or was replaced by a file/symlink: all scopes
                // under it are absent and Pass 2 will delete their stale rows.
                continue;
            }
            Err(e) if e.kind() == io::ErrorKind::PermissionDenied => {
                for s in group {
                    acc.protect_entry(s.clone(), FileType::Dir);
                    acc.unreadable_paths.push(s.clone());
                }
                continue;
            }
            Err(e) => return Err(ScanError::Io(e)),
        };

        let mut prepared = prepare_dir_entries(
            disk,
            opts,
            &parent_abs,
            parent_opt.as_ref(),
            depth,
            entries,
            Some(&wanted_folds),
            &mut acc,
        )
        .await?;

        if !prepared.is_empty() {
            // Ensure ancestor Folder rows exist in `paths` (once per ancestor).
            let mut chain = Vec::new();
            let mut cur = parent_opt.clone();
            while let Some(a) = cur {
                chain.push(a.clone());
                cur = a.parent();
            }
            chain.reverse();
            for a in chain {
                if ensured_ancestors.insert(a.clone()) {
                    let a_abs = join_rel_to_root(opts.root, &a);
                    if let Ok(am) = disk.lstat(&a_abs).await
                        && am.file_type == FileType::Dir
                    {
                        record_dir_row(&a, &am, &mut acc);
                    }
                }
            }
        }

        for item in prepared.drain(..) {
            let entry_abs = parent_abs.join(&item.disk_name);
            scan_prepared_entry(disk, clock, opts, &entry_abs, item, depth, &mut acc).await?;
        }
    }

    commit_scan(disk, store, opts, acc).await
}

struct PreparedEntry {
    disk_name: OsString,
    rel_nfc: NfcPath,
    file_type: FileType,
}

enum FoldSlot {
    One(PreparedEntry),
    Many(Vec<PreparedEntry>),
}

struct ScanAcc {
    scan_start: SystemTime,
    existing: BTreeMap<NfcPath, PathRow>,
    present_on_disk: BTreeSet<NfcPath>,
    protected_prefixes: Vec<NfcPath>,
    /// Case/Unicode-folded keys of colliding entries (`CaseOrNormCollision`,
    /// `NfcCollision`, `.ATTN`) so Pass 2 protects EVERY existing store row in
    /// the same fold group — even spellings no longer on disk (e.g. `Notes`
    /// renamed to `notes` beside a new `NOTES`).
    protected_fold_keys: BTreeSet<String>,
    /// Keyed by `NfcPath` to guarantee zero duplicate upserts across scopes.
    content_upserts: BTreeMap<NfcPath, PathRow>,
    meta_only_upserts: BTreeMap<NfcPath, PathRow>,
    hashed_files: usize,
    name_errors: Vec<NameError>,
    unreadable_paths: Vec<NfcPath>,
    unstable_paths: Vec<NfcPath>,
    being_written: Vec<NfcPath>,
    without_row: Vec<NfcPath>,
    /// Where large files are read although somebody is writing to them. None: everywhere.
    read_now: Option<BTreeSet<String>>,
}

impl ScanAcc {
    fn new(scan_start: SystemTime, existing: BTreeMap<NfcPath, PathRow>) -> Self {
        Self {
            scan_start,
            existing,
            present_on_disk: BTreeSet::new(),
            protected_prefixes: Vec::new(),
            protected_fold_keys: BTreeSet::new(),
            content_upserts: BTreeMap::new(),
            meta_only_upserts: BTreeMap::new(),
            hashed_files: 0,
            name_errors: Vec::new(),
            unreadable_paths: Vec::new(),
            unstable_paths: Vec::new(),
            being_written: Vec::new(),
            without_row: Vec::new(),
            read_now: None,
        }
    }

    /// The table keeps what it says of a live file that could not be read now. Callers
    /// have to scan it again before they claim "in sync".
    fn leave_unread(&mut self, path: &NfcPath) {
        self.unstable_paths.push(path.clone());
        if !self.existing.contains_key(path) {
            self.without_row.push(path.clone());
        }
    }

    /// [`conflict_fields`], but the table's word on the original counts first.
    fn conflict_fields(&self, path: &NfcPath) -> (bool, Option<NfcPath>) {
        let (is_conflict, by_name) = conflict_fields(path);
        let known = self.existing.get(path).filter(|_| is_conflict);
        (
            is_conflict,
            known.and_then(|row| row.original.clone()).or(by_name),
        )
    }

    fn protect_entry(&mut self, path: NfcPath, file_type: FileType) {
        self.present_on_disk.insert(path.clone());
        if file_type == FileType::Dir {
            self.protected_prefixes.push(path);
        }
    }

    fn protect_collision_fold(&mut self, rel_nfc: &NfcPath) {
        self.protected_fold_keys.insert(fold_key(rel_nfc.as_str()));
    }
}

/// Shared directory-entry preparation for both [`walk_dir`] (full scan) and
/// [`scan_scoped`] (parent lookup filtered by `only_folds`).
///
/// Handles ignores, non-UTF-8 names, Linux `.ATTN` reservation, Linux NFD->NFC
/// normalization with RO parent lifting, `NfcCollision`, oversized NFC segments,
/// and `CaseOrNormCollision` grouping via `attnsync_kernel::fold_key`.
#[allow(clippy::too_many_arguments)]
async fn prepare_dir_entries<D: Disk>(
    disk: &D,
    opts: &ScanOptions<'_>,
    dir_abs: &Path,
    rel_prefix: Option<&NfcPath>,
    depth: usize,
    mut entries: Vec<crate::DirEntry>,
    only_folds: Option<&BTreeSet<String>>,
    acc: &mut ScanAcc,
) -> Result<Vec<PreparedEntry>, ScanError> {
    entries.sort_by(|a, b| a.name.cmp(&b.name));

    let mut by_fold: BTreeMap<String, FoldSlot> = BTreeMap::new();
    let mut nfc_collided: BTreeSet<NfcPath> = BTreeSet::new();

    for entry in entries {
        check_cancel(opts.cancel)?;

        let Some(name_str) = entry.name.to_str() else {
            if only_folds.is_none() {
                let display = match rel_prefix {
                    Some(p) => format!("{}/{}", p.as_str(), entry.name.to_string_lossy()),
                    None => entry.name.to_string_lossy().into_owned(),
                };
                acc.name_errors.push(NameError {
                    path: display,
                    reason: NameErrorKind::NonUtf8,
                });
            }
            continue;
        };

        if opts
            .ignores
            .is_ignored_component(name_str, depth, opts.fs_behavior)
        {
            continue;
        }

        // On case-sensitive filesystems (Linux), `.attn` at depth 0 is ignored
        // above, while any other casing (e.g. `.ATTN`) would alias `.attn` on
        // macOS APFS: flag it as `CaseOrNormCollision` instead of syncing it.
        if depth == 0
            && opts.fs_behavior.case_sensitive
            && name_str.eq_ignore_ascii_case(".attn")
            && name_str != ".attn"
        {
            let fk = fold_key(name_str);
            if only_folds.is_none_or(|f| f.contains(&fk)) {
                acc.name_errors.push(NameError {
                    path: name_str.to_owned(),
                    reason: NameErrorKind::CaseOrNormCollision,
                });
                if let Ok(rel) = NfcPath::parse(name_str) {
                    acc.protect_collision_fold(&rel);
                    acc.protect_entry(rel, entry.file_type);
                }
            }
            continue;
        }

        let nfc_name: Cow<'_, str> = if is_str_nfc(name_str) {
            Cow::Borrowed(name_str)
        } else {
            Cow::Owned(name_str.nfc().collect())
        };

        let fk = fold_key(&nfc_name);
        if let Some(filter) = only_folds
            && !filter.contains(&fk)
        {
            continue;
        }

        let rel_nfc = match join_nfc(rel_prefix, &nfc_name) {
            Ok(p) => p,
            Err(_) => {
                let display = match rel_prefix {
                    Some(p) => format!("{}/{}", p.as_str(), name_str),
                    None => name_str.to_owned(),
                };
                acc.name_errors.push(NameError {
                    path: display,
                    reason: NameErrorKind::InvalidPath,
                });
                continue;
            }
        };

        if opts
            .ignores
            .is_ignored_path_prefix(rel_nfc.as_str(), opts.fs_behavior)
        {
            continue;
        }

        let nfc_rename_target = (opts.fs_behavior.normalization_sensitive
            && name_str != nfc_name.as_ref())
        .then(|| nfc_name.into_owned());
        let mut disk_name = entry.name;

        if let Some(target_nfc) = nfc_rename_target {
            let from_abs = dir_abs.join(&disk_name);
            let to_abs = dir_abs.join(&target_nfc);
            match normalize_entry_on_disk(disk, dir_abs, &from_abs, &to_abs).await {
                Ok(()) => {
                    disk_name = OsString::from(target_nfc);
                }
                Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
                    acc.name_errors.push(NameError {
                        path: rel_nfc.as_str().to_owned(),
                        reason: NameErrorKind::NfcCollision,
                    });
                    acc.protect_collision_fold(&rel_nfc);
                    acc.protect_entry(rel_nfc.clone(), entry.file_type);
                    nfc_collided.insert(rel_nfc);
                    continue;
                }
                Err(e) if is_missing_or_not_dir(&e) => continue,
                Err(e)
                    if matches!(
                        e.kind(),
                        io::ErrorKind::PermissionDenied | io::ErrorKind::ReadOnlyFilesystem
                    ) =>
                {
                    acc.protect_entry(rel_nfc.clone(), entry.file_type);
                    acc.unreadable_paths.push(rel_nfc.clone());
                    nfc_collided.insert(rel_nfc);
                    continue;
                }
                Err(e) => return Err(ScanError::Io(e)),
            }
        }

        let prepared = PreparedEntry {
            disk_name,
            rel_nfc,
            file_type: entry.file_type,
        };
        match by_fold.remove(&fk) {
            None => {
                by_fold.insert(fk, FoldSlot::One(prepared));
            }
            Some(FoldSlot::One(prev)) => {
                by_fold.insert(fk, FoldSlot::Many(vec![prev, prepared]));
            }
            Some(FoldSlot::Many(mut list)) => {
                list.push(prepared);
                by_fold.insert(fk, FoldSlot::Many(list));
            }
        }
    }

    let mut ready = Vec::with_capacity(by_fold.len());
    for (_fk, slot) in by_fold {
        match slot {
            FoldSlot::Many(group) => {
                for item in group {
                    acc.name_errors.push(NameError {
                        path: item.rel_nfc.as_str().to_owned(),
                        reason: NameErrorKind::CaseOrNormCollision,
                    });
                    acc.protect_collision_fold(&item.rel_nfc);
                    acc.protect_entry(item.rel_nfc, item.file_type);
                }
            }
            FoldSlot::One(item) => {
                if nfc_collided.contains(&item.rel_nfc) {
                    acc.protect_entry(item.rel_nfc, item.file_type);
                } else {
                    ready.push(item);
                }
            }
        }
    }
    Ok(ready)
}

fn walk_dir<'a, D: Disk, C: Clock>(
    disk: &'a D,
    clock: &'a C,
    opts: &'a ScanOptions<'a>,
    dir_abs: &'a Path,
    rel_prefix: Option<&'a NfcPath>,
    depth: usize,
    acc: &'a mut ScanAcc,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), ScanError>> + Send + 'a>> {
    Box::pin(async move {
        check_cancel(opts.cancel)?;

        if let Some(watch) = opts.follow {
            watch.follow_dir(dir_abs).await;
        }
        let entries = match disk.read_dir(dir_abs).await {
            Ok(e) => e,
            Err(e)
                if matches!(
                    e.kind(),
                    io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
                ) || is_symlink_error(&e) =>
            {
                if let Some(pref) = rel_prefix {
                    acc.present_on_disk.remove(pref);
                    acc.content_upserts.remove(pref);
                    acc.meta_only_upserts.remove(pref);
                }
                return Ok(());
            }
            Err(e) if e.kind() == io::ErrorKind::PermissionDenied => {
                if let Some(pref) = rel_prefix {
                    acc.protect_entry(pref.clone(), FileType::Dir);
                    acc.unreadable_paths.push(pref.clone());
                    return Ok(());
                }
                return Err(ScanError::Io(e));
            }
            Err(e) => return Err(ScanError::Io(e)),
        };

        let ready =
            prepare_dir_entries(disk, opts, dir_abs, rel_prefix, depth, entries, None, acc).await?;

        for item in ready {
            let entry_abs = dir_abs.join(&item.disk_name);
            scan_prepared_entry(disk, clock, opts, &entry_abs, item, depth, acc).await?;
        }

        Ok(())
    })
}

async fn scan_prepared_entry<D: Disk, C: Clock>(
    disk: &D,
    clock: &C,
    opts: &ScanOptions<'_>,
    entry_abs: &Path,
    item: PreparedEntry,
    depth: usize,
    acc: &mut ScanAcc,
) -> Result<(), ScanError> {
    let meta = match disk.lstat(entry_abs).await {
        Ok(m) => m,
        Err(e)
            if matches!(
                e.kind(),
                io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
            ) || is_symlink_error(&e)
                || is_special_file_error(&e) =>
        {
            return Ok(());
        }
        Err(_) => {
            acc.protect_entry(item.rel_nfc.clone(), item.file_type);
            acc.unreadable_paths.push(item.rel_nfc);
            return Ok(());
        }
    };

    scan_single_entry(
        disk,
        clock,
        opts,
        entry_abs,
        &item.rel_nfc,
        &meta,
        depth,
        acc,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn scan_single_entry<D: Disk, C: Clock>(
    disk: &D,
    clock: &C,
    opts: &ScanOptions<'_>,
    entry_abs: &Path,
    rel_nfc: &NfcPath,
    meta: &Meta,
    depth: usize,
    acc: &mut ScanAcc,
) -> Result<(), ScanError> {
    check_cancel(opts.cancel)?;
    acc.present_on_disk.insert(rel_nfc.clone());

    match meta.file_type {
        FileType::Dir => {
            record_dir_row(rel_nfc, meta, acc);
            walk_dir(disk, clock, opts, entry_abs, Some(rel_nfc), depth + 1, acc).await?;
        }
        FileType::Symlink => match disk.read_link(entry_abs).await {
            Ok(target_path) => match target_path.to_str() {
                Some(target_str) => {
                    let (is_conflict, original) = acc.conflict_fields(rel_nfc);
                    let row = PathRow {
                        path: rel_nfc.clone(),
                        kind: EntryKind::Symlink {
                            target: target_str.to_owned(),
                        },
                        size: 0,
                        mtime: meta.mtime,
                        ctime: meta.ctime,
                        racy: false,
                        inode: meta.inode,
                        device: meta.device,
                        is_conflict,
                        original,
                    };
                    classify_upsert(row, acc);
                }
                None => {
                    acc.name_errors.push(NameError {
                        path: rel_nfc.as_str().to_owned(),
                        reason: NameErrorKind::NonUtf8,
                    });
                }
            },
            Err(e)
                if matches!(
                    e.kind(),
                    io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
                ) =>
            {
                acc.present_on_disk.remove(rel_nfc);
            }
            Err(_) => {
                acc.unreadable_paths.push(rel_nfc.clone());
            }
        },
        FileType::File => {
            // Fast-path skip: skip hashing ONLY when all 6 stat facts match AND
            // the row was not racy when last hashed.
            if (acc.existing.get(rel_nfc)).is_some_and(|ex| row_is_of(ex, meta)) {
                return Ok(());
            }

            // A write renews both times to the same moment. A move or a chmod of a finished
            // file renews the ctime alone, and its mtime may be in the future (see
            // [`RACY_WINDOW`]). The new name of a moved file has to be there before its old
            // one goes.
            let now = clock.now();
            let is_new = |time| is_racy_ctime(time, acc.scan_start, now);
            let is_written = is_new(meta.mtime) && meta.mtime <= meta.ctime;
            if meta.len > LARGE && is_new(meta.ctime) && is_written {
                acc.being_written.push(rel_nfc.clone());
                let read_now = acc.read_now.as_ref();
                if read_now.is_some_and(|now| !is_in_scope(now, rel_nfc.as_str())) {
                    acc.leave_unread(rel_nfc);
                    return Ok(());
                }
            }

            match hash_file_stable(disk, entry_abs, opts.cancel).await? {
                HashOutcome::Hashed { hash, meta: m } => {
                    acc.hashed_files += 1;
                    let now = clock.now();
                    let racy = is_racy_ctime(m.ctime, acc.scan_start, now);
                    let (is_conflict, original) = acc.conflict_fields(rel_nfc);
                    let row = PathRow {
                        path: rel_nfc.clone(),
                        kind: EntryKind::File { hash, exec: m.exec },
                        size: m.len,
                        mtime: m.mtime,
                        ctime: m.ctime,
                        racy,
                        inode: m.inode,
                        device: m.device,
                        is_conflict,
                        original,
                    };
                    classify_upsert(row, acc);
                }
                HashOutcome::Vanished => {
                    acc.present_on_disk.remove(rel_nfc);
                }
                HashOutcome::Unreadable => {
                    acc.unreadable_paths.push(rel_nfc.clone());
                }
                HashOutcome::Unstable => acc.leave_unread(rel_nfc),
            }
        }
    }

    Ok(())
}

enum HashOutcome {
    Hashed { hash: Hash, meta: Meta },
    Vanished,
    Unreadable,
    Unstable,
}

async fn hash_file_stable<D: Disk>(
    disk: &D,
    abs_path: &Path,
    cancel: &CancellationToken,
) -> Result<HashOutcome, ScanError> {
    for _attempt in 0..MAX_HASH_ATTEMPTS {
        check_cancel(cancel)?;
        let mut file = match disk.open(abs_path).await {
            Ok(f) => f,
            Err(e)
                if matches!(
                    e.kind(),
                    io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
                ) =>
            {
                return Ok(HashOutcome::Vanished);
            }
            Err(e)
                if is_symlink_error(&e)
                    || is_special_file_error(&e)
                    || e.kind() == io::ErrorKind::IsADirectory =>
            {
                return Ok(HashOutcome::Unstable);
            }
            Err(_) => return Ok(HashOutcome::Unreadable),
        };

        let m1 = match file.meta().await {
            Ok(m) => m,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(HashOutcome::Vanished),
            Err(_) => return Ok(HashOutcome::Unreadable),
        };

        let mut hasher = blake3::Hasher::new();
        let mut offset = 0u64;
        // The last read goes one byte past the end, to notice that the file has grown.
        while offset <= m1.len {
            check_cancel(cancel)?;
            let left = usize::try_from(m1.len - offset).unwrap_or(usize::MAX);
            let chunk = match file.read_at(offset, left.clamp(1, READ_CHUNK)).await {
                Ok(c) => c,
                Err(_) => return Ok(HashOutcome::Unreadable),
            };
            if chunk.is_empty() {
                break;
            }
            hasher.update(&chunk);
            offset += chunk.len() as u64;
        }

        let m2 = match file.meta().await {
            Ok(m) => m,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(HashOutcome::Vanished),
            Err(_) => return Ok(HashOutcome::Unreadable),
        };
        let path_meta = match disk.lstat(abs_path).await {
            Ok(m) => m,
            Err(e)
                if matches!(
                    e.kind(),
                    io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
                ) =>
            {
                return Ok(HashOutcome::Vanished);
            }
            Err(e) if is_symlink_error(&e) || is_special_file_error(&e) => {
                return Ok(HashOutcome::Unstable);
            }
            Err(_) => return Ok(HashOutcome::Unreadable),
        };

        let stable = m1.inode == m2.inode
            && m1.device == m2.device
            && m1.len == m2.len
            && m1.mtime == m2.mtime
            && m1.ctime == m2.ctime
            && m1.exec == m2.exec
            && offset == m1.len
            && path_meta.file_type == FileType::File
            && path_meta.inode == m1.inode
            && path_meta.device == m1.device;

        if stable {
            let hash = Hash(*hasher.finalize().as_bytes());
            return Ok(HashOutcome::Hashed { hash, meta: m1 });
        }
    }
    Ok(HashOutcome::Unstable)
}

async fn normalize_entry_on_disk<D: Disk>(
    disk: &D,
    parent_abs: &Path,
    from_abs: &Path,
    to_abs: &Path,
) -> io::Result<()> {
    let parent_meta = disk.lstat(parent_abs).await?;
    let lifted = !parent_meta.owner_writable;
    if lifted {
        disk.set_writable(parent_abs, true).await?;
    }
    let rename_res = disk.rename_noreplace(from_abs, to_abs).await;
    // Restore read-only mode BEFORE `sync_dir(parent_abs)` so a power loss can
    // never leave a read-only directory durably writable on disk.
    let restore_res = if lifted {
        disk.set_writable(parent_abs, false).await
    } else {
        Ok(())
    };
    let sync_res = if rename_res.is_ok() || lifted {
        disk.sync_dir(parent_abs).await
    } else {
        Ok(())
    };
    rename_res?;
    restore_res?;
    sync_res
}

fn record_dir_row(rel_nfc: &NfcPath, meta: &Meta, acc: &mut ScanAcc) {
    let (is_conflict, original) = acc.conflict_fields(rel_nfc);
    // Folders do not use `mtime`/`ctime` for hash-skipping, so when a folder
    // row already exists with identical `(Folder, is_conflict, original)`, do
    // not emit a metadata-only SQLite write just because an ignored file (e.g.
    // `.DS_Store`) touched the directory's timestamps.
    if let Some(ex) = acc.existing.get(rel_nfc)
        && ex.kind == EntryKind::Folder
        && ex.is_conflict == is_conflict
        && ex.original == original
    {
        return;
    }
    let row = PathRow {
        path: rel_nfc.clone(),
        kind: EntryKind::Folder,
        size: 0,
        mtime: meta.mtime,
        ctime: meta.ctime,
        racy: false,
        inode: meta.inode,
        device: meta.device,
        is_conflict,
        original,
    };
    acc.content_upserts.insert(row.path.clone(), row);
}

fn classify_upsert(row: PathRow, acc: &mut ScanAcc) {
    match acc.existing.get(&row.path) {
        None => {
            acc.content_upserts.insert(row.path.clone(), row);
        }
        Some(ex) => {
            if ex.kind != row.kind
                || ex.is_conflict != row.is_conflict
                || ex.original != row.original
            {
                acc.meta_only_upserts.remove(&row.path);
                acc.content_upserts.insert(row.path.clone(), row);
            } else if ex != &row {
                // Only stat metadata or `racy` flag changed; update row without
                // bumping `meta.counter`.
                acc.meta_only_upserts.insert(row.path.clone(), row);
            }
        }
    }
}

async fn commit_scan<D: Disk>(
    disk: &D,
    store: &Store,
    opts: &ScanOptions<'_>,
    mut acc: ScanAcc,
) -> Result<ScanReport, ScanError> {
    // Pass 2: compute candidate deletes for rows in `existing` not present on
    // disk. Never delete rows that are:
    // - at or under an ignored path (ignoring stops syncing, never deletes),
    // - under a protected (unreadable or colliding) prefix, or
    // - in any colliding fold-key group (protects old spellings like `Notes`
    //   renamed to `notes` beside a new `NOTES`).
    let mut deletes = Vec::new();
    for path in acc.existing.keys() {
        if acc.present_on_disk.contains(path) {
            continue;
        }
        if opts
            .ignores
            .is_ignored_path(path.as_str(), opts.fs_behavior)
        {
            continue;
        }
        if acc
            .protected_prefixes
            .iter()
            .any(|pref| path == pref || path.starts_with_dir(pref))
        {
            continue;
        }
        if !acc.protected_fold_keys.is_empty() {
            let fk = fold_key(path.as_str());
            if acc.protected_fold_keys.iter().any(|pfk| {
                fk == *pfk
                    || (fk.len() > pfk.len()
                        && fk.starts_with(pfk.as_str())
                        && fk.as_bytes()[pfk.len()] == b'/')
            }) {
                continue;
            }
        }
        deletes.push(path.clone());
    }

    // Re-check the topmost path of each deleted subtree right before commit and
    // drop the delete (and its descendants) if the path is back on disk. Covers
    // editors that save by delete+rewrite and folders that vanished briefly.
    if !deletes.is_empty() {
        let delete_set: BTreeSet<&str> = deletes.iter().map(NfcPath::as_str).collect();
        let topmost: Vec<NfcPath> = deletes
            .iter()
            .filter(|p| {
                let mut cur = p.parent();
                while let Some(anc) = cur {
                    if delete_set.contains(anc.as_str()) {
                        return false;
                    }
                    cur = anc.parent();
                }
                true
            })
            .cloned()
            .collect();

        let mut reappeared: Vec<NfcPath> = Vec::new();
        for top in topmost {
            check_cancel(opts.cancel)?;
            let abs = join_rel_to_root(opts.root, &top);
            let back = match disk.lstat(&abs).await {
                Ok(_) => {
                    if opts.fs_behavior.case_sensitive && opts.fs_behavior.normalization_sensitive {
                        true
                    } else {
                        match exact_chain_matches(disk, opts.root, &top, opts.fs_behavior).await {
                            Ok(ChainMatch::Matches) => true,
                            Ok(ChainMatch::PermissionDenied) | Err(ScanError::Io(_)) => {
                                acc.unreadable_paths.push(top.clone());
                                true
                            }
                            Ok(ChainMatch::Mismatch) => false,
                            Err(e) => return Err(e),
                        }
                    }
                }
                Err(e)
                    if matches!(
                        e.kind(),
                        io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
                    ) || is_symlink_error(&e)
                        || is_special_file_error(&e) =>
                {
                    false
                }
                Err(_) => {
                    acc.unreadable_paths.push(top.clone());
                    true
                }
            };
            if back {
                reappeared.push(top);
            }
        }
        if !reappeared.is_empty() {
            deletes.retain(|p| !reappeared.iter().any(|r| p == r || p.starts_with_dir(r)));
        }
    }

    let missing = if deletes.is_empty() {
        Vec::new()
    } else {
        keep_missing(&mut deletes, opts.deletes, &acc)
    };
    let added: Vec<NfcPath> = acc
        .content_upserts
        .keys()
        .filter(|p| !acc.existing.contains_key(*p))
        .cloned()
        .collect();
    let is_new = |(path, row): &(&NfcPath, &PathRow)| {
        let before = acc.existing.get(*path);
        before.is_none_or(|before| before.kind != row.kind)
    };
    let changed = acc.content_upserts.iter().filter(is_new);
    let changed = changed.map(|(path, _)| path).chain(&deletes).cloned();
    let changed: Vec<NfcPath> = changed.collect();

    let has_content_changes = !acc.content_upserts.is_empty() || !deletes.is_empty();
    let total_upserts = acc.content_upserts.len() + acc.meta_only_upserts.len();
    let total_deletes = deletes.len();

    if total_upserts == 0 && total_deletes == 0 {
        let counter = store.apply_scan_batch(vec![], vec![], false).await?;
        return Ok(ScanReport {
            counter,
            has_content_changes: false,
            upserts: 0,
            deletes: 0,
            hashed_files: acc.hashed_files,
            name_errors: acc.name_errors,
            unreadable_paths: acc.unreadable_paths,
            unstable_paths: acc.unstable_paths,
            being_written: acc.being_written,
            without_row: acc.without_row,
            missing,
            added,
            changed,
        });
    }

    // Commit the entire scan in ONE atomic SQLite transaction (after a single
    // health check) so concurrent readers never observe partial trees or
    // intermediate counters, and a cancellation never leaves half a rename
    // committed.
    //
    // Receipt (2026-12-22, ai-sandbox btrfs, `synchronous = FULL`, WAL, release
    // build, load average 29, slowest of 5, checkpoint included):
    // - 35,000-row initial insert: 0.32 s
    // - 35,000-row full update:    0.59 s
    // - 35,000 delete + 35,000 insert (full rename): 0.40 s
    // A cancel ends it within 45 ms (7 cancels at different moments), either
    // rolled back or committed.
    let upserts: Vec<PathRow> = acc
        .content_upserts
        .into_values()
        .chain(acc.meta_only_upserts.into_values())
        .collect();
    check_cancel(opts.cancel)?;
    check_root(disk, opts).await?;
    let counter = store
        .apply_scan_batch(upserts, deletes, has_content_changes)
        .await?;

    Ok(ScanReport {
        counter,
        has_content_changes,
        upserts: total_upserts,
        deletes: total_deletes,
        hashed_files: acc.hashed_files,
        name_errors: acc.name_errors,
        unreadable_paths: acc.unreadable_paths,
        unstable_paths: acc.unstable_paths,
        being_written: acc.being_written,
        without_row: acc.without_row,
        missing,
        added,
        changed,
    })
}

/// Takes out of `deletes` what is not in `only`, see [`ScanOptions::deletes`].
/// `deletes` is sorted, so a folder comes before what was in it.
fn keep_missing(
    deletes: &mut Vec<NfcPath>,
    only: &BTreeSet<NfcPath>,
    acc: &ScanAcc,
) -> Vec<NfcPath> {
    let there: BTreeSet<String> = acc
        .present_on_disk
        .iter()
        .map(|p| fold_key(p.as_str()))
        .collect();
    let mut gone: BTreeSet<NfcPath> = BTreeSet::new();
    let mut missing = Vec::new();
    for path in std::mem::take(deletes) {
        let folder_gone = path.parent().is_some_and(|dir| {
            gone.contains(&dir)
                || acc
                    .content_upserts
                    .get(&dir)
                    .is_some_and(|row| row.kind != EntryKind::Folder)
        });
        if only.contains(&path) || folder_gone || there.contains(&fold_key(path.as_str())) {
            gone.insert(path);
        } else {
            missing.push(path);
        }
    }
    *deletes = gone.into_iter().collect();
    missing
}

pub(crate) fn is_racy_ctime(ctime: SystemTime, scan_start: SystemTime, now: SystemTime) -> bool {
    let cutoff = scan_start
        .min(now)
        .checked_sub(RACY_WINDOW)
        .unwrap_or(UNIX_EPOCH);
    ctime >= cutoff || ctime > now
}

/// Whether `path` is a conflict copy, and of what, as far as its name says. A
/// name that was too long was cut, and then only the table knows the original.
pub(crate) fn conflict_fields(path: &NfcPath) -> (bool, Option<NfcPath>) {
    if !path.file_name().contains(CONFLICT_MARKER) {
        return (false, None);
    }
    let Ok(rel) = RelPath::parse(path.as_str()) else {
        return (false, None);
    };
    if !is_conflict_path(&rel) {
        return (false, None);
    }
    let original = conflict_original_path(&rel).and_then(|o| NfcPath::parse(o.as_str()).ok());
    (true, original)
}

pub(crate) fn is_str_nfc(s: &str) -> bool {
    if s.is_ascii() {
        return true;
    }
    match is_nfc_quick(s.chars()) {
        IsNormalized::Yes => true,
        IsNormalized::No => false,
        IsNormalized::Maybe => s.chars().eq(s.nfc()),
    }
}

fn join_nfc(prefix: Option<&NfcPath>, seg: &str) -> Result<NfcPath, StoreError> {
    match prefix {
        Some(p) => NfcPath::parse(format!("{}/{seg}", p.as_str())),
        None => NfcPath::parse(seg),
    }
}

pub(crate) fn join_rel_to_root(root: &Path, rel: &NfcPath) -> PathBuf {
    let mut out = root.to_path_buf();
    for seg in rel.as_str().split('/') {
        out.push(seg);
    }
    out
}

/// Returns the first component of `path` directly beneath `parent` (or `path`'s
/// top-level component when `parent` is `None`).
fn direct_child_segment<'a>(path: &'a NfcPath, parent: Option<&NfcPath>) -> Option<&'a str> {
    let rest = match parent {
        Some(p) => path.as_str().strip_prefix(p.as_str())?.strip_prefix('/')?,
        None => path.as_str(),
    };
    Some(match rest.find('/') {
        Some(i) => &rest[..i],
        None => rest,
    })
}

enum ChainMatch {
    Matches,
    Mismatch,
    PermissionDenied,
}

/// Verifies that every relative component from `root` down to `rel` matches
/// `rel`'s exact case (and NFC-normalized form when `!normalization_sensitive`).
async fn exact_chain_matches<D: Disk>(
    disk: &D,
    root: &Path,
    rel: &NfcPath,
    beh: FsBehavior,
) -> Result<ChainMatch, ScanError> {
    let mut cur = root.to_path_buf();
    for seg in rel.as_str().split('/') {
        cur.push(seg);
        let exact = match disk.exact_name(&cur).await {
            Ok(n) => n,
            Err(e)
                if matches!(
                    e.kind(),
                    io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
                ) || is_symlink_error(&e) =>
            {
                return Ok(ChainMatch::Mismatch);
            }
            Err(e) if e.kind() == io::ErrorKind::PermissionDenied => {
                return Ok(ChainMatch::PermissionDenied);
            }
            Err(e) => return Err(ScanError::Io(e)),
        };
        let Some(exact_str) = exact.to_str() else {
            return Ok(ChainMatch::Mismatch);
        };
        let matches = if beh.normalization_sensitive || is_str_nfc(exact_str) {
            exact_str == seg
        } else {
            let nfc: String = exact_str.nfc().collect();
            nfc == seg
        };
        if !matches {
            return Ok(ChainMatch::Mismatch);
        }
    }
    Ok(ChainMatch::Matches)
}

/// Two scopes with one key make a scan look at the same entries: whatever is in that
/// folder under any spelling of that name, and below. The folder itself is taken as it
/// is spelled, because the scan finds its rows by that.
pub(crate) fn scope_key(path: &str) -> String {
    match path.rsplit_once('/') {
        Some((dir, name)) => format!("{dir}/{}", fold_key(name)),
        None => fold_key(path),
    }
}

/// Whether a scan of the scopes with these keys looks at `path`.
pub(crate) fn is_in_scope(keys: &BTreeSet<String>, path: &str) -> bool {
    keys.contains(&scope_key(path)) || is_below_scope(keys, path)
}

fn is_below_scope(keys: &BTreeSet<String>, path: &str) -> bool {
    let mut above = path.match_indices('/').map(|(at, _)| &path[..at]);
    above.any(|above| keys.contains(&scope_key(above)))
}

/// Leaves out what is below another scope, so that each subtree is scanned once. `d`
/// makes `D/x` redundant. If that one stayed, the scan would keep the row of `D`, as
/// it does with every folder above a scope.
fn collapse_scopes(scopes: &[NfcPath]) -> Vec<NfcPath> {
    let keys = scopes.iter().map(|p| scope_key(p.as_str())).collect();
    let alone = |p: &&NfcPath| !is_below_scope(&keys, p.as_str());
    let scopes: BTreeSet<&NfcPath> = scopes.iter().filter(alone).collect();
    scopes.into_iter().cloned().collect()
}

fn check_cancel(cancel: &CancellationToken) -> Result<(), ScanError> {
    if cancel.is_cancelled() {
        Err(ScanError::Cancelled)
    } else {
        Ok(())
    }
}
