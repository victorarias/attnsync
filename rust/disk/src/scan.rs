//! Two-pass folder scanner: walks disk (never following symlinks), normalizes
//! NFD names to NFC on normalization-sensitive filesystems, detects case/form
//! collisions and unreadable entries without deleting live rows, skips
//! re-hashing unchanged files via stored `(inode, device, size, mtime, ctime,
//! exec, racy)`, and commits diffs in bounded batches with health checks before
//! every batch.

use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsString;
use std::fmt;
use std::io;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use attnsync_clock::Clock;
use attnsync_kernel::{RelPath, conflict_original_path, fold_key, is_conflict_path};
use attnsync_store::{EntryKind, Hash, NfcPath, PathRow, Store, StoreError};
use tokio_util::sync::CancellationToken;
use unicode_normalization::{IsNormalized, UnicodeNormalization, is_nfc_quick};

use crate::{Disk, DiskFile, FileType, FsBehavior, IgnoreList, Meta, is_symlink_error};

/// Number of `PathRow` mutations committed per SQLite transaction.
///
/// Receipt: Slice 2 btrfs benchmark measured 512 WAL pages checkpointing in
/// p50 10.8 ms (max 16.7 ms); 256 `PathRow`s (~45 KiB, ~11 WAL pages) commits
/// in <2 ms while bounding transaction RAM and keeping cancellation responsive
/// across a 35,000-file Notebook.
pub const SCAN_BATCH_ROWS: usize = 256;

/// Timestamp racy window: any file whose `mtime` or `ctime` is within 1 second
/// of `scan_start` (or in the future relative to `clock.now()`) is recorded
/// with `PathRow.racy = true` so the next scan re-hashes it once timestamps
/// settle.
///
/// Reason: covers 1-second timestamp resolution on legacy/network/container
/// filesystems and coarse kernel timer ticks (standard racy-git 1 s margin).
pub const RACY_WINDOW: Duration = Duration::from_secs(1);

/// Streaming BLAKE3 read buffer size (64 KiB).
///
/// Reason: keeps per-file scanner RAM negligible against the 105 MB engine
/// budget even on 500 MB files while amortizing `DiskFile::read_at` roundtrips.
const HASH_BUF_BYTES: usize = 64 * 1024;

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
    Store(StoreError),
    Io(io::Error),
    Cancelled,
}

impl fmt::Display for ScanError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ScanError::FolderMissing(p) => write!(f, "folder root missing: {}", p.display()),
            ScanError::MarkerMissing(p) => write!(f, "folder marker missing: {}", p.display()),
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
    pub upserts: usize,
    pub deletes: usize,
    pub hashed_files: usize,
    pub name_errors: Vec<NameError>,
    pub unreadable_paths: Vec<NfcPath>,
}

pub struct ScanOptions<'a> {
    pub root: &'a Path,
    pub marker_abs: &'a Path,
    pub fs_behavior: FsBehavior,
    pub ignores: &'a IgnoreList,
    pub cancel: &'a CancellationToken,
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

/// Scans the entire folder root against `store`.
pub async fn scan_full<D: Disk, C: Clock>(
    disk: &D,
    clock: &C,
    store: &Store,
    opts: &ScanOptions<'_>,
) -> Result<ScanReport, ScanError> {
    check_cancel(opts.cancel)?;
    check_folder_health(disk, opts.root, opts.marker_abs).await?;

    let scan_start = clock.now();
    let existing_rows = store.list_paths(None).await?;
    let existing: BTreeMap<NfcPath, PathRow> = existing_rows
        .into_iter()
        .map(|r| (r.path.clone(), r))
        .collect();

    let mut acc = ScanAcc::new(scan_start, existing);
    walk_dir(disk, clock, opts, opts.root, None, 0, &mut acc).await?;
    commit_scan(disk, store, opts, acc).await
}

/// Scans only the specified relative subtrees/paths against `store`.
pub async fn scan_scoped<D: Disk, C: Clock>(
    disk: &D,
    clock: &C,
    store: &Store,
    opts: &ScanOptions<'_>,
    scopes: &[NfcPath],
) -> Result<ScanReport, ScanError> {
    check_cancel(opts.cancel)?;
    check_folder_health(disk, opts.root, opts.marker_abs).await?;

    let collapsed = collapse_scopes(scopes);
    if collapsed.is_empty() {
        let counter = store.apply_scan_batch(vec![], vec![], false).await?;
        return Ok(ScanReport {
            counter,
            upserts: 0,
            deletes: 0,
            hashed_files: 0,
            name_errors: Vec::new(),
            unreadable_paths: Vec::new(),
        });
    }

    let scan_start = clock.now();
    let mut existing = BTreeMap::new();
    for scope in &collapsed {
        check_cancel(opts.cancel)?;
        for row in store.list_paths(Some(scope)).await? {
            existing.insert(row.path.clone(), row);
        }
        // Load ancestor folder rows too so we can create missing ancestor
        // Folder entries if a newly created file was reported directly.
        let mut anc = scope.parent();
        while let Some(a) = anc {
            if !existing.contains_key(&a)
                && let Some(row) = store.get_path(&a).await?
            {
                existing.insert(row.path.clone(), row);
            }
            anc = a.parent();
        }
    }

    let mut acc = ScanAcc::new(scan_start, existing);
    for scope in &collapsed {
        check_cancel(opts.cancel)?;
        if opts
            .ignores
            .is_ignored_path(scope.as_str(), opts.fs_behavior)
        {
            continue;
        }
        // Protect ancestor rows loaded purely for context from Pass-2 deletion.
        let mut anc = scope.parent();
        let mut ancestors = Vec::new();
        while let Some(a) = anc {
            acc.present_on_disk.insert(a.clone());
            ancestors.push(a.clone());
            anc = a.parent();
        }
        ancestors.reverse();

        let abs = join_rel_to_root(opts.root, scope);
        // Check whether `scope` exists on disk (and verify spelling on
        // case/norm-insensitive filesystems so a differently-cased sibling
        // isn't misindexed under `scope`'s spelling).
        match disk.lstat(&abs).await {
            Ok(meta) => {
                if (!opts.fs_behavior.case_sensitive || !opts.fs_behavior.normalization_sensitive)
                    && !exact_chain_matches(disk, opts.root, scope, opts.fs_behavior).await?
                {
                    continue;
                }
                // Ensure ancestor directories exist in `paths` as Folder rows.
                for a in &ancestors {
                    let a_abs = join_rel_to_root(opts.root, a);
                    if let Ok(am) = disk.lstat(&a_abs).await
                        && am.file_type == FileType::Dir
                    {
                        record_dir_row(a, &am, &mut acc);
                    }
                }
                let depth = scope.as_str().matches('/').count();
                scan_single_entry(disk, clock, opts, &abs, scope, &meta, depth, &mut acc).await?;
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound || is_symlink_error(&e) => {}
            Err(e) if e.kind() == io::ErrorKind::PermissionDenied => {
                acc.present_on_disk.insert(scope.clone());
                acc.protected_prefixes.push(scope.clone());
                acc.unreadable_paths.push(scope.clone());
            }
            Err(e) => return Err(ScanError::Io(e)),
        }
    }

    commit_scan(disk, store, opts, acc).await
}

struct ScanAcc {
    scan_start: SystemTime,
    existing: BTreeMap<NfcPath, PathRow>,
    present_on_disk: BTreeSet<NfcPath>,
    protected_prefixes: Vec<NfcPath>,
    content_upserts: Vec<PathRow>,
    meta_only_upserts: Vec<PathRow>,
    hashed_files: usize,
    name_errors: Vec<NameError>,
    unreadable_paths: Vec<NfcPath>,
}

impl ScanAcc {
    fn new(scan_start: SystemTime, existing: BTreeMap<NfcPath, PathRow>) -> Self {
        Self {
            scan_start,
            existing,
            present_on_disk: BTreeSet::new(),
            protected_prefixes: Vec::new(),
            content_upserts: Vec::new(),
            meta_only_upserts: Vec::new(),
            hashed_files: 0,
            name_errors: Vec::new(),
            unreadable_paths: Vec::new(),
        }
    }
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

        let mut entries = match disk.read_dir(dir_abs).await {
            Ok(e) => e,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
            Err(e) if e.kind() == io::ErrorKind::PermissionDenied => {
                if let Some(pref) = rel_prefix {
                    acc.present_on_disk.insert(pref.clone());
                    acc.protected_prefixes.push(pref.clone());
                    acc.unreadable_paths.push(pref.clone());
                    return Ok(());
                }
                return Err(ScanError::Io(e));
            }
            Err(e) => return Err(ScanError::Io(e)),
        };
        entries.sort_by(|a, b| a.name.cmp(&b.name));

        // First pass over directory entries: filter ignores, handle non-UTF-8,
        // normalize NFD -> NFC on normalization-sensitive filesystems (Linux),
        // and group by canonical fold_key to catch case/form collisions.
        struct PreparedEntry {
            disk_name: OsString,
            rel_nfc: NfcPath,
            file_type: FileType,
        }

        let mut by_fold: BTreeMap<String, Vec<PreparedEntry>> = BTreeMap::new();
        let mut nfc_collided: BTreeSet<NfcPath> = BTreeSet::new();

        for entry in entries {
            check_cancel(opts.cancel)?;

            let Some(name_str) = entry.name.to_str() else {
                let display = match rel_prefix {
                    Some(p) => format!("{}/{}", p.as_str(), entry.name.to_string_lossy()),
                    None => entry.name.to_string_lossy().into_owned(),
                };
                acc.name_errors.push(NameError {
                    path: display,
                    reason: NameErrorKind::NonUtf8,
                });
                continue;
            };

            if opts
                .ignores
                .is_ignored_component(name_str, depth, opts.fs_behavior)
            {
                continue;
            }

            let nfc_name: String = if is_str_nfc(name_str) {
                name_str.to_owned()
            } else {
                name_str.nfc().collect()
            };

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
                .is_ignored_path(rel_nfc.as_str(), opts.fs_behavior)
            {
                continue;
            }

            let needs_nfc_rename = opts.fs_behavior.normalization_sensitive && name_str != nfc_name;
            let mut disk_name = entry.name;

            // On Linux (`normalization_sensitive: true`), rename NFD entries to NFC
            // in place. On collision with an existing NFC sibling, report
            // `NfcCollision` and protect any existing DB row without descending.
            if needs_nfc_rename {
                let from_abs = dir_abs.join(&disk_name);
                let to_abs = dir_abs.join(&nfc_name);
                match normalize_entry_on_disk(disk, dir_abs, &from_abs, &to_abs).await {
                    Ok(()) => {
                        disk_name = OsString::from(&nfc_name);
                    }
                    Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
                        acc.name_errors.push(NameError {
                            path: rel_nfc.as_str().to_owned(),
                            reason: NameErrorKind::NfcCollision,
                        });
                        acc.present_on_disk.insert(rel_nfc.clone());
                        if entry.file_type == FileType::Dir {
                            acc.protected_prefixes.push(rel_nfc.clone());
                        }
                        nfc_collided.insert(rel_nfc);
                        continue;
                    }
                    Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
                    Err(_) => {
                        // Could not rename (e.g. unwritable parent we couldn't lift):
                        // do NOT index under NFC since only NFD exists on disk.
                        acc.present_on_disk.insert(rel_nfc.clone());
                        if entry.file_type == FileType::Dir {
                            acc.protected_prefixes.push(rel_nfc.clone());
                        }
                        acc.unreadable_paths.push(rel_nfc);
                        continue;
                    }
                }
            }

            let fk = fold_key(&nfc_name);
            by_fold.entry(fk).or_default().push(PreparedEntry {
                disk_name,
                rel_nfc,
                file_type: entry.file_type,
            });
        }

        // Second pass over grouped entries: flag any fold_key group with >= 2
        // distinct entries as `CaseOrNormCollision` (and also skip any entry
        // whose NFC path already collided with an NFD sibling).
        for (_fk, group) in by_fold {
            if group.len() > 1 {
                for item in group {
                    acc.name_errors.push(NameError {
                        path: item.rel_nfc.as_str().to_owned(),
                        reason: NameErrorKind::CaseOrNormCollision,
                    });
                    acc.present_on_disk.insert(item.rel_nfc.clone());
                    if item.file_type == FileType::Dir {
                        acc.protected_prefixes.push(item.rel_nfc);
                    }
                }
                continue;
            }
            let item = group.into_iter().next().expect("non-empty group");
            if nfc_collided.contains(&item.rel_nfc) {
                acc.present_on_disk.insert(item.rel_nfc.clone());
                if item.file_type == FileType::Dir {
                    acc.protected_prefixes.push(item.rel_nfc);
                }
                continue;
            }

            let entry_abs = dir_abs.join(&item.disk_name);
            let meta = match disk.lstat(&entry_abs).await {
                Ok(m) => m,
                Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
                Err(e) if e.kind() == io::ErrorKind::PermissionDenied => {
                    acc.present_on_disk.insert(item.rel_nfc.clone());
                    if item.file_type == FileType::Dir {
                        acc.protected_prefixes.push(item.rel_nfc.clone());
                    }
                    acc.unreadable_paths.push(item.rel_nfc);
                    continue;
                }
                Err(e) => return Err(ScanError::Io(e)),
            };

            scan_single_entry(
                disk,
                clock,
                opts,
                &entry_abs,
                &item.rel_nfc,
                &meta,
                depth,
                acc,
            )
            .await?;
        }

        Ok(())
    })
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
                    let (is_conflict, original) = conflict_fields(rel_nfc);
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
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                acc.present_on_disk.remove(rel_nfc);
            }
            Err(e) if e.kind() == io::ErrorKind::PermissionDenied => {
                acc.unreadable_paths.push(rel_nfc.clone());
            }
            Err(e) => return Err(ScanError::Io(e)),
        },
        FileType::File => {
            // Fast-path skip: skip hashing ONLY when all 6 stat facts match AND
            // the row was not racy when last hashed.
            let can_skip = acc.existing.get(rel_nfc).is_some_and(|ex| {
                matches!(ex.kind, EntryKind::File { exec, .. } if exec == meta.exec)
                    && !ex.racy
                    && ex.inode == meta.inode
                    && ex.device == meta.device
                    && ex.size == meta.len
                    && ex.mtime == meta.mtime
                    && ex.ctime == meta.ctime
            });
            if can_skip {
                return Ok(());
            }

            match hash_file_stable(disk, entry_abs, opts.cancel).await? {
                HashOutcome::Hashed { hash, meta: m } => {
                    acc.hashed_files += 1;
                    let now = clock.now();
                    let racy = is_racy_times(m.mtime, m.ctime, acc.scan_start, now);
                    let (is_conflict, original) = conflict_fields(rel_nfc);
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
                HashOutcome::Unstable => {
                    // Keep in `present_on_disk` so Pass 2 never deletes a live
                    // file being actively written; next scan will pick it up.
                }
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
    for _attempt in 0..2 {
        check_cancel(cancel)?;
        let mut file = match disk.open(abs_path).await {
            Ok(f) => f,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(HashOutcome::Vanished),
            Err(e) if e.kind() == io::ErrorKind::PermissionDenied => {
                return Ok(HashOutcome::Unreadable);
            }
            Err(e) if is_symlink_error(&e) || e.kind() == io::ErrorKind::IsADirectory => {
                return Ok(HashOutcome::Unstable);
            }
            Err(e) => return Err(ScanError::Io(e)),
        };

        let m1 = match file.meta().await {
            Ok(m) => m,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(HashOutcome::Vanished),
            Err(e) => return Err(ScanError::Io(e)),
        };

        let mut hasher = blake3::Hasher::new();
        let mut offset = 0u64;
        loop {
            check_cancel(cancel)?;
            let chunk = match file.read_at(offset, HASH_BUF_BYTES).await {
                Ok(c) => c,
                Err(e) if e.kind() == io::ErrorKind::PermissionDenied => {
                    return Ok(HashOutcome::Unreadable);
                }
                Err(e) => return Err(ScanError::Io(e)),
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
            Err(e) => return Err(ScanError::Io(e)),
        };
        let path_meta = match disk.lstat(abs_path).await {
            Ok(m) => m,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(HashOutcome::Vanished),
            Err(e) => return Err(ScanError::Io(e)),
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
    let res = match disk.rename_noreplace(from_abs, to_abs).await {
        Ok(()) => disk.sync_dir(parent_abs).await,
        Err(e) => Err(e),
    };
    if lifted {
        let _ = disk.set_writable(parent_abs, false).await;
        let _ = disk.sync_dir(parent_abs).await;
    }
    res
}

fn record_dir_row(rel_nfc: &NfcPath, meta: &Meta, acc: &mut ScanAcc) {
    let (is_conflict, original) = conflict_fields(rel_nfc);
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
    classify_upsert(row, acc);
}

fn classify_upsert(row: PathRow, acc: &mut ScanAcc) {
    match acc.existing.get(&row.path) {
        None => acc.content_upserts.push(row),
        Some(ex) => {
            if ex.kind != row.kind
                || ex.is_conflict != row.is_conflict
                || ex.original != row.original
            {
                acc.content_upserts.push(row);
            } else if ex != &row {
                // Only stat metadata or `racy` flag changed; update row without
                // bumping `meta.counter`.
                acc.meta_only_upserts.push(row);
            }
        }
    }
}

async fn commit_scan<D: Disk>(
    disk: &D,
    store: &Store,
    opts: &ScanOptions<'_>,
    acc: ScanAcc,
) -> Result<ScanReport, ScanError> {
    // Pass 2: compute deletes for rows in `existing` not present on disk and
    // not covered by any protected (unreadable or colliding) prefix.
    let mut deletes = Vec::new();
    for path in acc.existing.keys() {
        if acc.present_on_disk.contains(path) {
            continue;
        }
        if acc
            .protected_prefixes
            .iter()
            .any(|pref| path == pref || path.starts_with_dir(pref))
        {
            continue;
        }
        deletes.push(path.clone());
    }

    let total_upserts = acc.content_upserts.len() + acc.meta_only_upserts.len();
    let total_deletes = deletes.len();

    if total_upserts == 0 && total_deletes == 0 {
        let counter = store.apply_scan_batch(vec![], vec![], false).await?;
        return Ok(ScanReport {
            counter,
            upserts: 0,
            deletes: 0,
            hashed_files: acc.hashed_files,
            name_errors: acc.name_errors,
            unreadable_paths: acc.unreadable_paths,
        });
    }

    let mut counter = 0u64;

    // 1. Metadata-only updates (e.g. `racy: true -> false` after settling)
    //    never bump `meta.counter`.
    for chunk in acc.meta_only_upserts.chunks(SCAN_BATCH_ROWS) {
        check_cancel(opts.cancel)?;
        check_folder_health(disk, opts.root, opts.marker_abs).await?;
        counter = store
            .apply_scan_batch(chunk.to_vec(), vec![], false)
            .await?;
    }

    // 2. Content upserts and deletes bump `meta.counter` atomically per batch,
    //    re-checking folder root & marker before every commit batch.
    for chunk in acc.content_upserts.chunks(SCAN_BATCH_ROWS) {
        check_cancel(opts.cancel)?;
        check_folder_health(disk, opts.root, opts.marker_abs).await?;
        counter = store.apply_scan_batch(chunk.to_vec(), vec![], true).await?;
    }
    for chunk in deletes.chunks(SCAN_BATCH_ROWS) {
        check_cancel(opts.cancel)?;
        check_folder_health(disk, opts.root, opts.marker_abs).await?;
        counter = store.apply_scan_batch(vec![], chunk.to_vec(), true).await?;
    }

    Ok(ScanReport {
        counter,
        upserts: total_upserts,
        deletes: total_deletes,
        hashed_files: acc.hashed_files,
        name_errors: acc.name_errors,
        unreadable_paths: acc.unreadable_paths,
    })
}

fn is_racy_times(
    mtime: SystemTime,
    ctime: SystemTime,
    scan_start: SystemTime,
    now: SystemTime,
) -> bool {
    let cutoff = scan_start.checked_sub(RACY_WINDOW).unwrap_or(UNIX_EPOCH);
    mtime >= cutoff || ctime >= cutoff || mtime > now || ctime > now
}

fn conflict_fields(path: &NfcPath) -> (bool, Option<NfcPath>) {
    let Ok(rel) = RelPath::parse(path.as_str()) else {
        return (false, None);
    };
    if !is_conflict_path(&rel) {
        return (false, None);
    }
    let original = conflict_original_path(&rel).and_then(|o| NfcPath::parse(o.as_str()).ok());
    (true, original)
}

fn is_str_nfc(s: &str) -> bool {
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

fn join_rel_to_root(root: &Path, rel: &NfcPath) -> PathBuf {
    let mut out = root.to_path_buf();
    for seg in rel.as_str().split('/') {
        out.push(seg);
    }
    out
}

/// Verifies that every relative component from `root` down to `rel` matches
/// `rel`'s exact case (and NFC-normalized form when `!normalization_sensitive`).
async fn exact_chain_matches<D: Disk>(
    disk: &D,
    root: &Path,
    rel: &NfcPath,
    beh: FsBehavior,
) -> Result<bool, ScanError> {
    let mut cur = root.to_path_buf();
    for seg in rel.as_str().split('/') {
        cur.push(seg);
        let exact = match disk.exact_name(&cur).await {
            Ok(n) => n,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(false),
            Err(e) => return Err(ScanError::Io(e)),
        };
        let Some(exact_str) = exact.to_str() else {
            return Ok(false);
        };
        let matches = if beh.normalization_sensitive || is_str_nfc(exact_str) {
            exact_str == seg
        } else {
            let nfc: String = exact_str.nfc().collect();
            nfc == seg
        };
        if !matches {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Deduplicates and removes redundant descendant scopes so each subtree is
/// scanned at most once.
fn collapse_scopes(scopes: &[NfcPath]) -> Vec<NfcPath> {
    let mut sorted: Vec<NfcPath> = scopes.to_vec();
    sorted.sort();
    sorted.dedup();
    let mut out: Vec<NfcPath> = Vec::with_capacity(sorted.len());
    for p in sorted {
        if out.last().is_some_and(|prev| p.starts_with_dir(prev)) {
            continue;
        }
        out.push(p);
    }
    out
}

fn check_cancel(cancel: &CancellationToken) -> Result<(), ScanError> {
    if cancel.is_cancelled() {
        Err(ScanError::Cancelled)
    } else {
        Ok(())
    }
}
