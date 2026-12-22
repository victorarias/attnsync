//! Staging and atomic swap routines ("Putting a file in place" in
//! `attnsync-design-v6.md`): `StageAllocator`, `StageWriter` / `StagedFile`,
//! `apply_replace`, `apply_create`, `apply_delete`, `apply_create_dir`,
//! `apply_delete_dir`, and `apply_rename_case`.
//!
//! All conflict copy naming reuses [`attnsync_kernel::conflict_copy_path`] and
//! [`attnsync_kernel::conflict_original_path`] directly.
//!
//! Universal invariants enforced here:
//! 1. Reject engine-reserved `.attn` / `.ATTN` paths before touching disk.
//! 2. Health-check `<root>` and marker before every mutation.
//! 3. Exact-spelling check on every relative component from `<root>` down on
//!    case/normalization-insensitive filesystems (never silently overwriting or
//!    deleting another casing).
//! 4. 1% free-space floor checked in `u128` before staging or creating entries.
//! 5. Read-only parent lifting: `insert_intent(parent_was_ro = true)` is
//!    committed BEFORE `set_writable(parent, true)`; `set_writable(parent, false)`
//!    + `sync_dir(parent)` runs BEFORE `complete_intent` / `clear_intent`.
//! 6. Never fall back from `swap_unsupported` — stop the folder with
//!    [`SwapError::SwapUnsupported`].
//! 7. Universal `sync_dir` ordering:
//!    - Initial Replace `swap(stage, target)` and initial Delete
//!      `rename_noreplace(target, stage)`: `sync_dir(stage_dir)` FIRST, THEN
//!      `sync_dir(target_parent)`.
//!    - Initial Create `rename_noreplace(stage, target)` and ALL restores,
//!      swap-backs, conflict copies, and trash moves (`from -> to`):
//!      `sync_dir(to_parent)` FIRST, THEN `sync_dir(from_parent)`.
//! 8. Post-swap verification always reads actual content (`BLAKE3` + `exec` for
//!    files, `read_link` for symlinks), never relying on stat metadata alone.

use std::collections::BTreeSet;
use std::ffi::OsString;
use std::fmt;
use std::future::Future;
use std::io;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::SystemTime;

use attnsync_clock::Clock;
use attnsync_kernel::{MachineTag, RelPath, conflict_copy_path, conflict_original_path, fold_key};
use attnsync_store::{
    AgreedRow, AgreedStamp, EntryKind, Hash, IntentCompletion, IntentOp, NewIntent, NfcPath,
    PathRow, Store, StoreError,
};
use unicode_normalization::UnicodeNormalization;

use crate::scan::{
    ScanError, check_folder_health, conflict_fields, is_racy_ctime, is_str_nfc, join_rel_to_root,
};
use crate::trash::move_to_trash;
use crate::{
    Disk, DiskFile, FileType, FsBehavior, IgnoreList, Meta, is_special_file_error,
    is_swap_unsupported, is_symlink_error,
};

/// Chunk size for reading/hashing files during post-swap verification, aligned
/// with `RealDisk`'s measured `READ_CHUNK` (128 KiB).
const VERIFY_CHUNK: usize = crate::real::READ_CHUNK;

/// Tripwire for allocating a unique stage name inside `.attn/stage/`.
///
/// Receipt: the entire Notebook holds ~35,000 files (`attnsync-design-v6.md`);
/// 100,000 retries on a single stage allocation is ~3× the entire Notebook
/// colliding on monotonic sequence names and is unreachable on a working disk.
const MAX_STAGE_ATTEMPTS: u64 = 100_000;

/// Tripwire for conflict copy placement attempts inside a single directory,
/// aligned with `attnsync_kernel::conflict::MAX_CONFLICT_ATTEMPTS` (100,000).
const MAX_CONFLICT_PLACE_ATTEMPTS: u64 = 100_000;

/// Per-folder monotonic allocator for unique filenames inside `.attn/stage/`.
///
/// Never reuses a stage filename during a folder session (so a concurrent
/// [`StageWriter`] streaming outside the actor can never collide with a stage
/// name referenced by an in-flight intent), while starting fresh at `1` per
/// folder instance so simulation runs with the same seed replay deterministically.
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

/// Minimal deterministic hook points for real-disk C420 race and `kill -9` tests.
///
/// Simulation crash testing already faults every individual `Disk` write
/// automatically via `MemDisk`; this hook exists solely so real-disk tests can
/// inject concurrent user edits or `SIGKILL` at the critical swap boundaries.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum CrashPoint {
    BeforeSwap,
    AfterSwapBeforeDispose,
    AfterSwapBeforeSwapBack,
    BeforeCreateRename,
    AfterCreateRenameBeforeComplete,
    BeforeDeleteRename,
    AfterDeleteRenameBeforeDispose,
    BeforeRenameCase,
    AfterRenameCaseBeforeComplete,
}

/// Optional async hook invoked at [`CrashPoint`]s (zero overhead when `None`).
pub trait SwapHook: Send + Sync + 'static {
    fn on_point(&self, point: CrashPoint) -> Pin<Box<dyn Future<Output = ()> + Send + '_>>;
}

/// Errors returned by staging, swap, and startup recovery routines.
#[derive(Debug)]
pub enum SwapError {
    FolderMissing(PathBuf),
    MarkerMissing(PathBuf),
    SwapUnsupported,
    LowDiskSpace {
        available: u64,
        total: u64,
        needed: u64,
    },
    HashMismatch {
        expected: Hash,
        actual: Hash,
    },
    Store(StoreError),
    Io(io::Error),
    InvalidArgument(String),
    Cancelled,
}

impl fmt::Display for SwapError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::FolderMissing(p) => write!(f, "folder root missing: {}", p.display()),
            Self::MarkerMissing(p) => write!(f, "folder marker missing: {}", p.display()),
            Self::SwapUnsupported => {
                f.write_str("filesystem does not support atomic rename exchange/swap")
            }
            Self::LowDiskSpace {
                available,
                total,
                needed,
            } => write!(
                f,
                "insufficient free disk space (available={available}, total={total}, needed={needed})"
            ),
            Self::HashMismatch { expected, actual } => {
                write!(
                    f,
                    "staged file hash mismatch (expected {expected}, got {actual})"
                )
            }
            Self::Store(e) => write!(f, "store error during swap: {e}"),
            Self::Io(e) => write!(f, "I/O error during swap: {e}"),
            Self::InvalidArgument(msg) => write!(f, "invalid swap argument: {msg}"),
            Self::Cancelled => f.write_str("swap cancelled"),
        }
    }
}

impl std::error::Error for SwapError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Store(e) => Some(e),
            Self::Io(e) => Some(e),
            _ => None,
        }
    }
}

impl From<io::Error> for SwapError {
    fn from(e: io::Error) -> Self {
        if is_swap_unsupported(&e) {
            Self::SwapUnsupported
        } else {
            Self::Io(e)
        }
    }
}

impl From<StoreError> for SwapError {
    fn from(e: StoreError) -> Self {
        match e {
            StoreError::Cancelled => Self::Cancelled,
            other => Self::Store(other),
        }
    }
}

impl From<ScanError> for SwapError {
    fn from(e: ScanError) -> Self {
        match e {
            ScanError::FolderMissing(p) => Self::FolderMissing(p),
            ScanError::MarkerMissing(p) => Self::MarkerMissing(p),
            ScanError::Store(s) => Self::from(s),
            ScanError::Io(io_e) => Self::Io(io_e),
            ScanError::Cancelled => Self::Cancelled,
        }
    }
}

/// Borrowed folder context shared by all swap and recovery operations.
pub struct SwapContext<'a> {
    pub root: &'a Path,
    pub stage_dir: &'a Path,
    pub marker_abs: &'a Path,
    pub trash_dir: &'a Path,
    pub fs_behavior: FsBehavior,
    pub ignores: &'a IgnoreList,
    pub machine: &'a MachineTag,
    pub stage_alloc: &'a StageAllocator,
    pub accepted_keep_last: usize,
    pub hook: Option<&'a dyn SwapHook>,
}

/// Sync-protocol metadata persisted on an intent and committed atomically on
/// completion.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ApplyMeta {
    /// Outpost pull stamp (requires `agreed_term` already switched via
    /// `Store::switch_agreed_term`). `None` for Home push-accepts.
    pub agreed: Option<AgreedStamp>,
    /// Home push-accept `(outpost_id, op_id)`. `None` for Outpost pulls.
    pub accepted: Option<(String, u64)>,
    /// Increment `meta.counter` on commit (`true` on Home; `false` on Outpost
    /// pulls unless the caller explicitly requests a bump).
    pub bump_counter: bool,
}

/// Completed, fsynced staged file inside `<root>/.attn/stage/`, ready to be
/// passed into [`apply_replace`] or [`apply_create`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StagedFile {
    pub stage_name: String,
    pub stage_abs: PathBuf,
    pub inode: u64,
    pub hash: Hash,
    pub exec: bool,
    pub size: u64,
    pub mtime: SystemTime,
}

/// Streaming file writer into `<root>/.attn/stage/` (`0o600`), so large files
/// never buffer in RAM and never block a serialized folder actor while writing
/// or fsyncing.
pub struct StageWriter<D: Disk> {
    disk: D,
    stage_dir: PathBuf,
    stage_name: String,
    stage_abs: PathBuf,
    file: D::File,
    hasher: blake3::Hasher,
    offset: u64,
}

impl<D: Disk> StageWriter<D> {
    /// Verifies the 1% free-space floor for `expected_size` and creates a
    /// unique `0o600` stage file inside `stage_dir` using `stage_alloc`.
    pub async fn begin(
        disk: D,
        stage_dir: PathBuf,
        stage_alloc: &StageAllocator,
        expected_size: u64,
    ) -> Result<Self, SwapError> {
        check_free_space(&disk, &stage_dir, expected_size).await?;
        for _ in 0..MAX_STAGE_ATTEMPTS {
            let seq = stage_alloc.next_id();
            let stage_name = format!("stage-{seq}");
            let stage_abs = stage_dir.join(&stage_name);
            match disk.create_new(&stage_abs).await {
                Ok(file) => {
                    return Ok(Self {
                        disk,
                        stage_dir,
                        stage_name,
                        stage_abs,
                        file,
                        hasher: blake3::Hasher::new(),
                        offset: 0,
                    });
                }
                Err(e) if e.kind() == io::ErrorKind::AlreadyExists => continue,
                Err(e) => return Err(SwapError::Io(e)),
            }
        }
        Err(SwapError::Io(io::Error::new(
            io::ErrorKind::AlreadyExists,
            format!(
                "exhausted stage filename attempts in {}",
                stage_dir.display()
            ),
        )))
    }

    /// Appends a chunk to the stage file and feeds it into the incremental
    /// BLAKE3 hasher.
    pub async fn write_chunk(&mut self, data: &[u8]) -> Result<(), SwapError> {
        if data.is_empty() {
            return Ok(());
        }
        self.file.write_at(self.offset, data).await?;
        self.hasher.update(data);
        self.offset += data.len() as u64;
        Ok(())
    }

    /// Verifies `expected_hash`, applies `exec` and `mtime`, calls `file.sync()`
    /// and `sync_dir(stage_dir)`, and returns the ready [`StagedFile`].
    ///
    /// On hash mismatch or I/O failure, removes the partial stage file
    /// best-effort.
    pub async fn finish(
        mut self,
        expected_hash: Hash,
        exec: bool,
        mtime: SystemTime,
    ) -> Result<StagedFile, SwapError> {
        let actual = Hash(*self.hasher.finalize().as_bytes());
        if actual != expected_hash {
            self.cleanup_best_effort().await;
            return Err(SwapError::HashMismatch {
                expected: expected_hash,
                actual,
            });
        }
        let finalize_res: io::Result<Meta> = async {
            if exec {
                self.disk.set_exec(&self.stage_abs, true).await?;
            }
            self.disk.set_mtime(&self.stage_abs, mtime).await?;
            self.file.sync().await?;
            self.disk.sync_dir(&self.stage_dir).await?;
            self.file.meta().await
        }
        .await;
        match finalize_res {
            Ok(meta) => Ok(StagedFile {
                stage_name: self.stage_name,
                stage_abs: self.stage_abs,
                inode: meta.inode,
                hash: actual,
                exec,
                size: self.offset,
                mtime,
            }),
            Err(e) => {
                self.cleanup_best_effort().await;
                Err(SwapError::Io(e))
            }
        }
    }

    /// Aborts staging and deletes the partial stage file best-effort.
    pub async fn abort(self) {
        self.cleanup_best_effort().await;
    }

    async fn cleanup_best_effort(self) {
        drop(self.file);
        let _ = self.disk.remove_file(&self.stage_abs).await;
        let _ = self.disk.sync_dir(&self.stage_dir).await;
    }
}

/// Content to place at a path via [`apply_replace`] or [`apply_create`].
#[derive(Debug)]
pub enum StagedContent {
    StagedFile(StagedFile),
    /// Convenience variant for small files and tests; streams through
    /// [`StageWriter`] with the same 1% free-space check and durability steps.
    Bytes {
        bytes: Vec<u8>,
        hash: Hash,
        exec: bool,
        mtime: SystemTime,
    },
    Symlink {
        target: String,
    },
    /// Empty folder staged in `.attn/stage/` so replacing a file/symlink with a
    /// folder or creating a folder is atomic and crash-recoverable.
    Folder,
}

/// Outcome of a single swap/apply operation.
///
/// Non-applied variants (`UnexpectedDir`, `AlreadyExists`, `TargetMissing`,
/// `CaseConflict`, `TargetChanged`, `DirNotEmpty`) NEVER commit `agreed` or
/// `accepted`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SwapOutcome {
    /// Committed `paths`, plus `agreed` and `accepted` per the intent.
    Applied {
        counter: u64,
        row: Option<PathRow>,
    },
    /// Replace succeeded; unexpected concurrent edit or symlink was saved as a
    /// conflict copy. Committed `paths` (target + conflict when readable),
    /// `agreed` (target only), and `accepted`.
    ReplacedWithConflict {
        counter: u64,
        row: Option<PathRow>,
        conflict_row: Option<PathRow>,
    },
    UnexpectedDir,
    AlreadyExists,
    TargetMissing,
    CaseConflict {
        existing: String,
    },
    TargetChanged {
        restored_as_conflict: Option<PathRow>,
    },
    DirNotEmpty,
}

/// Enforces the 1% free-space floor in `u128` arithmetic:
/// `available >= needed && (total == 0 || u128(available - needed) * 100 >= u128(total))`.
pub async fn check_free_space<D: Disk>(disk: &D, dir: &Path, needed: u64) -> Result<(), SwapError> {
    let space = disk.free_space(dir).await?;
    let ok = space.available >= needed
        && (space.total == 0
            || u128::from(space.available - needed) * 100 >= u128::from(space.total));
    if !ok {
        return Err(SwapError::LowDiskSpace {
            available: space.available,
            total: space.total,
            needed,
        });
    }
    Ok(())
}

fn reject_reserved_attn(path: &NfcPath) -> Result<(), SwapError> {
    let first = path.as_str().split('/').next().unwrap_or("");
    if first.eq_ignore_ascii_case(".attn") {
        return Err(SwapError::InvalidArgument(format!(
            "cannot apply swap operation to reserved path {path}"
        )));
    }
    Ok(())
}

/// Atomically replaces an existing file or symlink at `path` with `content`.
///
/// If the displaced entry does not match `expected` (or `expected` is `None`)
/// and does not already equal `content`, preserves the displaced entry as a
/// conflict copy via [`attnsync_kernel::conflict_copy_path`]. If a directory
/// appeared at `path`, swaps it back cleanly and returns
/// [`SwapOutcome::UnexpectedDir`].
#[allow(clippy::too_many_arguments)]
pub async fn apply_replace<D: Disk, C: Clock>(
    disk: &D,
    clock: &C,
    store: &Store,
    ctx: &SwapContext<'_>,
    path: NfcPath,
    expected: Option<EntryKind>,
    content: StagedContent,
    meta: ApplyMeta,
) -> Result<SwapOutcome, SwapError> {
    let pre_staged_abs = match &content {
        StagedContent::StagedFile(sf) => Some(sf.stage_abs.clone()),
        _ => None,
    };
    if let Err(e) = reject_reserved_attn(&path) {
        if let Some(p) = pre_staged_abs {
            remove_stage_entry_best_effort(disk, &p, ctx.stage_dir).await;
        }
        return Err(e);
    }
    if let Err(e) = check_folder_health(disk, ctx.root, ctx.marker_abs).await {
        if let Some(p) = pre_staged_abs {
            remove_stage_entry_best_effort(disk, &p, ctx.stage_dir).await;
        }
        return Err(e.into());
    }
    let staged = prepare_stage(disk, ctx.stage_dir, ctx.stage_alloc, content).await?;
    apply_replace_staged(disk, clock, store, ctx, path, expected, &staged, meta).await
}

#[allow(clippy::too_many_arguments)]
async fn apply_replace_staged<D: Disk, C: Clock>(
    disk: &D,
    clock: &C,
    store: &Store,
    ctx: &SwapContext<'_>,
    path: NfcPath,
    expected: Option<EntryKind>,
    staged: &PreparedStage,
    meta: ApplyMeta,
) -> Result<SwapOutcome, SwapError> {
    match check_exact_spelling(disk, ctx.root, &path, ctx.fs_behavior, true).await {
        Ok(Ok(_)) => {}
        Ok(Err(existing)) => {
            remove_stage_entry_best_effort(disk, &staged.stage_abs, ctx.stage_dir).await;
            return Ok(SwapOutcome::CaseConflict { existing });
        }
        Err(e) => {
            remove_stage_entry_best_effort(disk, &staged.stage_abs, ctx.stage_dir).await;
            return Err(e);
        }
    }

    let target_abs = join_rel_to_root(ctx.root, &path);
    let parent_abs = parent_of_target(ctx.root, &path);

    let parent_meta = match disk.lstat(&parent_abs).await {
        Ok(m) if m.file_type == FileType::Dir => m,
        Ok(_) => {
            remove_stage_entry_best_effort(disk, &staged.stage_abs, ctx.stage_dir).await;
            return Ok(SwapOutcome::TargetMissing);
        }
        Err(e)
            if matches!(
                e.kind(),
                io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
            ) || is_symlink_error(&e) =>
        {
            remove_stage_entry_best_effort(disk, &staged.stage_abs, ctx.stage_dir).await;
            return Ok(SwapOutcome::TargetMissing);
        }
        Err(e) => {
            remove_stage_entry_best_effort(disk, &staged.stage_abs, ctx.stage_dir).await;
            return Err(SwapError::Io(e));
        }
    };
    let parent_was_ro = !parent_meta.owner_writable;

    // Insert intent BEFORE lifting RO parent so crash recovery always knows to
    // restore `parent_was_ro`. Once `insert_intent` is called, NEVER delete
    // `staged.stage_abs` on ambiguous store errors (e.g. poisoned after WAL
    // commit) — startup recovery owns `staged.stage_abs`.
    let intent_id = match store
        .insert_intent(NewIntent {
            op: IntentOp::Replace,
            path: path.clone(),
            to_path: None,
            agreed_from: None,
            stage_path: staged.stage_name.clone(),
            stage_inode: staged.inode,
            parent_was_ro,
            expected: expected.clone(),
            new_entry: Some(staged.kind.clone()),
            agreed_stamp: meta.agreed.clone(),
            accepted: meta.accepted.clone(),
            bump_counter: meta.bump_counter,
        })
        .await
    {
        Ok(id) => id,
        Err(e @ StoreError::InvalidArgument(_)) => {
            remove_stage_entry_best_effort(disk, &staged.stage_abs, ctx.stage_dir).await;
            return Err(e.into());
        }
        Err(e) => return Err(e.into()),
    };

    if parent_was_ro && let Err(e) = disk.set_writable(&parent_abs, true).await {
        let _ = abort_intent_before_mutation(
            disk,
            store,
            intent_id,
            &parent_abs,
            false,
            Some((&staged.stage_abs, staged.inode, ctx.stage_dir)),
        )
        .await;
        return Err(SwapError::Io(e));
    }

    fire_hook(ctx.hook, CrashPoint::BeforeSwap).await;

    let swap_time = clock.now();
    match disk.swap(&staged.stage_abs, &target_abs).await {
        Ok(()) => {}
        Err(e) if is_swap_unsupported(&e) => {
            abort_intent_before_mutation(
                disk,
                store,
                intent_id,
                &parent_abs,
                parent_was_ro,
                Some((&staged.stage_abs, staged.inode, ctx.stage_dir)),
            )
            .await?;
            return Err(SwapError::SwapUnsupported);
        }
        Err(e)
            if matches!(
                e.kind(),
                io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
            ) =>
        {
            abort_intent_before_mutation(
                disk,
                store,
                intent_id,
                &parent_abs,
                parent_was_ro,
                Some((&staged.stage_abs, staged.inode, ctx.stage_dir)),
            )
            .await?;
            return Ok(SwapOutcome::TargetMissing);
        }
        Err(e) if e.kind() == io::ErrorKind::PermissionDenied => {
            // Moving a read-only directory across parents fails with EACCES:
            // if target is a directory, report `UnexpectedDir` cleanly.
            let is_dir = matches!(
                disk.lstat(&target_abs).await,
                Ok(tm) if tm.file_type == FileType::Dir
            );
            abort_intent_before_mutation(
                disk,
                store,
                intent_id,
                &parent_abs,
                parent_was_ro,
                Some((&staged.stage_abs, staged.inode, ctx.stage_dir)),
            )
            .await?;
            if is_dir {
                return Ok(SwapOutcome::UnexpectedDir);
            }
            return Err(SwapError::Io(e));
        }
        Err(e) if is_deterministic_non_mutating_io(&e) => {
            let _ = abort_intent_before_mutation(
                disk,
                store,
                intent_id,
                &parent_abs,
                parent_was_ro,
                Some((&staged.stage_abs, staged.inode, ctx.stage_dir)),
            )
            .await;
            return Err(SwapError::Io(e));
        }
        Err(e) => return Err(SwapError::Io(e)),
    }

    // Universal sync_dir order for initial Replace swap:
    // `sync_dir(stage_dir)` FIRST, THEN `sync_dir(parent_abs)`.
    disk.sync_dir(ctx.stage_dir).await?;
    disk.sync_dir(&parent_abs).await?;

    fire_hook(ctx.hook, CrashPoint::AfterSwapBeforeDispose).await;

    let conflict_outcome = match classify_stage_entry(disk, &staged.stage_abs).await? {
        StageEntry::Dir(_) => {
            fire_hook(ctx.hook, CrashPoint::AfterSwapBeforeSwapBack).await;
            let should_remove_stage = swap_back_unexpected_dir(
                disk,
                clock,
                ctx,
                &path,
                &parent_abs,
                &target_abs,
                &staged.stage_abs,
                staged.inode,
            )
            .await?;
            restore_ro_parent(disk, &parent_abs, parent_was_ro).await?;
            // ALWAYS `clear_intent` BEFORE unlinking our own stage entry!
            store.clear_intent(intent_id).await?;
            if should_remove_stage {
                remove_stage_entry_best_effort(disk, &staged.stage_abs, ctx.stage_dir).await;
            }
            return Ok(SwapOutcome::UnexpectedDir);
        }
        StageEntry::Unreadable => {
            // Displaced entry is `0o000`, non-UTF-8 symlink, or special file:
            // preserve it at a conflict copy path without reading its contents.
            place_unreadable_conflict_copy(disk, ctx, &path, &parent_abs, &staged.stage_abs)
                .await?;
            ConflictDisposition::UnreadableConflict
        }
        StageEntry::Readable(_, displaced_kind) => {
            let matches_expected_or_new =
                expected.as_ref() == Some(&displaced_kind) || displaced_kind == staged.kind;
            if matches_expected_or_new {
                move_to_trash(disk, &staged.stage_abs, &path, ctx.trash_dir, clock.now()).await?;
                ConflictDisposition::Trashed
            } else {
                let crow = place_conflict_copy(
                    disk,
                    clock,
                    ctx,
                    &path,
                    &parent_abs,
                    &staged.stage_abs,
                    &displaced_kind,
                )
                .await?;
                ConflictDisposition::ReadableConflict(crow)
            }
        }
    };

    let target_row =
        inspect_target_row(disk, clock, &target_abs, &path, &staged.kind, swap_time).await?;

    restore_ro_parent(disk, &parent_abs, parent_was_ro).await?;

    let conflict_row = match &conflict_outcome {
        ConflictDisposition::ReadableConflict(cr) => Some(cr.clone()),
        ConflictDisposition::Trashed | ConflictDisposition::UnreadableConflict => None,
    };
    let counter = complete_upsert_intent(
        store,
        intent_id,
        &path,
        Some(&staged.kind),
        meta.agreed.is_some(),
        ctx.accepted_keep_last,
        target_row.clone(),
        conflict_row.clone(),
    )
    .await?;

    match conflict_outcome {
        ConflictDisposition::Trashed => Ok(SwapOutcome::Applied {
            counter,
            row: target_row,
        }),
        ConflictDisposition::ReadableConflict(cr) => Ok(SwapOutcome::ReplacedWithConflict {
            counter,
            row: target_row,
            conflict_row: Some(cr),
        }),
        ConflictDisposition::UnreadableConflict => Ok(SwapOutcome::ReplacedWithConflict {
            counter,
            row: target_row,
            conflict_row: None,
        }),
    }
}

enum ConflictDisposition {
    Trashed,
    ReadableConflict(PathRow),
    UnreadableConflict,
}

/// Atomically creates a new file, symlink, or folder at a free name `path`
/// using `rename_noreplace` (never overwrites an existing entry).
pub async fn apply_create<D: Disk, C: Clock>(
    disk: &D,
    clock: &C,
    store: &Store,
    ctx: &SwapContext<'_>,
    path: NfcPath,
    content: StagedContent,
    meta: ApplyMeta,
) -> Result<SwapOutcome, SwapError> {
    let pre_staged_abs = match &content {
        StagedContent::StagedFile(sf) => Some(sf.stage_abs.clone()),
        _ => None,
    };
    if let Err(e) = reject_reserved_attn(&path) {
        if let Some(p) = pre_staged_abs {
            remove_stage_entry_best_effort(disk, &p, ctx.stage_dir).await;
        }
        return Err(e);
    }
    if let Err(e) = check_folder_health(disk, ctx.root, ctx.marker_abs).await {
        if let Some(p) = pre_staged_abs {
            remove_stage_entry_best_effort(disk, &p, ctx.stage_dir).await;
        }
        return Err(e.into());
    }
    let staged = prepare_stage(disk, ctx.stage_dir, ctx.stage_alloc, content).await?;
    apply_create_staged(disk, clock, store, ctx, path, &staged, meta).await
}

async fn apply_create_staged<D: Disk, C: Clock>(
    disk: &D,
    clock: &C,
    store: &Store,
    ctx: &SwapContext<'_>,
    path: NfcPath,
    staged: &PreparedStage,
    meta: ApplyMeta,
) -> Result<SwapOutcome, SwapError> {
    // Check ancestors AND leaf: returns `Ok(Ok(None))` when the leaf name is
    // free, or `Ok(Err(existing))` when a differently-cased sibling exists on
    // APFS (so callers get `CaseConflict` instead of `AlreadyExists`).
    match check_exact_spelling(disk, ctx.root, &path, ctx.fs_behavior, true).await {
        Ok(Ok(_)) => {}
        Ok(Err(existing)) => {
            remove_stage_entry_best_effort(disk, &staged.stage_abs, ctx.stage_dir).await;
            return Ok(SwapOutcome::CaseConflict { existing });
        }
        Err(e) => {
            remove_stage_entry_best_effort(disk, &staged.stage_abs, ctx.stage_dir).await;
            return Err(e);
        }
    }

    let target_abs = join_rel_to_root(ctx.root, &path);
    let parent_abs = parent_of_target(ctx.root, &path);

    let parent_meta = match disk.lstat(&parent_abs).await {
        Ok(m) if m.file_type == FileType::Dir => m,
        Ok(_) => {
            remove_stage_entry_best_effort(disk, &staged.stage_abs, ctx.stage_dir).await;
            return Ok(SwapOutcome::TargetMissing);
        }
        Err(e)
            if matches!(
                e.kind(),
                io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
            ) || is_symlink_error(&e) =>
        {
            remove_stage_entry_best_effort(disk, &staged.stage_abs, ctx.stage_dir).await;
            return Ok(SwapOutcome::TargetMissing);
        }
        Err(e) => {
            remove_stage_entry_best_effort(disk, &staged.stage_abs, ctx.stage_dir).await;
            return Err(SwapError::Io(e));
        }
    };
    let parent_was_ro = !parent_meta.owner_writable;

    let intent_id = match store
        .insert_intent(NewIntent {
            op: IntentOp::Create,
            path: path.clone(),
            to_path: None,
            agreed_from: None,
            stage_path: staged.stage_name.clone(),
            stage_inode: staged.inode,
            parent_was_ro,
            expected: None,
            new_entry: Some(staged.kind.clone()),
            agreed_stamp: meta.agreed.clone(),
            accepted: meta.accepted.clone(),
            bump_counter: meta.bump_counter,
        })
        .await
    {
        Ok(id) => id,
        Err(e @ StoreError::InvalidArgument(_)) => {
            remove_stage_entry_best_effort(disk, &staged.stage_abs, ctx.stage_dir).await;
            return Err(e.into());
        }
        Err(e) => return Err(e.into()),
    };

    if parent_was_ro && let Err(e) = disk.set_writable(&parent_abs, true).await {
        let _ = abort_intent_before_mutation(
            disk,
            store,
            intent_id,
            &parent_abs,
            false,
            Some((&staged.stage_abs, staged.inode, ctx.stage_dir)),
        )
        .await;
        return Err(SwapError::Io(e));
    }

    fire_hook(ctx.hook, CrashPoint::BeforeCreateRename).await;

    let create_time = clock.now();
    match disk.rename_noreplace(&staged.stage_abs, &target_abs).await {
        Ok(()) => {}
        Err(e)
            if matches!(
                e.kind(),
                io::ErrorKind::AlreadyExists | io::ErrorKind::IsADirectory
            ) =>
        {
            abort_intent_before_mutation(
                disk,
                store,
                intent_id,
                &parent_abs,
                parent_was_ro,
                Some((&staged.stage_abs, staged.inode, ctx.stage_dir)),
            )
            .await?;
            if let Ok(Err(existing)) =
                check_exact_spelling(disk, ctx.root, &path, ctx.fs_behavior, true).await
            {
                return Ok(SwapOutcome::CaseConflict { existing });
            }
            return Ok(SwapOutcome::AlreadyExists);
        }
        Err(e)
            if matches!(
                e.kind(),
                io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
            ) =>
        {
            abort_intent_before_mutation(
                disk,
                store,
                intent_id,
                &parent_abs,
                parent_was_ro,
                Some((&staged.stage_abs, staged.inode, ctx.stage_dir)),
            )
            .await?;
            return Ok(SwapOutcome::TargetMissing);
        }
        Err(e) if is_deterministic_non_mutating_io(&e) => {
            let _ = abort_intent_before_mutation(
                disk,
                store,
                intent_id,
                &parent_abs,
                parent_was_ro,
                Some((&staged.stage_abs, staged.inode, ctx.stage_dir)),
            )
            .await;
            return Err(SwapError::Io(e));
        }
        Err(e) => return Err(SwapError::Io(e)),
    }

    // Universal sync_dir order for Create: `sync_dir(parent)` FIRST, THEN `sync_dir(stage_dir)`.
    disk.sync_dir(&parent_abs).await?;
    disk.sync_dir(ctx.stage_dir).await?;

    fire_hook(ctx.hook, CrashPoint::AfterCreateRenameBeforeComplete).await;

    let target_row =
        inspect_target_row(disk, clock, &target_abs, &path, &staged.kind, create_time).await?;

    restore_ro_parent(disk, &parent_abs, parent_was_ro).await?;

    let counter = complete_upsert_intent(
        store,
        intent_id,
        &path,
        Some(&staged.kind),
        meta.agreed.is_some(),
        ctx.accepted_keep_last,
        target_row.clone(),
        None,
    )
    .await?;

    Ok(SwapOutcome::Applied {
        counter,
        row: target_row,
    })
}

/// Atomically creates an empty directory at `path` by staging an empty folder
/// and running [`apply_create`], giving uniform crash recovery, RO-parent
/// lifting, and `agreed`/`accepted` atomicity.
pub async fn apply_create_dir<D: Disk, C: Clock>(
    disk: &D,
    clock: &C,
    store: &Store,
    ctx: &SwapContext<'_>,
    path: NfcPath,
    meta: ApplyMeta,
) -> Result<SwapOutcome, SwapError> {
    apply_create(disk, clock, store, ctx, path, StagedContent::Folder, meta).await
}

/// Atomically deletes a file or symlink at `path` only if its content still
/// matches `expected`.
///
/// Moves the entry into `.attn/stage/`, verifies its actual content, and either
/// moves it to trash and commits, or puts it back (saving as a conflict copy if
/// another entry already appeared at `path`).
pub async fn apply_delete<D: Disk, C: Clock>(
    disk: &D,
    clock: &C,
    store: &Store,
    ctx: &SwapContext<'_>,
    path: NfcPath,
    expected: EntryKind,
    meta: ApplyMeta,
) -> Result<SwapOutcome, SwapError> {
    reject_reserved_attn(&path)?;
    if matches!(expected, EntryKind::Folder) {
        return Err(SwapError::InvalidArgument(
            "apply_delete expects a File or Symlink; use apply_delete_dir for folders".into(),
        ));
    }
    check_folder_health(disk, ctx.root, ctx.marker_abs).await?;
    if let Err(existing) =
        check_exact_spelling(disk, ctx.root, &path, ctx.fs_behavior, true).await?
    {
        return Ok(SwapOutcome::CaseConflict { existing });
    }

    let target_abs = join_rel_to_root(ctx.root, &path);
    let parent_abs = parent_of_target(ctx.root, &path);

    let target_meta = match disk.lstat(&target_abs).await {
        Ok(m) => m,
        Err(e)
            if matches!(
                e.kind(),
                io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
            ) || is_symlink_error(&e) =>
        {
            return Ok(SwapOutcome::TargetMissing);
        }
        Err(e) if is_special_file_error(&e) => {
            return Ok(SwapOutcome::TargetChanged {
                restored_as_conflict: None,
            });
        }
        Err(e) => return Err(SwapError::Io(e)),
    };
    if target_meta.file_type == FileType::Dir {
        return Ok(SwapOutcome::UnexpectedDir);
    }

    let parent_meta = match disk.lstat(&parent_abs).await {
        Ok(m) if m.file_type == FileType::Dir => m,
        Ok(_) => return Ok(SwapOutcome::TargetMissing),
        Err(e)
            if matches!(
                e.kind(),
                io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
            ) || is_symlink_error(&e) =>
        {
            return Ok(SwapOutcome::TargetMissing);
        }
        Err(e) => return Err(SwapError::Io(e)),
    };
    let parent_was_ro = !parent_meta.owner_writable;
    let stage_name = find_free_stage_name(disk, ctx.stage_dir, ctx.stage_alloc, "del-").await?;
    let stage_abs = ctx.stage_dir.join(&stage_name);

    let intent_id = store
        .insert_intent(NewIntent {
            op: IntentOp::Delete,
            path: path.clone(),
            to_path: None,
            agreed_from: None,
            stage_path: stage_name.clone(),
            stage_inode: 0,
            parent_was_ro,
            expected: Some(expected.clone()),
            new_entry: None,
            agreed_stamp: meta.agreed.clone(),
            accepted: meta.accepted.clone(),
            bump_counter: meta.bump_counter,
        })
        .await?;

    if parent_was_ro && let Err(e) = disk.set_writable(&parent_abs, true).await {
        let _ =
            abort_intent_before_mutation(disk, store, intent_id, &parent_abs, false, None).await;
        return Err(SwapError::Io(e));
    }

    fire_hook(ctx.hook, CrashPoint::BeforeDeleteRename).await;

    match disk.rename_noreplace(&target_abs, &stage_abs).await {
        Ok(()) => {}
        Err(e)
            if matches!(
                e.kind(),
                io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
            ) =>
        {
            abort_intent_before_mutation(disk, store, intent_id, &parent_abs, parent_was_ro, None)
                .await?;
            return Ok(SwapOutcome::TargetMissing);
        }
        Err(e) if e.kind() == io::ErrorKind::PermissionDenied => {
            let is_dir = matches!(
                disk.lstat(&target_abs).await,
                Ok(tm) if tm.file_type == FileType::Dir
            );
            abort_intent_before_mutation(disk, store, intent_id, &parent_abs, parent_was_ro, None)
                .await?;
            if is_dir {
                return Ok(SwapOutcome::UnexpectedDir);
            }
            return Err(SwapError::Io(e));
        }
        Err(e)
            if is_deterministic_non_mutating_io(&e) || e.kind() == io::ErrorKind::AlreadyExists =>
        {
            let _ = abort_intent_before_mutation(
                disk,
                store,
                intent_id,
                &parent_abs,
                parent_was_ro,
                None,
            )
            .await;
            return Err(SwapError::Io(e));
        }
        Err(e) => return Err(SwapError::Io(e)),
    }

    // Universal sync_dir order for initial Delete rename:
    // `sync_dir(stage_dir)` FIRST, THEN `sync_dir(parent_abs)`.
    disk.sync_dir(ctx.stage_dir).await?;
    disk.sync_dir(&parent_abs).await?;

    fire_hook(ctx.hook, CrashPoint::AfterDeleteRenameBeforeDispose).await;

    match classify_stage_entry(disk, &stage_abs).await? {
        StageEntry::Dir(_) => {
            let restored_as_conflict = put_back_deleted_entry(
                disk,
                clock,
                ctx,
                &path,
                &parent_abs,
                &target_abs,
                &stage_abs,
                None,
            )
            .await?;
            restore_ro_parent(disk, &parent_abs, parent_was_ro).await?;
            store.clear_intent(intent_id).await?;
            return Ok(if restored_as_conflict.is_some() {
                SwapOutcome::TargetChanged {
                    restored_as_conflict,
                }
            } else {
                SwapOutcome::UnexpectedDir
            });
        }
        StageEntry::Unreadable => {
            let restored_as_conflict = put_back_deleted_entry(
                disk,
                clock,
                ctx,
                &path,
                &parent_abs,
                &target_abs,
                &stage_abs,
                None,
            )
            .await?;
            restore_ro_parent(disk, &parent_abs, parent_was_ro).await?;
            store.clear_intent(intent_id).await?;
            return Ok(SwapOutcome::TargetChanged {
                restored_as_conflict,
            });
        }
        StageEntry::Readable(_, actual_kind) if actual_kind != expected => {
            let restored_as_conflict = put_back_deleted_entry(
                disk,
                clock,
                ctx,
                &path,
                &parent_abs,
                &target_abs,
                &stage_abs,
                Some(&actual_kind),
            )
            .await?;
            restore_ro_parent(disk, &parent_abs, parent_was_ro).await?;
            store.clear_intent(intent_id).await?;
            return Ok(SwapOutcome::TargetChanged {
                restored_as_conflict,
            });
        }
        StageEntry::Readable(_, _) => {}
    }

    move_to_trash(disk, &stage_abs, &path, ctx.trash_dir, clock.now()).await?;
    restore_ro_parent(disk, &parent_abs, parent_was_ro).await?;

    let counter = complete_delete_intent(
        store,
        intent_id,
        &path,
        meta.agreed.is_some(),
        ctx.accepted_keep_last,
    )
    .await?;

    Ok(SwapOutcome::Applied { counter, row: None })
}

/// Removes an empty directory (or one containing ONLY `(?d)` deletable junk
/// matching `ctx.ignores.is_deletable_junk`).
///
/// Scans the entire directory subtree BEFORE deleting any junk: if any
/// non-junk entry is present, returns [`SwapOutcome::DirNotEmpty`] without
/// touching disk.
pub async fn apply_delete_dir<D: Disk>(
    disk: &D,
    store: &Store,
    ctx: &SwapContext<'_>,
    path: NfcPath,
    meta: ApplyMeta,
) -> Result<SwapOutcome, SwapError> {
    reject_reserved_attn(&path)?;
    check_folder_health(disk, ctx.root, ctx.marker_abs).await?;
    if let Err(existing) =
        check_exact_spelling(disk, ctx.root, &path, ctx.fs_behavior, true).await?
    {
        return Ok(SwapOutcome::CaseConflict { existing });
    }

    let target_abs = join_rel_to_root(ctx.root, &path);
    let parent_abs = parent_of_target(ctx.root, &path);

    let target_meta = match disk.lstat(&target_abs).await {
        Ok(m) => m,
        Err(e)
            if matches!(
                e.kind(),
                io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
            ) || is_symlink_error(&e) =>
        {
            return Ok(SwapOutcome::TargetMissing);
        }
        Err(e) if is_special_file_error(&e) => {
            return Ok(SwapOutcome::TargetChanged {
                restored_as_conflict: None,
            });
        }
        Err(e) => return Err(SwapError::Io(e)),
    };
    if target_meta.file_type != FileType::Dir {
        return Ok(SwapOutcome::TargetChanged {
            restored_as_conflict: None,
        });
    }

    // Scan-first: collect all entries inside `target_abs`; refuse untouched if
    // any entry is not `(?d)` deletable junk.
    let Some((junk_plan, ro_junk_dirs)) =
        collect_deletable_junk(disk, &target_abs, ctx.ignores, ctx.fs_behavior).await?
    else {
        return Ok(SwapOutcome::DirNotEmpty);
    };

    let parent_meta = match disk.lstat(&parent_abs).await {
        Ok(m) if m.file_type == FileType::Dir => m,
        Ok(_) => return Ok(SwapOutcome::TargetMissing),
        Err(e)
            if matches!(
                e.kind(),
                io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
            ) || is_symlink_error(&e) =>
        {
            return Ok(SwapOutcome::TargetMissing);
        }
        Err(e) => return Err(SwapError::Io(e)),
    };
    let parent_was_ro = !parent_meta.owner_writable;
    // POSIX `rmdir` only requires write permission on `parent_abs`, so only
    // lift `target_abs` when we actually have junk children to unlink inside it.
    let lift_target_dir = !target_meta.owner_writable && !junk_plan.is_empty();

    let intent_id = store
        .insert_intent(NewIntent {
            op: IntentOp::Delete,
            path: path.clone(),
            to_path: None,
            agreed_from: None,
            stage_path: String::new(),
            stage_inode: 0,
            parent_was_ro,
            expected: Some(EntryKind::Folder),
            new_entry: None,
            agreed_stamp: meta.agreed.clone(),
            accepted: meta.accepted.clone(),
            bump_counter: meta.bump_counter,
        })
        .await?;

    if parent_was_ro && let Err(e) = disk.set_writable(&parent_abs, true).await {
        let _ =
            abort_intent_before_mutation(disk, store, intent_id, &parent_abs, false, None).await;
        return Err(SwapError::Io(e));
    }
    if lift_target_dir && let Err(e) = disk.set_writable(&target_abs, true).await {
        let _ =
            abort_intent_before_mutation(disk, store, intent_id, &parent_abs, parent_was_ro, None)
                .await;
        return Err(SwapError::Io(e));
    }
    // Lift any read-only nested junk directories top-down before removing their children.
    for ro_sub in &ro_junk_dirs {
        if let Err(e) = disk.set_writable(ro_sub, true).await
            && e.kind() != io::ErrorKind::NotFound
        {
            let _ = restore_ro_parent(disk, &target_abs, lift_target_dir).await;
            let _ = abort_intent_before_mutation(
                disk,
                store,
                intent_id,
                &parent_abs,
                parent_was_ro,
                None,
            )
            .await;
            return Err(SwapError::Io(e));
        }
    }

    // Remove junk deepest-first without following symlinks.
    for (p, ft) in &junk_plan {
        match ft {
            FileType::File | FileType::Symlink => match disk.remove_file(p).await {
                Ok(()) => {}
                Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                Err(e)
                    if e.kind() == io::ErrorKind::IsADirectory
                        || (e.kind() == io::ErrorKind::PermissionDenied
                            && matches!(
                                disk.lstat(p).await,
                                Ok(m) if m.file_type == FileType::Dir
                            )) =>
                {
                    restore_ro_parent(disk, &target_abs, lift_target_dir).await?;
                    abort_intent_before_mutation(
                        disk,
                        store,
                        intent_id,
                        &parent_abs,
                        parent_was_ro,
                        None,
                    )
                    .await?;
                    return Ok(SwapOutcome::DirNotEmpty);
                }
                Err(e) => return Err(SwapError::Io(e)),
            },
            FileType::Dir => match disk.remove_empty_dir(p).await {
                Ok(()) => {}
                Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                Err(e) if e.kind() == io::ErrorKind::DirectoryNotEmpty => {
                    restore_ro_parent(disk, &target_abs, lift_target_dir).await?;
                    abort_intent_before_mutation(
                        disk,
                        store,
                        intent_id,
                        &parent_abs,
                        parent_was_ro,
                        None,
                    )
                    .await?;
                    return Ok(SwapOutcome::DirNotEmpty);
                }
                Err(e) => return Err(SwapError::Io(e)),
            },
        }
    }

    match disk.remove_empty_dir(&target_abs).await {
        Ok(()) => {}
        Err(e) if e.kind() == io::ErrorKind::DirectoryNotEmpty => {
            restore_ro_parent(disk, &target_abs, lift_target_dir).await?;
            abort_intent_before_mutation(disk, store, intent_id, &parent_abs, parent_was_ro, None)
                .await?;
            return Ok(SwapOutcome::DirNotEmpty);
        }
        Err(e) if e.kind() == io::ErrorKind::NotADirectory => {
            abort_intent_before_mutation(disk, store, intent_id, &parent_abs, parent_was_ro, None)
                .await?;
            return Ok(SwapOutcome::TargetChanged {
                restored_as_conflict: None,
            });
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            abort_intent_before_mutation(disk, store, intent_id, &parent_abs, parent_was_ro, None)
                .await?;
            return Ok(SwapOutcome::TargetMissing);
        }
        Err(e) if is_deterministic_non_mutating_io(&e) => {
            let _ = restore_ro_parent(disk, &target_abs, lift_target_dir).await;
            let _ = abort_intent_before_mutation(
                disk,
                store,
                intent_id,
                &parent_abs,
                parent_was_ro,
                None,
            )
            .await;
            return Err(SwapError::Io(e));
        }
        Err(e) => return Err(SwapError::Io(e)),
    }

    disk.sync_dir(&parent_abs).await?;
    restore_ro_parent(disk, &parent_abs, parent_was_ro).await?;

    let counter = complete_delete_intent(
        store,
        intent_id,
        &path,
        meta.agreed.is_some(),
        ctx.accepted_keep_last,
    )
    .await?;

    Ok(SwapOutcome::Applied { counter, row: None })
}

/// Renames `from -> to` within the same parent directory when `from` and `to`
/// differ only by case or Unicode form, passing the exact on-disk leaf spelling
/// to `disk.rename_case`.
///
/// `agreed_from` optionally names the distinct spelling in `agreed` for
/// three-way `Action::RenameCase` (when `agreed`, `outpost`, and `home` hold
/// three distinct case spellings of the same fold key).
pub async fn apply_rename_case<D: Disk>(
    disk: &D,
    store: &Store,
    ctx: &SwapContext<'_>,
    from: NfcPath,
    to: NfcPath,
    agreed_from: Option<NfcPath>,
    meta: ApplyMeta,
) -> Result<SwapOutcome, SwapError> {
    reject_reserved_attn(&from)?;
    reject_reserved_attn(&to)?;
    if from == to {
        return Err(SwapError::InvalidArgument(
            "apply_rename_case requires distinct from and to".into(),
        ));
    }
    if from.parent() != to.parent() {
        return Err(SwapError::InvalidArgument(format!(
            "apply_rename_case requires same parent: {from} -> {to}"
        )));
    }
    if fold_key(from.file_name()) != fold_key(to.file_name()) {
        return Err(SwapError::InvalidArgument(format!(
            "apply_rename_case paths do not share fold_key: {from} -> {to}"
        )));
    }

    check_folder_health(disk, ctx.root, ctx.marker_abs).await?;

    let disk_leaf = match check_exact_spelling(disk, ctx.root, &from, ctx.fs_behavior, true).await?
    {
        Ok(leaf_opt) => leaf_opt,
        Err(existing) => return Ok(SwapOutcome::CaseConflict { existing }),
    };

    let parent_abs = parent_of_target(ctx.root, &from);
    let from_abs = match disk_leaf {
        Some(ref exact_leaf) => parent_abs.join(exact_leaf),
        None => join_rel_to_root(ctx.root, &from),
    };
    let to_abs = join_rel_to_root(ctx.root, &to);

    let from_meta = match disk.lstat(&from_abs).await {
        Ok(m) => m,
        Err(e)
            if matches!(
                e.kind(),
                io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
            ) || is_symlink_error(&e) =>
        {
            return Ok(SwapOutcome::TargetMissing);
        }
        Err(e) => return Err(SwapError::Io(e)),
    };

    if ctx.fs_behavior.case_sensitive && disk.lstat(&to_abs).await.is_ok() {
        return Ok(SwapOutcome::CaseConflict {
            existing: to.into_string(),
        });
    }

    // Only read/hash `entry_kind` when `meta.accepted.is_some()` (needed for
    // Home's `accepted` table). Outpost pulls leave `new_entry: None`, avoiding
    // unnecessary I/O on large files and unreadable entries.
    let entry_kind = if meta.accepted.is_some() {
        match from_meta.file_type {
            FileType::Dir => Some(EntryKind::Folder),
            FileType::Symlink | FileType::File => {
                Some(read_entry_kind(disk, &from_abs, &from_meta).await?)
            }
        }
    } else {
        None
    };

    let parent_meta = match disk.lstat(&parent_abs).await {
        Ok(m) if m.file_type == FileType::Dir => m,
        Ok(_) => return Ok(SwapOutcome::TargetMissing),
        Err(e)
            if matches!(
                e.kind(),
                io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
            ) || is_symlink_error(&e) =>
        {
            return Ok(SwapOutcome::TargetMissing);
        }
        Err(e) => return Err(SwapError::Io(e)),
    };
    let parent_was_ro = !parent_meta.owner_writable;

    let intent_id = store
        .insert_intent(NewIntent {
            op: IntentOp::Rename,
            path: from.clone(),
            to_path: Some(to.clone()),
            agreed_from,
            stage_path: String::new(),
            stage_inode: from_meta.inode,
            parent_was_ro,
            expected: None,
            new_entry: entry_kind,
            agreed_stamp: meta.agreed,
            accepted: meta.accepted,
            bump_counter: meta.bump_counter,
        })
        .await?;

    if parent_was_ro && let Err(e) = disk.set_writable(&parent_abs, true).await {
        let _ =
            abort_intent_before_mutation(disk, store, intent_id, &parent_abs, false, None).await;
        return Err(SwapError::Io(e));
    }

    fire_hook(ctx.hook, CrashPoint::BeforeRenameCase).await;

    match disk.rename_case(&from_abs, &to_abs).await {
        Ok(()) => {}
        Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
            abort_intent_before_mutation(disk, store, intent_id, &parent_abs, parent_was_ro, None)
                .await?;
            return Ok(SwapOutcome::CaseConflict {
                existing: to.into_string(),
            });
        }
        Err(e)
            if matches!(
                e.kind(),
                io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
            ) =>
        {
            abort_intent_before_mutation(disk, store, intent_id, &parent_abs, parent_was_ro, None)
                .await?;
            return Ok(SwapOutcome::TargetMissing);
        }
        Err(e) if is_deterministic_non_mutating_io(&e) => {
            let _ = abort_intent_before_mutation(
                disk,
                store,
                intent_id,
                &parent_abs,
                parent_was_ro,
                None,
            )
            .await;
            return Err(SwapError::Io(e));
        }
        Err(e) => return Err(SwapError::Io(e)),
    }

    disk.sync_dir(&parent_abs).await?;

    fire_hook(ctx.hook, CrashPoint::AfterRenameCaseBeforeComplete).await;

    restore_ro_parent(disk, &parent_abs, parent_was_ro).await?;
    let counter = store
        .complete_rename_intent(intent_id, ctx.accepted_keep_last)
        .await?;

    Ok(SwapOutcome::Applied { counter, row: None })
}

// ----------------------------------------------------------------------
// Internal shared helpers (also used by `recover.rs`)
// ----------------------------------------------------------------------

struct PreparedStage {
    stage_name: String,
    stage_abs: PathBuf,
    inode: u64,
    kind: EntryKind,
}

async fn prepare_stage<D: Disk>(
    disk: &D,
    stage_dir: &Path,
    stage_alloc: &StageAllocator,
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
                stage_alloc,
                bytes.len() as u64,
            )
            .await?;
            if let Err(e) = w.write_chunk(&bytes).await {
                w.abort().await;
                return Err(e);
            }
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
        StagedContent::Symlink { target } => {
            check_free_space(disk, stage_dir, 0).await?;
            for _ in 0..MAX_STAGE_ATTEMPTS {
                let seq = stage_alloc.next_id();
                let stage_name = format!("stage-link-{seq}");
                let stage_abs = stage_dir.join(&stage_name);
                match disk.make_symlink(Path::new(&target), &stage_abs).await {
                    Ok(()) => {
                        let meta_res: io::Result<Meta> = async {
                            disk.sync_dir(stage_dir).await?;
                            disk.lstat(&stage_abs).await
                        }
                        .await;
                        match meta_res {
                            Ok(m) => {
                                return Ok(PreparedStage {
                                    stage_name,
                                    stage_abs,
                                    inode: m.inode,
                                    kind: EntryKind::Symlink { target },
                                });
                            }
                            Err(e) => {
                                remove_stage_entry_best_effort(disk, &stage_abs, stage_dir).await;
                                return Err(SwapError::Io(e));
                            }
                        }
                    }
                    Err(e) if e.kind() == io::ErrorKind::AlreadyExists => continue,
                    Err(e) => return Err(SwapError::Io(e)),
                }
            }
            Err(SwapError::Io(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "exhausted stage symlink names",
            )))
        }
        StagedContent::Folder => {
            check_free_space(disk, stage_dir, 0).await?;
            for _ in 0..MAX_STAGE_ATTEMPTS {
                let seq = stage_alloc.next_id();
                let stage_name = format!("stage-dir-{seq}");
                let stage_abs = stage_dir.join(&stage_name);
                match disk.make_dir(&stage_abs).await {
                    Ok(()) => {
                        let meta_res: io::Result<Meta> = async {
                            disk.sync_dir(stage_dir).await?;
                            disk.lstat(&stage_abs).await
                        }
                        .await;
                        match meta_res {
                            Ok(m) => {
                                return Ok(PreparedStage {
                                    stage_name,
                                    stage_abs,
                                    inode: m.inode,
                                    kind: EntryKind::Folder,
                                });
                            }
                            Err(e) => {
                                remove_stage_entry_best_effort(disk, &stage_abs, stage_dir).await;
                                return Err(SwapError::Io(e));
                            }
                        }
                    }
                    Err(e) if e.kind() == io::ErrorKind::AlreadyExists => continue,
                    Err(e) => return Err(SwapError::Io(e)),
                }
            }
            Err(SwapError::Io(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "exhausted stage dir names",
            )))
        }
    }
}

async fn find_free_stage_name<D: Disk>(
    disk: &D,
    stage_dir: &Path,
    stage_alloc: &StageAllocator,
    prefix: &str,
) -> Result<String, SwapError> {
    for _ in 0..MAX_STAGE_ATTEMPTS {
        let seq = stage_alloc.next_id();
        let name = format!("{prefix}{seq}");
        match disk.lstat(&stage_dir.join(&name)).await {
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(name),
            Ok(_) => continue,
            Err(e) => return Err(SwapError::Io(e)),
        }
    }
    Err(SwapError::Io(io::Error::new(
        io::ErrorKind::AlreadyExists,
        "exhausted stage name attempts",
    )))
}

async fn fire_hook(hook: Option<&dyn SwapHook>, point: CrashPoint) {
    if let Some(h) = hook {
        h.on_point(point).await;
    }
}

fn is_deterministic_non_mutating_io(err: &io::Error) -> bool {
    is_symlink_error(err)
        || matches!(
            err.kind(),
            io::ErrorKind::PermissionDenied
                | io::ErrorKind::CrossesDevices
                | io::ErrorKind::InvalidInput
                | io::ErrorKind::ReadOnlyFilesystem
        )
}

/// Rolls back an intent when the primary disk syscall deterministically did
/// not mutate disk: restores `parent_was_ro`, calls `store.clear_intent` FIRST,
/// then removes the stage entry ONLY if it still matches `expected_inode`.
async fn abort_intent_before_mutation<D: Disk>(
    disk: &D,
    store: &Store,
    intent_id: i64,
    parent_abs: &Path,
    parent_was_ro: bool,
    stage_info: Option<(&Path, u64, &Path)>,
) -> Result<(), SwapError> {
    restore_ro_parent(disk, parent_abs, parent_was_ro).await?;
    store.clear_intent(intent_id).await?;
    if let Some((stage_abs, expected_inode, stage_dir)) = stage_info
        && let Ok(m) = disk.lstat(stage_abs).await
        && m.inode == expected_inode
    {
        remove_stage_entry_best_effort(disk, stage_abs, stage_dir).await;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn complete_upsert_intent(
    store: &Store,
    intent_id: i64,
    path: &NfcPath,
    new_entry: Option<&EntryKind>,
    has_agreed: bool,
    accepted_keep_last: usize,
    target_row: Option<PathRow>,
    conflict_row: Option<PathRow>,
) -> Result<u64, SwapError> {
    let mut path_upserts = Vec::with_capacity(2);
    if let Some(tr) = target_row {
        path_upserts.push(tr);
    }
    if let Some(cr) = conflict_row {
        path_upserts.push(cr);
    }
    let agreed_upserts = match (has_agreed, new_entry) {
        (true, Some(kind)) => vec![AgreedRow {
            path: path.clone(),
            kind: kind.clone(),
        }],
        _ => Vec::new(),
    };
    let counter = store
        .complete_intent(
            intent_id,
            IntentCompletion {
                path_upserts,
                path_deletes: Vec::new(),
                agreed_upserts,
                agreed_deletes: Vec::new(),
                accepted_keep_last,
            },
        )
        .await?;
    Ok(counter)
}

pub(crate) async fn complete_delete_intent(
    store: &Store,
    intent_id: i64,
    path: &NfcPath,
    has_agreed: bool,
    accepted_keep_last: usize,
) -> Result<u64, SwapError> {
    let agreed_deletes = if has_agreed {
        vec![path.clone()]
    } else {
        Vec::new()
    };
    let counter = store
        .complete_intent(
            intent_id,
            IntentCompletion {
                path_upserts: Vec::new(),
                path_deletes: vec![path.clone()],
                agreed_upserts: Vec::new(),
                agreed_deletes,
                accepted_keep_last,
            },
        )
        .await?;
    Ok(counter)
}

pub(crate) fn parent_of_target(root: &Path, rel: &NfcPath) -> PathBuf {
    match rel.parent() {
        Some(p) => join_rel_to_root(root, &p),
        None => root.to_path_buf(),
    }
}

/// Checks exact spelling of every relative component from `root` down.
///
/// On case- and normalization-sensitive filesystems (Linux), returns
/// `Ok(Ok(None))` immediately. Otherwise checks ancestors (and leaf if
/// `check_leaf`) via `disk.exact_name`, normalizing to NFC when
/// `!beh.normalization_sensitive`. Returns `Ok(Ok(Some(leaf_os_string)))` on
/// match (when `check_leaf` is true and leaf exists), or
/// `Ok(Err(existing_spelling))` on mismatch.
pub(crate) async fn check_exact_spelling<D: Disk>(
    disk: &D,
    root: &Path,
    rel: &NfcPath,
    beh: FsBehavior,
    check_leaf: bool,
) -> Result<Result<Option<OsString>, String>, SwapError> {
    if beh.case_sensitive && beh.normalization_sensitive {
        return Ok(Ok(None));
    }

    let parts: Vec<&str> = rel.as_str().split('/').collect();
    let count = if check_leaf {
        parts.len()
    } else {
        parts.len().saturating_sub(1)
    };

    let mut cur = root.to_path_buf();
    let mut actual_parts: Vec<String> = Vec::with_capacity(count);
    let mut last_exact: Option<OsString> = None;

    for (idx, &seg) in parts.iter().take(count).enumerate() {
        cur.push(seg);
        let exact = match disk.exact_name(&cur).await {
            Ok(n) => n,
            Err(e)
                if matches!(
                    e.kind(),
                    io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
                ) =>
            {
                // Target or parent missing — let the caller's lstat/op return TargetMissing.
                return Ok(Ok(None));
            }
            Err(e) => return Err(SwapError::Io(e)),
        };
        let Some(exact_str) = exact.to_str() else {
            actual_parts.push(exact.to_string_lossy().into_owned());
            return Ok(Err(actual_parts.join("/")));
        };
        let normalized: String = if beh.normalization_sensitive || is_str_nfc(exact_str) {
            exact_str.to_owned()
        } else {
            exact_str.nfc().collect()
        };
        actual_parts.push(normalized.clone());
        if normalized != seg {
            return Ok(Err(actual_parts.join("/")));
        }
        if check_leaf && idx + 1 == count {
            last_exact = Some(exact);
        }
    }

    Ok(Ok(last_exact))
}

/// Restores the non-writable bit on `parent_abs` and syncs it, verifying
/// `parent_abs` is still a directory (never mutating a file or failing on a
/// symlink/deleted parent).
pub(crate) async fn restore_ro_parent<D: Disk>(
    disk: &D,
    parent_abs: &Path,
    parent_was_ro: bool,
) -> Result<(), SwapError> {
    if !parent_was_ro {
        return Ok(());
    }
    match disk.lstat(parent_abs).await {
        Ok(m) if m.file_type == FileType::Dir => {}
        Ok(_) => return Ok(()),
        Err(e)
            if matches!(
                e.kind(),
                io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
            ) || is_symlink_error(&e)
                || is_special_file_error(&e) =>
        {
            return Ok(());
        }
        Err(e) => return Err(SwapError::Io(e)),
    }
    match disk.set_writable(parent_abs, false).await {
        Ok(()) => {}
        Err(e)
            if matches!(
                e.kind(),
                io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
            ) || is_symlink_error(&e) =>
        {
            return Ok(());
        }
        Err(e) => return Err(SwapError::Io(e)),
    }
    match disk.sync_dir(parent_abs).await {
        Ok(()) => Ok(()),
        Err(e)
            if matches!(
                e.kind(),
                io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
            ) || is_symlink_error(&e) =>
        {
            Ok(())
        }
        Err(e) => Err(SwapError::Io(e)),
    }
}

pub(crate) enum StageEntry {
    Dir(Meta),
    Readable(Meta, EntryKind),
    /// `0o000` unreadable file, non-UTF-8 symlink target, or special file
    /// (FIFO/socket/device) — must never wedge swap or recovery.
    Unreadable,
}

pub(crate) async fn classify_stage_entry<D: Disk>(
    disk: &D,
    stage_abs: &Path,
) -> Result<StageEntry, SwapError> {
    let meta = match disk.lstat(stage_abs).await {
        Ok(m) => m,
        Err(e) if is_special_file_error(&e) => return Ok(StageEntry::Unreadable),
        Err(e) => return Err(SwapError::Io(e)),
    };
    if meta.file_type == FileType::Dir {
        return Ok(StageEntry::Dir(meta));
    }
    match read_entry_kind(disk, stage_abs, &meta).await {
        Ok(kind) => Ok(StageEntry::Readable(meta, kind)),
        Err(SwapError::Io(e))
            if matches!(
                e.kind(),
                io::ErrorKind::PermissionDenied
                    | io::ErrorKind::InvalidData
                    | io::ErrorKind::InvalidInput
            ) || is_special_file_error(&e) =>
        {
            Ok(StageEntry::Unreadable)
        }
        Err(e) => Err(e),
    }
}

pub(crate) async fn read_entry_kind<D: Disk>(
    disk: &D,
    abs_path: &Path,
    meta: &Meta,
) -> Result<EntryKind, SwapError> {
    match meta.file_type {
        FileType::Dir => Ok(EntryKind::Folder),
        FileType::Symlink => {
            let target = disk.read_link(abs_path).await?;
            let target_str = target.into_os_string().into_string().map_err(|os| {
                SwapError::Io(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("non-UTF-8 symlink target: {}", os.to_string_lossy()),
                ))
            })?;
            Ok(EntryKind::Symlink { target: target_str })
        }
        FileType::File => {
            let mut f = disk.open(abs_path).await?;
            let mut hasher = blake3::Hasher::new();
            let mut offset = 0u64;
            loop {
                let chunk = f.read_at(offset, VERIFY_CHUNK).await?;
                if chunk.is_empty() {
                    break;
                }
                hasher.update(&chunk);
                offset += chunk.len() as u64;
            }
            let hash = Hash(*hasher.finalize().as_bytes());
            Ok(EntryKind::File {
                hash,
                exec: meta.exec,
            })
        }
    }
}

/// Inspects `target_abs` after a swap/create and returns `Some(PathRow)` only
/// if `target_abs` still matches `expected_new` (including real post-swap
/// `ctime` and `racy`). If the user already modified, replaced (with symlink,
/// dir, FIFO, or `0o000` file), or deleted `target_abs`, returns `Ok(None)` so
/// `paths` is not written with stale data (the next scan indexes the live entry).
pub(crate) async fn inspect_target_row<D: Disk, C: Clock>(
    disk: &D,
    clock: &C,
    target_abs: &Path,
    rel: &NfcPath,
    expected_new: &EntryKind,
    op_start: SystemTime,
) -> Result<Option<PathRow>, SwapError> {
    let meta = match disk.lstat(target_abs).await {
        Ok(m) => m,
        Err(e)
            if matches!(
                e.kind(),
                io::ErrorKind::NotFound
                    | io::ErrorKind::NotADirectory
                    | io::ErrorKind::PermissionDenied
                    | io::ErrorKind::InvalidInput
            ) || is_symlink_error(&e)
                || is_special_file_error(&e) =>
        {
            return Ok(None);
        }
        Err(e) => return Err(SwapError::Io(e)),
    };

    let actual_kind = match read_entry_kind(disk, target_abs, &meta).await {
        Ok(k) => k,
        Err(SwapError::Io(e))
            if matches!(
                e.kind(),
                io::ErrorKind::NotFound
                    | io::ErrorKind::NotADirectory
                    | io::ErrorKind::PermissionDenied
                    | io::ErrorKind::InvalidData
                    | io::ErrorKind::InvalidInput
                    | io::ErrorKind::IsADirectory
            ) || is_symlink_error(&e)
                || is_special_file_error(&e) =>
        {
            return Ok(None);
        }
        Err(e) => return Err(e),
    };
    if &actual_kind != expected_new {
        return Ok(None);
    }

    Ok(Some(build_path_row(
        rel,
        actual_kind,
        &meta,
        op_start,
        clock.now(),
    )))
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

fn fnv1a_short_hash(tag: &[u8], payload: &[u8]) -> [u8; 4] {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for b in tag
        .iter()
        .chain(&(payload.len() as u64).to_le_bytes())
        .chain(payload)
    {
        h ^= u64::from(*b);
        h = h.wrapping_mul(0x0100_0000_01b3);
    }
    let bytes = h.to_be_bytes();
    [bytes[0], bytes[1], bytes[2], bytes[3]]
}

/// Computes the deterministic 4-byte short hash for conflict copy naming,
/// matching `attnsync_kernel`'s leaf hash contract (`hash.0[..4]` for files,
/// FNV-1a 64-bit over `"symlink\0" + len + target` for symlinks).
fn conflict_short_hash(kind: &EntryKind) -> [u8; 4] {
    match kind {
        EntryKind::File { hash, .. } => [hash.0[0], hash.0[1], hash.0[2], hash.0[3]],
        EntryKind::Symlink { target } => fnv1a_short_hash(b"symlink\0", target.as_bytes()),
        EntryKind::Folder => fnv1a_short_hash(b"folder\0", b""),
    }
}

/// Places a displaced file or symlink currently at `src_abs` into a free
/// conflict-copy name inside `parent_abs` using `attnsync_kernel::conflict_copy_path`.
///
/// Deduplicates ONLY when an existing entry at the candidate path has exact
/// matching spelling AND identical `EntryKind` (`File { hash, exec }` or
/// `Symlink { target }`, never `Folder`). Maintains universal sync order:
/// `sync_dir(parent_abs)` FIRST, THEN `sync_dir(src_parent)` (when different).
#[allow(clippy::too_many_arguments)]
pub(crate) async fn place_conflict_copy<D: Disk, C: Clock>(
    disk: &D,
    clock: &C,
    ctx: &SwapContext<'_>,
    orig_rel: &NfcPath,
    parent_abs: &Path,
    src_abs: &Path,
    displaced_kind: &EntryKind,
) -> Result<PathRow, SwapError> {
    let rel_kernel = RelPath::parse(orig_rel.as_str()).map_err(|e| {
        SwapError::InvalidArgument(format!("invalid path for conflict copy {orig_rel}: {e}"))
    })?;
    let full_original = conflict_original_path(&rel_kernel)
        .and_then(|o| NfcPath::parse(o.as_str()).ok())
        .unwrap_or_else(|| orig_rel.clone());
    let short_hash = conflict_short_hash(displaced_kind);
    let src_parent = src_abs.parent().unwrap_or(ctx.stage_dir);
    let mut tried: BTreeSet<RelPath> = BTreeSet::new();

    for _ in 0..MAX_CONFLICT_PLACE_ATTEMPTS {
        let cand_rel_k =
            conflict_copy_path(&rel_kernel, ctx.machine, short_hash, |c| tried.contains(c));
        let cand_nfc = NfcPath::parse(cand_rel_k.as_str())
            .map_err(|e| SwapError::InvalidArgument(format!("conflict path invalid: {e}")))?;
        let cand_abs = join_rel_to_root(ctx.root, &cand_nfc);
        let op_start = clock.now();

        match disk.rename_noreplace(src_abs, &cand_abs).await {
            Ok(()) => {
                // Destination durable BEFORE source removal synced!
                disk.sync_dir(parent_abs).await?;
                if src_parent != parent_abs {
                    disk.sync_dir(src_parent).await?;
                }
                let cm = disk.lstat(&cand_abs).await?;
                let mut row = build_path_row(
                    &cand_nfc,
                    displaced_kind.clone(),
                    &cm,
                    op_start,
                    clock.now(),
                );
                // Preserve full `original` even when `conflict_copy_path` had
                // to truncate a 255-byte stem/extension.
                row.original = Some(full_original);
                return Ok(row);
            }
            Err(e)
                if matches!(
                    e.kind(),
                    io::ErrorKind::AlreadyExists | io::ErrorKind::IsADirectory
                ) =>
            {
                // Deduplicate ONLY if existing entry has exact matching
                // spelling (no APFS ghost wrong-case row!) AND byte-for-byte
                // identical non-Folder `EntryKind`.
                if !matches!(displaced_kind, EntryKind::Folder)
                    && matches!(
                        check_exact_spelling(disk, ctx.root, &cand_nfc, ctx.fs_behavior, true)
                            .await,
                        Ok(Ok(_))
                    )
                    && let Ok(em) = disk.lstat(&cand_abs).await
                    && em.file_type != FileType::Dir
                    && let Ok(ek) = read_entry_kind(disk, &cand_abs, &em).await
                    && &ek == displaced_kind
                {
                    disk.sync_dir(parent_abs).await?;
                    disk.remove_file(src_abs).await?;
                    if src_parent != parent_abs {
                        disk.sync_dir(src_parent).await?;
                    }
                    let mut row = build_path_row(&cand_nfc, ek, &em, op_start, clock.now());
                    row.original = Some(full_original);
                    return Ok(row);
                }
                tried.insert(cand_rel_k);
            }
            Err(e) => return Err(SwapError::Io(e)),
        }
    }

    Err(SwapError::Io(io::Error::new(
        io::ErrorKind::AlreadyExists,
        format!("exhausted conflict copy attempts for {orig_rel}"),
    )))
}

/// Moves an unreadable (`0o000`), non-UTF-8 symlink, or special file (FIFO /
/// socket) at `src_abs` to a free conflict-copy path inside `parent_abs`
/// without attempting to read its contents or deduplicate.
pub(crate) async fn place_unreadable_conflict_copy<D: Disk>(
    disk: &D,
    ctx: &SwapContext<'_>,
    orig_rel: &NfcPath,
    parent_abs: &Path,
    src_abs: &Path,
) -> Result<(), SwapError> {
    let rel_kernel = RelPath::parse(orig_rel.as_str()).map_err(|e| {
        SwapError::InvalidArgument(format!("invalid path for conflict copy {orig_rel}: {e}"))
    })?;
    let short_hash = fnv1a_short_hash(b"unreadable\0", orig_rel.as_str().as_bytes());
    let src_parent = src_abs.parent().unwrap_or(ctx.stage_dir);
    let mut tried: BTreeSet<RelPath> = BTreeSet::new();

    for _ in 0..MAX_CONFLICT_PLACE_ATTEMPTS {
        let cand_rel_k =
            conflict_copy_path(&rel_kernel, ctx.machine, short_hash, |c| tried.contains(c));
        let cand_nfc = NfcPath::parse(cand_rel_k.as_str())
            .map_err(|e| SwapError::InvalidArgument(format!("conflict path invalid: {e}")))?;
        let cand_abs = join_rel_to_root(ctx.root, &cand_nfc);
        match disk.rename_noreplace(src_abs, &cand_abs).await {
            Ok(()) => {
                disk.sync_dir(parent_abs).await?;
                if src_parent != parent_abs {
                    disk.sync_dir(src_parent).await?;
                }
                return Ok(());
            }
            Err(e)
                if matches!(
                    e.kind(),
                    io::ErrorKind::AlreadyExists | io::ErrorKind::IsADirectory
                ) =>
            {
                tried.insert(cand_rel_k);
            }
            Err(e) => return Err(SwapError::Io(e)),
        }
    }

    Err(SwapError::Io(io::Error::new(
        io::ErrorKind::AlreadyExists,
        format!("exhausted unreadable conflict copy attempts for {orig_rel}"),
    )))
}

/// Moves a concurrent user entry currently sitting at `target_abs` to a free
/// conflict-copy name inside the SAME directory `parent_abs` (single-directory
/// atomic, so a power loss can never lose it).
async fn move_target_to_conflict_in_parent<D: Disk, C: Clock>(
    disk: &D,
    clock: &C,
    ctx: &SwapContext<'_>,
    rel: &NfcPath,
    parent_abs: &Path,
    target_abs: &Path,
) -> Result<(), SwapError> {
    match classify_stage_entry(disk, target_abs).await? {
        StageEntry::Dir(_) => {
            let _ = place_conflict_copy(
                disk,
                clock,
                ctx,
                rel,
                parent_abs,
                target_abs,
                &EntryKind::Folder,
            )
            .await?;
            Ok(())
        }
        StageEntry::Readable(_, kind) => {
            let _ =
                place_conflict_copy(disk, clock, ctx, rel, parent_abs, target_abs, &kind).await?;
            Ok(())
        }
        StageEntry::Unreadable => {
            place_unreadable_conflict_copy(disk, ctx, rel, parent_abs, target_abs).await
        }
    }
}

/// Swaps an unexpected directory that landed in `stage_abs` back to `target_abs`
/// without losing any concurrent user file (even under `lose_unsynced = true`).
///
/// Returns `Ok(true)` if `stage_abs` now holds our own `stage_inode` and should
/// be removed by the caller **AFTER** `store.clear_intent(intent_id)`; returns
/// `Ok(false)` if `stage_abs` was already moved out cleanly.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn swap_back_unexpected_dir<D: Disk, C: Clock>(
    disk: &D,
    clock: &C,
    ctx: &SwapContext<'_>,
    rel: &NfcPath,
    parent_abs: &Path,
    target_abs: &Path,
    stage_abs: &Path,
    stage_inode: u64,
) -> Result<bool, SwapError> {
    for _ in 0..8 {
        match disk.lstat(target_abs).await {
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                match disk.rename_noreplace(stage_abs, target_abs).await {
                    Ok(()) => {
                        disk.sync_dir(parent_abs).await?;
                        disk.sync_dir(ctx.stage_dir).await?;
                        return Ok(false);
                    }
                    Err(e)
                        if matches!(
                            e.kind(),
                            io::ErrorKind::AlreadyExists | io::ErrorKind::IsADirectory
                        ) =>
                    {
                        // Concurrent user entry appeared between lstat and rename; retry loop.
                        continue;
                    }
                    Err(e) => return Err(SwapError::Io(e)),
                }
            }
            Err(e) if is_special_file_error(&e) => {
                // Concurrent special file appeared at `target_abs`: move it
                // aside within `parent_abs` first, then restore `stage_abs`.
                place_unreadable_conflict_copy(disk, ctx, rel, parent_abs, target_abs).await?;
                continue;
            }
            Ok(tm) if tm.inode != stage_inode => {
                // A concurrent user file/dir replaced `target_abs` between our
                // initial swap and now! Move it to a conflict copy WITHIN
                // `parent_abs` first (single-directory atomic, so power loss
                // can never lose `tm.inode`), then move `stage_abs -> target_abs`.
                move_target_to_conflict_in_parent(disk, clock, ctx, rel, parent_abs, target_abs)
                    .await?;
                continue;
            }
            Ok(_) => {
                // `target_abs` still holds our own `stage_inode`: atomic swap
                // back, then sync `parent_abs` FIRST, `stage_dir` SECOND.
                match disk.swap(stage_abs, target_abs).await {
                    Ok(()) => {}
                    Err(e) if e.kind() == io::ErrorKind::NotFound => {
                        continue;
                    }
                    Err(e) => return Err(SwapError::Io(e)),
                }
                disk.sync_dir(parent_abs).await?;
                disk.sync_dir(ctx.stage_dir).await?;

                match classify_stage_entry(disk, stage_abs).await? {
                    StageEntry::Readable(bm, _) | StageEntry::Dir(bm)
                        if bm.inode == stage_inode =>
                    {
                        // Caller MUST `clear_intent` BEFORE removing `stage_abs`!
                        return Ok(true);
                    }
                    StageEntry::Readable(_, back_kind) => {
                        let _ = place_conflict_copy(
                            disk, clock, ctx, rel, parent_abs, stage_abs, &back_kind,
                        )
                        .await?;
                        return Ok(false);
                    }
                    StageEntry::Dir(_) => {
                        let _ = place_conflict_copy(
                            disk,
                            clock,
                            ctx,
                            rel,
                            parent_abs,
                            stage_abs,
                            &EntryKind::Folder,
                        )
                        .await?;
                        return Ok(false);
                    }
                    StageEntry::Unreadable => {
                        place_unreadable_conflict_copy(disk, ctx, rel, parent_abs, stage_abs)
                            .await?;
                        return Ok(false);
                    }
                }
            }
            Err(e) => return Err(SwapError::Io(e)),
        }
    }

    Err(SwapError::Io(io::Error::new(
        io::ErrorKind::AlreadyExists,
        format!("concurrent writes prevented swapping back {rel}"),
    )))
}

/// Puts back a moved-to-stage entry during a rejected `Delete`; if another
/// entry already occupies `target_abs`, saves it as a conflict copy.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn put_back_deleted_entry<D: Disk, C: Clock>(
    disk: &D,
    clock: &C,
    ctx: &SwapContext<'_>,
    rel: &NfcPath,
    parent_abs: &Path,
    target_abs: &Path,
    stage_abs: &Path,
    actual_kind: Option<&EntryKind>,
) -> Result<Option<PathRow>, SwapError> {
    match disk.rename_noreplace(stage_abs, target_abs).await {
        Ok(()) => {
            disk.sync_dir(parent_abs).await?;
            disk.sync_dir(ctx.stage_dir).await?;
            Ok(None)
        }
        Err(e)
            if matches!(
                e.kind(),
                io::ErrorKind::AlreadyExists | io::ErrorKind::IsADirectory
            ) =>
        {
            match actual_kind {
                Some(kind) => {
                    let crow =
                        place_conflict_copy(disk, clock, ctx, rel, parent_abs, stage_abs, kind)
                            .await?;
                    Ok(Some(crow))
                }
                None => {
                    place_unreadable_conflict_copy(disk, ctx, rel, parent_abs, stage_abs).await?;
                    Ok(None)
                }
            }
        }
        Err(e) => Err(SwapError::Io(e)),
    }
}

type JunkPlanFuture<'a> = Pin<
    Box<
        dyn Future<Output = Result<Option<(Vec<(PathBuf, FileType)>, Vec<PathBuf>)>, SwapError>>
            + Send
            + 'a,
    >,
>;

/// Recursively inspects `dir_abs`. Returns `Some((plan, ro_dirs))` where `plan`
/// is ordered deepest-first for deletion and `ro_dirs` lists read-only junk
/// subdirectories top-down so callers can lift them before removing children.
/// Returns `None` immediately on the first non-junk entry (leaving disk
/// untouched).
fn collect_deletable_junk<'a, D: Disk>(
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
                let cm = disk.lstat(&child_abs).await?;
                if !cm.owner_writable {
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

pub(crate) async fn remove_stage_entry_best_effort<D: Disk>(
    disk: &D,
    stage_abs: &Path,
    stage_dir: &Path,
) {
    match disk.lstat(stage_abs).await {
        Ok(m) if m.file_type == FileType::Dir => {
            let _ = remove_dir_recursive_no_symlink(disk, stage_abs).await;
            let _ = disk.sync_dir(stage_dir).await;
        }
        Ok(_) => {
            let _ = disk.remove_file(stage_abs).await;
            let _ = disk.sync_dir(stage_dir).await;
        }
        Err(_) => {}
    }
}

/// Removes ONLY the directory entry `stage_abs` (never recursively descending
/// into a directory whose inode is shared with a live `target_abs` after a
/// `lose_unsynced` power loss!).
pub(crate) async fn unlink_shared_stage_link<D: Disk>(
    disk: &D,
    stage_abs: &Path,
    stage_dir: &Path,
) -> Result<(), SwapError> {
    match disk.lstat(stage_abs).await {
        Ok(m) if m.file_type == FileType::Dir => {
            match disk.remove_empty_dir(stage_abs).await {
                Ok(()) => {}
                Err(e)
                    if matches!(
                        e.kind(),
                        io::ErrorKind::NotFound | io::ErrorKind::DirectoryNotEmpty
                    ) => {}
                Err(e) => return Err(SwapError::Io(e)),
            }
            disk.sync_dir(stage_dir).await?;
            Ok(())
        }
        Ok(_) => {
            match disk.remove_file(stage_abs).await {
                Ok(()) => {}
                Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                Err(e) => return Err(SwapError::Io(e)),
            }
            disk.sync_dir(stage_dir).await?;
            Ok(())
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(e) if is_special_file_error(&e) => {
            match disk.remove_file(stage_abs).await {
                Ok(()) => {}
                Err(e2) if e2.kind() == io::ErrorKind::NotFound => {}
                Err(e2) => return Err(SwapError::Io(e2)),
            }
            disk.sync_dir(stage_dir).await?;
            Ok(())
        }
        Err(e) => Err(SwapError::Io(e)),
    }
}

pub(crate) fn remove_dir_recursive_no_symlink<'a, D: Disk>(
    disk: &'a D,
    dir_abs: &'a Path,
) -> Pin<Box<dyn Future<Output = io::Result<()>> + Send + 'a>> {
    Box::pin(async move {
        if let Ok(m) = disk.lstat(dir_abs).await {
            if m.file_type != FileType::Dir {
                return disk.remove_file(dir_abs).await;
            }
            if !m.owner_writable {
                let _ = disk.set_writable(dir_abs, true).await;
            }
        }
        let entries = match disk.read_dir(dir_abs).await {
            Ok(e) => e,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
            Err(e) => return Err(e),
        };
        for entry in entries {
            let child = dir_abs.join(&entry.name);
            match entry.file_type {
                FileType::Dir => remove_dir_recursive_no_symlink(disk, &child).await?,
                FileType::File | FileType::Symlink => match disk.remove_file(&child).await {
                    Ok(()) => {}
                    Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                    Err(e) => return Err(e),
                },
            }
        }
        match disk.remove_empty_dir(dir_abs).await {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(e),
        }
    })
}
