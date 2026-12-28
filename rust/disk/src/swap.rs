//! Puts a change in place (design v6, "Putting a file in place"). Every
//! `apply_*` checks, stages if it brings content, notes the intent, makes one
//! change to the disk, and calls [`Env::settle`], which decides everything that
//! follows. [`crate::recover_intents`] calls the same `settle` after a crash.
//!
//! Applies run one by one, and never beside a scan. Each has one intent, and
//! the next one waits until that is gone. New files are the exception: those of
//! one call of [`apply_creates`] go together. Staging may run in parallel.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::ffi::OsStr;
use std::future::Future;
use std::io;
use std::path::{Path, PathBuf};
use std::pin::Pin;

use attnsync_clock::Clock;
use attnsync_kernel::MachineTag;
use attnsync_store::{
    AgreedStamp, EntryKind, Hash, Intent, IntentOp, NewIntent, NfcPath, PathRow, Store, StoreError,
};
use tokio_util::sync::CancellationToken;
use unicode_normalization::UnicodeNormalization;

use crate::entry::{
    check_exact_spelling, collect_deletable_junk, folder_meta, is_deterministic_non_mutating_io,
    is_exists_or_is_dir, is_missing_or_not_dir, is_unreadable_err, join_rel_to_root,
    parent_of_target, read_entry_kind, row_is_of,
};
use crate::ignore::IgnoreList;
use crate::scan::{ScanError, check_folder_health, conflict_fields};
use crate::settle::{Change, Displaced, Env};
use crate::stage::{
    PreparedStage, StageAllocator, StagedContent, find_free_stage_name, keep_mode_of, prepare_stage,
};
use crate::{Disk, FileType, FsBehavior, Meta, is_special_file_error, is_swap_unsupported};

/// Deterministic hook points for C420 real-disk race and `kill -9` tests.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum CrashPoint {
    BeforeSwap,
    AfterSwapBeforeDispose,
    AfterSwapBeforeSwapBack,
    /// The target was checked and is about to be swapped with the user's folder.
    BeforeSwapBack,
    BeforeCreateRename,
    AfterCreateRenameBeforeComplete,
    BeforeDeleteRename,
    AfterDeleteRenameBeforeDispose,
    BeforeRenameCase,
    AfterRenameCaseBeforeComplete,
    /// The entry was checked and is about to move to its conflict copy's name.
    BeforeConflictCopy,
    AfterConflictCopyBeforeComplete,
}

/// Optional async hook invoked at [`CrashPoint`]s (zero overhead when `None`).
pub trait SwapHook: Send + Sync + 'static {
    fn on_point(&self, point: CrashPoint) -> Pin<Box<dyn Future<Output = ()> + Send + '_>>;
}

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
    InvalidArgument(String),
    Store(StoreError),
    Io(io::Error),
}

impl std::fmt::Display for SwapError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SwapError::FolderMissing(p) => write!(f, "folder root missing: {}", p.display()),
            SwapError::MarkerMissing(p) => write!(f, "folder marker missing: {}", p.display()),
            SwapError::SwapUnsupported => f.write_str("filesystem does not support atomic swap"),
            SwapError::LowDiskSpace {
                available,
                total,
                needed,
            } => write!(
                f,
                "insufficient disk space: need {needed}, {available}/{total} available (< 1% floor)"
            ),
            SwapError::HashMismatch { expected, actual } => {
                write!(f, "staged hash mismatch: expected {expected}, got {actual}")
            }
            SwapError::InvalidArgument(msg) => write!(f, "invalid swap argument: {msg}"),
            SwapError::Store(e) => write!(f, "{e}"),
            SwapError::Io(e) => write!(f, "swap I/O error: {e}"),
        }
    }
}

impl std::error::Error for SwapError {}
impl From<StoreError> for SwapError {
    fn from(e: StoreError) -> Self {
        SwapError::Store(e)
    }
}
impl From<io::Error> for SwapError {
    fn from(e: io::Error) -> Self {
        SwapError::Io(e)
    }
}
impl From<ScanError> for SwapError {
    fn from(e: ScanError) -> Self {
        match e {
            ScanError::FolderMissing(p) => SwapError::FolderMissing(p),
            ScanError::MarkerMissing(p) => SwapError::MarkerMissing(p),
            ScanError::RootReplaced(p) => SwapError::FolderMissing(p),
            ScanError::Store(s) => SwapError::Store(s),
            ScanError::Io(ioe) => SwapError::Io(ioe),
            ScanError::Cancelled => SwapError::Store(StoreError::Cancelled),
        }
    }
}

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
    /// Ends an op that has not changed anything yet.
    pub cancel: &'a CancellationToken,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ApplyMeta {
    pub agreed: Option<AgreedStamp>,
    pub accepted: Option<(String, u64)>,
    pub bump_counter: bool,
    /// If the path is a conflict copy: what it is a copy of. Its name says so too,
    /// but a long name was cut.
    pub original: Option<NfcPath>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SwapOutcome {
    Applied {
        counter: u64,
        row: Option<PathRow>,
    },
    ReplacedWithConflict {
        counter: u64,
        row: Option<PathRow>,
        conflict_row: Option<PathRow>,
    },
    UnexpectedDir,
    AlreadyExists,
    /// The path does not hold what the caller expects. What a person wrote is
    /// still there, or in `restored_as_conflict`.
    TargetChanged {
        restored_as_conflict: Option<PathRow>,
    },
    TargetMissing,
    DirNotEmpty,
    CaseConflict {
        existing: String,
    },
}

/// Puts `content` where `expected` is. An edit that came first keeps its name: the
/// answer is then [`SwapOutcome::TargetChanged`]. One that lands in the moment
/// between that check and the swap becomes a conflict copy.
#[expect(clippy::too_many_arguments, reason = "swap parameters are distinct")]
pub async fn apply_replace<D: Disk, C: Clock>(
    disk: &D,
    clock: &C,
    store: &Store,
    ctx: &SwapContext<'_>,
    path: NfcPath,
    expected: EntryKind,
    content: StagedContent,
    meta: ApplyMeta,
) -> Result<SwapOutcome, SwapError> {
    let env = Env {
        disk,
        clock,
        store,
        ctx,
    };
    let checked = env.check_and_stage(&path, content, Some(&expected));
    let (parent_was_ro, staged) = match checked.await? {
        Ok(ready) => ready,
        Err(refused) => return Ok(refused),
    };
    let target_abs = join_rel_to_root(ctx.root, &path);
    let intent = NewIntent {
        stage_path: staged.stage_name,
        stage_inode: staged.inode,
        parent_was_ro,
        expected: Some(expected),
        new_entry: Some(staged.kind),
        written: Some(staged.written),
        ..new_intent(IntentOp::Replace, path, meta)
    };
    env.carry_out(intent, Some(&staged.stage_abs), async {
        env.fire(CrashPoint::BeforeSwap).await;
        match disk.swap(&staged.stage_abs, &target_abs).await {
            Ok(()) => {
                env.fire(CrashPoint::AfterSwapBeforeDispose).await;
                Ok(Change::Made)
            }
            Err(e) if is_missing_or_not_dir(&e) => Ok(Change::NotMade(SwapOutcome::TargetMissing)),
            Err(e) => Err(e),
        }
    })
    .await
}

pub async fn apply_create<D: Disk, C: Clock>(
    disk: &D,
    clock: &C,
    store: &Store,
    ctx: &SwapContext<'_>,
    path: NfcPath,
    content: StagedContent,
    meta: ApplyMeta,
) -> Result<SwapOutcome, SwapError> {
    let env = Env {
        disk,
        clock,
        store,
        ctx,
    };
    let (parent_was_ro, staged) = match env.check_and_stage(&path, content, None).await? {
        Ok(ready) => ready,
        Err(refused) => return Ok(refused),
    };
    env.create(Create::new(path, staged, parent_was_ro, meta))
        .await
}

/// A new file or symlink for [`apply_creates`].
#[derive(Debug)]
pub struct NewFile {
    pub path: NfcPath,
    pub content: StagedContent,
    pub meta: ApplyMeta,
}

/// [`apply_create`] for as many of `files` as can go together, from the first one on. Takes
/// those out, and returns an answer for each. After an error in one of them, the folder must
/// settle what is left before it goes on with the others.
///
/// They share their commits and the syncs of their folders. Otherwise each is on its own: it
/// has its own intent, and what stops one does not stop the others.
pub async fn apply_creates<D: Disk, C: Clock>(
    disk: &D,
    clock: &C,
    store: &Store,
    ctx: &SwapContext<'_>,
    files: &mut VecDeque<NewFile>,
) -> Vec<Result<SwapOutcome, SwapError>> {
    let env = Env {
        disk,
        clock,
        store,
        ctx,
    };
    let mut done = Vec::new();
    let mut ready = Vec::new();
    let mut names = BTreeSet::new();
    while let Some(file) = files.front() {
        // The check looks at the disk, where neither of two spellings is yet.
        if !names.insert(attnsync_kernel::fold_key(file.path.as_str())) {
            break;
        }
        let checked = env.check_new_name(&file.path).await;
        // [`Env::create_all`] makes no folder writable.
        let is_alone = matches!(checked, Ok(Ok(true)));
        if is_alone && !ready.is_empty() {
            break;
        }
        let Some(NewFile {
            path,
            content,
            meta,
        }) = files.pop_front()
        else {
            break;
        };
        let checked = match checked {
            Ok(Ok(parent_was_ro)) => Ok(Ok((parent_was_ro, None))),
            Ok(Err(refused)) => Ok(Err(refused)),
            Err(e) => Err(e),
        };
        done.push(match env.stage(&path, content, checked).await {
            Ok(Ok((parent_was_ro, staged))) => {
                ready.push((done.len(), Create::new(path, staged, parent_was_ro, meta)));
                None
            }
            Ok(Err(refused)) => Some(Ok(refused)),
            Err(e) => Some(Err(e)),
        });
        if is_alone {
            break;
        }
    }
    let (places, creates): (Vec<usize>, Vec<Create>) = ready.into_iter().unzip();
    for (place, answer) in places.into_iter().zip(env.create_all(creates).await) {
        done[place] = Some(answer);
    }
    done.into_iter().flatten().collect()
}

/// A create whose content is in the stage.
struct Create {
    intent: NewIntent,
    stage_abs: PathBuf,
}

impl Create {
    fn new(path: NfcPath, staged: PreparedStage, parent_was_ro: bool, meta: ApplyMeta) -> Self {
        Self {
            intent: NewIntent {
                stage_path: staged.stage_name,
                stage_inode: staged.inode,
                parent_was_ro,
                new_entry: Some(staged.kind),
                written: Some(staged.written),
                ..new_intent(IntentOp::Create, path, meta)
            },
            stage_abs: staged.stage_abs,
        }
    }
}

pub async fn apply_create_dir<D: Disk, C: Clock>(
    disk: &D,
    clock: &C,
    store: &Store,
    ctx: &SwapContext<'_>,
    path: NfcPath,
    meta: ApplyMeta,
) -> Result<SwapOutcome, SwapError> {
    let env = Env {
        disk,
        clock,
        store,
        ctx,
    };
    let parent_was_ro = match env.check_new_name(&path).await? {
        Ok(ro) => ro,
        Err(refused) => return Ok(refused),
    };
    let intent = NewIntent {
        parent_was_ro,
        new_entry: Some(EntryKind::Folder),
        ..new_intent(IntentOp::Create, path.clone(), meta)
    };
    env.carry_out(intent, None, async {
        match disk.make_dir(&join_rel_to_root(ctx.root, &path)).await {
            Ok(()) => Ok(Change::Made),
            Err(e) if is_exists_or_is_dir(&e) => Ok(Change::NotMade(env.taken(&path).await)),
            Err(e) if is_missing_or_not_dir(&e) => Ok(Change::NotMade(SwapOutcome::TargetMissing)),
            Err(e) => Err(e),
        }
    })
    .await
}

pub async fn apply_delete<D: Disk, C: Clock>(
    disk: &D,
    clock: &C,
    store: &Store,
    ctx: &SwapContext<'_>,
    path: NfcPath,
    expected: EntryKind,
    meta: ApplyMeta,
) -> Result<SwapOutcome, SwapError> {
    let env = Env {
        disk,
        clock,
        store,
        ctx,
    };
    let parent_was_ro = match env.check(&path).await? {
        Ok(ro) => ro,
        Err(refused) => return Ok(refused),
    };
    let target_abs = join_rel_to_root(ctx.root, &path);
    let changed = SwapOutcome::TargetChanged {
        restored_as_conflict: None,
    };
    let found = match env.check_expected(&path, &expected).await? {
        Ok(found) if found.file_type == FileType::Dir => return Ok(changed),
        Ok(found) => found,
        Err(refused) => return Ok(refused),
    };
    let (stage_path, stage_abs) =
        find_free_stage_name(disk, ctx.stage_dir, ctx.stage_alloc).await?;
    let intent = NewIntent {
        stage_path,
        stage_inode: found.inode,
        parent_was_ro,
        expected: Some(expected),
        ..new_intent(IntentOp::Delete, path, meta)
    };
    env.carry_out(intent, None, async {
        env.fire(CrashPoint::BeforeDeleteRename).await;
        match disk.rename_noreplace(&target_abs, &stage_abs).await {
            Ok(()) => {
                env.fire(CrashPoint::AfterDeleteRenameBeforeDispose).await;
                Ok(Change::Made)
            }
            Err(e) if is_missing_or_not_dir(&e) => Ok(Change::NotMade(SwapOutcome::TargetMissing)),
            Err(e) => Err(e),
        }
    })
    .await
}

/// Deletes a folder that holds nothing but files the ignore list marks as
/// deletable junk. Anything else in it refuses the delete.
pub async fn apply_delete_dir<D: Disk, C: Clock>(
    disk: &D,
    clock: &C,
    store: &Store,
    ctx: &SwapContext<'_>,
    path: NfcPath,
    meta: ApplyMeta,
) -> Result<SwapOutcome, SwapError> {
    let env = Env {
        disk,
        clock,
        store,
        ctx,
    };
    let parent_was_ro = match env.check(&path).await? {
        Ok(ro) => ro,
        Err(refused) => return Ok(refused),
    };
    let target_abs = join_rel_to_root(ctx.root, &path);
    let changed = SwapOutcome::TargetChanged {
        restored_as_conflict: None,
    };
    let target = match disk.lstat(&target_abs).await {
        Ok(m) if m.file_type == FileType::Dir => m,
        Ok(_) => return Ok(changed),
        Err(e) if is_special_file_error(&e) => return Ok(changed),
        Err(e) if is_missing_or_not_dir(&e) => return Ok(SwapOutcome::TargetMissing),
        Err(e) => return Err(SwapError::Io(e)),
    };
    let Some((junk, read_only_junk_dirs)) =
        collect_deletable_junk(disk, &target_abs, ctx.ignores, ctx.fs_behavior).await?
    else {
        return Ok(SwapOutcome::DirNotEmpty);
    };
    let target_was_ro = !target.owner_writable && !junk.is_empty();
    let intent = NewIntent {
        stage_inode: target.inode,
        parent_was_ro,
        target_was_ro,
        expected: Some(EntryKind::Folder),
        ..new_intent(IntentOp::Delete, path, meta)
    };
    env.carry_out(intent, None, async {
        if target_was_ro {
            disk.set_writable(&target_abs, true).await?;
        }
        for dir in &read_only_junk_dirs {
            match disk.set_writable(dir, true).await {
                Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e),
                _ => {}
            }
        }
        for (abs, file_type) in &junk {
            let removed = match file_type {
                FileType::Dir => disk.remove_empty_dir(abs).await,
                FileType::File | FileType::Symlink => disk.remove_file(abs).await,
            };
            match removed {
                Ok(()) => {}
                Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                // Something else took the junk's name, or moved into it.
                Err(e) if is_deterministic_non_mutating_io(&e) => {
                    return Ok(Change::NotMade(SwapOutcome::DirNotEmpty));
                }
                Err(e) => return Err(e),
            }
        }
        match disk.remove_empty_dir(&target_abs).await {
            Ok(()) => Ok(Change::Made),
            Err(e) if e.kind() == io::ErrorKind::DirectoryNotEmpty => {
                Ok(Change::NotMade(SwapOutcome::DirNotEmpty))
            }
            Err(e) if e.kind() == io::ErrorKind::NotADirectory => Ok(Change::NotMade(changed)),
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                Ok(Change::NotMade(SwapOutcome::TargetMissing))
            }
            Err(e) => Err(e),
        }
    })
    .await
}

/// Renames `from` to `to` in one call. The two differ only by case or by
/// Unicode form.
#[expect(clippy::too_many_arguments, reason = "swap parameters are distinct")]
pub async fn apply_rename_case<D: Disk, C: Clock>(
    disk: &D,
    clock: &C,
    store: &Store,
    ctx: &SwapContext<'_>,
    from: NfcPath,
    to: NfcPath,
    agreed_from: Option<NfcPath>,
    meta: ApplyMeta,
) -> Result<SwapOutcome, SwapError> {
    let env = Env {
        disk,
        clock,
        store,
        ctx,
    };
    reject_reserved_attn(&from)?;
    reject_reserved_attn(&to)?;
    if from == to
        || from.parent() != to.parent()
        || attnsync_kernel::fold_key(from.file_name()) != attnsync_kernel::fold_key(to.file_name())
    {
        return Err(SwapError::InvalidArgument(format!(
            "apply_rename_case paths {from} -> {to} must differ only by case/NFC in same parent"
        )));
    }
    // The leaf may be on disk in another Unicode form, so only the parent's
    // spelling is checked here.
    check_folder_health(disk, ctx.root, ctx.marker_abs).await?;
    if let Some(parent_rel) = from.parent()
        && let Err(existing) =
            check_exact_spelling(disk, ctx.root, &parent_rel, ctx.fs_behavior, true).await?
    {
        return Ok(SwapOutcome::CaseConflict { existing });
    }
    let parent_abs = parent_of_target(ctx.root, &from);
    let Some(parent) = folder_meta(disk, &parent_abs).await? else {
        return Ok(SwapOutcome::TargetMissing);
    };
    let leaf = match disk.exact_name(&join_rel_to_root(ctx.root, &from)).await {
        Ok(name) => name,
        Err(e) if is_missing_or_not_dir(&e) => return Ok(SwapOutcome::TargetMissing),
        Err(e) => return Err(SwapError::Io(e)),
    };
    let leaf_nfc: String = leaf.to_string_lossy().nfc().collect();
    if leaf_nfc == to.file_name() {
        // Someone did it already, on a disk that finds both spellings.
        return Ok(SwapOutcome::TargetMissing);
    }
    if leaf_nfc != from.file_name() {
        return Ok(SwapOutcome::CaseConflict { existing: leaf_nfc });
    }
    if let Some(existing) = env.sibling_spelled_otherwise(&to, Some(&leaf)).await? {
        return Ok(SwapOutcome::CaseConflict { existing });
    }
    let from_abs = parent_abs.join(&leaf);
    let from_meta = match disk.lstat(&from_abs).await {
        Ok(m) => m,
        Err(e) if is_missing_or_not_dir(&e) => return Ok(SwapOutcome::TargetMissing),
        Err(e) => return Err(SwapError::Io(e)),
    };
    let new_entry = if meta.accepted.is_some() {
        let read = tokio::select! {
            read = read_entry_kind(disk, &from_abs, &from_meta) => read,
            () = ctx.cancel.cancelled() => return Err(StoreError::Cancelled.into()),
        };
        match read {
            Ok(kind) => Some(kind),
            Err(SwapError::Io(e)) if is_unreadable_err(&e) => None,
            Err(e) => return Err(e),
        }
    } else {
        None
    };
    let to_abs = join_rel_to_root(ctx.root, &to);
    let intent = NewIntent {
        to_path: Some(to),
        agreed_from,
        stage_inode: from_meta.inode,
        parent_was_ro: !parent.owner_writable,
        new_entry,
        ..new_intent(IntentOp::Rename, from, meta)
    };
    env.carry_out(intent, None, async {
        env.fire(CrashPoint::BeforeRenameCase).await;
        match disk.rename_case(&from_abs, &to_abs).await {
            Ok(()) => {
                env.fire(CrashPoint::AfterRenameCaseBeforeComplete).await;
                Ok(Change::Made)
            }
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
                Ok(Change::NotMade(SwapOutcome::AlreadyExists))
            }
            Err(e) if is_missing_or_not_dir(&e) => Ok(Change::NotMade(SwapOutcome::TargetMissing)),
            Err(e) => Err(e),
        }
    })
    .await
}

/// Moves `from` aside to `to`, a conflict-copy name in the same folder, if it still
/// is `expected`. For a folder, that it is one is enough. It never replaces what is
/// at `to`. With `meta.agreed`, nothing at or below `from` is agreed any more, so
/// the home's version arrives there as a new file.
#[expect(clippy::too_many_arguments, reason = "swap parameters are distinct")]
pub async fn apply_conflict_copy<D: Disk, C: Clock>(
    disk: &D,
    clock: &C,
    store: &Store,
    ctx: &SwapContext<'_>,
    from: NfcPath,
    to: NfcPath,
    expected: EntryKind,
    meta: ApplyMeta,
) -> Result<SwapOutcome, SwapError> {
    let env = Env {
        disk,
        clock,
        store,
        ctx,
    };
    if from.parent() != to.parent() || from == to || !conflict_fields(&to).0 {
        return Err(SwapError::InvalidArgument(format!(
            "{to} is no name for a conflict copy of {from}"
        )));
    }
    let parent_was_ro = match env.check(&from).await? {
        Ok(ro) => ro,
        Err(refused) => return Ok(refused),
    };
    if let Err(refused) = env.check_new_name(&to).await? {
        return Ok(refused);
    }
    if env.exact_meta(&to).await?.is_some() {
        return Ok(SwapOutcome::AlreadyExists);
    }
    let found = match env.check_expected(&from, &expected).await? {
        Ok(found) => found,
        Err(refused) => return Ok(refused),
    };
    let from_abs = join_rel_to_root(ctx.root, &from);
    let to_abs = join_rel_to_root(ctx.root, &to);
    let intent = NewIntent {
        original: Some(env.original_of(&from).await?.unwrap_or(from.clone())),
        to_path: Some(to.clone()),
        stage_inode: found.inode,
        parent_was_ro,
        expected: Some(expected),
        ..new_intent(IntentOp::ConflictCopy, from, meta)
    };
    env.carry_out(intent, None, async {
        env.fire(CrashPoint::BeforeConflictCopy).await;
        match disk.rename_noreplace(&from_abs, &to_abs).await {
            Ok(()) => {
                env.fire(CrashPoint::AfterConflictCopyBeforeComplete).await;
                Ok(Change::Made)
            }
            Err(e) if is_exists_or_is_dir(&e) => Ok(Change::NotMade(env.taken(&to).await)),
            Err(e) if is_missing_or_not_dir(&e) => Ok(Change::NotMade(SwapOutcome::TargetMissing)),
            Err(e) => Err(e),
        }
    })
    .await
}

fn new_intent(op: IntentOp, path: NfcPath, meta: ApplyMeta) -> NewIntent {
    NewIntent {
        op,
        path,
        to_path: None,
        agreed_from: None,
        stage_path: String::new(),
        stage_inode: 0,
        parent_was_ro: false,
        target_was_ro: false,
        expected: None,
        new_entry: None,
        written: None,
        original: meta.original,
        agreed_stamp: meta.agreed,
        accepted: meta.accepted,
        bump_counter: meta.bump_counter,
    }
}

impl<D: Disk, C: Clock> Env<'_, D, C> {
    /// The checks before every op. Returns whether the parent is read-only.
    async fn check(&self, path: &NfcPath) -> Result<Result<bool, SwapOutcome>, SwapError> {
        let ctx = self.ctx;
        reject_reserved_attn(path)?;
        check_folder_health(self.disk, ctx.root, ctx.marker_abs).await?;
        if let Err(existing) =
            check_exact_spelling(self.disk, ctx.root, path, ctx.fs_behavior, true).await?
        {
            return Ok(Err(SwapOutcome::CaseConflict { existing }));
        }
        let parent = folder_meta(self.disk, &parent_of_target(ctx.root, path)).await?;
        Ok(parent
            .map(|m| !m.owner_writable)
            .ok_or(SwapOutcome::TargetMissing))
    }

    /// [`Self::check`], and that the new name is free in every spelling.
    async fn check_new_name(&self, path: &NfcPath) -> Result<Result<bool, SwapOutcome>, SwapError> {
        let checked = self.check(path).await?;
        if checked.is_ok()
            && let Some(existing) = self.sibling_spelled_otherwise(path, None).await?
        {
            return Ok(Err(SwapOutcome::CaseConflict { existing }));
        }
        Ok(checked)
    }

    /// Whether `path` still holds `expected`, and what a stat says of it. Reads the
    /// file only if the table's row is not of this very entry.
    async fn check_expected(
        &self,
        path: &NfcPath,
        expected: &EntryKind,
    ) -> Result<Result<Meta, SwapOutcome>, SwapError> {
        let abs = join_rel_to_root(self.ctx.root, path);
        let changed = SwapOutcome::TargetChanged {
            restored_as_conflict: None,
        };
        let meta = match self.disk.lstat(&abs).await {
            Ok(meta) => meta,
            Err(e) if is_special_file_error(&e) => return Ok(Err(changed)),
            Err(e) if is_missing_or_not_dir(&e) => return Ok(Err(SwapOutcome::TargetMissing)),
            Err(e) => return Err(SwapError::Io(e)),
        };
        if meta.file_type == FileType::Dir {
            let is_folder = *expected == EntryKind::Folder;
            return Ok(if is_folder { Ok(meta) } else { Err(changed) });
        }
        let row = self.store.get_path(path).await?;
        let holds = match row.filter(|row| row_is_of(row, &meta)) {
            Some(row) => row.kind == *expected,
            None => {
                let read = tokio::select! {
                    read = read_entry_kind(self.disk, &abs, &meta) => read,
                    () = self.ctx.cancel.cancelled() => return Err(StoreError::Cancelled.into()),
                };
                match read {
                    Ok(kind) => kind == *expected,
                    Err(SwapError::Io(e)) if is_missing_or_not_dir(&e) => {
                        return Ok(Err(SwapOutcome::TargetMissing));
                    }
                    // A folder took its name between the two calls.
                    Err(SwapError::Io(e))
                        if is_unreadable_err(&e) || e.kind() == io::ErrorKind::IsADirectory =>
                    {
                        false
                    }
                    Err(e) => return Err(e),
                }
            }
        };
        Ok(if holds { Ok(meta) } else { Err(changed) })
    }

    /// [`Self::check`], then the content in the stage. With `replaces`, the target
    /// must still be that. A refusal sends a file that was staged before the call
    /// to the trash.
    async fn check_and_stage(
        &self,
        path: &NfcPath,
        content: StagedContent,
        replaces: Option<&EntryKind>,
    ) -> Result<Result<(bool, PreparedStage), SwapOutcome>, SwapError> {
        let checked = async {
            let Some(expected) = replaces else {
                return Ok((self.check_new_name(path).await?).map(|ro| (ro, None)));
            };
            let parent_was_ro = match self.check(path).await? {
                Ok(ro) => ro,
                Err(refused) => return Ok(Err(refused)),
            };
            let found = self.check_expected(path, expected).await?;
            Ok(found.map(|meta| (parent_was_ro, Some(meta))))
        };
        let checked = checked.await;
        self.stage(path, content, checked).await
    }

    /// Stages the content if the checks allow it.
    async fn stage(
        &self,
        path: &NfcPath,
        content: StagedContent,
        checked: Result<Result<(bool, Option<Meta>), SwapOutcome>, SwapError>,
    ) -> Result<Result<(bool, PreparedStage), SwapOutcome>, SwapError> {
        let refusal = match checked {
            Ok(Ok((parent_was_ro, replaced))) => {
                let (stage_dir, alloc) = (self.ctx.stage_dir, self.ctx.stage_alloc);
                let staged = prepare_stage(self.disk, stage_dir, alloc, content).await?;
                if let Some(replaced) = replaced {
                    keep_mode_of(self.disk, &replaced, &staged).await?;
                }
                return Ok(Ok((parent_was_ro, staged)));
            }
            Ok(Err(outcome)) => Ok(outcome),
            Err(e) => Err(e),
        };
        if let StagedContent::StagedFile(staged) = &content {
            // Best effort: the sweep at the next start takes what stays.
            let _ = self.trash(staged.abs(), path).await;
        }
        refusal.map(Err)
    }

    /// Notes the intent, lifts the parent's read-only bit, awaits the one
    /// `change`, and settles. An error that may have changed the disk leaves
    /// the intent: the folder must settle it before its next scan or apply.
    async fn carry_out(
        &self,
        new: NewIntent,
        staged_abs: Option<&Path>,
        change: impl Future<Output = io::Result<Change>>,
    ) -> Result<SwapOutcome, SwapError> {
        if let Some(abs) = staged_abs {
            self.keep_in_stage(&[(abs, &new.path)]).await?;
        }
        let intent = match self.store.insert_intent(new.clone()).await {
            Ok(id) => noted(id, new),
            Err(e) => {
                if let (StoreError::InvalidArgument(_), Some(abs)) = (&e, staged_abs) {
                    let _ = self.trash(abs, &new.path).await;
                }
                return Err(e.into());
            }
        };
        let parent_abs = parent_of_target(self.ctx.root, &intent.path);
        let lifted = if intent.parent_was_ro {
            self.disk.set_writable(&parent_abs, true).await
        } else {
            Ok(())
        };
        let made = match lifted {
            Ok(()) => change.await,
            Err(e) => Err(e),
        };
        match made {
            Ok(change) => Ok(self.settle(&intent, change).await?.outcome),
            Err(e) => Err(self.failed(&intent, e).await),
        }
    }

    /// Settles a change that failed with `e`, if that says that nothing has changed.
    async fn failed(&self, intent: &Intent, e: io::Error) -> SwapError {
        let unsupported = is_swap_unsupported(&e);
        if unsupported || is_deterministic_non_mutating_io(&e) {
            // The caller gets the first error. If this one fails too,
            // the intent stays and says so.
            let refused = Change::NotMade(SwapOutcome::TargetMissing);
            let _ = self.settle(intent, refused).await;
        }
        if unsupported {
            SwapError::SwapUnsupported
        } else {
            SwapError::Io(e)
        }
    }

    /// Makes the names in the stage durable, before an intent notes the numbers of these files.
    /// Recovery takes what has such a number at its path for the file that came, also if a person
    /// has edited it since, when only the number is left to tell (seed 0x03cccce21194ae8c). If a
    /// power loss could still take the file, its number would be free for another one.
    async fn keep_in_stage(&self, staged: &[(&Path, &NfcPath)]) -> Result<(), SwapError> {
        let synced = self.disk.sync_dir(self.ctx.stage_dir).await;
        if synced.is_err() {
            for (abs, path) in staged {
                // Best effort: the sweep at the next start takes what stays.
                let _ = self.trash(abs, path).await;
            }
        }
        Ok(synced?)
    }

    async fn create(&self, create: Create) -> Result<SwapOutcome, SwapError> {
        let Create { intent, stage_abs } = create;
        let path = intent.path.clone();
        let change = self.move_in(&stage_abs, &path);
        self.carry_out(intent, Some(&stage_abs), change).await
    }

    /// The one change of a create.
    async fn move_in(&self, stage_abs: &Path, path: &NfcPath) -> io::Result<Change> {
        self.fire(CrashPoint::BeforeCreateRename).await;
        let target_abs = join_rel_to_root(self.ctx.root, path);
        match self.disk.rename_noreplace(stage_abs, &target_abs).await {
            Ok(()) => {
                self.fire(CrashPoint::AfterCreateRenameBeforeComplete).await;
                Ok(Change::Made)
            }
            Err(e) if is_exists_or_is_dir(&e) => Ok(Change::NotMade(self.taken(path).await)),
            Err(e) if is_missing_or_not_dir(&e) => Ok(Change::NotMade(SwapOutcome::TargetMissing)),
            Err(e) => Err(e),
        }
    }

    /// [`Self::create`] for each. What is durable, and when, is the same for every file: its
    /// name in the stage before its intent, that before its rename, and both folders before it
    /// is recorded as done.
    async fn create_all(&self, creates: Vec<Create>) -> Vec<Result<SwapOutcome, SwapError>> {
        let mut done = Vec::new();
        if creates.len() < 2 {
            for create in creates {
                done.push(self.create(create).await);
            }
            return done;
        }
        let staged = creates
            .iter()
            .map(|c| (c.stage_abs.as_path(), &c.intent.path));
        if let Err(e) = self.keep_in_stage(&staged.collect::<Vec<_>>()).await {
            return creates.iter().map(|_| Err(same(&e))).collect();
        }
        let new: Vec<NewIntent> = creates.iter().map(|c| c.intent.clone()).collect();
        let ids = match self.store.insert_intents(new).await {
            Ok(ids) => ids,
            // One of them is refused, and nothing has changed. Alone, the others are not.
            Err(StoreError::InvalidArgument(_)) => {
                for create in creates {
                    done.push(self.create(create).await);
                }
                return done;
            }
            Err(e) => {
                let e = SwapError::Store(e);
                return creates.iter().map(|_| Err(same(&e))).collect();
            }
        };
        let mut changes = Vec::new();
        for (id, Create { intent, stage_abs }) in ids.into_iter().zip(creates) {
            let change = self.move_in(&stage_abs, &intent.path).await;
            changes.push((noted(id, intent), change));
        }
        // The stage first: the files came from there.
        let left = self.sync_folder(self.ctx.stage_dir).await;
        let mut parents = BTreeMap::new();
        let mut completions = Vec::new();
        for (intent, change) in changes {
            done.push(match (&left, change) {
                (Err(e), _) => Err(same(e)),
                (Ok(_), Err(e)) => Err(self.failed(&intent, e).await),
                (Ok(_), Ok(Change::Made)) => {
                    let parent_abs = parent_of_target(self.ctx.root, &intent.path);
                    if !parents.contains_key(&parent_abs) {
                        let synced = self.sync_folder(&parent_abs).await;
                        parents.insert(parent_abs.clone(), synced);
                    }
                    let arrived = match &parents[&parent_abs] {
                        Ok(usable) => {
                            let nothing = &Displaced::Expected;
                            self.arrived(&intent, &Change::Made, *usable, nothing).await
                        }
                        Err(e) => Err(same(e)),
                    };
                    arrived.map(|arrived| {
                        let (completion, row) = arrived.expect("the change was made");
                        completions.push((intent.id, completion));
                        SwapOutcome::Applied { counter: 0, row }
                    })
                }
                (Ok(_), Ok(change)) => self.settle(&intent, change).await.map(|s| s.outcome),
            });
        }
        if !completions.is_empty() {
            let counters = self.store.complete_intents(completions).await;
            let counters = counters.map_err(SwapError::Store);
            let mut counters = counters.as_ref().map(|counters| counters.iter());
            for answer in &mut done {
                let Ok(SwapOutcome::Applied { counter, .. }) = answer else {
                    continue;
                };
                match &mut counters {
                    Ok(counters) => *counter = *counters.next().expect("one for each"),
                    Err(e) => *answer = Err(same(e)),
                }
            }
        }
        done
    }

    /// The entry beside `path` whose name differs from it only by case or Unicode
    /// form. A disk that tells them apart would take both, but the other machines
    /// could not. An ignored entry does not count: it never leaves this machine.
    ///
    /// `renamed` is the entry that is about to become `path`.
    async fn sibling_spelled_otherwise(
        &self,
        path: &NfcPath,
        renamed: Option<&OsStr>,
    ) -> Result<Option<String>, SwapError> {
        let key = attnsync_kernel::fold_key(path.file_name());
        let same_entry = |name: &str| {
            name == path.file_name()
                || (!self.ctx.fs_behavior.normalization_sensitive
                    && name.nfc().eq(path.file_name().chars()))
        };
        let parent_abs = parent_of_target(self.ctx.root, path);
        let entries = match self.disk.read_dir(&parent_abs).await {
            Ok(entries) => entries,
            Err(e) if is_missing_or_not_dir(&e) => return Ok(None),
            Err(e) => return Err(SwapError::Io(e)),
        };
        Ok(entries.iter().find_map(|entry| {
            let name = entry.name.to_str()?;
            let other = Some(entry.name.as_os_str()) != renamed && !same_entry(name);
            if !other || attnsync_kernel::fold_key(name) != key {
                return None;
            }
            let rel = match path.parent() {
                Some(dir) => format!("{dir}/{name}"),
                None => name.to_owned(),
            };
            let ignored = (self.ctx.ignores).is_ignored_path(&rel, self.ctx.fs_behavior);
            (!ignored).then_some(rel)
        }))
    }

    /// Why a create found its name taken.
    async fn taken(&self, path: &NfcPath) -> SwapOutcome {
        let ctx = self.ctx;
        match check_exact_spelling(self.disk, ctx.root, path, ctx.fs_behavior, true).await {
            Ok(Err(existing)) => SwapOutcome::CaseConflict { existing },
            _ => SwapOutcome::AlreadyExists,
        }
    }
}

/// One error for each of the files that it stopped.
fn same(e: &SwapError) -> SwapError {
    match e {
        SwapError::Io(e) => SwapError::Io(match e.raw_os_error() {
            Some(code) => io::Error::from_raw_os_error(code),
            None => io::Error::new(e.kind(), e.to_string()),
        }),
        SwapError::Store(StoreError::Cancelled) => StoreError::Cancelled.into(),
        SwapError::Store(StoreError::InvalidArgument(why)) => {
            StoreError::InvalidArgument(why.clone()).into()
        }
        e => StoreError::Sqlite(e.to_string()).into(),
    }
}

fn noted(id: i64, new: NewIntent) -> Intent {
    Intent {
        id,
        op: new.op,
        path: new.path,
        to_path: new.to_path,
        stage_path: new.stage_path,
        stage_inode: new.stage_inode,
        parent_was_ro: new.parent_was_ro,
        target_was_ro: new.target_was_ro,
        expected: new.expected,
        new_entry: new.new_entry,
        written: new.written,
        original: new.original,
        agreed_from: new.agreed_from,
        agreed_stamp: new.agreed_stamp,
        accepted: new.accepted,
        bump_counter: new.bump_counter,
    }
}

fn reject_reserved_attn(path: &NfcPath) -> Result<(), SwapError> {
    if path
        .as_str()
        .split('/')
        .next()
        .is_some_and(|first| first.eq_ignore_ascii_case(".attn"))
    {
        return Err(SwapError::InvalidArgument(format!(
            "path {path} targets reserved .attn engine directory"
        )));
    }
    Ok(())
}
