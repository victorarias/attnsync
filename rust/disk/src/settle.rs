//! [`Env::settle`] ends a noted change, live or after a crash. It is the only
//! code that looks at the stage and the target, decides where each content
//! belongs, moves it there and commits.
//!
//! - It makes the parent and the stage durable before it decides anything. A
//!   decision about names that a power loss can still undo would be about
//!   another disk.
//! - After a rename between folders, the source folder is synced first. If only
//!   the destination is durable when the power goes, btrfs keeps the file under
//!   both names. Syncing the source makes both sides durable there, on ext4 and
//!   on XFS.
//! - What was at a user's path is moved, never unlinked: back to its path, to a
//!   conflict copy, or to the trash. The one exception is such a file with two
//!   names: its name in the stage is removed, because the other one stays, also where
//!   a person has moved it since ([`Env::drop_stage_name`]). Known limit: it keeps both
//!   names if it left the folder, if it is where nothing can be read, or if somebody
//!   moves it once more in the seconds of that search. Nothing is lost by that.
//! - Only what equals the expected old content or the new content goes to the
//!   trash. An inode number proves nothing about content: it can be edited in
//!   place, and ext4 reuses numbers.
//! - After a crash an op is accepted only if the target shows that it happened.

use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::path::{Path, PathBuf};

use attnsync_clock::Clock;
use attnsync_kernel::{MachineTag, RelPath, conflict_copy_path};
use attnsync_store::{
    AgreedRow, EntryKind, Intent, IntentCompletion, IntentOp, NfcPath, PathRow, Store,
};

use crate::entry::{
    EntryState, build_path_row, classify_entry, entry_meta_with_exact_spelling, folder_meta,
    is_exists_or_is_dir, is_missing_or_not_dir, join_rel_to_root, parent_of_target,
    racy_synthetic_row, read_entry_kind,
};
use crate::scan::conflict_fields;
use crate::swap::{CrashPoint, SwapContext, SwapError, SwapOutcome};
use crate::trash::{
    TrashGroup, fallback_trash_dir, move_to_trash, move_to_trash_deferred,
    prepare_trash_dirs_in_group,
};
use crate::{Disk, FileType, is_special_file_error};

/// Receipt: the Notebook has ~35,000 files; the same tripwire as
/// `attnsync_kernel::conflict::MAX_CONFLICT_ATTEMPTS`.
const MAX_CONFLICT_PLACE_ATTEMPTS: usize = 100_000;

/// Each retry needs another program to save at this very path between two
/// calls, so 64 in a row is a program in a loop and not a person.
const MAX_SWAP_BACK_ATTEMPTS: usize = 64;

/// What the caller of [`Env::settle`] knows about the op's one change.
#[expect(
    clippy::large_enum_variant,
    reason = "one lives at a time, on the stack of its apply"
)]
pub(crate) enum Change {
    /// The call succeeded.
    Made,
    /// The call was refused and changed nothing. The apply returns the outcome.
    NotMade(SwapOutcome),
    /// The engine died, or the call failed in a way that says nothing.
    Unknown,
}

impl Change {
    fn refusal(self, otherwise: SwapOutcome) -> SwapOutcome {
        match self {
            Change::NotMade(outcome) => outcome,
            Change::Made | Change::Unknown => otherwise,
        }
    }
}

pub(crate) struct Settled {
    /// The op is recorded as done. Otherwise its note is cleared and nothing
    /// is recorded.
    pub(crate) completed: bool,
    pub(crate) outcome: SwapOutcome,
}

/// Where the content that was in the stage went.
pub(crate) enum Displaced {
    /// To the trash, or there was none.
    Expected,
    /// To a conflict copy, with its row if it could be read.
    Conflict(Option<PathRow>),
}

pub(crate) struct Env<'a, D: Disk, C: Clock> {
    pub(crate) disk: &'a D,
    pub(crate) clock: &'a C,
    pub(crate) store: &'a Store,
    pub(crate) ctx: &'a SwapContext<'a>,
}

impl<D: Disk, C: Clock> Env<'_, D, C> {
    pub(crate) async fn settle(
        &self,
        intent: &Intent,
        change: Change,
    ) -> Result<Settled, SwapError> {
        let parent_abs = parent_of_target(self.ctx.root, &intent.path);
        let stage_abs = self.ctx.stage_dir.join(&intent.stage_path);
        // The source of the last rename first: what is in the stage came from
        // the parent, and what is not there any more left the stage.
        let staged = !intent.stage_path.is_empty() && self.exists(&stage_abs).await?;
        if !staged {
            self.sync_folder(self.ctx.stage_dir).await?;
        }
        // False if the parent is gone, is not a folder, or cannot be opened.
        let parent_usable = self.sync_folder(&parent_abs).await?;
        if staged {
            self.sync_folder(self.ctx.stage_dir).await?;
            let target_abs = join_rel_to_root(self.ctx.root, &intent.path);
            if parent_usable {
                self.drop_stage_name(&stage_abs, &target_abs).await?;
            }
        }
        match intent.op {
            IntentOp::Replace => self.settle_replace(intent, change, parent_usable).await,
            IntentOp::Create => self.settle_create(intent, change, parent_usable).await,
            IntentOp::Delete if intent.stage_path.is_empty() => {
                self.settle_delete_dir(intent, change, parent_usable).await
            }
            IntentOp::Delete => self.settle_delete(intent, change, parent_usable).await,
            IntentOp::Rename | IntentOp::ConflictCopy => {
                self.settle_rename(intent, change, parent_usable).await
            }
        }
    }

    async fn settle_replace(
        &self,
        intent: &Intent,
        change: Change,
        parent_usable: bool,
    ) -> Result<Settled, SwapError> {
        let stage_abs = self.ctx.stage_dir.join(&intent.stage_path);
        let staged = classify_entry(self.disk, &stage_abs).await?;
        self.settle_replace_classified(intent, change, parent_usable, staged)
            .await
    }

    pub(crate) async fn settle_replace_classified(
        &self,
        intent: &Intent,
        change: Change,
        parent_usable: bool,
        staged: EntryState,
    ) -> Result<Settled, SwapError> {
        let stage_abs = self.ctx.stage_dir.join(&intent.stage_path);
        if let EntryState::Dir { inode } = staged
            && !self
                .staged_folder_is_ours(intent, &change, &stage_abs, inode)
                .await?
        {
            if parent_usable {
                self.swap_back_folder(intent, &stage_abs).await?;
            } else {
                self.keep_as_conflict(intent, &stage_abs, Some(&EntryKind::Folder))
                    .await?;
            }
            return self.clear(intent, SwapOutcome::UnexpectedDir).await;
        }
        let displaced = self.dispose(intent, &stage_abs, staged).await?;
        self.finish_upsert(
            intent,
            change,
            parent_usable,
            displaced,
            SwapOutcome::TargetMissing,
        )
        .await
    }

    async fn settle_create(
        &self,
        intent: &Intent,
        change: Change,
        parent_usable: bool,
    ) -> Result<Settled, SwapError> {
        if !intent.stage_path.is_empty() {
            let stage_abs = self.ctx.stage_dir.join(&intent.stage_path);
            let staged = classify_entry(self.disk, &stage_abs).await?;
            if !matches!(staged, EntryState::Absent) {
                self.dispose(intent, &stage_abs, staged).await?;
                return self
                    .clear(intent, change.refusal(SwapOutcome::AlreadyExists))
                    .await;
            }
        }
        let refusal = if parent_usable {
            SwapOutcome::AlreadyExists
        } else {
            SwapOutcome::TargetMissing
        };
        self.finish_upsert(intent, change, parent_usable, Displaced::Expected, refusal)
            .await
    }

    async fn settle_delete(
        &self,
        intent: &Intent,
        change: Change,
        parent_usable: bool,
    ) -> Result<Settled, SwapError> {
        let stage_abs = self.ctx.stage_dir.join(&intent.stage_path);
        let staged = classify_entry(self.disk, &stage_abs).await?;
        self.settle_delete_classified(intent, change, parent_usable, staged)
            .await
    }

    pub(crate) async fn settle_delete_classified(
        &self,
        intent: &Intent,
        change: Change,
        parent_usable: bool,
        staged: EntryState,
    ) -> Result<Settled, SwapError> {
        let target_abs = join_rel_to_root(self.ctx.root, &intent.path);
        let stage_abs = self.ctx.stage_dir.join(&intent.stage_path);
        let kind = match staged {
            EntryState::Absent => {
                let target_exists = parent_usable && self.exists(&target_abs).await?;
                if parent_usable && !target_exists && !matches!(change, Change::NotMade(_)) {
                    return self.finish_delete(intent).await;
                }
                let refusal = if target_exists {
                    SwapOutcome::TargetChanged {
                        restored_as_conflict: None,
                    }
                } else {
                    SwapOutcome::TargetMissing
                };
                return self.clear(intent, change.refusal(refusal)).await;
            }
            EntryState::Readable { kind } if intent.expected.as_ref() == Some(&kind) => {
                self.trash(&stage_abs, &intent.path).await?;
                return self.finish_delete(intent).await;
            }
            EntryState::Readable { kind } => Some(kind),
            EntryState::Dir { .. } => Some(EntryKind::Folder),
            EntryState::Unreadable => None,
        };
        // An edit beats a delete: put it back, or beside what is there now.
        let restored_as_conflict = if parent_usable && self.put_back(intent, &stage_abs).await? {
            None
        } else {
            self.keep_as_conflict(intent, &stage_abs, kind.as_ref())
                .await?
        };
        self.clear(
            intent,
            SwapOutcome::TargetChanged {
                restored_as_conflict,
            },
        )
        .await
    }

    async fn settle_delete_dir(
        &self,
        intent: &Intent,
        change: Change,
        parent_usable: bool,
    ) -> Result<Settled, SwapError> {
        let target_abs = join_rel_to_root(self.ctx.root, &intent.path);
        if parent_usable && self.exists(&target_abs).await? {
            // A folder the user made there since keeps its own mode.
            let ours = (self.reachable_folder(&target_abs).await?)
                .is_some_and(|m| m.inode == intent.stage_inode);
            self.restore_read_only(&target_abs, ours && intent.target_was_ro)
                .await?;
            return self
                .clear(intent, change.refusal(SwapOutcome::DirNotEmpty))
                .await;
        }
        if !parent_usable || matches!(change, Change::NotMade(_)) {
            return self
                .clear(intent, change.refusal(SwapOutcome::TargetMissing))
                .await;
        }
        self.finish_delete(intent).await
    }

    async fn settle_rename(
        &self,
        intent: &Intent,
        change: Change,
        parent_usable: bool,
    ) -> Result<Settled, SwapError> {
        let to = intent.to_path.as_ref().ok_or_else(|| {
            SwapError::InvalidArgument(format!("rename intent {} missing to_path", intent.id))
        })?;
        // Done when something has the new name, and our entry does not have only the
        // old one. People may have saved under both names since, and a save gives the
        // file another inode.
        let is_ours = |meta: &crate::Meta| meta.inode == intent.stage_inode;
        let done = parent_usable
            && !matches!(change, Change::NotMade(_))
            && match self.exact_meta(to).await? {
                Some(new) if is_ours(&new) => true,
                Some(_) => {
                    let old = self.exact_meta(&intent.path).await?;
                    !old.is_some_and(|old| is_ours(&old))
                }
                None => false,
            };
        if !done {
            return self
                .clear(intent, change.refusal(SwapOutcome::TargetMissing))
                .await;
        }
        self.restore_parent(intent).await?;
        let counter = self
            .store
            .complete_rename_intent(intent.id, self.ctx.accepted_keep_last)
            .await?;
        Ok(Settled {
            completed: true,
            outcome: SwapOutcome::Applied { counter, row: None },
        })
    }

    /// Ends a replace or create. It completes if the change was made or, when
    /// nobody knows, if the target holds the new content or our inode.
    async fn finish_upsert(
        &self,
        intent: &Intent,
        change: Change,
        parent_usable: bool,
        displaced: Displaced,
        refusal: SwapOutcome,
    ) -> Result<Settled, SwapError> {
        let arrived = self.arrived(intent, &change, parent_usable, &displaced);
        let Some((completion, row)) = arrived.await? else {
            return self.clear(intent, change.refusal(refusal)).await;
        };
        let counter = self.commit(intent, completion).await?;
        Ok(Settled {
            completed: true,
            outcome: match displaced {
                Displaced::Conflict(conflict_row) => SwapOutcome::ReplacedWithConflict {
                    counter,
                    row,
                    conflict_row,
                },
                Displaced::Expected => SwapOutcome::Applied { counter, row },
            },
        })
    }

    /// What completes a replace or create, and the row of the new entry if it is still there.
    /// None if the change was not made.
    pub(crate) async fn arrived(
        &self,
        intent: &Intent,
        change: &Change,
        parent_usable: bool,
        displaced: &Displaced,
    ) -> Result<Option<(IntentCompletion, Option<PathRow>)>, SwapError> {
        let new_entry = intent.new_entry.as_ref().ok_or_else(|| {
            SwapError::InvalidArgument(format!("intent {} has no new entry", intent.id))
        })?;
        let op_start = self.clock.now();
        let meta = if parent_usable {
            self.exact_meta(&intent.path).await?
        } else {
            None
        };
        let original = self.original_for(intent).await?;
        let row = match &meta {
            Some(meta) => {
                let target_abs = join_rel_to_root(self.ctx.root, &intent.path);
                match classify_entry(self.disk, &target_abs).await? {
                    EntryState::Dir { .. } if *new_entry == EntryKind::Folder => true,
                    EntryState::Readable { kind } => kind == *new_entry,
                    _ => false,
                }
                .then(|| {
                    build_path_row(
                        &intent.path,
                        new_entry.clone(),
                        meta,
                        op_start,
                        self.clock.now(),
                    )
                })
            }
            None => None,
        };
        let happened = match change {
            // Also if somebody has deleted its folder since.
            Change::Made => true,
            Change::NotMade(_) => false,
            Change::Unknown => {
                row.is_some()
                    || (intent.stage_inode != 0
                        && meta.is_some_and(|m| m.inode == intent.stage_inode))
            }
        };
        if !happened {
            return Ok(None);
        }

        let conflict_row = match displaced {
            Displaced::Conflict(row) => row.clone(),
            Displaced::Expected => None,
        };
        // Someone may have saved over the new content already. The table still
        // says what the engine put there, so that save is an edit on top of it.
        let row = row.map(|row| with_original(row, original.clone()));
        let recorded = row.clone().unwrap_or_else(|| {
            let row = racy_synthetic_row(&intent.path, new_entry.clone(), intent.written);
            with_original(row, original)
        });
        let completion = IntentCompletion {
            path_upserts: std::iter::once(recorded).chain(conflict_row).collect(),
            path_deletes: Vec::new(),
            agreed_upserts: match intent.agreed_stamp {
                Some(_) => vec![AgreedRow {
                    path: intent.path.clone(),
                    kind: new_entry.clone(),
                }],
                None => Vec::new(),
            },
            agreed_deletes: Vec::new(),
            accepted_keep_last: self.ctx.accepted_keep_last,
        };
        Ok(Some((completion, row)))
    }

    pub(crate) fn delete_completion(&self, intent: &Intent) -> IntentCompletion {
        IntentCompletion {
            path_upserts: Vec::new(),
            path_deletes: vec![intent.path.clone()],
            agreed_upserts: Vec::new(),
            agreed_deletes: match intent.agreed_stamp {
                Some(_) => vec![intent.path.clone()],
                None => Vec::new(),
            },
            accepted_keep_last: self.ctx.accepted_keep_last,
        }
    }

    async fn finish_delete(&self, intent: &Intent) -> Result<Settled, SwapError> {
        let counter = self.commit(intent, self.delete_completion(intent)).await?;
        Ok(Settled {
            completed: true,
            outcome: SwapOutcome::Applied { counter, row: None },
        })
    }

    async fn commit(
        &self,
        intent: &Intent,
        completion: IntentCompletion,
    ) -> Result<u64, SwapError> {
        self.restore_parent(intent).await?;
        Ok(self.store.complete_intent(intent.id, completion).await?)
    }

    async fn clear(&self, intent: &Intent, outcome: SwapOutcome) -> Result<Settled, SwapError> {
        self.restore_parent(intent).await?;
        self.store.clear_intent(intent.id).await?;
        Ok(Settled {
            completed: false,
            outcome,
        })
    }

    /// Whether a folder in the stage is the empty one a replace staged. Else it
    /// is a folder the user put at the target, which the swap took out.
    async fn staged_folder_is_ours(
        &self,
        intent: &Intent,
        change: &Change,
        stage_abs: &Path,
        inode: u64,
    ) -> Result<bool, SwapError> {
        Ok(match change {
            Change::NotMade(_) => true,
            Change::Made => false,
            Change::Unknown => {
                intent.new_entry == Some(EntryKind::Folder)
                    && (inode == intent.stage_inode || {
                        let target_abs = join_rel_to_root(self.ctx.root, &intent.path);
                        folder_meta(self.disk, &target_abs).await?.is_none()
                            && (self.disk.read_dir(stage_abs).await)
                                .is_ok_and(|entries| entries.is_empty())
                    })
            }
        })
    }

    /// Empties the stage. The new content and the expected old one go to the
    /// trash, an empty folder of ours is removed, and anything else is
    /// something the user wrote: it becomes a conflict copy.
    async fn dispose(
        &self,
        intent: &Intent,
        stage_abs: &Path,
        staged: EntryState,
    ) -> Result<Displaced, SwapError> {
        let kind = match staged {
            EntryState::Absent => return Ok(Displaced::Expected),
            EntryState::Readable { kind }
                if intent.new_entry.as_ref() == Some(&kind)
                    || intent.expected.as_ref() == Some(&kind) =>
            {
                self.trash(stage_abs, &intent.path).await?;
                return Ok(Displaced::Expected);
            }
            EntryState::Dir { .. } => {
                if intent.new_entry == Some(EntryKind::Folder) {
                    match self.disk.remove_empty_dir(stage_abs).await {
                        Ok(()) => {
                            self.disk.sync_dir(self.ctx.stage_dir).await?;
                            return Ok(Displaced::Expected);
                        }
                        Err(e) if e.kind() == io::ErrorKind::DirectoryNotEmpty => {}
                        Err(e) => return Err(SwapError::Io(e)),
                    }
                }
                Some(EntryKind::Folder)
            }
            EntryState::Readable { kind } => Some(kind),
            EntryState::Unreadable => None,
        };
        Ok(Displaced::Conflict(
            self.keep_as_conflict(intent, stage_abs, kind.as_ref())
                .await?,
        ))
    }

    /// Puts the user's folder back at the target. Whatever the target holds by
    /// then goes where [`Self::dispose`] sends it. If the folder cannot go
    /// back, it becomes a conflict copy.
    async fn swap_back_folder(&self, intent: &Intent, stage_abs: &Path) -> Result<(), SwapError> {
        self.fire(CrashPoint::AfterSwapBeforeSwapBack).await;
        let target_abs = join_rel_to_root(self.ctx.root, &intent.path);
        let parent_abs = parent_of_target(self.ctx.root, &intent.path);
        for _ in 0..MAX_SWAP_BACK_ATTEMPTS {
            if !self.may_write_in(intent, &parent_abs).await? {
                break;
            }
            let target_is_ours = match classify_entry(self.disk, &target_abs).await? {
                EntryState::Absent => {
                    if self.put_back(intent, stage_abs).await? {
                        return Ok(());
                    }
                    continue;
                }
                EntryState::Readable { kind } if intent.new_entry.as_ref() == Some(&kind) => true,
                EntryState::Readable { kind } => {
                    self.keep_as_conflict(intent, &target_abs, Some(&kind))
                        .await?;
                    false
                }
                EntryState::Dir { .. } => {
                    let ours = intent.new_entry == Some(EntryKind::Folder)
                        && self.disk.read_dir(&target_abs).await?.is_empty();
                    if !ours {
                        self.keep_as_conflict(intent, &target_abs, Some(&EntryKind::Folder))
                            .await?;
                    }
                    ours
                }
                EntryState::Unreadable => {
                    self.keep_as_conflict(intent, &target_abs, None).await?;
                    false
                }
            };
            if !target_is_ours {
                continue;
            }
            self.fire(CrashPoint::BeforeSwapBack).await;
            match self.disk.swap(stage_abs, &target_abs).await {
                Ok(()) => {}
                Err(e) if is_missing_or_not_dir(&e) => continue,
                Err(e) if e.kind() == io::ErrorKind::PermissionDenied => break,
                Err(e) => return Err(SwapError::Io(e)),
            }
            self.disk.sync_dir(&parent_abs).await?;
            self.disk.sync_dir(self.ctx.stage_dir).await?;
            // Look at what came out: a save can land between the check above
            // and the swap.
            let staged = classify_entry(self.disk, stage_abs).await?;
            self.dispose(intent, stage_abs, staged).await?;
            return Ok(());
        }
        self.keep_as_conflict(intent, stage_abs, Some(&EntryKind::Folder))
            .await?;
        Ok(())
    }

    /// Renames the stage entry to the target if nothing is there. False if
    /// something is, or the parent is gone or does not allow it.
    async fn put_back(&self, intent: &Intent, stage_abs: &Path) -> Result<bool, SwapError> {
        let parent_abs = parent_of_target(self.ctx.root, &intent.path);
        if !self.may_write_in(intent, &parent_abs).await? {
            return Ok(false);
        }
        let target_abs = join_rel_to_root(self.ctx.root, &intent.path);
        match self.disk.rename_noreplace(stage_abs, &target_abs).await {
            Ok(()) => {
                self.disk.sync_dir(self.ctx.stage_dir).await?;
                self.sync_folder(&parent_abs).await?;
                Ok(true)
            }
            Err(e) if is_exists_or_is_dir(&e) || is_missing_or_not_dir(&e) || is_no_place(&e) => {
                Ok(false)
            }
            Err(e) => Err(SwapError::Io(e)),
        }
    }

    /// Moves `src_abs` to a free conflict-copy name beside the intent's path, or
    /// in the nearest ancestor that can take it. `kind` is `None` for an entry
    /// that cannot be read. Returns the copy's row if it is known.
    async fn keep_as_conflict(
        &self,
        intent: &Intent,
        src_abs: &Path,
        kind: Option<&EntryKind>,
    ) -> Result<Option<PathRow>, SwapError> {
        let rel = &intent.path;
        let mut dir_rel = rel.parent();
        while let Some(dir) = dir_rel {
            let dir_abs = join_rel_to_root(self.ctx.root, &dir);
            if self.may_write_in(intent, &dir_abs).await? {
                let place = format!("{dir}/{}", rel.file_name());
                match self
                    .place_conflict(intent, &place, &dir_abs, src_abs, kind)
                    .await
                {
                    Err(SwapError::Io(e)) if is_no_place(&e) => {}
                    placed => return placed,
                }
            }
            dir_rel = dir.parent();
        }
        // The root is the last place there is, so a read-only root is lifted
        // even if the intent does not say so.
        let root = self.ctx.root;
        let lift = !self.may_write_in(intent, root).await?;
        if lift {
            self.disk.set_writable(root, true).await?;
        }
        let placed = self
            .place_conflict(intent, rel.file_name(), root, src_abs, kind)
            .await;
        self.restore_read_only(root, lift).await?;
        placed
    }

    async fn place_conflict(
        &self,
        intent: &Intent,
        place: &str,
        dir_abs: &Path,
        src_abs: &Path,
        kind: Option<&EntryKind>,
    ) -> Result<Option<PathRow>, SwapError> {
        let original = &intent.path;
        let invalid = |e: String| {
            SwapError::InvalidArgument(format!("no conflict copy name for {original}: {e}"))
        };
        let place = RelPath::parse(place).map_err(|e| invalid(e.to_string()))?;
        let short_hash = conflict_short_hash(kind, original);
        let copy_of = (self.original_for(intent).await?).unwrap_or_else(|| original.clone());
        let mut tried: BTreeSet<RelPath> = BTreeSet::new();
        for _ in 0..MAX_CONFLICT_PLACE_ATTEMPTS {
            let candidate = self.conflict_name(&place, short_hash, &tried);
            let copy_rel =
                NfcPath::parse(candidate.as_str()).map_err(|e| invalid(e.to_string()))?;
            let copy_abs = join_rel_to_root(self.ctx.root, &copy_rel);
            let op_start = self.clock.now();
            match self.disk.rename_noreplace(src_abs, &copy_abs).await {
                Ok(()) => {
                    if let Some(src_dir) = src_abs.parent().filter(|p| *p != dir_abs) {
                        self.disk.sync_dir(src_dir).await?;
                    }
                    // The entry has moved, so a folder that cannot be opened is
                    // no reason to look for another place.
                    self.sync_folder(dir_abs).await?;
                }
                Err(e)
                    if is_exists_or_is_dir(&e)
                        && src_abs.parent() == Some(self.ctx.stage_dir)
                        && self.drop_stage_name(src_abs, &copy_abs).await? => {}
                Err(e) if is_exists_or_is_dir(&e) => {
                    if !self.already_kept(&copy_rel, kind).await? {
                        tried.insert(candidate);
                        continue;
                    }
                    self.disk.sync_dir(dir_abs).await?;
                    self.trash(src_abs, original).await?;
                }
                Err(e) => return Err(SwapError::Io(e)),
            }
            let Some(kind) = kind else {
                return Ok(None);
            };
            let meta = self.disk.lstat(&copy_abs).await?;
            let mut row =
                build_path_row(&copy_rel, kind.clone(), &meta, op_start, self.clock.now());
            row.original = Some(copy_of);
            return Ok(Some(row));
        }
        Err(SwapError::Io(io::Error::new(
            io::ErrorKind::AlreadyExists,
            format!("exhausted conflict copy names for {original}"),
        )))
    }

    /// What an entry at the intent's path is a copy of, if it is a conflict copy. A
    /// peer that sent one says so, because the name can be cut.
    async fn original_for(&self, intent: &Intent) -> Result<Option<NfcPath>, SwapError> {
        match &intent.original {
            Some(original) => Ok(Some(original.clone())),
            None => self.original_of(&intent.path).await,
        }
    }

    /// What `path` is a copy of, if it is a conflict copy. A copy of a conflict copy
    /// names the file both came from.
    pub(crate) async fn original_of(&self, path: &NfcPath) -> Result<Option<NfcPath>, SwapError> {
        let (is_conflict, by_name) = conflict_fields(path);
        if !is_conflict {
            return Ok(None);
        }
        let row = self.store.get_path(path).await?;
        Ok(row.and_then(|row| row.original).or(by_name))
    }

    fn conflict_name(
        &self,
        place: &RelPath,
        short_hash: [u8; 4],
        tried: &BTreeSet<RelPath>,
    ) -> RelPath {
        let machine: &MachineTag = self.ctx.machine;
        conflict_copy_path(place, machine, short_hash, |c| tried.contains(c))
    }

    /// Whether the copy at `copy_rel` already holds this file or symlink, by
    /// content and exact spelling. A folder never counts.
    async fn already_kept(
        &self,
        copy_rel: &NfcPath,
        kind: Option<&EntryKind>,
    ) -> Result<bool, SwapError> {
        let Some(kind) = kind.filter(|k| **k != EntryKind::Folder) else {
            return Ok(false);
        };
        let Some(meta) = self.exact_meta(copy_rel).await? else {
            return Ok(false);
        };
        let copy_abs = join_rel_to_root(self.ctx.root, copy_rel);
        Ok(read_entry_kind(self.disk, &copy_abs, &meta)
            .await
            .is_ok_and(|existing| existing == *kind))
    }

    /// If a power loss left one file under two names, removes the one in the
    /// stage. The content stays under `other_abs`, unless that is a name in the stage too.
    /// True if it did.
    async fn drop_stage_name(&self, stage_abs: &Path, other_abs: &Path) -> Result<bool, SwapError> {
        let id = |meta: crate::Meta| (meta.device, meta.inode);
        let other_dir = folder_meta(self.disk, other_abs.parent().unwrap_or(other_abs)).await?;
        let stage_dir = folder_meta(self.disk, self.ctx.stage_dir).await?;
        if other_dir.map(id) == stage_dir.map(id) {
            return Ok(false);
        }
        let mut found = Vec::new();
        for abs in [stage_abs, other_abs] {
            match self.disk.lstat(abs).await {
                Ok(m) if m.file_type != FileType::Dir => found.push((m.device, m.inode)),
                Ok(_) => return Ok(false),
                Err(e) if is_missing_or_not_dir(&e) || is_special_file_error(&e) => {
                    return Ok(false);
                }
                Err(e) => return Err(SwapError::Io(e)),
            }
        }
        if found[0] != found[1] {
            return Ok(false);
        }
        self.disk.remove_file(stage_abs).await?;
        self.disk.sync_dir(self.ctx.stage_dir).await?;
        Ok(true)
    }

    /// [`Self::drop_stage_name`] for all files that a crash left in the stage, before the first
    /// of `intents` is settled. The other name can be anywhere in the folder, if a person has
    /// moved the file, or a folder above it, while the engine was down. What the op was is
    /// settled as if the stage had been empty, so a power loss after this changes nothing.
    ///
    /// Only a power loss leaves a second name or brings one back, and it ends the engine. So
    /// whoever knows how the call ended has none to look for.
    pub(crate) async fn drop_second_names(&self, intents: &[Intent]) -> Result<(), SwapError> {
        let mut staged = Vec::new();
        let mut has_left = false;
        for intent in intents.iter().filter(|i| !i.stage_path.is_empty()) {
            let stage_abs = self.ctx.stage_dir.join(&intent.stage_path);
            if self.exists(&stage_abs).await? {
                staged.push((stage_abs, &intent.path));
            } else {
                has_left = true;
            }
        }
        if staged.is_empty() {
            return Ok(());
        }
        // The source of each rename first, as in [`Self::settle`].
        if has_left {
            self.sync_folder(self.ctx.stage_dir).await?;
        }
        let mut synced_parents = BTreeMap::new();
        let mut usable = Vec::new();
        for (_, path) in &staged {
            let parent_abs = parent_of_target(self.ctx.root, path);
            let ok = if let Some(&ok) = synced_parents.get(&parent_abs) {
                ok
            } else {
                let ok = self.sync_folder(&parent_abs).await?;
                synced_parents.insert(parent_abs, ok);
                ok
            };
            usable.push(ok);
        }
        self.sync_folder(self.ctx.stage_dir).await?;
        let mut left: BTreeMap<(u64, u64), Vec<PathBuf>> = BTreeMap::new();
        for ((stage_abs, path), parent_usable) in staged.into_iter().zip(usable) {
            let target_abs = join_rel_to_root(self.ctx.root, path);
            if parent_usable && self.drop_stage_name(&stage_abs, &target_abs).await? {
                continue;
            }
            match self.disk.lstat(&stage_abs).await {
                Ok(meta) => left
                    .entry((meta.device, meta.inode))
                    .or_default()
                    .push(stage_abs),
                Err(e) if is_passed_over(&e) => {}
                Err(e) => return Err(SwapError::Io(e)),
            }
        }
        if !left.is_empty() {
            for (id, other_abs) in self.other_names(&left).await? {
                for stage_abs in &left[&id] {
                    self.drop_stage_name(stage_abs, &other_abs).await?;
                }
            }
        }
        Ok(())
    }

    /// Where else in the folder the files in the stage are, also below an ignored path. It
    /// makes the names in every folder durable: the one that a file came from can be
    /// anywhere too, and would have it back after a power loss. A folder that cannot be
    /// read is passed over.
    ///
    /// Receipt: 1.7 to 2.7 s for 39,000 files in 1,560 folders on btrfs. It is one walk for
    /// all files of a batch, after an engine died in it, and the scan that follows reads all
    /// of the folder anyway.
    async fn other_names<V>(
        &self,
        staged: &BTreeMap<(u64, u64), V>,
    ) -> Result<BTreeMap<(u64, u64), PathBuf>, SwapError> {
        // The stage and the folder's own trash. By its number, because a disk that does not
        // tell case apart can spell it in another way.
        let ours = self.disk.lstat(&self.ctx.root.join(".attn")).await?;
        let ours = (ours.device, ours.inode);
        let mut left = vec![self.ctx.root.to_path_buf()];
        let mut found = BTreeMap::new();
        while let Some(dir_abs) = left.pop() {
            if !self.sync_folder(&dir_abs).await? {
                continue;
            }
            let entries = match self.disk.read_dir(&dir_abs).await {
                Ok(entries) => entries,
                Err(e) if is_passed_over(&e) => continue,
                Err(e) => return Err(SwapError::Io(e)),
            };
            for entry in entries {
                let abs = dir_abs.join(&entry.name);
                let meta = match self.disk.lstat(&abs).await {
                    Ok(meta) => meta,
                    Err(e) if is_passed_over(&e) => continue,
                    Err(e) => return Err(SwapError::Io(e)),
                };
                let id = (meta.device, meta.inode);
                if meta.file_type == FileType::Dir {
                    // No rename leaves the filesystem.
                    if id != ours && id.0 == ours.0 {
                        left.push(abs);
                    }
                } else if staged.contains_key(&id) {
                    found.insert(id, abs);
                }
            }
        }
        Ok(found)
    }

    pub(crate) async fn trash(&self, src_abs: &Path, rel: &NfcPath) -> Result<PathBuf, SwapError> {
        Ok(move_to_trash(
            self.disk,
            src_abs,
            rel,
            self.ctx.trash_dir,
            Some(&fallback_trash_dir(self.ctx.root)),
            self.clock.now(),
        )
        .await?)
    }

    pub(crate) async fn prepare_trash_dirs(&self, paths: &[&NfcPath], group: &mut TrashGroup) {
        // Best effort: if `trash_dir` cannot be prepared, `trash_deferred` will
        // fall back to `<root>/.attn/trash` or return the error per file.
        prepare_trash_dirs_in_group(
            self.disk,
            paths,
            self.ctx.trash_dir,
            self.clock.now(),
            group,
        )
        .await;
    }

    pub(crate) async fn trash_deferred(
        &self,
        src_abs: &Path,
        rel: &NfcPath,
        group: &mut TrashGroup,
    ) -> Result<PathBuf, SwapError> {
        Ok(move_to_trash_deferred(
            self.disk,
            src_abs,
            rel,
            self.ctx.trash_dir,
            Some(&fallback_trash_dir(self.ctx.root)),
            self.clock.now(),
            group,
        )
        .await?)
    }

    pub(crate) async fn exact_meta(&self, rel: &NfcPath) -> Result<Option<crate::Meta>, SwapError> {
        entry_meta_with_exact_spelling(self.disk, self.ctx.root, rel, self.ctx.fs_behavior).await
    }

    async fn exists(&self, abs: &Path) -> Result<bool, SwapError> {
        match self.disk.lstat(abs).await {
            Ok(_) => Ok(true),
            Err(e) if is_special_file_error(&e) => Ok(true),
            Err(e) if is_missing_or_not_dir(&e) => Ok(false),
            Err(e) => Err(SwapError::Io(e)),
        }
    }

    /// [`folder_meta`], and `None` too for a folder below one that the user
    /// closed to everyone.
    async fn reachable_folder(&self, abs: &Path) -> Result<Option<crate::Meta>, SwapError> {
        match folder_meta(self.disk, abs).await {
            Err(SwapError::Io(e)) if e.kind() == io::ErrorKind::PermissionDenied => Ok(None),
            meta => meta,
        }
    }

    /// Makes a folder's names durable. False if it is gone, is not a folder,
    /// or cannot be opened.
    pub(crate) async fn sync_folder(&self, abs: &Path) -> Result<bool, SwapError> {
        if self.reachable_folder(abs).await?.is_none() {
            return Ok(false);
        }
        match self.disk.sync_dir(abs).await {
            Ok(()) => Ok(true),
            Err(e) if is_missing_or_not_dir(&e) || e.kind() == io::ErrorKind::PermissionDenied => {
                Ok(false)
            }
            Err(e) => Err(SwapError::Io(e)),
        }
    }

    /// Whether the engine may move entries in and out of `dir_abs`. It lifts a
    /// read-only bit only if the intent notes it, because a crash would leave
    /// any other one lifted for good. A folder the user made read-only since
    /// stays so, and what belongs in it goes to an ancestor.
    async fn may_write_in(&self, intent: &Intent, dir_abs: &Path) -> Result<bool, SwapError> {
        let Some(meta) = self.reachable_folder(dir_abs).await? else {
            return Ok(false);
        };
        if meta.owner_writable {
            return Ok(true);
        }
        if !intent.parent_was_ro || dir_abs != parent_of_target(self.ctx.root, &intent.path) {
            return Ok(false);
        }
        match self.disk.set_writable(dir_abs, true).await {
            Ok(()) => Ok(true),
            Err(e) if is_missing_or_not_dir(&e) || e.kind() == io::ErrorKind::PermissionDenied => {
                Ok(false)
            }
            Err(e) => Err(SwapError::Io(e)),
        }
    }

    async fn restore_parent(&self, intent: &Intent) -> Result<(), SwapError> {
        self.restore_read_only(
            &parent_of_target(self.ctx.root, &intent.path),
            intent.parent_was_ro,
        )
        .await
    }

    async fn restore_read_only(&self, dir_abs: &Path, was_ro: bool) -> Result<(), SwapError> {
        if !was_ro {
            return Ok(());
        }
        let Some(meta) = self.reachable_folder(dir_abs).await? else {
            return Ok(());
        };
        if meta.owner_writable {
            match self.disk.set_writable(dir_abs, false).await {
                Ok(()) => {}
                Err(e) if is_missing_or_not_dir(&e) => return Ok(()),
                Err(e) => return Err(SwapError::Io(e)),
            }
        }
        self.sync_folder(dir_abs).await?;
        Ok(())
    }

    pub(crate) async fn fire(&self, point: CrashPoint) {
        if let Some(hook) = self.ctx.hook {
            hook.on_point(point).await;
        }
    }
}

/// The row of a conflict copy names its original. No other row has one.
fn with_original(row: PathRow, original: Option<NfcPath>) -> PathRow {
    PathRow {
        original: original.filter(|_| row.is_conflict),
        ..row
    }
}

/// Whether nothing that a person could have moved can be seen there.
fn is_passed_over(e: &io::Error) -> bool {
    is_missing_or_not_dir(e)
        || is_special_file_error(e)
        || e.kind() == io::ErrorKind::PermissionDenied
}

/// Whether a rename failed because the folder cannot take the entry: it does not
/// allow it, or another filesystem is mounted there.
fn is_no_place(e: &io::Error) -> bool {
    matches!(
        e.kind(),
        io::ErrorKind::PermissionDenied | io::ErrorKind::CrossesDevices
    )
}

/// Eight hex digits that tell the copies of one file apart.
fn conflict_short_hash(kind: Option<&EntryKind>, original: &NfcPath) -> [u8; 4] {
    match kind {
        Some(EntryKind::File { hash, .. }) => {
            let b = hash.as_bytes();
            [b[0], b[1], b[2], b[3]]
        }
        Some(EntryKind::Symlink { target }) => fnv1a_short_hash(b"S:", target.as_bytes()),
        Some(EntryKind::Folder) => fnv1a_short_hash(b"D:", b""),
        None => fnv1a_short_hash(b"U:", original.as_str().as_bytes()),
    }
}

fn fnv1a_short_hash(tag: &[u8], payload: &[u8]) -> [u8; 4] {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for &b in tag.iter().chain(payload.iter()) {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x0100_0000_01b3);
    }
    let b = h.to_be_bytes();
    [b[0], b[1], b[2], b[3]]
}
