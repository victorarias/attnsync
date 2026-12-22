//! Idempotent crash recovery for in-flight swap intents and orphaned
//! `.attn/stage/` entries.
//!
//! Runs on every folder startup **before** the initial scan (and before any
//! `switch_agreed_term` or `apply_scan_batch`). Health-checks `<root>` and
//! marker at entry so an unmounted volume never commits false deletions or
//! discards intents. Calling [`recover_intents`] multiple times or crashing at
//! any point during recovery is safe and converges to a consistent disk and
//! database state with zero data loss.

use std::io;
use std::path::Path;

use attnsync_clock::Clock;
use attnsync_store::{Intent, IntentOp, NfcPath, Store};

use crate::scan::{check_folder_health, join_rel_to_root};
use crate::swap::{
    StageEntry, SwapContext, SwapError, check_exact_spelling, classify_stage_entry,
    complete_delete_intent, complete_upsert_intent, inspect_target_row, parent_of_target,
    place_conflict_copy, place_unreadable_conflict_copy, put_back_deleted_entry,
    remove_dir_recursive_no_symlink, remove_stage_entry_best_effort, restore_ro_parent,
    swap_back_unexpected_dir, unlink_shared_stage_link,
};
use crate::trash::{move_to_trash, trash_parent_for};
use crate::{Disk, FileType, Meta, is_special_file_error, is_symlink_error};

/// Summary of work performed during startup recovery.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RecoveryReport {
    pub intents_completed: usize,
    pub intents_cleared: usize,
    pub orphans_removed: usize,
}

/// Health-checks `<root>` and marker, resolves every pending row in `intents`
/// (`ORDER BY id ASC`), and then sweeps any unreferenced orphan entries left
/// inside `ctx.stage_dir`.
pub async fn recover_intents<D: Disk, C: Clock>(
    disk: &D,
    clock: &C,
    store: &Store,
    ctx: &SwapContext<'_>,
) -> Result<RecoveryReport, SwapError> {
    check_folder_health(disk, ctx.root, ctx.marker_abs).await?;

    let mut report = RecoveryReport::default();
    let intents = store.list_intents().await?;

    for intent in intents {
        match intent.op {
            IntentOp::Replace => {
                recover_replace(disk, clock, store, ctx, intent, &mut report).await?;
            }
            IntentOp::Create => {
                recover_create(disk, clock, store, ctx, intent, &mut report).await?;
            }
            IntentOp::Delete => {
                recover_delete(disk, clock, store, ctx, intent, &mut report).await?;
            }
            IntentOp::Rename => {
                recover_rename(disk, store, ctx, intent, &mut report).await?;
            }
        }
    }

    report.orphans_removed = sweep_stage_orphans(disk, ctx.stage_dir).await?;
    Ok(report)
}

async fn recover_replace<D: Disk, C: Clock>(
    disk: &D,
    clock: &C,
    store: &Store,
    ctx: &SwapContext<'_>,
    intent: Intent,
    report: &mut RecoveryReport,
) -> Result<(), SwapError> {
    let parent_abs = parent_of_target(ctx.root, &intent.path);
    let target_abs = join_rel_to_root(ctx.root, &intent.path);
    let stage_abs = ctx.stage_dir.join(&intent.stage_path);
    let trash_parent = trash_parent_for(ctx.trash_dir, &intent.path);
    let op_start = clock.now();

    let stage_inode_opt = match disk.lstat(&stage_abs).await {
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            // Stage is gone: sync `parent_abs`, `trash_parent`, and `stage_dir`
            // first so a warm-cache SIGKILL after `move_to_trash` before
            // `sync_dir(trash_parent)` cannot lose the trashed file on a later
            // power loss.
            sync_dir_if_exists(disk, &parent_abs).await?;
            sync_dir_if_exists(disk, &trash_parent).await?;
            sync_dir_if_exists(disk, ctx.stage_dir).await?;

            // Only complete the intent when `target_abs` exists with exact
            // spelling AND confirms our staged entry landed (`inode ==
            // stage_inode` or actual content equals `new_entry`). In every
            // other case (e.g. `UnexpectedDir` swap-back, `lose_unsynced`
            // restore double-crash, or missing target), clear the intent so
            // `agreed`/`accepted` are never committed falsely.
            let target_meta_opt =
                entry_meta_with_exact_spelling(disk, ctx.root, &intent.path, ctx.fs_behavior)
                    .await?;
            let target_row = match (&target_meta_opt, intent.new_entry.as_ref()) {
                (Some(_), Some(new_e)) => {
                    inspect_target_row(disk, clock, &target_abs, &intent.path, new_e, op_start)
                        .await?
                }
                _ => None,
            };
            let confirmed_applied = target_meta_opt
                .as_ref()
                .is_some_and(|tm| tm.inode == intent.stage_inode)
                || target_row.is_some();

            restore_ro_parent(disk, &parent_abs, intent.parent_was_ro).await?;
            if confirmed_applied {
                complete_upsert_intent(
                    store,
                    intent.id,
                    &intent.path,
                    intent.new_entry.as_ref(),
                    intent.agreed_stamp.is_some(),
                    ctx.accepted_keep_last,
                    target_row,
                    None,
                )
                .await?;
                report.intents_completed += 1;
            } else {
                store.clear_intent(intent.id).await?;
                report.intents_cleared += 1;
            }
            return Ok(());
        }
        Ok(sm) if sm.inode == intent.stage_inode => {
            // Swap did NOT happen: stage still holds our own staged entry.
            // Always `clear_intent` BEFORE unlinking stage.
            restore_ro_parent(disk, &parent_abs, intent.parent_was_ro).await?;
            store.clear_intent(intent.id).await?;
            remove_stage_entry_best_effort(disk, &stage_abs, ctx.stage_dir).await;
            report.intents_cleared += 1;
            return Ok(());
        }
        Ok(sm) => Some(sm.inode),
        Err(e) if is_special_file_error(&e) => None,
        Err(e) => return Err(SwapError::Io(e)),
    };

    // Swap happened (or `lose_unsynced` left `stage_abs` pointing to
    // the old target). Inspect `target_abs` FIRST!
    let mut lifted_in_recovery = false;

    match disk.lstat(&target_abs).await {
        Ok(tm) if stage_inode_opt == Some(tm.inode) => {
            // Power loss (`lose_unsynced = true`) between
            // `sync_dir(stage_dir)` and `sync_dir(parent_abs)`:
            // `parent_abs` reverted to the old target, so both
            // `stage_abs` and `target_abs` point to the SAME inode.
            // The swap did NOT survive — clear intent FIRST, then
            // unlink ONLY the duplicate `stage_abs` link (never
            // recursive on a shared dir inode!).
            restore_ro_parent(disk, &parent_abs, intent.parent_was_ro).await?;
            store.clear_intent(intent.id).await?;
            unlink_shared_stage_link(disk, &stage_abs, ctx.stage_dir).await?;
            report.intents_cleared += 1;
            return Ok(());
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            // Power loss (`lose_unsynced = true`) left `target_abs`
            // missing while `stage_abs` holds the old target: restore
            // old target back to `target_abs` so nothing is lost.
            lifted_in_recovery |= ensure_parent_writable(disk, &parent_abs).await?;
            match disk.rename_noreplace(&stage_abs, &target_abs).await {
                Ok(()) => {
                    disk.sync_dir(&parent_abs).await?;
                    disk.sync_dir(ctx.stage_dir).await?;
                    restore_ro_parent(
                        disk,
                        &parent_abs,
                        intent.parent_was_ro || lifted_in_recovery,
                    )
                    .await?;
                    store.clear_intent(intent.id).await?;
                    report.intents_cleared += 1;
                    return Ok(());
                }
                Err(e)
                    if matches!(
                        e.kind(),
                        io::ErrorKind::AlreadyExists | io::ErrorKind::IsADirectory
                    ) =>
                {
                    // Target reappeared concurrently; fall through.
                }
                Err(e) => return Err(SwapError::Io(e)),
            }
        }
        Ok(_) => {}
        Err(e) if is_special_file_error(&e) => {}
        Err(e) => return Err(SwapError::Io(e)),
    }

    // Both `stage_abs` and `target_abs` exist with distinct inodes:
    // make both directories durable before disposing of `stage_abs`.
    disk.sync_dir(ctx.stage_dir).await?;
    sync_dir_if_exists(disk, &parent_abs).await?;

    let conflict_row = match classify_stage_entry(disk, &stage_abs).await? {
        StageEntry::Dir(_) => {
            lifted_in_recovery |= ensure_parent_writable(disk, &parent_abs).await?;
            let should_remove_stage = swap_back_unexpected_dir(
                disk,
                clock,
                ctx,
                &intent.path,
                &parent_abs,
                &target_abs,
                &stage_abs,
                intent.stage_inode,
            )
            .await?;
            restore_ro_parent(
                disk,
                &parent_abs,
                intent.parent_was_ro || lifted_in_recovery,
            )
            .await?;
            store.clear_intent(intent.id).await?;
            if should_remove_stage {
                remove_stage_entry_best_effort(disk, &stage_abs, ctx.stage_dir).await;
            }
            report.intents_cleared += 1;
            return Ok(());
        }
        StageEntry::Unreadable => {
            lifted_in_recovery |= ensure_parent_writable(disk, &parent_abs).await?;
            place_unreadable_conflict_copy(disk, ctx, &intent.path, &parent_abs, &stage_abs)
                .await?;
            None
        }
        StageEntry::Readable(_, displaced_kind) => {
            let matches_expected_or_new = intent.expected.as_ref() == Some(&displaced_kind)
                || intent.new_entry.as_ref() == Some(&displaced_kind);
            if matches_expected_or_new {
                move_to_trash(disk, &stage_abs, &intent.path, ctx.trash_dir, clock.now()).await?;
                None
            } else {
                lifted_in_recovery |= ensure_parent_writable(disk, &parent_abs).await?;
                let crow = place_conflict_copy(
                    disk,
                    clock,
                    ctx,
                    &intent.path,
                    &parent_abs,
                    &stage_abs,
                    &displaced_kind,
                )
                .await?;
                Some(crow)
            }
        }
    };

    let target_row = match intent.new_entry.as_ref() {
        Some(new_e) => {
            inspect_target_row(disk, clock, &target_abs, &intent.path, new_e, op_start).await?
        }
        None => None,
    };

    restore_ro_parent(
        disk,
        &parent_abs,
        intent.parent_was_ro || lifted_in_recovery,
    )
    .await?;
    complete_upsert_intent(
        store,
        intent.id,
        &intent.path,
        intent.new_entry.as_ref(),
        intent.agreed_stamp.is_some(),
        ctx.accepted_keep_last,
        target_row,
        conflict_row,
    )
    .await?;
    report.intents_completed += 1;
    Ok(())
}

async fn recover_create<D: Disk, C: Clock>(
    disk: &D,
    clock: &C,
    store: &Store,
    ctx: &SwapContext<'_>,
    intent: Intent,
    report: &mut RecoveryReport,
) -> Result<(), SwapError> {
    let parent_abs = parent_of_target(ctx.root, &intent.path);
    let target_abs = join_rel_to_root(ctx.root, &intent.path);
    let stage_abs = ctx.stage_dir.join(&intent.stage_path);
    let op_start = clock.now();

    match disk.lstat(&stage_abs).await {
        Ok(sm) if sm.inode == intent.stage_inode => {
            // Check whether `lose_unsynced` power loss happened between
            // `sync_dir(parent_abs)` and `sync_dir(stage_dir)` (leaving BOTH
            // `target_abs` and `stage_abs` pointing to `intent.stage_inode`).
            if let Some(tm) =
                entry_meta_with_exact_spelling(disk, ctx.root, &intent.path, ctx.fs_behavior)
                    .await?
                && tm.inode == intent.stage_inode
            {
                unlink_shared_stage_link(disk, &stage_abs, ctx.stage_dir).await?;
                let target_row = match intent.new_entry.as_ref() {
                    Some(new_e) => {
                        inspect_target_row(disk, clock, &target_abs, &intent.path, new_e, op_start)
                            .await?
                    }
                    None => None,
                };
                restore_ro_parent(disk, &parent_abs, intent.parent_was_ro).await?;
                complete_upsert_intent(
                    store,
                    intent.id,
                    &intent.path,
                    intent.new_entry.as_ref(),
                    intent.agreed_stamp.is_some(),
                    ctx.accepted_keep_last,
                    target_row,
                    None,
                )
                .await?;
                report.intents_completed += 1;
                return Ok(());
            }

            // Create did NOT happen: clear intent BEFORE removing stage.
            restore_ro_parent(disk, &parent_abs, intent.parent_was_ro).await?;
            store.clear_intent(intent.id).await?;
            remove_stage_entry_best_effort(disk, &stage_abs, ctx.stage_dir).await;
            report.intents_cleared += 1;
            Ok(())
        }
        Ok(_) => {
            // Different inode at `stage_abs`: our staged file already left
            // `stage_abs`; reconcile from `target_abs`.
            recover_create_stage_gone(
                disk,
                clock,
                store,
                ctx,
                &intent,
                &parent_abs,
                &target_abs,
                op_start,
                report,
            )
            .await
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            recover_create_stage_gone(
                disk,
                clock,
                store,
                ctx,
                &intent,
                &parent_abs,
                &target_abs,
                op_start,
                report,
            )
            .await
        }
        Err(e) => Err(SwapError::Io(e)),
    }
}

#[allow(clippy::too_many_arguments)]
async fn recover_create_stage_gone<D: Disk, C: Clock>(
    disk: &D,
    clock: &C,
    store: &Store,
    ctx: &SwapContext<'_>,
    intent: &Intent,
    parent_abs: &Path,
    target_abs: &Path,
    op_start: std::time::SystemTime,
    report: &mut RecoveryReport,
) -> Result<(), SwapError> {
    sync_dir_if_exists(disk, parent_abs).await?;
    sync_dir_if_exists(disk, ctx.stage_dir).await?;

    let target_meta_opt =
        entry_meta_with_exact_spelling(disk, ctx.root, &intent.path, ctx.fs_behavior).await?;
    let target_row = match (&target_meta_opt, intent.new_entry.as_ref()) {
        (Some(_), Some(new_e)) => {
            inspect_target_row(disk, clock, target_abs, &intent.path, new_e, op_start).await?
        }
        _ => None,
    };
    let confirmed_applied = target_meta_opt
        .as_ref()
        .is_some_and(|tm| tm.inode == intent.stage_inode)
        || target_row.is_some();

    restore_ro_parent(disk, parent_abs, intent.parent_was_ro).await?;
    if confirmed_applied {
        complete_upsert_intent(
            store,
            intent.id,
            &intent.path,
            intent.new_entry.as_ref(),
            intent.agreed_stamp.is_some(),
            ctx.accepted_keep_last,
            target_row,
            None,
        )
        .await?;
        report.intents_completed += 1;
    } else {
        store.clear_intent(intent.id).await?;
        report.intents_cleared += 1;
    }
    Ok(())
}

async fn recover_delete<D: Disk, C: Clock>(
    disk: &D,
    clock: &C,
    store: &Store,
    ctx: &SwapContext<'_>,
    intent: Intent,
    report: &mut RecoveryReport,
) -> Result<(), SwapError> {
    let parent_abs = parent_of_target(ctx.root, &intent.path);
    let target_abs = join_rel_to_root(ctx.root, &intent.path);
    let trash_parent = trash_parent_for(ctx.trash_dir, &intent.path);

    // Empty `stage_path` indicates a `DeleteDir` intent.
    if intent.stage_path.is_empty() {
        match disk.lstat(&target_abs).await {
            Ok(_) => {
                restore_ro_parent(disk, &parent_abs, intent.parent_was_ro).await?;
                store.clear_intent(intent.id).await?;
                report.intents_cleared += 1;
                return Ok(());
            }
            Err(e) if is_special_file_error(&e) => {
                restore_ro_parent(disk, &parent_abs, intent.parent_was_ro).await?;
                store.clear_intent(intent.id).await?;
                report.intents_cleared += 1;
                return Ok(());
            }
            Err(e)
                if matches!(
                    e.kind(),
                    io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
                ) =>
            {
                sync_dir_if_exists(disk, &parent_abs).await?;
                restore_ro_parent(disk, &parent_abs, intent.parent_was_ro).await?;
                complete_delete_intent(
                    store,
                    intent.id,
                    &intent.path,
                    intent.agreed_stamp.is_some(),
                    ctx.accepted_keep_last,
                )
                .await?;
                report.intents_completed += 1;
                return Ok(());
            }
            Err(e) => return Err(SwapError::Io(e)),
        }
    }

    let stage_abs = ctx.stage_dir.join(&intent.stage_path);
    let stage_inode_opt = match disk.lstat(&stage_abs).await {
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            // Stage is absent: either rename never happened (or was put back),
            // or delete already trashed `stage_abs`.
            return match disk.lstat(&target_abs).await {
                Ok(_) => {
                    // Target exists on disk (untouched or put back): clear
                    // cleanly without reading/hashing it.
                    restore_ro_parent(disk, &parent_abs, intent.parent_was_ro).await?;
                    store.clear_intent(intent.id).await?;
                    report.intents_cleared += 1;
                    Ok(())
                }
                Err(e) if is_special_file_error(&e) => {
                    restore_ro_parent(disk, &parent_abs, intent.parent_was_ro).await?;
                    store.clear_intent(intent.id).await?;
                    report.intents_cleared += 1;
                    Ok(())
                }
                Err(e)
                    if matches!(
                        e.kind(),
                        io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
                    ) =>
                {
                    sync_dir_if_exists(disk, &parent_abs).await?;
                    sync_dir_if_exists(disk, &trash_parent).await?;
                    sync_dir_if_exists(disk, ctx.stage_dir).await?;
                    restore_ro_parent(disk, &parent_abs, intent.parent_was_ro).await?;
                    complete_delete_intent(
                        store,
                        intent.id,
                        &intent.path,
                        intent.agreed_stamp.is_some(),
                        ctx.accepted_keep_last,
                    )
                    .await?;
                    report.intents_completed += 1;
                    Ok(())
                }
                Err(e) => Err(SwapError::Io(e)),
            };
        }
        Ok(sm) => Some(sm.inode),
        Err(e) if is_special_file_error(&e) => None,
        Err(e) => return Err(SwapError::Io(e)),
    };

    // Check whether `lose_unsynced` power loss between
    // `sync_dir(stage_dir)` and `sync_dir(parent_abs)` left BOTH
    // `stage_abs` and `target_abs` pointing to the same inode!
    if let Ok(tm) = disk.lstat(&target_abs).await
        && stage_inode_opt == Some(tm.inode)
    {
        restore_ro_parent(disk, &parent_abs, intent.parent_was_ro).await?;
        store.clear_intent(intent.id).await?;
        unlink_shared_stage_link(disk, &stage_abs, ctx.stage_dir).await?;
        report.intents_cleared += 1;
        return Ok(());
    }

    // Stage holds the moved target: sync both dirs first.
    disk.sync_dir(ctx.stage_dir).await?;
    sync_dir_if_exists(disk, &parent_abs).await?;
    let mut lifted_in_recovery = false;

    match classify_stage_entry(disk, &stage_abs).await? {
        StageEntry::Dir(_) | StageEntry::Unreadable => {
            lifted_in_recovery |= ensure_parent_writable(disk, &parent_abs).await?;
            let _ = put_back_deleted_entry(
                disk,
                clock,
                ctx,
                &intent.path,
                &parent_abs,
                &target_abs,
                &stage_abs,
                None,
            )
            .await?;
            restore_ro_parent(
                disk,
                &parent_abs,
                intent.parent_was_ro || lifted_in_recovery,
            )
            .await?;
            store.clear_intent(intent.id).await?;
            report.intents_cleared += 1;
        }
        StageEntry::Readable(_, actual_kind) if intent.expected.as_ref() == Some(&actual_kind) => {
            move_to_trash(disk, &stage_abs, &intent.path, ctx.trash_dir, clock.now()).await?;
            restore_ro_parent(disk, &parent_abs, intent.parent_was_ro).await?;
            complete_delete_intent(
                store,
                intent.id,
                &intent.path,
                intent.agreed_stamp.is_some(),
                ctx.accepted_keep_last,
            )
            .await?;
            report.intents_completed += 1;
        }
        StageEntry::Readable(_, actual_kind) => {
            lifted_in_recovery |= ensure_parent_writable(disk, &parent_abs).await?;
            let _ = put_back_deleted_entry(
                disk,
                clock,
                ctx,
                &intent.path,
                &parent_abs,
                &target_abs,
                &stage_abs,
                Some(&actual_kind),
            )
            .await?;
            restore_ro_parent(
                disk,
                &parent_abs,
                intent.parent_was_ro || lifted_in_recovery,
            )
            .await?;
            store.clear_intent(intent.id).await?;
            report.intents_cleared += 1;
        }
    }
    Ok(())
}

async fn recover_rename<D: Disk>(
    disk: &D,
    store: &Store,
    ctx: &SwapContext<'_>,
    intent: Intent,
    report: &mut RecoveryReport,
) -> Result<(), SwapError> {
    let from = &intent.path;
    let to = intent.to_path.as_ref().ok_or_else(|| {
        SwapError::InvalidArgument(format!("rename intent {} missing to_path", intent.id))
    })?;
    let parent_abs = parent_of_target(ctx.root, from);

    // 1. Check `to` FIRST: if `to` exists with exact spelling AND matches
    //    `stage_inode`, the rename DID happen (even on Linux if a brand-new
    //    file with a different inode was later created at `from`!).
    if let Some(tm) = entry_meta_with_exact_spelling(disk, ctx.root, to, ctx.fs_behavior).await?
        && tm.inode == intent.stage_inode
    {
        sync_dir_if_exists(disk, &parent_abs).await?;
        restore_ro_parent(disk, &parent_abs, intent.parent_was_ro).await?;
        store
            .complete_rename_intent(intent.id, ctx.accepted_keep_last)
            .await?;
        report.intents_completed += 1;
        return Ok(());
    }

    // 2. Otherwise (rename did not happen, or target vanished/unrelated inode):
    //    restore RO parent and clear cleanly.
    restore_ro_parent(disk, &parent_abs, intent.parent_was_ro).await?;
    store.clear_intent(intent.id).await?;
    report.intents_cleared += 1;
    Ok(())
}

/// Returns `Ok(Some(meta))` if `rel` exists on disk with exact spelling (NFC
/// normalized when `!beh.normalization_sensitive`), `Ok(None)` if missing or
/// spelling differs, and propagates real I/O errors.
async fn entry_meta_with_exact_spelling<D: Disk>(
    disk: &D,
    root: &Path,
    rel: &NfcPath,
    beh: crate::FsBehavior,
) -> Result<Option<Meta>, SwapError> {
    let abs = join_rel_to_root(root, rel);
    let meta = match disk.lstat(&abs).await {
        Ok(m) => m,
        Err(e)
            if matches!(
                e.kind(),
                io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
            ) || is_symlink_error(&e)
                || is_special_file_error(&e) =>
        {
            return Ok(None);
        }
        Err(e) => return Err(SwapError::Io(e)),
    };
    match check_exact_spelling(disk, root, rel, beh, true).await? {
        Ok(_) => Ok(Some(meta)),
        Err(_) => Ok(None),
    }
}

/// Lifts a read-only parent directory if needed; returns `Ok(true)` if we
/// lifted it here (so the caller restores it even if `intent.parent_was_ro` was
/// originally `false`).
async fn ensure_parent_writable<D: Disk>(disk: &D, parent_abs: &Path) -> Result<bool, SwapError> {
    match disk.lstat(parent_abs).await {
        Ok(m) if m.file_type == FileType::Dir && !m.owner_writable => {
            disk.set_writable(parent_abs, true).await?;
            Ok(true)
        }
        Ok(_) => Ok(false),
        Err(e)
            if matches!(
                e.kind(),
                io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
            ) || is_symlink_error(&e)
                || is_special_file_error(&e) =>
        {
            Ok(false)
        }
        Err(e) => Err(SwapError::Io(e)),
    }
}

async fn sync_dir_if_exists<D: Disk>(disk: &D, dir: &Path) -> Result<(), SwapError> {
    match disk.lstat(dir).await {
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
    match disk.sync_dir(dir).await {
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

async fn sweep_stage_orphans<D: Disk>(disk: &D, stage_dir: &Path) -> Result<usize, SwapError> {
    let entries = match disk.read_dir(stage_dir).await {
        Ok(e) => e,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(0),
        Err(e) => return Err(SwapError::Io(e)),
    };

    let mut removed = 0usize;
    for entry in entries {
        let child = stage_dir.join(&entry.name);
        match entry.file_type {
            // Never call `set_writable` on symlinks (POSIX refuses with ELOOP).
            FileType::Symlink | FileType::File => match disk.remove_file(&child).await {
                Ok(()) => removed += 1,
                Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                Err(e) => return Err(SwapError::Io(e)),
            },
            FileType::Dir => {
                remove_dir_recursive_no_symlink(disk, &child).await?;
                removed += 1;
            }
        }
    }
    if removed > 0 {
        disk.sync_dir(stage_dir).await?;
    }
    Ok(removed)
}
