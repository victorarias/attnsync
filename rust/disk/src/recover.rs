//! Idempotent crash recovery for in-flight swap intents and orphaned
//! `.attn/stage/` entries.
//!
//! Runs on every folder startup **before** the initial scan (and before any
//! `switch_agreed_term` or `apply_scan_batch`). Calling [`recover_intents`]
//! multiple times or crashing at any point during recovery is safe and
//! converges to a consistent disk and database state with zero data loss.

use std::io;
use std::path::Path;

use attnsync_clock::Clock;
use attnsync_store::{AgreedRow, Intent, IntentCompletion, IntentOp, NfcPath, Store};

use crate::scan::join_rel_to_root;
use crate::swap::{
    SwapContext, SwapError, check_exact_spelling, inspect_target_row, parent_of_target,
    place_conflict_copy, put_back_deleted_entry, read_entry_kind, remove_dir_recursive_no_symlink,
    remove_stage_entry_best_effort, restore_ro_parent, swap_back_unexpected_dir,
};
use crate::trash::move_to_trash;
use crate::{Disk, FileType};

/// Summary of work performed during startup recovery.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RecoveryReport {
    pub intents_completed: usize,
    pub intents_cleared: usize,
    pub orphans_removed: usize,
}

/// Resolves every pending row in `intents` (`ORDER BY id ASC`) and then sweeps
/// any unreferenced orphan files/symlinks/dirs left inside `ctx.stage_dir`.
pub async fn recover_intents<D: Disk, C: Clock>(
    disk: &D,
    clock: &C,
    store: &Store,
    ctx: &SwapContext<'_>,
) -> Result<RecoveryReport, SwapError> {
    let mut report = RecoveryReport::default();
    let intents = store.list_intents().await?;

    for intent in intents {
        match intent.op {
            IntentOp::Replace => {
                recover_replace(disk, clock, store, ctx, intent, &mut report).await?
            }
            IntentOp::Create => {
                recover_create(disk, clock, store, ctx, intent, &mut report).await?
            }
            IntentOp::Delete => {
                recover_delete(disk, clock, store, ctx, intent, &mut report).await?
            }
            IntentOp::Rename => recover_rename(disk, store, ctx, intent, &mut report).await?,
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
    let op_start = clock.now();

    match disk.lstat(&stage_abs).await {
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            // Stage is gone: either the swap succeeded + stage was disposed
            // (normal crash before `complete_intent`), OR a prior recovery
            // restored `stage -> target` after a `lose_unsynced` power loss and
            // crashed before `clear_intent`. Check `target_abs` to distinguish.
            sync_dir_if_exists(disk, &parent_abs).await?;
            let target_actual = match disk.lstat(&target_abs).await {
                Ok(tm) => Some((tm.clone(), read_entry_kind(disk, &target_abs, &tm).await?)),
                Err(e)
                    if matches!(
                        e.kind(),
                        io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
                    ) =>
                {
                    None
                }
                Err(e) => return Err(SwapError::Io(e)),
            };

            let was_reverted_to_expected =
                match (&target_actual, &intent.expected, &intent.new_entry) {
                    (Some((_, actual)), Some(exp), Some(new_e))
                        if exp != new_e && actual == exp =>
                    {
                        true
                    }
                    (None, _, _) => true,
                    _ => false,
                };

            restore_ro_parent(disk, &parent_abs, intent.parent_was_ro).await?;
            if was_reverted_to_expected {
                store.clear_intent(intent.id).await?;
                report.intents_cleared += 1;
            } else {
                let target_row = match (&target_actual, &intent.new_entry) {
                    (Some((tm, actual)), Some(new_e)) if actual == new_e => {
                        Some(crate::swap::build_path_row(
                            &intent.path,
                            actual.clone(),
                            tm,
                            op_start,
                            clock.now(),
                        ))
                    }
                    _ => None,
                };
                complete_with_intent(store, ctx, &intent, target_row, None).await?;
                report.intents_completed += 1;
            }
            Ok(())
        }
        Ok(sm) if sm.inode == intent.stage_inode => {
            // Swap did NOT happen: stage still holds our own staged entry.
            // Always `clear_intent` BEFORE unlinking stage (eliminates double-
            // crash inversion).
            restore_ro_parent(disk, &parent_abs, intent.parent_was_ro).await?;
            store.clear_intent(intent.id).await?;
            remove_stage_entry_best_effort(disk, &stage_abs, ctx.stage_dir).await;
            report.intents_cleared += 1;
            Ok(())
        }
        Ok(sm) => {
            // Swap DID happen (`sm.inode != intent.stage_inode`): `stage_abs`
            // holds the old target. Check `target_abs` FIRST!
            match disk.lstat(&target_abs).await {
                Err(e) if e.kind() == io::ErrorKind::NotFound => {
                    // Power loss (`lose_unsynced = true`) after `sync_dir(stage_dir)`
                    // before `sync_dir(parent_abs)`: restore old target back to
                    // `target_abs` so nothing is lost.
                    ensure_parent_writable(disk, &parent_abs).await?;
                    match disk.rename_noreplace(&stage_abs, &target_abs).await {
                        Ok(()) => {
                            disk.sync_dir(&parent_abs).await?;
                            disk.sync_dir(ctx.stage_dir).await?;
                            restore_ro_parent(disk, &parent_abs, intent.parent_was_ro).await?;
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
                            // Target reappeared concurrently; fall through to both-exist branch.
                        }
                        Err(e) => return Err(SwapError::Io(e)),
                    }
                }
                Ok(_) => {}
                Err(e) => return Err(SwapError::Io(e)),
            }

            // Both `stage_abs` and `target_abs` exist: make both directories
            // durable before disposing of `stage_abs`.
            disk.sync_dir(ctx.stage_dir).await?;
            disk.sync_dir(&parent_abs).await?;

            if sm.file_type == FileType::Dir {
                ensure_parent_writable(disk, &parent_abs).await?;
                swap_back_unexpected_dir(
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
                restore_ro_parent(disk, &parent_abs, intent.parent_was_ro).await?;
                store.clear_intent(intent.id).await?;
                report.intents_cleared += 1;
                return Ok(());
            }

            let displaced_kind = read_entry_kind(disk, &stage_abs, &sm).await?;
            let matches_expected_or_new = intent.expected.as_ref() == Some(&displaced_kind)
                || intent.new_entry.as_ref() == Some(&displaced_kind);

            let conflict_row = if matches_expected_or_new {
                move_to_trash(disk, &stage_abs, &intent.path, ctx.trash_dir, clock.now()).await?;
                None
            } else {
                ensure_parent_writable(disk, &parent_abs).await?;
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
            };

            let target_row = match intent.new_entry.as_ref() {
                Some(new_e) => {
                    inspect_target_row(disk, clock, &target_abs, &intent.path, new_e, op_start)
                        .await?
                }
                None => None,
            };

            restore_ro_parent(disk, &parent_abs, intent.parent_was_ro).await?;
            complete_with_intent(store, ctx, &intent, target_row, conflict_row).await?;
            report.intents_completed += 1;
            Ok(())
        }
        Err(e) => Err(SwapError::Io(e)),
    }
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
        Ok(_) => {
            // Create did NOT happen: clear intent BEFORE removing stage.
            restore_ro_parent(disk, &parent_abs, intent.parent_was_ro).await?;
            store.clear_intent(intent.id).await?;
            remove_stage_entry_best_effort(disk, &stage_abs, ctx.stage_dir).await;
            report.intents_cleared += 1;
            Ok(())
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            // Create happened (or `lose_unsynced` lost an unsynced stage before
            // rename): check `target_abs`.
            sync_dir_if_exists(disk, &parent_abs).await?;
            sync_dir_if_exists(disk, ctx.stage_dir).await?;

            let target_exists = match disk.lstat(&target_abs).await {
                Ok(_) => true,
                Err(e)
                    if matches!(
                        e.kind(),
                        io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
                    ) =>
                {
                    false
                }
                Err(e) => return Err(SwapError::Io(e)),
            };

            if !target_exists {
                // `lose_unsynced` lost the unsynced rename or user already
                // deleted it before rename became durable; clear cleanly so
                // next sync retries if still needed.
                restore_ro_parent(disk, &parent_abs, intent.parent_was_ro).await?;
                store.clear_intent(intent.id).await?;
                report.intents_cleared += 1;
                return Ok(());
            }

            let target_row = match intent.new_entry.as_ref() {
                Some(new_e) => {
                    inspect_target_row(disk, clock, &target_abs, &intent.path, new_e, op_start)
                        .await?
                }
                None => None,
            };
            restore_ro_parent(disk, &parent_abs, intent.parent_was_ro).await?;
            complete_with_intent(store, ctx, &intent, target_row, None).await?;
            report.intents_completed += 1;
            Ok(())
        }
        Err(e) => Err(SwapError::Io(e)),
    }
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

    // Empty `stage_path` indicates a `DeleteDir` intent.
    if intent.stage_path.is_empty() {
        match disk.lstat(&target_abs).await {
            Ok(_) => {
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
                complete_delete_intent(store, ctx, &intent).await?;
                report.intents_completed += 1;
                return Ok(());
            }
            Err(e) => return Err(SwapError::Io(e)),
        }
    }

    let stage_abs = ctx.stage_dir.join(&intent.stage_path);
    match disk.lstat(&stage_abs).await {
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            // Stage is absent: either rename never happened (or was put back),
            // or delete already trashed `stage_abs`.
            match disk.lstat(&target_abs).await {
                Ok(tm) => {
                    let actual = read_entry_kind(disk, &target_abs, &tm).await?;
                    restore_ro_parent(disk, &parent_abs, intent.parent_was_ro).await?;
                    if intent.expected.as_ref() == Some(&actual) {
                        // Target is still untouched -> delete did NOT happen.
                        store.clear_intent(intent.id).await?;
                        report.intents_cleared += 1;
                    } else {
                        // Target was replaced by different content: do NOT
                        // falsely claim delete succeeded if it might have been
                        // a put-back of changed content! Clear intent so the
                        // initial scan indexes the live file cleanly.
                        store.clear_intent(intent.id).await?;
                        report.intents_cleared += 1;
                    }
                    Ok(())
                }
                Err(e)
                    if matches!(
                        e.kind(),
                        io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
                    ) =>
                {
                    sync_dir_if_exists(disk, &parent_abs).await?;
                    restore_ro_parent(disk, &parent_abs, intent.parent_was_ro).await?;
                    complete_delete_intent(store, ctx, &intent).await?;
                    report.intents_completed += 1;
                    Ok(())
                }
                Err(e) => Err(SwapError::Io(e)),
            }
        }
        Ok(sm) => {
            // Stage holds the moved target: sync both dirs first.
            disk.sync_dir(ctx.stage_dir).await?;
            sync_dir_if_exists(disk, &parent_abs).await?;

            if sm.file_type == FileType::Dir {
                ensure_parent_writable(disk, &parent_abs).await?;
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
                restore_ro_parent(disk, &parent_abs, intent.parent_was_ro).await?;
                store.clear_intent(intent.id).await?;
                report.intents_cleared += 1;
                return Ok(());
            }

            let actual_kind = read_entry_kind(disk, &stage_abs, &sm).await?;
            if intent.expected.as_ref() == Some(&actual_kind) {
                move_to_trash(disk, &stage_abs, &intent.path, ctx.trash_dir, clock.now()).await?;
                restore_ro_parent(disk, &parent_abs, intent.parent_was_ro).await?;
                complete_delete_intent(store, ctx, &intent).await?;
                report.intents_completed += 1;
            } else {
                ensure_parent_writable(disk, &parent_abs).await?;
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
                restore_ro_parent(disk, &parent_abs, intent.parent_was_ro).await?;
                store.clear_intent(intent.id).await?;
                report.intents_cleared += 1;
            }
            Ok(())
        }
        Err(e) => Err(SwapError::Io(e)),
    }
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

    // 1. If `from` still exists with exact spelling -> rename did NOT happen.
    if entry_exists_with_exact_spelling(disk, ctx.root, from, ctx.fs_behavior).await? {
        restore_ro_parent(disk, &parent_abs, intent.parent_was_ro).await?;
        store.clear_intent(intent.id).await?;
        report.intents_cleared += 1;
        return Ok(());
    }

    // 2. Else if `to` exists with exact spelling AND matches `stage_inode` ->
    //    rename DID happen.
    let to_abs = join_rel_to_root(ctx.root, to);
    if entry_exists_with_exact_spelling(disk, ctx.root, to, ctx.fs_behavior).await?
        && let Ok(tm) = disk.lstat(&to_abs).await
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

    // 3. Neither exists (or `to` is an unrelated inode) -> clear cleanly.
    restore_ro_parent(disk, &parent_abs, intent.parent_was_ro).await?;
    store.clear_intent(intent.id).await?;
    report.intents_cleared += 1;
    Ok(())
}

async fn entry_exists_with_exact_spelling<D: Disk>(
    disk: &D,
    root: &Path,
    rel: &NfcPath,
    beh: crate::FsBehavior,
) -> Result<bool, SwapError> {
    let abs = join_rel_to_root(root, rel);
    match disk.lstat(&abs).await {
        Ok(_) => {}
        Err(e)
            if matches!(
                e.kind(),
                io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
            ) =>
        {
            return Ok(false);
        }
        Err(e) => return Err(SwapError::Io(e)),
    }
    match check_exact_spelling(disk, root, rel, beh, true).await? {
        Ok(_) => Ok(true),
        Err(_) => Ok(false),
    }
}

async fn complete_with_intent(
    store: &Store,
    ctx: &SwapContext<'_>,
    intent: &Intent,
    target_row: Option<attnsync_store::PathRow>,
    conflict_row: Option<attnsync_store::PathRow>,
) -> Result<(), SwapError> {
    let mut path_upserts = Vec::with_capacity(2);
    if let Some(tr) = target_row {
        path_upserts.push(tr);
    }
    if let Some(cr) = conflict_row {
        path_upserts.push(cr);
    }
    let agreed_upserts = match (&intent.agreed_stamp, &intent.new_entry) {
        (Some(_), Some(kind)) => vec![AgreedRow {
            path: intent.path.clone(),
            kind: kind.clone(),
        }],
        _ => Vec::new(),
    };
    store
        .complete_intent(
            intent.id,
            IntentCompletion {
                path_upserts,
                path_deletes: Vec::new(),
                agreed_upserts,
                agreed_deletes: Vec::new(),
                accepted_keep_last: ctx.accepted_keep_last,
            },
        )
        .await?;
    Ok(())
}

async fn complete_delete_intent(
    store: &Store,
    ctx: &SwapContext<'_>,
    intent: &Intent,
) -> Result<(), SwapError> {
    let agreed_deletes = if intent.agreed_stamp.is_some() {
        vec![intent.path.clone()]
    } else {
        Vec::new()
    };
    store
        .complete_intent(
            intent.id,
            IntentCompletion {
                path_upserts: Vec::new(),
                path_deletes: vec![intent.path.clone()],
                agreed_upserts: Vec::new(),
                agreed_deletes,
                accepted_keep_last: ctx.accepted_keep_last,
            },
        )
        .await?;
    Ok(())
}

async fn ensure_parent_writable<D: Disk>(disk: &D, parent_abs: &Path) -> Result<(), SwapError> {
    match disk.lstat(parent_abs).await {
        Ok(m) if !m.owner_writable => {
            disk.set_writable(parent_abs, true).await?;
            Ok(())
        }
        Ok(_) => Ok(()),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(SwapError::Io(e)),
    }
}

async fn sync_dir_if_exists<D: Disk>(disk: &D, dir: &Path) -> Result<(), SwapError> {
    match disk.sync_dir(dir).await {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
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
