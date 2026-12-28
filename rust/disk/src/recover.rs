//! Startup recovery: settle the pending intents, then empty the stage.

use std::io;

use attnsync_clock::Clock;
use attnsync_store::{NfcPath, Store};

use crate::scan::check_folder_health;
use crate::settle::{Change, Env};
use crate::swap::{SwapContext, SwapError};
use crate::{Disk, FileType};

/// Summary of startup recovery work performed by [`recover_intents`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RecoveryReport {
    pub intents_completed: usize,
    pub intents_cleared: usize,
    pub orphans_removed: usize,
}

/// Settles the intents that a failed apply left behind. The folder calls it before
/// its next scan or apply. It leaves the rest of the stage alone, because
/// downloads may be staging there.
pub async fn settle_pending<D: Disk, C: Clock>(
    disk: &D,
    clock: &C,
    store: &Store,
    ctx: &SwapContext<'_>,
) -> Result<RecoveryReport, SwapError> {
    check_folder_health(disk, ctx.root, ctx.marker_abs).await?;
    let env = Env {
        disk,
        clock,
        store,
        ctx,
    };
    let mut report = RecoveryReport::default();
    let intents = store.list_intents().await?;
    env.drop_second_names(&intents).await?;
    for intent in intents {
        if env.settle(&intent, Change::Unknown).await?.completed {
            report.intents_completed += 1;
        } else {
            report.intents_cleared += 1;
        }
    }
    Ok(report)
}

/// [`settle_pending`], then moves what is left in the stage to the trash. Runs
/// once when a folder opens, before anything stages, scans or applies.
/// Running it again finds nothing.
pub async fn recover_intents<D: Disk, C: Clock>(
    disk: &D,
    clock: &C,
    store: &Store,
    ctx: &SwapContext<'_>,
) -> Result<RecoveryReport, SwapError> {
    let mut report = settle_pending(disk, clock, store, ctx).await?;
    let env = Env {
        disk,
        clock,
        store,
        ctx,
    };
    let entries = match disk.read_dir(ctx.stage_dir).await {
        Ok(e) => e,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(report),
        Err(e) => return Err(SwapError::Io(e)),
    };
    for (idx, entry) in entries.into_iter().enumerate() {
        let orphan_abs = ctx.stage_dir.join(&entry.name);
        if entry.file_type == FileType::Dir {
            match disk.remove_empty_dir(&orphan_abs).await {
                Ok(()) => {
                    report.orphans_removed += 1;
                    continue;
                }
                Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
                Err(e) if e.kind() == io::ErrorKind::DirectoryNotEmpty => {}
                Err(e) => return Err(SwapError::Io(e)),
            }
        }
        let orphan_rel = orphan_trash_rel(&entry.name.to_string_lossy(), idx);
        env.trash(&orphan_abs, &orphan_rel).await?;
        report.orphans_removed += 1;
    }

    // Always sync `stage_dir` after the sweep so an empty stage left by a
    // prior warm-cache crash before `sync_dir` cannot resurrect on power loss.
    disk.sync_dir(ctx.stage_dir).await?;

    Ok(report)
}

fn orphan_trash_rel(raw_name: &str, idx: usize) -> NfcPath {
    let clean: String = raw_name
        .chars()
        .filter(|c| *c != '/' && *c != '\0')
        .take(64)
        .collect();
    let candidate = if clean.is_empty() || clean == "." || clean == ".." {
        format!("orphan-stage-{idx}")
    } else {
        format!("orphan-stage-{clean}")
    };
    NfcPath::parse(&candidate)
        .unwrap_or_else(|_| NfcPath::parse(format!("orphan-stage-{idx}")).expect("valid NfcPath"))
}
