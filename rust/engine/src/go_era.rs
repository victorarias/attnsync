//! The first comparison after the Go engine. An outpost that was off meanwhile knows from the
//! Go index what it and the home both had (F5).

use std::collections::BTreeSet;
use std::path::Path;

use attnsync_changeover::{GoIndex, Unreadable, Was, read};
use attnsync_clock::Clock;
use attnsync_disk::{Disk, FolderError};
use attnsync_kernel::{Kind, RelPath};
use attnsync_store::{AgreedRow, Role, StoreError};
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

use crate::convert::{entry_kind, nfc_path, rel_path};
use crate::open::{Open, View};

pub enum Learned {
    /// This outpost has agreed with a home before.
    NotNeeded,
    Yes,
    /// Why the index could not be read.
    No(String),
}

/// Makes the first agreed list of this outpost, if it has none yet.
pub async fn learn<D: Disk, C: Clock>(
    open: &Open<D, C>,
    index: &GoIndex,
    term: String,
    scratch: &Path,
    tracker: &TaskTracker,
    ctx: &CancellationToken,
) -> Result<Learned, FolderError> {
    let view = open.view();
    if view.meta.role != Role::Outpost || !view.meta.agreed_term.is_empty() {
        return Ok(Learned::NotNeeded);
    }
    let both_had = match read(&open.disk, index, scratch, tracker, ctx).await {
        Ok(both_had) => both_had,
        Err(Unreadable::Cancelled) => return Err(StoreError::Cancelled.into()),
        Err(Unreadable::Because(why)) => return Ok(Learned::No(why)),
    };
    let mut agreed = BTreeSet::new();
    for was in &both_had {
        let path = rel_path(&was.path);
        if is_still_there(open, &view, was, &path, ctx).await {
            agreed.extend(std::iter::successors(path.parent(), RelPath::parent));
            agreed.insert(path);
        }
        if ctx.is_cancelled() {
            return Err(StoreError::Cancelled.into());
        }
    }
    let rows = agreed.iter().filter_map(|path| {
        let kind = entry_kind(&view.rows.get(path)?.kind);
        Some(nfc_path(path).map(|path| AgreedRow { path, kind }))
    });
    let rows: Result<_, _> = rows.collect();
    let rows = rows.map_err(StoreError::InvalidArgument)?;
    open.folder.begin_agreed(term, rows).await?;
    Ok(Learned::Yes)
}

/// Whether `view` has the file as it was then. If it cannot be read, nobody knows.
async fn is_still_there<D: Disk, C: Clock>(
    open: &Open<D, C>,
    view: &View,
    was: &Was,
    path: &RelPath,
    ctx: &CancellationToken,
) -> bool {
    let Some(Kind::File { hash, exec }) = view.rows.get(path).map(|row| &row.kind) else {
        return false;
    };
    if *exec != was.exec {
        return false;
    }
    let abs = open.folder.root().join(path.as_str());
    let Ok(mut file) = open.disk.open(&abs).await else {
        return false;
    };
    let same = was.hash_if_same(&mut file, ctx).await;
    matches!(same, Ok(Some(now)) if now == hash.0)
}
