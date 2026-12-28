//! A folder while it is open: the only way to its disk and its table, and the newest
//! state of the table that anybody here has read.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, SystemTime};

use attnsync_clock::{Clock, Instant};
use attnsync_disk::{Disk, FolderError, FolderStatus, LocalFolder, Meta, StageWriter};
use attnsync_kernel::{Hash, Kind, RelPath};
use attnsync_store::{AgreedRow, FolderMeta, PathRow};
use tokio::sync::watch;

use crate::convert::{kind_of, rel_path};

/// After a look at the whole table that took a time t, the next one starts no
/// sooner than this many t later. A program that writes to a file all day then
/// costs at most a fifth of a core, and a single save waits for nothing.
const REST: u32 = 4;

/// Lets work that costs time run only so often.
#[derive(Debug)]
pub struct Rest {
    until: Instant,
}

impl Rest {
    pub fn new<C: Clock>(clock: &C) -> Self {
        Self {
            until: clock.instant(),
        }
    }

    pub fn until(&self) -> Instant {
        self.until
    }

    /// The work that began at `began` is done.
    pub fn after<C: Clock>(&mut self, clock: &C, began: Instant) {
        let now = clock.instant();
        self.until = now + (now - began) * REST;
    }
}

/// One state of a folder's table.
#[derive(Debug)]
pub struct View {
    pub meta: FolderMeta,
    pub rows: BTreeMap<RelPath, Row>,
    /// One file for each content. Made when somebody first asks: most states of a folder
    /// are never asked.
    by_hash: OnceLock<BTreeMap<Hash, RelPath>>,
}

impl View {
    fn new(meta: FolderMeta, rows: BTreeMap<RelPath, Row>) -> Self {
        Self {
            meta,
            rows,
            by_hash: OnceLock::new(),
        }
    }

    /// A file that holds this content.
    fn file_with(&self, hash: &Hash) -> Option<&RelPath> {
        let by_hash = self.by_hash.get_or_init(|| {
            let hash_of = |(path, row): (&RelPath, &Row)| match &row.kind {
                Kind::File { hash, .. } => Some((*hash, path.clone())),
                _ => None,
            };
            self.rows.iter().filter_map(hash_of).collect()
        });
        by_hash.get(hash)
    }
}

#[derive(Debug)]
pub struct Row {
    pub kind: Kind,
    pub size: u64,
    pub mtime: SystemTime,
    ctime: SystemTime,
    inode: u64,
    device: u64,
    pub is_conflict: bool,
    /// For a conflict copy: what it is a copy of, if that is known.
    pub original: Option<RelPath>,
}

impl Row {
    fn new(row: &PathRow) -> Self {
        Self {
            kind: kind_of(&row.kind),
            size: row.size,
            mtime: row.mtime,
            ctime: row.ctime,
            inode: row.inode,
            device: row.device,
            is_conflict: row.is_conflict,
            original: row.original.as_ref().map(rel_path),
        }
    }

    /// Whether the file is still the one that the table describes.
    pub fn is_of(&self, meta: &Meta) -> bool {
        (self.size, self.mtime, self.ctime) == (meta.len, meta.mtime, meta.ctime)
            && (self.inode, self.device) == (meta.inode, meta.device)
    }
}

/// A file that has arrived in part.
pub struct Partial<D: Disk> {
    pub writer: StageWriter<D>,
    pub next_piece: u32,
}

/// Which peer it comes from, its path there, and its content.
pub type PartialKey = (String, RelPath, Hash);

pub struct Open<D: Disk, C: Clock> {
    pub disk: D,
    pub clock: C,
    pub folder: LocalFolder<D, C>,
    view: watch::Sender<Arc<View>>,
    looks: tokio::sync::Mutex<Rest>,
    /// A file for each content that has come since the view was read.
    arrived: Mutex<BTreeMap<Hash, RelPath>>,
    /// Transfers whose connection has ended. The next one goes on with them.
    partials: Mutex<BTreeMap<PartialKey, Partial<D>>>,
}

impl<D: Disk, C: Clock> Open<D, C> {
    pub async fn new(disk: D, clock: C, folder: LocalFolder<D, C>) -> Result<Self, FolderError> {
        let (_, view, _) = look(&folder).await?;
        Ok(Self {
            disk,
            folder,
            view: watch::Sender::new(Arc::new(view)),
            looks: tokio::sync::Mutex::new(Rest::new(&clock)),
            arrived: Mutex::default(),
            partials: Mutex::default(),
            clock,
        })
    }

    pub fn view(&self) -> Arc<View> {
        self.view.borrow().clone()
    }

    pub fn views(&self) -> watch::Receiver<Arc<View>> {
        self.view.subscribe()
    }

    /// Reads the table. It waits behind every apply that has begun, also for a
    /// connection that is gone.
    /// Also says when the read began, for the [`Rest`] after it.
    pub async fn look(&self) -> Result<(Instant, Arc<View>, Vec<AgreedRow>), FolderError> {
        let (began, view, agreed) = look(&self.folder).await?;
        let view = Arc::new(view);
        self.view.send_if_modified(|newest| {
            // Two callers may get their answers in the other order.
            let newer = view.meta.counter >= newest.meta.counter;
            if newer {
                *newest = view.clone();
                // One that came while the table was read may be lost here. It is fetched again
                // if another file has its content.
                self.arrived.lock().expect("arrived lock").clear();
            }
            newer
        });
        Ok((began, view, agreed))
    }

    pub fn note_arrived(&self, hash: Hash, path: RelPath) {
        let mut arrived = self.arrived.lock().expect("arrived lock");
        arrived.insert(hash, path);
    }

    /// A file here that had this content a moment ago.
    pub fn file_with(&self, hash: &Hash) -> Option<RelPath> {
        let view = self.view();
        let in_view = view.file_with(hash).cloned();
        in_view.or_else(|| {
            self.arrived
                .lock()
                .expect("arrived lock")
                .get(hash)
                .cloned()
        })
    }

    /// Waits until the newest view is at `counter` or later. Many who wait share
    /// one look.
    pub async fn reach(&self, counter: u64) -> Result<(), FolderError> {
        let reached = || self.view.borrow().meta.counter >= counter;
        if reached() {
            return Ok(());
        }
        let mut rest = self.looks.lock().await;
        if !reached() {
            self.look_rested(&mut rest).await?;
        }
        Ok(())
    }

    /// A view that holds all that the folder has reported. An outpost that is not connected
    /// compares nothing, so nobody else looks at the table then.
    pub async fn newest(&self) -> Result<Arc<View>, FolderError> {
        let counter = match &*self.folder.status().borrow() {
            FolderStatus::Running { counter, .. } => *counter,
            FolderStatus::Stopped { .. } => 0,
        };
        self.reach(counter).await?;
        Ok(self.view())
    }

    /// A view that holds all that was in the table before the call.
    pub async fn look_again(&self) -> Result<Arc<View>, FolderError> {
        let mut rest = self.looks.lock().await;
        self.look_rested(&mut rest).await
    }

    async fn look_rested(&self, rest: &mut Rest) -> Result<Arc<View>, FolderError> {
        self.clock.sleep_until(rest.until()).await;
        let (began, view, _) = self.look().await?;
        rest.after(&self.clock, began);
        Ok(view)
    }

    pub fn take_partial(&self, key: &PartialKey) -> Option<Partial<D>> {
        self.partials.lock().expect("partials lock").remove(key)
    }

    pub fn keep_partial(&self, key: PartialKey, partial: Partial<D>) {
        self.partials
            .lock()
            .expect("partials lock")
            .insert(key, partial);
    }

    pub fn retain_partials(&self, wanted: impl Fn(&PartialKey) -> bool) {
        self.partials
            .lock()
            .expect("partials lock")
            .retain(|key, _| wanted(key));
    }

    /// Waits until the folder has stopped, and says why.
    pub async fn stopped(&self) -> String {
        let mut status = self.folder.status();
        let stopped = status
            .wait_for(|s| matches!(s, FolderStatus::Stopped { .. }))
            .await;
        match stopped.as_deref() {
            Ok(FolderStatus::Stopped { reason }) => reason.clone(),
            _ => "its task ended".into(),
        }
    }
}

async fn look<D: Disk, C: Clock>(
    folder: &LocalFolder<D, C>,
) -> Result<(Instant, View, Vec<AgreedRow>), FolderError> {
    let (began, meta, rows, agreed) = folder.timed_snapshot().await?;
    let rows = rows
        .iter()
        .map(|row| (rel_path(&row.path), Row::new(row)))
        .collect();
    Ok((began, View::new(meta, rows), agreed))
}

/// How long a thing that failed waits before it is tried again.
#[derive(Clone, Copy, Debug)]
pub struct Backoff(Duration);

impl Backoff {
    const FIRST: Duration = Duration::from_secs(1);
    pub const LONGEST: Duration = Duration::from_secs(60);

    pub fn new() -> Self {
        Self(Self::FIRST)
    }

    /// The wait after this failure. The next one is twice as long.
    pub fn next(&mut self) -> Duration {
        let wait = self.0;
        self.0 = (wait * 2).min(Self::LONGEST);
        wait
    }
}
