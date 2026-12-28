//! The in-memory disk. Each machine has one [`Storage`]: a root filesystem
//! and, when asked, a second one mounted at another path (for a trash on
//! another filesystem). An engine reaches it through a [`MemDisk`] handle that
//! belongs to one life of that machine.
//!
//! The durability model, which the fault injection relies on:
//!
//! - Every call applies at once to what is on disk now.
//! - [`DiskFile::sync`] makes a file's content, executable bit and time
//!   durable. [`Disk::sync_dir`] makes one folder's names durable. Nothing else
//!   does. A `rename` or `swap` never loses the entry: a power loss before
//!   either folder is synced undoes both sides, and syncing the source folder
//!   makes both sides durable.
//! - Syncing only the destination folder of a `rename` between folders may
//!   leave a file under both names after a power loss, until the source folder
//!   is synced too. btrfs does that (measured with power cuts in a VM); ext4 and
//!   XFS make both sides durable. The seed picks one of the two each time.
//! - A crash ends the life: the call that crashes and every later call fail.
//!   With `lose_unsynced`, every change not yet durable is lost at that
//!   instant, all of it (no reordering: a loss never keeps a later change and
//!   drops an earlier one). A torn `write_at` keeps a prefix of its bytes,
//!   durable when the crash loses the rest.
//! - The workload's own writes, made through [`Storage`], are durable at once,
//!   as a person's editor saves them.
//! - `read_dir` returns entries in an order drawn from the seed.
//! - Every call first waits a latency drawn from the seed, so the workload's
//!   writes can land between two calls of the engine.
//! - Permission modelling covers owner read/write/search bits (`0o400`/`0o200`/
//!   `0o100`) and file executable bit (`0o100`), exercised via `set_writable`,
//!   `set_mode`, and `Storage::user_set_mode`; group/other/ACL/root semantics
//!   remain simplified.

use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsString;
use std::future::Future;
use std::io;
use std::path::{Component, Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, Weak};
use std::time::{Duration, SystemTime};

use attnsync_clock::{Clock, Instant};
use attnsync_disk::{
    DirEntry, Disk, DiskFile, FileType, FsBehavior, Meta, Space, Watch, WatchEvent,
    swap_unsupported_error, symlink_error,
};
use attnsync_store::{DbBackend, VfsAccess, VfsDisk, VfsFile};
use tokio::sync::Notify;
use unicode_normalization::UnicodeNormalization;

use crate::clock::{SimClock, now as sim_instant, sleep};
use crate::life::Life;
use crate::rng::{Fnv, Rng};

#[derive(Clone, Debug)]
pub struct StorageConfig {
    /// Names that differ only by case are the same name, as on macOS.
    pub case_insensitive: bool,
    /// Names that differ only by Unicode normalization (NFC vs NFD) are the
    /// same name, as on APFS.
    pub normalization_insensitive: bool,
    /// Whether `Disk::swap` (`RENAME_EXCHANGE` / `RENAME_SWAP`) is supported.
    /// When `false`, `swap` returns [`attnsync_disk::swap_unsupported_error`].
    pub swap_supported: bool,
    /// Mount a second filesystem at this path.
    pub second_fs: Option<PathBuf>,
    /// Bytes each filesystem holds.
    pub capacity: u64,
    /// The longest a call waits before it applies, in microseconds.
    pub max_latency_us: u64,
    /// Simulated OS kernel-queue delivery lag for watch events, in
    /// microseconds. When non-zero, newly emitted events sit in flight (and are
    /// invisible to `Watch::pending()`) until the lag elapses or
    /// `Watch::barrier()` flushes them.
    pub watch_lag_us: u64,
    /// Changes a watch holds before it reports an overflow.
    pub watch_capacity: usize,
    /// Recycle freed inode numbers immediately once unlinked, closed, and no
    /// longer referenced by durable directory entries (modeling ext4 inode reuse).
    pub reuse_inodes: bool,
}

impl Default for StorageConfig {
    fn default() -> Self {
        Self {
            case_insensitive: false,
            normalization_insensitive: false,
            swap_supported: true,
            second_fs: None,
            capacity: 1 << 30,
            max_latency_us: 2_000,
            watch_lag_us: 2_000,
            watch_capacity: 1_024,
            reuse_inodes: false,
        }
    }
}

/// A fault armed on a machine. It fires on the write that comes `after`
/// writes later (0 is the next one), counting only writes under `under` when
/// set. Writes are every call that changes the disk, syncs included.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Fault {
    pub after: u64,
    pub kind: FaultKind,
    pub under: Option<PathBuf>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FaultKind {
    /// The machine dies before the write applies.
    CrashBefore { lose_unsynced: bool },
    /// The write applies, and the machine dies before the call returns.
    CrashAfter { lose_unsynced: bool },
    /// A `write_at` keeps a prefix of its bytes, then the machine dies. Any
    /// other write is a crash after it.
    Torn { lose_unsynced: bool },
    /// The write fails with an I/O error and changes nothing. The engine lives.
    Fail,
}

/// How a machine's last life ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Death {
    pub lose_unsynced: bool,
}

/// What a folder holds, read by the simulation and never by the engine.
pub type Tree = BTreeMap<String, Item>;

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Item {
    File { content: Vec<u8>, exec: bool },
    Dir,
    Symlink(PathBuf),
}

impl Item {
    pub(crate) fn describe(&self) -> String {
        match self {
            Item::File { content, exec } => {
                // What a person writes says where and when in its first bytes.
                let start = &content[..content.len().min(40)];
                let (exec, text) = (
                    if *exec { "executable " } else { "" },
                    String::from_utf8_lossy(start),
                );
                match content.len() - start.len() {
                    0 => format!("{exec}{text:?}"),
                    more => format!("{exec}{text:?} and {more} bytes"),
                }
            }
            Item::Dir => "a folder".into(),
            Item::Symlink(t) => format!("a symlink to {}", t.display()),
        }
    }
}

/// A machine's disks, owned by the simulation.
#[derive(Clone)]
pub struct Storage {
    st: Arc<Mutex<State>>,
}

/// The engine's handle on its machine's disks, for one life.
#[derive(Clone)]
pub struct MemDisk {
    st: Arc<Mutex<State>>,
    life: Arc<Life>,
}

static NEXT_STORAGE_ID: AtomicU64 = AtomicU64::new(1);

struct State {
    id: u64,
    fss: Vec<Fs>,
    /// Mount points as path components, longest first.
    mounts: Vec<(Vec<String>, usize)>,
    clock: SimClock,
    rng: Rng,
    max_latency_us: u64,
    watch_lag_us: u64,
    swap_supported: bool,
    watch_capacity: usize,
    life: Arc<Life>,
    death: Option<Death>,
    fault: Option<Armed>,
    watches: Vec<Weak<WatchShared>>,
    refuse_watches: Option<String>,
    /// Told of every change, in the instant it happens.
    listener: Option<Arc<Notify>>,
    /// How often something changed in this folder, but not in the one inside it.
    counted: Option<(PathBuf, PathBuf)>,
    changes: u64,
    /// What the counted folder held when the power went.
    before_loss: Option<Tree>,
    /// Watches hear of nothing now.
    is_mute: bool,
    /// How long after a change its report comes, if a barrier can overtake it.
    late_report: Option<Duration>,
    trace: Fnv,
    /// How often a file or a folder was synced.
    syncs: u64,
    bytes_read: u64,
    fired: Fired,
    init_seq: u64,
}

/// Faults that fired on a machine.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Fired {
    pub crashes: u64,
    /// Crashes that lost every write not yet durable.
    pub losses: u64,
    pub torn: u64,
    pub failed_writes: u64,
    /// Of those, how many were the fsync of a file.
    pub failed_syncs: u64,
    /// Those of them that would have deleted a file.
    pub failed_deletes: u64,
}

struct Armed {
    fault: Fault,
    seen: u64,
}

#[derive(Clone)]
enum PendingAtomic {
    Rename {
        from_dir: u64,
        from_key: String,
        to_dir: u64,
        to_key: String,
        name: String,
        ino: u64,
    },
    Swap {
        a_dir: u64,
        a_key: String,
        a_name: String,
        a_new_ino: u64,
        b_dir: u64,
        b_key: String,
        b_name: String,
        b_new_ino: u64,
    },
}

impl PendingAtomic {
    fn dirs(&self) -> (u64, u64) {
        match self {
            PendingAtomic::Rename {
                from_dir, to_dir, ..
            } => (*from_dir, *to_dir),
            PendingAtomic::Swap { a_dir, b_dir, .. } => (*a_dir, *b_dir),
        }
    }
}

struct Fs {
    dev: u64,
    inodes: BTreeMap<u64, Inode>,
    next: u64,
    root: u64,
    capacity: u64,
    case_insensitive: bool,
    normalization_insensitive: bool,
    reuse_inodes: bool,
    free_inodes: Vec<u64>,
    pending_atomic: Vec<PendingAtomic>,
    /// Draws whether a rename keeps its old name when only its destination is
    /// synced.
    old_names: Rng,
}

#[derive(Clone)]
struct Inode {
    body: Body,
    attr: Attr,
    durable_attr: Attr,
    /// Number of live open file handles referencing this inode.
    open_count: usize,
    /// Per byte of a file: a failed fsync dropped its write, so no later
    /// fsync makes it durable until it is written again (Linux marks the
    /// pages clean when write-back fails).
    writeback_lost: Vec<bool>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct Attr {
    mode: u32,
    mtime: SystemTime,
    ctime: SystemTime,
}

impl Attr {
    fn exec(self) -> bool {
        (self.mode & 0o100) != 0
    }

    fn owner_searchable(self) -> bool {
        (self.mode & 0o100) != 0
    }

    fn owner_readable(self) -> bool {
        (self.mode & 0o400) != 0
    }

    fn owner_writable(self) -> bool {
        (self.mode & 0o200) != 0
    }
}

/// Folder entries by lookup key (the folded name on a case-insensitive
/// filesystem): the spelling on disk and the inode.
type Entries = BTreeMap<String, (String, u64)>;

#[derive(Clone)]
enum Body {
    File { data: Vec<u8>, durable: Vec<u8> },
    Dir { entries: Entries, durable: Entries },
    Symlink(PathBuf),
}

fn crashed() -> io::Error {
    io::Error::other("simulated crash: this life of the machine has ended")
}

fn not_found(path: &Path) -> io::Error {
    io::Error::new(
        io::ErrorKind::NotFound,
        format!("{} does not exist", path.display()),
    )
}

fn components(path: &Path) -> io::Result<Vec<String>> {
    if !path.has_root() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "the simulated disk takes absolute paths",
        ));
    }
    let mut out = Vec::new();
    for c in path.components() {
        match c {
            Component::RootDir | Component::CurDir => {}
            Component::Normal(s) => match s.to_str() {
                Some(s) => out.push(s.to_owned()),
                None => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "the simulated disk takes UTF-8 names",
                    ));
                }
            },
            Component::ParentDir | Component::Prefix(_) => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "the simulated disk takes no .. or prefix",
                ));
            }
        }
    }
    Ok(out)
}

impl Fs {
    fn new(dev: u64, cfg: &StorageConfig, now: SystemTime, old_names: Rng) -> Self {
        let attr = Attr {
            mode: 0o755,
            mtime: now,
            ctime: now,
        };
        let root = Inode {
            body: Body::Dir {
                entries: Entries::new(),
                durable: Entries::new(),
            },
            attr,
            durable_attr: attr,
            open_count: 0,
            writeback_lost: Vec::new(),
        };
        Self {
            dev,
            inodes: BTreeMap::from([(1, root)]),
            next: 2,
            root: 1,
            capacity: cfg.capacity,
            case_insensitive: cfg.case_insensitive,
            normalization_insensitive: cfg.normalization_insensitive,
            reuse_inodes: cfg.reuse_inodes,
            free_inodes: Vec::new(),
            pending_atomic: Vec::new(),
            old_names,
        }
    }

    fn key(&self, name: &str) -> String {
        match (self.normalization_insensitive, self.case_insensitive) {
            (true, true) => attnsync_kernel::fold_key(name),
            (true, false) => name.nfc().collect(),
            (false, true) => caseless::default_case_fold_str(name),
            (false, false) => name.to_owned(),
        }
    }

    /// The lookup keys of a path's components.
    fn keys(&self, comps: &[String]) -> Vec<String> {
        comps.iter().map(|c| self.key(c)).collect()
    }

    fn inode(&self, ino: u64) -> &Inode {
        self.inodes.get(&ino).expect("an entry names a live inode")
    }

    fn inode_mut(&mut self, ino: u64) -> &mut Inode {
        self.inodes
            .get_mut(&ino)
            .expect("an entry names a live inode")
    }

    fn entries(&self, ino: u64) -> io::Result<&Entries> {
        match &self.inode(ino).body {
            Body::Dir { entries, .. } => Ok(entries),
            Body::Symlink(_) => Err(symlink_error()),
            Body::File { .. } => Err(io::Error::new(io::ErrorKind::NotADirectory, "not a folder")),
        }
    }

    fn entries_mut(&mut self, ino: u64) -> io::Result<&mut Entries> {
        match &mut self.inode_mut(ino).body {
            Body::Dir { entries, .. } => Ok(entries),
            Body::Symlink(_) => Err(symlink_error()),
            Body::File { .. } => Err(io::Error::new(io::ErrorKind::NotADirectory, "not a folder")),
        }
    }

    fn check_dir_writable(&self, dir: u64) -> io::Result<()> {
        if !self.inode(dir).attr.owner_writable() {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "parent folder is read-only",
            ));
        }
        Ok(())
    }

    fn lookup_entry(&self, dir: u64, name: &str) -> io::Result<Option<(&str, u64)>> {
        Ok(self
            .entries(dir)?
            .get(&self.key(name))
            .map(|(spelling, ino)| (spelling.as_str(), *ino)))
    }

    fn lookup(&self, dir: u64, name: &str) -> io::Result<Option<u64>> {
        Ok(self.lookup_entry(dir, name)?.map(|(_, ino)| ino))
    }

    /// The inode at `comps`, following no symlink and checking directory search
    /// permission (`0o100`) on traversed directories (matching POSIX `EACCES`).
    fn walk(&self, comps: &[String]) -> io::Result<Option<u64>> {
        let mut ino = self.root;
        for name in comps {
            self.entries(ino)?;
            if !self.inode(ino).attr.owner_searchable() {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "directory is not searchable",
                ));
            }
            match self.lookup(ino, name)? {
                Some(next) => ino = next,
                None => return Ok(None),
            }
        }
        Ok(Some(ino))
    }

    /// Resolves `comps` without checking directory search bits, for `Storage`
    /// test-harness `user_*` mutations (such as restoring permissions on a
    /// `0o000` directory's child).
    fn walk_unchecked(&self, comps: &[String]) -> io::Result<Option<u64>> {
        let mut ino = self.root;
        for name in comps {
            match self.lookup(ino, name)? {
                Some(next) => ino = next,
                None => return Ok(None),
            }
        }
        Ok(Some(ino))
    }

    /// The folder that holds the last component, and that name.
    fn parent<'a>(&self, comps: &'a [String], path: &Path) -> io::Result<(u64, &'a str)> {
        let (name, dirs) = comps.split_last().ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidInput, "a filesystem root has no name")
        })?;
        let dir = self.walk(dirs)?.ok_or_else(|| not_found(path))?;
        self.entries(dir)?;
        Ok((dir, name))
    }

    /// A new inode. Its durable content is empty: what is not synced is lost.
    fn alloc(&mut self, mut body: Body, now: SystemTime) -> u64 {
        let mode = match &mut body {
            Body::File { durable, .. } => {
                durable.clear();
                0o644
            }
            Body::Dir { .. } => 0o755,
            Body::Symlink(_) => 0o777,
        };
        let ino = if self.reuse_inodes {
            if let Some(reused) = self.free_inodes.pop() {
                reused
            } else {
                let n = self.next;
                self.next += 1;
                n
            }
        } else {
            let n = self.next;
            self.next += 1;
            n
        };
        let attr = Attr {
            mode,
            mtime: now,
            ctime: now,
        };
        self.inodes.insert(
            ino,
            Inode {
                body,
                attr,
                durable_attr: attr,
                open_count: 0,
                writeback_lost: Vec::new(),
            },
        );
        ino
    }

    fn is_inode_referenced(&self, target: u64) -> bool {
        if target == self.root {
            return true;
        }
        for inode in self.inodes.values() {
            if let Body::Dir { entries, durable } = &inode.body
                && (entries.values().any(|(_, i)| *i == target)
                    || durable.values().any(|(_, i)| *i == target))
            {
                return true;
            }
        }
        false
    }

    fn reclaim_unreferenced_inodes(&mut self) {
        if !self.reuse_inodes {
            return;
        }
        let candidates: Vec<u64> = self
            .inodes
            .iter()
            .filter_map(|(&ino, inode)| (ino != self.root && inode.open_count == 0).then_some(ino))
            .collect();
        for ino in candidates {
            if !self.is_inode_referenced(ino) {
                self.inodes.remove(&ino);
                self.free_inodes.push(ino);
            }
        }
    }

    /// Commits every pending rename/swap transitively touching
    /// `dir` to BOTH directories' `durable` maps in chronological order. A file
    /// renamed into `dir` from another folder may keep its old name there until
    /// that folder is synced itself.
    fn flush_atomic_for(&mut self, dir: u64) {
        if self.pending_atomic.is_empty() {
            return;
        }
        let mut dirty_dirs = BTreeSet::from([dir]);
        let mut flush_flags = vec![false; self.pending_atomic.len()];
        for i in (0..self.pending_atomic.len()).rev() {
            let (d1, d2) = self.pending_atomic[i].dirs();
            if dirty_dirs.contains(&d1) || dirty_dirs.contains(&d2) {
                flush_flags[i] = true;
                dirty_dirs.insert(d1);
                dirty_dirs.insert(d2);
            }
        }
        let mut remaining = Vec::new();
        let ops = std::mem::take(&mut self.pending_atomic);
        for (op, should_flush) in ops.into_iter().zip(flush_flags) {
            if !should_flush {
                remaining.push(op);
                continue;
            }
            match op {
                PendingAtomic::Rename {
                    from_dir,
                    from_key,
                    to_dir,
                    to_key,
                    name,
                    ino,
                } => {
                    let keeps_old_name = to_dir == dir
                        && from_dir != dir
                        && !matches!(self.inode(ino).body, Body::Dir { .. })
                        && self.old_names.chance(50);
                    if !keeps_old_name
                        && let Some(in_from) = self.inodes.get_mut(&from_dir)
                        && let Body::Dir { durable, .. } = &mut in_from.body
                    {
                        durable.remove(&from_key);
                    }
                    if let Some(in_to) = self.inodes.get_mut(&to_dir)
                        && let Body::Dir { durable, .. } = &mut in_to.body
                    {
                        durable.insert(to_key, (name, ino));
                    }
                }
                PendingAtomic::Swap {
                    a_dir,
                    a_key,
                    a_name,
                    a_new_ino,
                    b_dir,
                    b_key,
                    b_name,
                    b_new_ino,
                } => {
                    if let Some(in_a) = self.inodes.get_mut(&a_dir)
                        && let Body::Dir { durable, .. } = &mut in_a.body
                    {
                        durable.insert(a_key, (a_name, a_new_ino));
                    }
                    if let Some(in_b) = self.inodes.get_mut(&b_dir)
                        && let Body::Dir { durable, .. } = &mut in_b.body
                    {
                        durable.insert(b_key, (b_name, b_new_ino));
                    }
                }
            }
        }
        self.pending_atomic = remaining;
    }

    /// A folder can be removed only once it is empty, so its removal from
    /// `dir` is never durable without the renames that emptied it.
    fn flush_removed_folders_of(&mut self, dir: u64) {
        let Body::Dir { entries, durable } = &self.inode(dir).body else {
            return;
        };
        let gone: Vec<u64> = durable
            .iter()
            .filter(|(key, (_, ino))| entries.get(*key).is_none_or(|(_, now)| now != ino))
            .map(|(_, (_, ino))| *ino)
            .filter(|ino| {
                matches!(&self.inode(*ino).body, Body::Dir { entries, .. } if entries.is_empty())
            })
            .collect();
        for ino in gone {
            self.flush_atomic_for(ino);
        }
    }

    fn touch(&mut self, ino: u64, now: SystemTime) {
        let attr = &mut self.inode_mut(ino).attr;
        attr.mtime = now;
        attr.ctime = now;
    }

    fn touch_ctime(&mut self, ino: u64, now: SystemTime) {
        self.inode_mut(ino).attr.ctime = now;
    }

    /// Bytes held by files reachable from the root.
    fn used(&self) -> u64 {
        let mut used = 0;
        let mut stack = vec![self.root];
        while let Some(ino) = stack.pop() {
            match &self.inode(ino).body {
                Body::File { data, .. } => used += data.len() as u64,
                Body::Dir { entries, .. } => stack.extend(entries.values().map(|(_, i)| *i)),
                Body::Symlink(_) => {}
            }
        }
        used
    }

    fn room_for(&self, grow: u64) -> io::Result<()> {
        if grow > 0 && self.used() + grow > self.capacity {
            return Err(io::Error::new(
                io::ErrorKind::StorageFull,
                "simulated disk full",
            ));
        }
        Ok(())
    }

    /// Power loss: every change not durable is gone. Cross-folder renames and
    /// swaps are atomic metadata transactions (either committed on both sides
    /// by a directory sync, or undone on both sides).
    fn lose_unsynced(&mut self) {
        self.pending_atomic.clear();
        let mut kept = BTreeMap::new();
        let mut stack = vec![self.root];
        while let Some(ino) = stack.pop() {
            let mut inode = self.inode(ino).clone();
            inode.attr = inode.durable_attr;
            inode.open_count = 0;
            inode.writeback_lost.clear();
            match &mut inode.body {
                Body::File { data, durable } => *data = durable.clone(),
                Body::Dir { entries, durable } => {
                    *entries = durable.clone();
                    stack.extend(entries.values().map(|(_, i)| *i));
                }
                Body::Symlink(_) => {}
            }
            kept.insert(ino, inode);
        }
        if self.reuse_inodes {
            for &old_ino in self.inodes.keys() {
                if !kept.contains_key(&old_ino) && !self.free_inodes.contains(&old_ino) {
                    self.free_inodes.push(old_ino);
                }
            }
        }
        self.inodes = kept;
    }
}

impl State {
    fn route(&self, path: &Path) -> io::Result<(usize, Vec<String>)> {
        let comps = components(path)?;
        for (prefix, fs) in &self.mounts {
            if comps.starts_with(prefix) {
                return Ok((*fs, comps[prefix.len()..].to_vec()));
            }
        }
        Ok((0, comps))
    }

    fn now(&self) -> SystemTime {
        self.clock.now()
    }

    /// Reports a change to the watches that follow the folder that `path` is in.
    fn emit(&mut self, path: &Path) {
        self.emit_moved(path, &[]);
    }

    /// [`Self::emit`]. A watch stops following the folders `moved`, which have a
    /// new name now, when it reports the event. notify does so too.
    fn emit_moved(&mut self, path: &Path, moved: &[u64]) {
        if let Some(listener) = &self.listener {
            listener.notify_one();
        }
        if let Some((folder, not)) = &self.counted
            && path.starts_with(folder)
            && !path.starts_with(not)
        {
            self.changes += 1;
        }
        if self.is_mute {
            return;
        }
        let Ok((fs, comps)) = self.route(path) else {
            return;
        };
        let keys = self.fss[fs].keys(&comps);
        let ino_at = |comps: &[String]| self.fss[fs].walk_unchecked(comps).ok().flatten();
        let ino = ino_at(&comps);
        let parent = comps.split_last().and_then(|(_, parent)| ino_at(parent));
        let is_late = self.late_report.is_some();
        let lag = self.late_report.or_else(|| {
            (self.watch_lag_us > 0).then(|| {
                let extra = self.rng.below(self.watch_lag_us + 1).max(1);
                Duration::from_micros(extra)
            })
        });
        let deliver_at = lag.map(|lag| sim_instant() + lag);
        self.watches.retain(|w| {
            let Some(w) = w.upgrade() else { return false };
            let mut q = w.queue.lock().expect("watch lock");
            let heard = if w.fs != fs || q.is_deaf {
                false
            } else if keys.len() < w.root_keys.len() && w.root_keys.starts_with(&keys) {
                // The system does not report that a folder above the root moved.
                q.is_deaf = ino_at(&w.root_keys) != Some(w.root_ino);
                false
            } else if keys == w.root_keys {
                // For good: a new folder may get the same number.
                q.is_deaf = ino != Some(w.root_ino);
                true
            } else {
                keys.starts_with(&w.root_keys) && parent.is_some_and(|p| q.follows.contains(&p))
            };
            let event = (path.to_path_buf(), moved.to_vec());
            match deliver_at {
                _ if !heard => q.follows.retain(|f| !moved.contains(f)),
                Some(at) => q.in_flight.push(InFlight { at, is_late, event }),
                None => q.deliver(event, w.watch_capacity),
            }
            if heard {
                w.notify.notify_one();
            }
            true
        });
    }

    /// The folders in the tree at `ino`.
    fn folders_in(&self, fs: usize, ino: u64) -> Vec<u64> {
        let mut found = Vec::new();
        let mut left = vec![ino];
        while let Some(ino) = left.pop() {
            if let Body::Dir { entries, .. } = &self.fss[fs].inode(ino).body {
                found.push(ino);
                left.extend(entries.values().map(|(_, child)| *child));
            }
        }
        found
    }

    fn tree(&self, root: &Path, skip: &[&str]) -> Tree {
        let mut tree = Tree::new();
        self.walk(root, skip, |path, inode| {
            let item = match &inode.body {
                Body::File { data, .. } => Item::File {
                    content: data.clone(),
                    exec: inode.attr.exec(),
                },
                Body::Dir { .. } => Item::Dir,
                Body::Symlink(t) => Item::Symlink(t.clone()),
            };
            tree.insert(path, item);
        });
        tree
    }

    fn walk(&self, root: &Path, skip: &[&str], mut visit: impl FnMut(String, &Inode)) {
        let Ok((fs, ino)) = self.resolve(root) else {
            return;
        };
        let f = &self.fss[fs];
        let mut stack = vec![(String::new(), ino)];
        while let Some((prefix, dir)) = stack.pop() {
            let Ok(entries) = f.entries(dir) else {
                continue;
            };
            for (name, child) in entries.values() {
                if prefix.is_empty() && skip.contains(&name.as_str()) {
                    continue;
                }
                let rel = if prefix.is_empty() {
                    name.clone()
                } else {
                    format!("{prefix}/{name}")
                };
                let inode = f.inode(*child);
                if matches!(inode.body, Body::Dir { .. }) {
                    stack.push((rel.clone(), *child));
                }
                visit(rel, inode);
            }
        }
    }

    fn die(&mut self, lose_unsynced: bool) {
        self.death = Some(Death { lose_unsynced });
        self.life.end();
        self.changes += 1;
        if lose_unsynced {
            self.before_loss = self.counted.as_ref().map(|(folder, not)| {
                let not = not.file_name().and_then(|name| name.to_str());
                self.tree(folder, not.as_slice())
            });
            for fs in &mut self.fss {
                fs.lose_unsynced();
            }
        }
        for w in self.watches.iter().filter_map(Weak::upgrade) {
            w.notify.notify_one();
        }
    }

    /// Whether this write fires the armed fault.
    fn fault_for(&mut self, path: &Path) -> Option<FaultKind> {
        let armed = self.fault.as_mut()?;
        if let Some(under) = &armed.fault.under
            && !path.starts_with(under)
        {
            return None;
        }
        if armed.seen < armed.fault.after {
            armed.seen += 1;
            return None;
        }
        let kind = armed.fault.kind;
        self.fault = None;
        if let Some(listener) = &self.listener {
            listener.notify_one();
        }
        match kind {
            FaultKind::Fail => self.fired.failed_writes += 1,
            FaultKind::CrashBefore { lose_unsynced } | FaultKind::CrashAfter { lose_unsynced } => {
                self.fired.crashes += 1;
                self.fired.losses += u64::from(lose_unsynced);
            }
            FaultKind::Torn { lose_unsynced } => {
                self.fired.crashes += 1;
                self.fired.torn += 1;
                self.fired.losses += u64::from(lose_unsynced);
            }
        }
        Some(kind)
    }

    fn meta(&self, fs: usize, ino: u64) -> Meta {
        let f = &self.fss[fs];
        let inode = f.inode(ino);
        let (file_type, len) = match &inode.body {
            Body::File { data, .. } => (FileType::File, data.len() as u64),
            Body::Dir { .. } => (FileType::Dir, 0),
            Body::Symlink(t) => (FileType::Symlink, t.as_os_str().len() as u64),
        };
        Meta {
            file_type,
            len,
            exec: file_type == FileType::File && inode.attr.exec(),
            owner_writable: inode.attr.owner_writable(),
            mode: inode.attr.mode,
            mtime: inode.attr.mtime,
            ctime: inode.attr.ctime,
            inode: ino,
            device: f.dev,
        }
    }

    fn resolve(&self, path: &Path) -> io::Result<(usize, u64)> {
        let (fs, comps) = self.route(path)?;
        let ino = self.fss[fs].walk(&comps)?.ok_or_else(|| not_found(path))?;
        Ok((fs, ino))
    }

    fn resolve_unchecked(&self, path: &Path) -> io::Result<(usize, u64)> {
        let (fs, comps) = self.route(path)?;
        let ino = self.fss[fs]
            .walk_unchecked(&comps)?
            .ok_or_else(|| not_found(path))?;
        Ok((fs, ino))
    }

    fn lstat(&self, path: &Path) -> io::Result<Meta> {
        let (fs, ino) = self.resolve(path)?;
        Ok(self.meta(fs, ino))
    }

    fn read_dir(&mut self, path: &Path) -> io::Result<Vec<DirEntry>> {
        let (fs, ino) = self.resolve(path)?;
        let f = &self.fss[fs];
        let entries = f.entries(ino)?;
        if !f.inode(ino).attr.owner_readable() {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "directory is not readable",
            ));
        }
        let mut out: Vec<DirEntry> = entries
            .values()
            .map(|(name, child)| DirEntry {
                name: OsString::from(name),
                file_type: self.meta(fs, *child).file_type,
            })
            .collect();
        // Real folders list in no promised order.
        for i in (1..out.len()).rev() {
            let j = self.rng.index(i + 1);
            out.swap(i, j);
        }
        Ok(out)
    }

    fn read_link(&self, path: &Path) -> io::Result<PathBuf> {
        let (fs, ino) = self.resolve(path)?;
        match &self.fss[fs].inode(ino).body {
            Body::Symlink(t) => Ok(t.clone()),
            _ => Err(io::Error::new(io::ErrorKind::InvalidInput, "not a symlink")),
        }
    }

    fn open(&self, path: &Path, writable: bool) -> io::Result<(usize, u64)> {
        let (fs, ino) = self.resolve(path)?;
        let inode = self.fss[fs].inode(ino);
        match &inode.body {
            Body::File { .. } => {
                if !inode.attr.owner_readable() {
                    return Err(io::Error::new(
                        io::ErrorKind::PermissionDenied,
                        "file is not readable",
                    ));
                }
                if writable && !inode.attr.owner_writable() {
                    return Err(io::Error::new(
                        io::ErrorKind::PermissionDenied,
                        "file is read-only",
                    ));
                }
                Ok((fs, ino))
            }
            Body::Dir { .. } => Err(io::Error::new(io::ErrorKind::IsADirectory, "is a folder")),
            Body::Symlink(_) => Err(symlink_error()),
        }
    }

    fn create(&mut self, path: &Path, body: Body) -> io::Result<(usize, u64)> {
        let (fs, comps) = self.route(path)?;
        let now = self.now();
        let f = &mut self.fss[fs];
        let (dir, name) = f.parent(&comps, path)?;
        f.check_dir_writable(dir)?;
        if f.lookup(dir, name)?.is_some() {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                format!("{} exists", path.display()),
            ));
        }
        let ino = f.alloc(body, now);
        let key = f.key(name);
        f.entries_mut(dir)?.insert(key, (name.to_owned(), ino));
        f.touch(dir, now);
        self.emit(path);
        Ok((fs, ino))
    }

    fn same_fs(&self, a: &Path, b: &Path) -> io::Result<(usize, Vec<String>, Vec<String>)> {
        let (fa, ca) = self.route(a)?;
        let (fb, cb) = self.route(b)?;
        if fa != fb {
            return Err(io::Error::new(
                io::ErrorKind::CrossesDevices,
                "simulated rename across filesystems",
            ));
        }
        if ca.is_empty() || cb.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "cannot rename a filesystem root",
            ));
        }
        Ok((fa, ca, cb))
    }

    fn swap(&mut self, a: &Path, b: &Path) -> io::Result<()> {
        let (fs, ca, cb) = self.same_fs(a, b)?;
        let (ka, kb) = (self.fss[fs].keys(&ca), self.fss[fs].keys(&cb));
        if ka.starts_with(&kb) || kb.starts_with(&ka) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "cannot swap a path with its own folder",
            ));
        }
        if !self.swap_supported {
            return Err(swap_unsupported_error());
        }
        let now = self.now();
        let f = &mut self.fss[fs];
        let (da, na) = f.parent(&ca, a)?;
        let (db, nb) = f.parent(&cb, b)?;
        f.check_dir_writable(da)?;
        f.check_dir_writable(db)?;
        let ia = f.lookup(da, na)?.ok_or_else(|| not_found(a))?;
        let ib = f.lookup(db, nb)?.ok_or_else(|| not_found(b))?;
        let a_is_dir = matches!(f.inode(ia).body, Body::Dir { .. });
        let b_is_dir = matches!(f.inode(ib).body, Body::Dir { .. });
        if da != db {
            if a_is_dir {
                f.check_dir_writable(ia)?;
            }
            if b_is_dir {
                f.check_dir_writable(ib)?;
            }
        }
        let (ka, kb) = (f.key(na), f.key(nb));
        let a_spelling = f.entries(da)?.get(&ka).expect("looked up").0.clone();
        let b_spelling = f.entries(db)?.get(&kb).expect("looked up").0.clone();
        f.entries_mut(da)?.get_mut(&ka).expect("looked up").1 = ib;
        f.entries_mut(db)?.get_mut(&kb).expect("looked up").1 = ia;
        f.pending_atomic.push(PendingAtomic::Swap {
            a_dir: da,
            a_key: ka,
            a_name: a_spelling,
            a_new_ino: ib,
            b_dir: db,
            b_key: kb,
            b_name: b_spelling,
            b_new_ino: ia,
        });
        f.touch_ctime(ia, now);
        f.touch_ctime(ib, now);
        f.touch(da, now);
        f.touch(db, now);
        self.emit_moved(a, &self.folders_in(fs, ib));
        self.emit_moved(b, &self.folders_in(fs, ia));
        Ok(())
    }

    fn rename_noreplace(&mut self, from: &Path, to: &Path) -> io::Result<()> {
        let (fs, cf, ct) = self.same_fs(from, to)?;
        let (kf, kt) = (self.fss[fs].keys(&cf), self.fss[fs].keys(&ct));
        if kt != kf && kt.starts_with(&kf) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "cannot move a folder into itself",
            ));
        }
        let now = self.now();
        let f = &mut self.fss[fs];
        let (df, nf) = f.parent(&cf, from)?;
        let (dt, nt) = f.parent(&ct, to)?;
        f.check_dir_writable(df)?;
        f.check_dir_writable(dt)?;
        let ino = f.lookup(df, nf)?.ok_or_else(|| not_found(from))?;
        let is_dir = matches!(f.inode(ino).body, Body::Dir { .. });
        if df != dt && is_dir {
            f.check_dir_writable(ino)?;
        }
        if f.lookup(dt, nt)?.is_some() {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                format!("{} exists", to.display()),
            ));
        }
        let kf = f.key(nf);
        let kt = f.key(nt);
        f.entries_mut(df)?.remove(&kf);
        f.entries_mut(dt)?.insert(kt.clone(), (nt.to_owned(), ino));
        f.pending_atomic.push(PendingAtomic::Rename {
            from_dir: df,
            from_key: kf,
            to_dir: dt,
            to_key: kt,
            name: nt.to_owned(),
            ino,
        });
        f.touch_ctime(ino, now);
        f.touch(df, now);
        f.touch(dt, now);
        self.emit(from);
        self.emit_moved(to, &self.folders_in(fs, ino));
        Ok(())
    }

    fn rename_case(&mut self, from: &Path, to: &Path) -> io::Result<()> {
        let (fs, cf, ct) = self.same_fs(from, to)?;
        if cf.len() != ct.len() || cf[..cf.len() - 1] != ct[..ct.len() - 1] {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "rename_case requires the same parent folder",
            ));
        }
        let nf = &cf[cf.len() - 1];
        let nt = &ct[ct.len() - 1];
        if nf == nt {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "rename_case requires distinct spellings",
            ));
        }
        if attnsync_kernel::fold_key(nf) != attnsync_kernel::fold_key(nt) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "rename_case names must differ only in case or Unicode normalization",
            ));
        }
        let now = self.now();
        let f = &mut self.fss[fs];
        let (dir, _) = f.parent(&cf, from)?;
        f.check_dir_writable(dir)?;
        let (actual_spelling, ino) = match f.lookup_entry(dir, nf)? {
            Some((s, i)) => (s.to_owned(), i),
            None => return Err(not_found(from)),
        };
        if actual_spelling != *nf {
            return Err(not_found(from));
        }
        let kf = f.key(nf);
        let kt = f.key(nt);
        if kf == kt {
            f.entries_mut(dir)?.get_mut(&kf).expect("looked up").0 = nt.clone();
        } else {
            if f.lookup(dir, nt)?.is_some() {
                return Err(io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    format!("{} exists", to.display()),
                ));
            }
            f.entries_mut(dir)?.remove(&kf);
            f.entries_mut(dir)?.insert(kt.clone(), (nt.clone(), ino));
        }
        f.pending_atomic.push(PendingAtomic::Rename {
            from_dir: dir,
            from_key: kf,
            to_dir: dir,
            to_key: kt,
            name: nt.clone(),
            ino,
        });
        f.touch_ctime(ino, now);
        f.touch(dir, now);
        self.emit(from);
        self.emit_moved(to, &self.folders_in(fs, ino));
        Ok(())
    }

    fn exact_name(&self, path: &Path) -> io::Result<OsString> {
        let (fs, comps) = self.route(path)?;
        let f = &self.fss[fs];
        let (dir, name) = f.parent(&comps, path)?;
        let (spelling, _) = f.lookup_entry(dir, name)?.ok_or_else(|| not_found(path))?;
        Ok(OsString::from(spelling))
    }

    fn remove(&mut self, path: &Path, want_dir: bool) -> io::Result<()> {
        let (fs, comps) = self.route(path)?;
        let now = self.now();
        let f = &mut self.fss[fs];
        let (dir, name) = f.parent(&comps, path)?;
        f.check_dir_writable(dir)?;
        let ino = f.lookup(dir, name)?.ok_or_else(|| not_found(path))?;
        match (&f.inode(ino).body, want_dir) {
            (Body::Dir { entries, .. }, true) if !entries.is_empty() => {
                return Err(io::Error::new(
                    io::ErrorKind::DirectoryNotEmpty,
                    "folder not empty",
                ));
            }
            (Body::Dir { .. }, true) | (Body::File { .. } | Body::Symlink(_), false) => {}
            (Body::Dir { .. }, false) => {
                return Err(io::Error::new(io::ErrorKind::IsADirectory, "is a folder"));
            }
            (_, true) => return Err(io::Error::new(io::ErrorKind::NotADirectory, "not a folder")),
        }
        let key = f.key(name);
        // The inode stays: a durable entry elsewhere may still name it.
        f.entries_mut(dir)?.remove(&key);
        f.touch_ctime(ino, now);
        f.touch(dir, now);
        self.emit(path);
        for w in self.watches.iter().filter_map(Weak::upgrade) {
            w.queue.lock().expect("watch lock").follows.remove(&ino);
        }
        Ok(())
    }

    fn set_attr(
        &mut self,
        path: &Path,
        set: impl FnOnce(&mut Attr, FileType) -> io::Result<()>,
    ) -> io::Result<()> {
        let now = self.now();
        let (fs, ino) = self.resolve(path)?;
        let inode = self.fss[fs].inode_mut(ino);
        let ft = match inode.body {
            Body::File { .. } => FileType::File,
            Body::Dir { .. } => FileType::Dir,
            Body::Symlink(_) => FileType::Symlink,
        };
        set(&mut inode.attr, ft)?;
        inode.attr.ctime = now;
        self.emit(path);
        Ok(())
    }

    fn entry_is_durable(&self, path: &Path) -> io::Result<bool> {
        let (fs, comps) = self.route(path)?;
        let f = &self.fss[fs];
        if comps.is_empty() {
            return Ok(true); // the root of a filesystem
        }
        let (dir, name) = f.parent(&comps, path)?;
        let key = f.key(name);
        Ok(match &f.inode(dir).body {
            Body::Dir { entries, durable } => {
                entries.get(&key).map(|(_, ino)| ino) == durable.get(&key).map(|(_, ino)| ino)
            }
            _ => false,
        })
    }

    /// Makes durable the one entry at `path` in its folder, as it is now
    /// (present or gone), and nothing else in that folder. The workload's own
    /// writes use it, so they never make the engine's pending names durable.
    fn persist_entry(&mut self, path: &Path) -> io::Result<()> {
        let (fs, comps) = self.route(path)?;
        let f = &mut self.fss[fs];
        let (dir, name) = f.parent(&comps, path)?;
        f.flush_atomic_for(dir);
        f.flush_removed_folders_of(dir);
        let key = f.key(name);
        let Body::Dir { entries, durable } = &mut f.inode_mut(dir).body else {
            return Err(io::Error::new(io::ErrorKind::NotADirectory, "not a folder"));
        };
        match entries.get(&key) {
            Some(entry) => durable.insert(key, entry.clone()),
            None => durable.remove(&key),
        };
        f.reclaim_unreferenced_inodes();
        Ok(())
    }

    /// Makes durable the names in the folder at `path` and in all folders below it.
    fn sync_folders_from(&mut self, path: &Path) -> io::Result<()> {
        if self.lstat(path)?.file_type != FileType::Dir {
            return Ok(());
        }
        self.sync_dir(path)?;
        let (fs, ino) = self.resolve(path)?;
        let names: Vec<String> = (self.fss[fs].entries(ino)?.values())
            .map(|(name, _)| name.clone())
            .collect();
        names
            .iter()
            .try_for_each(|name| self.sync_folders_from(&path.join(name)))
    }

    fn sync_dir(&mut self, path: &Path) -> io::Result<()> {
        let (fs, ino) = self.resolve(path)?;
        let f = &mut self.fss[fs];
        f.entries(ino)?;
        f.flush_atomic_for(ino);
        f.flush_removed_folders_of(ino);
        let inode = f.inode_mut(ino);
        if let Body::Dir { entries, durable } = &mut inode.body {
            *durable = entries.clone();
        }
        inode.durable_attr = inode.attr;
        f.reclaim_unreferenced_inodes();
        Ok(())
    }

    /// A system may drop pages that it takes for written, and read them from the disk again.
    /// After a failed fsync that brings back the old bytes. Only the database is ever read
    /// again after one: the engine throws a stage file away.
    fn may_drop_lost_pages(&mut self, fs: usize, ino: u64) {
        if self.fss[fs].inode(ino).writeback_lost.is_empty() || !self.rng.chance(50) {
            return;
        }
        let inode = self.fss[fs].inode_mut(ino);
        if let Body::File { data, durable } = &mut inode.body {
            for (i, _) in (inode.writeback_lost.iter().enumerate()).filter(|(_, lost)| **lost) {
                data[i] = durable.get(i).copied().unwrap_or(0);
            }
        }
    }

    /// A failed fsync: every byte of the file not yet durable is dropped
    /// from write-back for good.
    fn writeback_failed(&mut self, fs: usize, ino: u64) {
        self.fired.failed_syncs += 1;
        let inode = self.fss[fs].inode_mut(ino);
        if let Body::File { data, durable } = &inode.body {
            let lost = &mut inode.writeback_lost;
            lost.resize(data.len(), false);
            for (i, b) in data.iter().enumerate() {
                if durable.get(i) != Some(b) {
                    lost[i] = true;
                }
            }
        }
    }

    fn file_mut(&mut self, fs: usize, ino: u64) -> (&mut Vec<u8>, &mut Vec<u8>) {
        match &mut self.fss[fs].inode_mut(ino).body {
            Body::File { data, durable } => (data, durable),
            _ => unreachable!("a file handle names a file"),
        }
    }

    /// Writes `bytes` at `offset`. On `Tear`, only a prefix `0..keep` within
    /// `[offset..offset + bytes.len()]` is written — untouched bytes outside
    /// that range (even in the same 4096-byte sector) are never corrupted,
    /// honoring SQLite's `SQLITE_IOCAP_POWERSAFE_OVERWRITE` contract.
    fn write_at(
        &mut self,
        fs: usize,
        ino: u64,
        offset: u64,
        bytes: &[u8],
        tear: Option<Tear>,
    ) -> io::Result<()> {
        let keep = match tear {
            Some(_) if bytes.is_empty() => 0,
            Some(_) => self.rng.index(bytes.len()),
            None => bytes.len(),
        };
        let bytes = &bytes[..keep];
        let offset = usize::try_from(offset)
            .map_err(|_| io::Error::new(io::ErrorKind::FileTooLarge, "offset"))?;
        let end = offset + bytes.len();
        let old = self.file_mut(fs, ino).0.len();
        self.fss[fs].room_for(end.saturating_sub(old) as u64)?;
        let now = self.now();
        let put = |v: &mut Vec<u8>| {
            if v.len() < end {
                v.resize(end, 0);
            }
            v[offset..end].copy_from_slice(bytes);
        };
        let lost = &mut self.fss[fs].inode_mut(ino).writeback_lost;
        if offset < lost.len() {
            let to = end.min(lost.len());
            lost[offset..to].fill(false);
        }
        let (data, durable) = self.file_mut(fs, ino);
        put(data);
        if let Some(Tear {
            lose_unsynced: true,
        }) = tear
        {
            put(durable);
        }
        self.fss[fs].touch(ino, now);
        Ok(())
    }

    fn apply_write<T>(
        &mut self,
        op: &str,
        path: &Path,
        f: impl FnOnce(&mut State, Option<Tear>) -> io::Result<T>,
        on_fail: impl FnOnce(&mut State),
    ) -> io::Result<T> {
        // The time too, so a replay that drifts in time shows in the digest.
        let at = self.now();
        self.trace
            .add(format!("{op} {} {at:?}", path.display()).as_bytes());
        self.syncs += u64::from(op.starts_with("fsync"));
        match self.fault_for(path) {
            None => f(self, None),
            Some(FaultKind::Fail) => {
                self.fired.failed_deletes += u64::from(op == "unlink");
                on_fail(self);
                Err(io::Error::other(format!(
                    "simulated write failure: {op} {}",
                    path.display()
                )))
            }
            Some(FaultKind::CrashBefore { lose_unsynced }) => {
                self.die(lose_unsynced);
                Err(crashed())
            }
            Some(FaultKind::CrashAfter { lose_unsynced }) => {
                let _ = f(self, None);
                self.die(lose_unsynced);
                Err(crashed())
            }
            Some(FaultKind::Torn { lose_unsynced }) => {
                let _ = f(self, Some(Tear { lose_unsynced }));
                self.die(lose_unsynced);
                Err(crashed())
            }
        }
    }
}

#[derive(Clone, Copy)]
struct Tear {
    lose_unsynced: bool,
}

impl Storage {
    /// A machine's disks on their own, for tests of the disk itself. Call it
    /// inside [`crate::block_on`].
    pub fn new(cfg: &StorageConfig, seed: u64) -> Self {
        Self::with(cfg, Rng::new(seed), SimClock::new(0))
    }

    pub(crate) fn with(cfg: &StorageConfig, rng: Rng, clock: SimClock) -> Self {
        let now = clock.now();
        let id = NEXT_STORAGE_ID.fetch_add(1, Ordering::Relaxed);
        // A stream of its own, so it does not shift what the other seeds draw.
        let mut old_names = rng.clone();
        let mut fss = vec![Fs::new(1, cfg, now, old_names.fork())];
        let mut mounts = Vec::new();
        if let Some(at) = &cfg.second_fs {
            fss.push(Fs::new(2, cfg, now, old_names.fork()));
            mounts.push((components(at).expect("mount point is absolute"), 1));
        }
        let st = State {
            id,
            fss,
            mounts,
            clock,
            rng,
            max_latency_us: cfg.max_latency_us,
            watch_lag_us: cfg.watch_lag_us,
            swap_supported: cfg.swap_supported,
            refuse_watches: None,
            listener: None,
            counted: None,
            changes: 0,
            before_loss: None,
            is_mute: false,
            late_report: None,
            watch_capacity: cfg.watch_capacity,
            life: Life::new(),
            death: None,
            fault: None,
            watches: Vec::new(),
            trace: Fnv::default(),
            syncs: 0,
            bytes_read: 0,
            fired: Fired::default(),
            init_seq: 0,
        };
        Self {
            st: Arc::new(Mutex::new(st)),
        }
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.st.lock().expect("storage lock")
    }

    /// The handle for the current life.
    pub fn disk(&self) -> MemDisk {
        MemDisk {
            st: self.st.clone(),
            life: self.lock().life.clone(),
        }
    }

    pub fn clock(&self) -> SimClock {
        self.lock().clock.clone()
    }

    pub fn life(&self) -> Arc<Life> {
        self.lock().life.clone()
    }

    /// How the current life ended, if it did.
    pub fn death(&self) -> Option<Death> {
        self.lock().death
    }

    /// Ends the current life if it still runs, and starts the next one.
    pub fn restart(&self) -> MemDisk {
        let mut st = self.lock();
        if st.death.is_none() {
            st.die(false);
        }
        st.death = None;
        st.life = Life::new();
        drop(st);
        self.disk()
    }

    pub fn arm(&self, fault: Fault) {
        self.lock().fault = Some(Armed { fault, seen: 0 });
    }

    pub fn disarm(&self) {
        self.lock().fault = None;
    }

    /// Sets the raw permission bits (low 9 bits) on a file or directory,
    /// durable at once, for tests exercising modes such as `0o200` or `0o644`.
    pub fn user_set_mode(&self, path: &Path, mode: u32) -> io::Result<()> {
        let mut st = self.lock();
        let now = st.now();
        let (fs, ino) = st.resolve_unchecked(path)?;
        let inode = st.fss[fs].inode_mut(ino);
        if matches!(inode.body, Body::Symlink(_)) {
            return Err(symlink_error());
        }
        let masked = mode & 0o777;
        inode.attr.mode = masked;
        inode.attr.ctime = now;
        // Persist only the mutated mode/ctime fields so prior unsynced engine
        // mtime writes on the same inode are not accidentally made durable.
        inode.durable_attr.mode = masked;
        inode.durable_attr.ctime = now;
        st.trace
            .add(format!("user chmod {} {:o}", path.display(), masked).as_bytes());
        st.emit(path);
        Ok(())
    }

    /// Sets a file or directory's `mtime` while advancing `ctime` to `now`
    /// (modeling POSIX `utimensat`), durable at once.
    pub fn user_set_mtime(&self, path: &Path, mtime: SystemTime) -> io::Result<()> {
        let mut st = self.lock();
        let now = st.now();
        let (fs, ino) = st.resolve_unchecked(path)?;
        let inode = st.fss[fs].inode_mut(ino);
        if matches!(inode.body, Body::Symlink(_)) {
            return Err(symlink_error());
        }
        inode.attr.mtime = mtime;
        inode.attr.ctime = now;
        inode.durable_attr.mtime = mtime;
        inode.durable_attr.ctime = now;
        st.trace
            .add(format!("user utimes {}", path.display()).as_bytes());
        st.emit(path);
        Ok(())
    }

    /// Causes the next `Watch::barrier()` call on active watches of this
    /// machine to lose its cookie (never complete), so tests and simulation
    /// can exercise the caller's barrier deadline and fallback rescan path.
    pub fn lose_next_barrier(&self) {
        let st = self.lock();
        for w in st.watches.iter().filter_map(Weak::upgrade) {
            w.queue.lock().expect("watch lock").lose_next_barrier = true;
        }
    }

    /// The active watches of this machine hear of nothing any more, not even of their own
    /// barriers, and do not say so. A watch that is made later hears again.
    pub fn deafen_watches(&self) {
        let st = self.lock();
        for w in st.watches.iter().filter_map(Weak::upgrade) {
            w.queue.lock().expect("watch lock").is_deaf = true;
        }
    }

    /// Tells `listener` of every change from now on, and counts those in `folder` that
    /// are not in `not`.
    pub(crate) fn tell(&self, listener: Arc<Notify>, folder: PathBuf, not: PathBuf) {
        let mut st = self.lock();
        st.listener = Some(listener);
        st.counted = Some((folder, not));
    }

    /// What that folder held just before the last power loss, if nobody has asked yet.
    pub(crate) fn take_before_loss(&self) -> Option<Tree> {
        self.lock().before_loss.take()
    }

    /// No watch hears of what `act` does. Real systems lose news too: of a write through a
    /// memory map until the file is closed, or of one that another machine made on a shared
    /// disk.
    pub fn without_a_report<T>(&self, act: impl FnOnce(&Self) -> T) -> T {
        self.lock().is_mute = true;
        let done = act(self);
        self.lock().is_mute = false;
        done
    }

    /// Everyone sees at once what `act` does, and the watches hear of it only `late` after
    /// it. Real systems show a change a moment before they report it. Its program can be
    /// paused between the two, and a barrier made then overtakes the report.
    pub fn with_a_late_report<T>(&self, late: Duration, act: impl FnOnce(&Self) -> T) -> T {
        self.lock().late_report = Some(late);
        let done = act(self);
        self.lock().late_report = None;
        done
    }

    /// Two equal numbers mean that the folder is as it was.
    pub(crate) fn changes(&self) -> u64 {
        self.lock().changes
    }

    /// While set, no watch can start, as past Linux's `max_user_instances`.
    pub fn refuse_watches(&self, reason: Option<&str>) {
        self.lock().refuse_watches = reason.map(str::to_owned);
    }

    /// Marks active watches on this machine degraded (modeling Linux
    /// `max_user_watches` exhaustion) and queues `WatchEvent::Overflow`.
    pub fn degrade_watches(&self, reason: &str) {
        let st = self.lock();
        for w in st.watches.iter().filter_map(Weak::upgrade) {
            let mut q = w.queue.lock().expect("watch lock");
            q.degraded = Some(reason.to_owned());
            q.paths.clear();
            q.in_flight.clear();
            q.overflow = true;
            w.notify.notify_one();
        }
    }

    pub fn trace(&self) -> u64 {
        self.lock().trace.value()
    }

    /// How often a file or a folder was synced on this machine.
    pub fn syncs(&self) -> u64 {
        self.lock().syncs
    }

    /// How much the engine has read from the files on this machine.
    pub fn bytes_read(&self) -> u64 {
        self.lock().bytes_read
    }

    /// The memory that the content of the files takes. A test that measures the engine's
    /// leaves it out.
    pub fn content_memory(&self) -> usize {
        let st = self.lock();
        let inodes = st.fss.iter().flat_map(|fs| fs.inodes.values());
        inodes
            .map(|inode| match &inode.body {
                Body::File { data, durable } => data.capacity() + durable.capacity(),
                _ => 0,
            })
            .sum()
    }

    /// How many files the engine has open.
    pub fn open_files(&self) -> usize {
        let st = self.lock();
        let inodes = st.fss.iter().flat_map(|fs| fs.inodes.values());
        inodes.map(|inode| inode.open_count).sum()
    }

    pub fn fired(&self) -> Fired {
        self.lock().fired
    }

    /// A person saves a file: in place, or by writing a new file and renaming
    /// it over the old one, as many editors do. Durable at once.
    pub fn user_write(&self, path: &Path, content: &[u8], by_rename: bool) -> io::Result<()> {
        if let Some(parent) = path.parent() {
            self.user_mkdir(parent)?;
        }
        let mut st = self.lock();
        st.trace
            .add(format!("user write {}", path.display()).as_bytes());
        let (fs, comps) = st.route(path)?;
        let now = st.now();
        let f = &mut st.fss[fs];
        let (dir, name) = f.parent(&comps, path)?;
        let in_place = match f.lookup(dir, name)? {
            Some(ino) => match &f.inode(ino).body {
                Body::Dir { .. } => {
                    return Err(io::Error::new(io::ErrorKind::IsADirectory, "is a folder"));
                }
                Body::File { data, .. } if !by_rename => Some((ino, data.len())),
                _ => None,
            },
            None => None,
        };
        let ino = match in_place {
            Some((ino, old)) => {
                f.room_for((content.len() as u64).saturating_sub(old as u64))?;
                ino
            }
            None => {
                f.room_for(content.len() as u64)?;
                let ino = f.alloc(
                    Body::File {
                        data: Vec::new(),
                        durable: Vec::new(),
                    },
                    now,
                );
                let key = f.key(name);
                f.entries_mut(dir)?.insert(key, (name.to_owned(), ino));
                f.touch(dir, now);
                ino
            }
        };
        let inode = f.inode_mut(ino);
        inode.body = Body::File {
            data: content.to_vec(),
            durable: content.to_vec(),
        };
        inode.attr.mtime = now;
        inode.attr.ctime = now;
        inode.durable_attr = inode.attr;
        st.persist_entry(path)?;
        st.emit(path);
        Ok(())
    }

    /// A person renames or moves an entry to a free name. Durable at once.
    pub fn user_rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        let mut st = self.lock();
        st.trace
            .add(format!("user rename {} {}", from.display(), to.display()).as_bytes());
        let same_name = |a: &Path, b: &Path| {
            let key = |p: &Path| Some(attnsync_kernel::fold_key(p.file_name()?.to_str()?));
            a.parent() == b.parent() && key(a) == key(b)
        };
        if same_name(from, to) {
            st.rename_case(from, to)?;
        } else {
            st.rename_noreplace(from, to)?;
        }
        st.persist_entry(from)?;
        st.persist_entry(to)?;
        // A loss that keeps this rename also keeps what was done in the folder before.
        st.sync_folders_from(to)
    }

    /// A person makes a symlink. Durable at once.
    pub fn user_symlink(&self, target: &Path, path: &Path) -> io::Result<()> {
        let mut st = self.lock();
        st.trace
            .add(format!("user symlink {}", path.display()).as_bytes());
        st.create(path, Body::Symlink(target.to_owned()))?;
        st.persist_entry(path)
    }

    /// A person deletes a file. Durable at once.
    pub fn user_remove(&self, path: &Path) -> io::Result<()> {
        let mut st = self.lock();
        st.trace
            .add(format!("user remove {}", path.display()).as_bytes());
        st.remove(path, false)?;
        st.persist_entry(path)
    }

    /// A person deletes an empty folder. Durable at once.
    pub fn user_remove_dir(&self, path: &Path) -> io::Result<()> {
        let mut st = self.lock();
        st.trace
            .add(format!("user remove dir {}", path.display()).as_bytes());
        st.remove(path, true)?;
        st.persist_entry(path)
    }

    /// Creates a folder and the folders above it, durable at once.
    pub fn user_mkdir(&self, path: &Path) -> io::Result<()> {
        let mut st = self.lock();
        let mut at = PathBuf::from("/");
        for c in components(path)? {
            at.push(&c);
            match st.lstat(&at) {
                Ok(m) if m.file_type == FileType::Dir => {
                    // What a person saved durably is at a path that is durable
                    // too, also through a folder the engine has just made.
                    if !st.entry_is_durable(&at)? {
                        st.persist_entry(&at)?;
                    }
                    continue;
                }
                Ok(_) => return Err(io::Error::new(io::ErrorKind::NotADirectory, "not a folder")),
                Err(_) => {}
            }
            st.create(
                &at,
                Body::Dir {
                    entries: Entries::new(),
                    durable: Entries::new(),
                },
            )?;
            st.persist_entry(&at)?;
        }
        Ok(())
    }

    /// Every file that has more than one name on a disk, with how many. No
    /// workload makes a hard link, so each one is an engine that left two copies
    /// which are really one: an edit of one changes the other.
    pub fn files_with_two_names(&self) -> Vec<(Vec<u8>, usize)> {
        let st = self.lock();
        let mut found = Vec::new();
        for f in &st.fss {
            let mut names: BTreeMap<u64, usize> = BTreeMap::new();
            for inode in f.inodes.values() {
                if let Body::Dir { entries, .. } = &inode.body {
                    for (_, ino) in entries.values() {
                        *names.entry(*ino).or_default() += 1;
                    }
                }
            }
            for (ino, count) in names.into_iter().filter(|(_, n)| *n > 1) {
                if let Body::File { data, .. } = &f.inode(ino).body {
                    found.push((data.clone(), count));
                }
            }
        }
        found
    }

    /// What a folder holds now, skipping the named entries at its top.
    pub fn tree(&self, root: &Path, skip: &[&str]) -> Tree {
        self.lock().tree(root, skip)
    }

    /// Whether a power loss now would take something from the files in a folder.
    pub fn has_unsynced(&self, root: &Path) -> bool {
        let mut unsynced = false;
        self.lock().walk(root, &[], |_, inode| {
            if let Body::File { data, durable } = &inode.body {
                unsynced |= data != durable;
            }
        });
        unsynced
    }

    /// When each file in a folder was changed.
    pub fn times(&self, root: &Path) -> BTreeMap<String, SystemTime> {
        let mut times = BTreeMap::new();
        self.lock().walk(root, &[], |path, inode| {
            if matches!(inode.body, Body::File { .. }) {
                times.insert(path, inode.attr.mtime);
            }
        });
        times
    }
}

impl MemDisk {
    async fn delay(&self) {
        let us = {
            let mut st = self.st.lock().expect("storage lock");
            let max = st.max_latency_us;
            st.rng.below(max + 1)
        };
        if us == 0 {
            tokio::task::yield_now().await;
        } else {
            sleep(Duration::from_micros(us)).await;
        }
    }

    fn lock(&self) -> io::Result<MutexGuard<'_, State>> {
        if self.life.is_dead() {
            return Err(crashed());
        }
        Ok(self.st.lock().expect("storage lock"))
    }

    async fn read<T>(&self, f: impl FnOnce(&mut State) -> io::Result<T>) -> io::Result<T> {
        self.delay().await;
        f(&mut *self.lock()?)
    }

    async fn write<T>(
        &self,
        op: &str,
        path: &Path,
        f: impl FnOnce(&mut State, Option<Tear>) -> io::Result<T>,
    ) -> io::Result<T> {
        self.write_or_fail(op, path, f, |_| {}).await
    }

    /// A write whose failure leaves a mark: `on_fail` runs when a Fail
    /// fault fires on it. If the returned future is dropped mid-delay, the
    /// mutation may still apply (drawn from the seed), matching `RealDisk`'s
    /// pool cancellation semantics.
    async fn write_or_fail<T>(
        &self,
        op: &str,
        path: &Path,
        f: impl FnOnce(&mut State, Option<Tear>) -> io::Result<T>,
        on_fail: impl FnOnce(&mut State),
    ) -> io::Result<T> {
        struct CancelApply<'a, F, O, T>
        where
            F: FnOnce(&mut State, Option<Tear>) -> io::Result<T>,
            O: FnOnce(&mut State),
        {
            disk: &'a MemDisk,
            op: &'a str,
            path: &'a Path,
            callbacks: Option<(F, O)>,
        }
        impl<F, O, T> Drop for CancelApply<'_, F, O, T>
        where
            F: FnOnce(&mut State, Option<Tear>) -> io::Result<T>,
            O: FnOnce(&mut State),
        {
            fn drop(&mut self) {
                if let Some((f, on_fail)) = self.callbacks.take()
                    && !self.disk.life.is_dead()
                    && let Ok(mut st) = self.disk.st.lock()
                    && st.rng.chance(50)
                {
                    let _ = st.apply_write(self.op, self.path, f, on_fail);
                }
            }
        }
        let mut guard = CancelApply {
            disk: self,
            op,
            path,
            callbacks: Some((f, on_fail)),
        };
        self.delay().await;
        let (f, on_fail) = guard.callbacks.take().expect("not dropped");
        let mut st = self.lock()?;
        st.apply_write(op, path, f, on_fail)
    }

    fn file(&self, (fs, ino): (usize, u64), path: &Path, writable: bool) -> MemFile {
        if let Ok(mut st) = self.lock()
            && let Some(inode) = st.fss[fs].inodes.get_mut(&ino)
        {
            inode.open_count += 1;
        }
        MemFile {
            disk: self.clone(),
            fs,
            ino,
            path: path.to_path_buf(),
            writable,
        }
    }
}

impl Disk for MemDisk {
    type File = MemFile;
    type Watch = MemWatch;

    fn db_backend(&self) -> DbBackend {
        DbBackend::Vfs(Arc::new(self.clone()))
    }

    async fn resolve_root(&self, path: &Path) -> io::Result<PathBuf> {
        self.read(|st| {
            let mut cur = path.to_path_buf();
            for _ in 0..40 {
                let (fs, comps) = st.route(&cur)?;
                let mount_prefix: Vec<String> = st
                    .mounts
                    .iter()
                    .find(|(_, id)| *id == fs)
                    .map(|(p, _)| p.clone())
                    .unwrap_or_default();
                let f = &st.fss[fs];
                let mut ino = f.root;
                let mut canonical: Vec<String> = mount_prefix;
                let mut followed = None;
                for (i, comp) in comps.iter().enumerate() {
                    let (spelling, next) =
                        f.lookup_entry(ino, comp)?.ok_or_else(|| not_found(&cur))?;
                    match &f.inode(next).body {
                        Body::Symlink(target) => {
                            let mut resolved = if target.is_absolute() {
                                target.clone()
                            } else {
                                let mut base = PathBuf::from("/");
                                for c in &canonical {
                                    base.push(c);
                                }
                                base.join(target)
                            };
                            for rest in &comps[i + 1..] {
                                resolved.push(rest);
                            }
                            followed = Some(resolved);
                            break;
                        }
                        _ => {
                            canonical.push(spelling.to_owned());
                            ino = next;
                        }
                    }
                }
                if let Some(next_path) = followed {
                    cur = next_path;
                    continue;
                }
                if !matches!(f.inode(ino).body, Body::Dir { .. }) {
                    return Err(io::Error::new(io::ErrorKind::NotADirectory, "not a folder"));
                }
                let mut out = PathBuf::from("/");
                for c in canonical {
                    out.push(c);
                }
                return Ok(out);
            }
            Err(symlink_error())
        })
        .await
    }

    async fn fs_behavior(&self, dir: &Path) -> io::Result<FsBehavior> {
        self.read(|st| {
            let (fs, ino) = st.resolve(dir)?;
            let f = &st.fss[fs];
            f.entries(ino)?;
            f.check_dir_writable(ino)?;
            Ok(FsBehavior {
                case_sensitive: !f.case_insensitive,
                normalization_sensitive: !f.normalization_insensitive,
            })
        })
        .await
    }

    async fn lstat(&self, path: &Path) -> io::Result<Meta> {
        self.read(|st| st.lstat(path)).await
    }

    async fn exact_name(&self, path: &Path) -> io::Result<OsString> {
        self.read(|st| st.exact_name(path)).await
    }

    async fn read_dir(&self, path: &Path) -> io::Result<Vec<DirEntry>> {
        self.read(|st| st.read_dir(path)).await
    }

    async fn read_link(&self, path: &Path) -> io::Result<PathBuf> {
        self.read(|st| st.read_link(path)).await
    }

    async fn open(&self, path: &Path) -> io::Result<MemFile> {
        let at = self.read(|st| st.open(path, false)).await?;
        Ok(self.file(at, path, false))
    }

    async fn open_rw(&self, path: &Path) -> io::Result<MemFile> {
        let at = self.read(|st| st.open(path, true)).await?;
        Ok(self.file(at, path, true))
    }

    async fn create_new(&self, path: &Path) -> io::Result<MemFile> {
        let at = self
            .write("create", path, |st, _| {
                st.create(
                    path,
                    Body::File {
                        data: Vec::new(),
                        durable: Vec::new(),
                    },
                )
            })
            .await?;
        Ok(self.file(at, path, true))
    }

    async fn swap(&self, a: &Path, b: &Path) -> io::Result<()> {
        self.write("swap", a, |st, _| st.swap(a, b)).await
    }

    async fn rename_noreplace(&self, from: &Path, to: &Path) -> io::Result<()> {
        self.write("rename", from, |st, _| st.rename_noreplace(from, to))
            .await
    }

    async fn rename_case(&self, from: &Path, to: &Path) -> io::Result<()> {
        self.write("rename_case", from, |st, _| st.rename_case(from, to))
            .await
    }

    async fn make_dir(&self, path: &Path) -> io::Result<()> {
        self.write("mkdir", path, |st, _| {
            st.create(
                path,
                Body::Dir {
                    entries: Entries::new(),
                    durable: Entries::new(),
                },
            )
            .map(|_| ())
        })
        .await
    }

    async fn remove_empty_dir(&self, path: &Path) -> io::Result<()> {
        self.write("rmdir", path, |st, _| st.remove(path, true))
            .await
    }

    async fn remove_file(&self, path: &Path) -> io::Result<()> {
        self.write("unlink", path, |st, _| st.remove(path, false))
            .await
    }

    async fn set_mode(&self, path: &Path, mode: u32) -> io::Result<()> {
        self.write("chmod", path, |st, _| {
            st.set_attr(path, |attr, ft| match ft {
                FileType::File | FileType::Dir => {
                    attr.mode = mode & 0o777;
                    Ok(())
                }
                FileType::Symlink => Err(symlink_error()),
            })
        })
        .await
    }

    async fn set_writable(&self, path: &Path, writable: bool) -> io::Result<()> {
        self.write("chmod_writable", path, |st, _| {
            st.set_attr(path, |attr, ft| match (ft, writable) {
                (FileType::File, true) => {
                    attr.mode |= 0o600;
                    Ok(())
                }
                (FileType::Dir, true) => {
                    attr.mode |= 0o200;
                    Ok(())
                }
                (FileType::File | FileType::Dir, false) => {
                    attr.mode &= !0o200;
                    Ok(())
                }
                (FileType::Symlink, _) => Err(symlink_error()),
            })
        })
        .await
    }

    async fn set_mtime(&self, path: &Path, mtime: SystemTime) -> io::Result<()> {
        self.write("utimes", path, |st, _| {
            st.set_attr(path, |attr, _| {
                attr.mtime = mtime;
                Ok(())
            })
        })
        .await
    }

    async fn make_symlink(&self, target: &Path, path: &Path) -> io::Result<()> {
        self.write("symlink", path, |st, _| {
            st.create(path, Body::Symlink(target.to_path_buf()))
                .map(|_| ())
        })
        .await
    }

    async fn free_space(&self, path: &Path) -> io::Result<Space> {
        self.read(|st| {
            let (fs, ino) = st.resolve(path)?;
            if matches!(st.fss[fs].inode(ino).body, Body::Symlink(_)) {
                return Err(symlink_error());
            }
            let f = &st.fss[fs];
            Ok(Space {
                available: f.capacity.saturating_sub(f.used()),
                total: f.capacity,
            })
        })
        .await
    }

    async fn sync_dir(&self, path: &Path) -> io::Result<()> {
        self.write("fsync dir", path, |st, _| st.sync_dir(path))
            .await
    }

    async fn watch(&self, root: &Path) -> io::Result<MemWatch> {
        self.read(|st| {
            if let Some(reason) = &st.refuse_watches {
                return Err(io::Error::other(reason.clone()));
            }
            let (fs, ino) = st.resolve(root)?;
            st.fss[fs].entries(ino)?;
            let (_, comps) = st.route(root)?;
            let root_keys = st.fss[fs].keys(&comps);
            let mut follows = BTreeSet::from([ino]);
            follows.extend(st.resolve(&root.join(".attn")).ok().map(|(_, ino)| ino));
            let shared = Arc::new(WatchShared {
                fs,
                root_keys,
                root_ino: ino,
                watch_capacity: st.watch_capacity,
                watch_lag_us: st.watch_lag_us,
                life: self.life.clone(),
                queue: Mutex::new(WatchQueue {
                    follows,
                    ..WatchQueue::default()
                }),
                notify: Notify::new(),
            });
            st.watches.push(Arc::downgrade(&shared));
            Ok(MemWatch(shared, self.clone()))
        })
        .await
    }
}

/// An open file. It works until its life ends.
pub struct MemFile {
    disk: MemDisk,
    fs: usize,
    ino: u64,
    path: PathBuf,
    writable: bool,
}

impl MemFile {
    fn check_writable(&self) -> io::Result<()> {
        if self.writable {
            Ok(())
        } else {
            Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "opened to read",
            ))
        }
    }
}

impl Drop for MemFile {
    fn drop(&mut self) {
        if let Ok(mut st) = self.disk.lock() {
            if let Some(inode) = st.fss[self.fs].inodes.get_mut(&self.ino) {
                inode.open_count = inode.open_count.saturating_sub(1);
            }
            st.fss[self.fs].reclaim_unreferenced_inodes();
        }
    }
}

impl MemFile {
    async fn read_at_once(&mut self, offset: u64, len: usize) -> io::Result<Vec<u8>> {
        let (fs, ino) = (self.fs, self.ino);
        self.disk
            .read(|st| {
                let data = st.file_mut(fs, ino).0;
                let start = usize::try_from(offset)
                    .unwrap_or(usize::MAX)
                    .min(data.len());
                let end = start.saturating_add(len).min(data.len());
                let bytes = data[start..end].to_vec();
                st.bytes_read += bytes.len() as u64;
                Ok(bytes)
            })
            .await
    }
}

impl DiskFile for MemFile {
    /// Others can write in the middle of a large read, as on a real disk.
    async fn read_at(&mut self, offset: u64, len: usize) -> io::Result<Vec<u8>> {
        const AT_ONCE: usize = 64 << 10;
        let first = if len > AT_ONCE { len / 2 } else { len };
        let mut bytes = self.read_at_once(offset, first).await?;
        if first < len && bytes.len() == first {
            let rest = self.read_at_once(offset + first as u64, len - first);
            bytes.extend(rest.await?);
        }
        Ok(bytes)
    }

    async fn write_at(&mut self, offset: u64, data: &[u8]) -> io::Result<()> {
        self.check_writable()?;
        let (fs, ino) = (self.fs, self.ino);
        let path = self.path.clone();
        self.disk
            .write("write", &self.path, |st, tear| {
                st.write_at(fs, ino, offset, data, tear)?;
                st.emit(&path);
                Ok(())
            })
            .await
    }

    async fn set_len(&mut self, len: u64) -> io::Result<()> {
        self.check_writable()?;
        let (fs, ino) = (self.fs, self.ino);
        let path = self.path.clone();
        self.disk
            .write("truncate", &self.path, |st, _| {
                st.set_file_len(fs, ino, &path, len)
            })
            .await
    }

    async fn sync(&mut self) -> io::Result<()> {
        let (fs, ino) = (self.fs, self.ino);
        self.disk
            .write_or_fail(
                "fsync",
                &self.path,
                |st, _| st.sync_file(fs, ino),
                |st| st.writeback_failed(fs, ino),
            )
            .await
    }

    async fn meta(&mut self) -> io::Result<Meta> {
        let (fs, ino) = (self.fs, self.ino);
        self.disk.read(|st| Ok(st.meta(fs, ino))).await
    }
}

impl State {
    fn set_file_len(&mut self, fs: usize, ino: u64, path: &Path, len: u64) -> io::Result<()> {
        let len = usize::try_from(len)
            .map_err(|_| io::Error::new(io::ErrorKind::FileTooLarge, "length"))?;
        let old = self.file_mut(fs, ino).0.len();
        self.fss[fs].room_for(len.saturating_sub(old) as u64)?;
        let now = self.now();
        self.file_mut(fs, ino).0.resize(len, 0);
        self.fss[fs].inode_mut(ino).writeback_lost.truncate(len);
        self.fss[fs].touch(ino, now);
        self.emit(path);
        Ok(())
    }

    fn sync_file(&mut self, fs: usize, ino: u64) -> io::Result<()> {
        let Inode {
            body,
            attr,
            durable_attr,
            writeback_lost,
            ..
        } = self.fss[fs].inode_mut(ino);
        if let Body::File { data, durable } = body {
            if writeback_lost.is_empty() {
                durable.clone_from(data);
                *durable_attr = *attr;
                return Ok(());
            }
            let old = std::mem::take(durable);
            *durable = data
                .iter()
                .enumerate()
                .map(|(i, b)| match writeback_lost.get(i) {
                    Some(true) => old.get(i).copied().unwrap_or(0),
                    _ => *b,
                })
                .collect();
        }
        *durable_attr = *attr;
        Ok(())
    }
}

struct MemVfsFile {
    disk: MemDisk,
    fs: usize,
    ino: u64,
    path: PathBuf,
    writable: bool,
}

impl Drop for MemVfsFile {
    fn drop(&mut self) {
        if let Ok(mut st) = self.disk.lock() {
            if let Some(inode) = st.fss[self.fs].inodes.get_mut(&self.ino) {
                inode.open_count = inode.open_count.saturating_sub(1);
            }
            st.fss[self.fs].reclaim_unreferenced_inodes();
        }
    }
}

impl VfsFile for MemVfsFile {
    fn read_at(&mut self, offset: u64, buf: &mut [u8]) -> io::Result<usize> {
        let mut st = self.disk.lock()?;
        let data = st.file_mut(self.fs, self.ino).0;
        let start = usize::try_from(offset)
            .unwrap_or(usize::MAX)
            .min(data.len());
        let avail = data.len() - start;
        let n = avail.min(buf.len());
        buf[..n].copy_from_slice(&data[start..start + n]);
        Ok(n)
    }

    /// Writes `bytes` at `offset`. On `Tear`, only a prefix `0..keep` within
    /// `[offset..offset + bytes.len()]` is written — untouched bytes outside
    /// that range (even in the same 4096-byte sector) are never corrupted,
    /// honoring SQLite's `SQLITE_IOCAP_POWERSAFE_OVERWRITE` contract.
    fn write_at(&mut self, offset: u64, data: &[u8]) -> io::Result<()> {
        if !self.writable {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "opened read-only",
            ));
        }
        let (fs, ino) = (self.fs, self.ino);
        let path = self.path.clone();
        let mut st = self.disk.lock()?;
        st.apply_write(
            "write",
            &path,
            |st, tear| {
                st.write_at(fs, ino, offset, data, tear)?;
                st.emit(&path);
                Ok(())
            },
            |_| {},
        )
    }

    fn set_len(&mut self, len: u64) -> io::Result<()> {
        if !self.writable {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "opened read-only",
            ));
        }
        let (fs, ino) = (self.fs, self.ino);
        let path = self.path.clone();
        let mut st = self.disk.lock()?;
        st.apply_write(
            "truncate",
            &path,
            |st, _| st.set_file_len(fs, ino, &path, len),
            |_| {},
        )
    }

    fn file_size(&mut self) -> io::Result<u64> {
        let mut st = self.disk.lock()?;
        Ok(st.file_mut(self.fs, self.ino).0.len() as u64)
    }

    fn sync(&mut self) -> io::Result<()> {
        let (fs, ino) = (self.fs, self.ino);
        let path = self.path.clone();
        let mut st = self.disk.lock()?;
        st.apply_write(
            "fsync",
            &path,
            |st, _| st.sync_file(fs, ino),
            |st| st.writeback_failed(fs, ino),
        )
    }
}

impl VfsDisk for MemDisk {
    fn delay(&self) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        Box::pin(MemDisk::delay(self))
    }

    fn storage_id(&self) -> u64 {
        self.st.lock().expect("storage lock").id
    }

    fn is_alive(&self) -> bool {
        !self.life.is_dead()
    }

    fn lock_key(&self, path: &Path) -> io::Result<String> {
        let st = self.st.lock().expect("storage lock");
        let (fs, comps) = st.route(path)?;
        let keys = st.fss[fs].keys(&comps);
        Ok(format!("{fs}:/{}", keys.join("/")))
    }

    fn now(&self) -> SystemTime {
        self.st.lock().expect("storage lock").now()
    }

    fn open_file(
        &self,
        path: &Path,
        create: bool,
        excl: bool,
        read_only: bool,
    ) -> io::Result<(Box<dyn VfsFile>, bool)> {
        let mut st = self.lock()?;
        match st.resolve(path) {
            Ok((fs, ino)) => {
                if create && excl {
                    return Err(io::Error::new(
                        io::ErrorKind::AlreadyExists,
                        format!("{} already exists", path.display()),
                    ));
                }
                let inode = st.fss[fs].inode(ino);
                match &inode.body {
                    Body::File { .. } => {}
                    Body::Dir { .. } => {
                        return Err(io::Error::new(
                            io::ErrorKind::IsADirectory,
                            format!("{} is a folder", path.display()),
                        ));
                    }
                    Body::Symlink(_) => return Err(symlink_error()),
                }
                if !inode.attr.owner_readable() {
                    return Err(io::Error::new(
                        io::ErrorKind::PermissionDenied,
                        format!("{} is not readable", path.display()),
                    ));
                }
                if !read_only && !inode.attr.owner_writable() {
                    return Err(io::Error::new(
                        io::ErrorKind::PermissionDenied,
                        format!("{} is read-only", path.display()),
                    ));
                }
                st.may_drop_lost_pages(fs, ino);
                if let Some(inode) = st.fss[fs].inodes.get_mut(&ino) {
                    inode.open_count += 1;
                }
                Ok((
                    Box::new(MemVfsFile {
                        disk: self.clone(),
                        fs,
                        ino,
                        path: path.to_path_buf(),
                        writable: !read_only,
                    }),
                    false,
                ))
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound && create => {
                let (fs, ino) = st.apply_write(
                    "create",
                    path,
                    |st, _| {
                        st.create(
                            path,
                            Body::File {
                                data: Vec::new(),
                                durable: Vec::new(),
                            },
                        )
                    },
                    |_| {},
                )?;
                if let Some(inode) = st.fss[fs].inodes.get_mut(&ino) {
                    inode.open_count += 1;
                }
                Ok((
                    Box::new(MemVfsFile {
                        disk: self.clone(),
                        fs,
                        ino,
                        path: path.to_path_buf(),
                        writable: !read_only,
                    }),
                    true,
                ))
            }
            Err(e) => Err(e),
        }
    }

    fn delete_file(&self, path: &Path) -> io::Result<()> {
        let mut st = self.lock()?;
        st.apply_write("remove", path, |st, _| st.remove(path, false), |_| {})
    }

    fn access(&self, path: &Path, mode: VfsAccess) -> io::Result<bool> {
        let st = self.lock()?;
        match st.resolve(path) {
            Ok((fs, ino)) => {
                let inode = st.fss[fs].inode(ino);
                Ok(match mode {
                    VfsAccess::Exists => true,
                    VfsAccess::Read => {
                        matches!(inode.body, Body::File { .. }) && inode.attr.owner_readable()
                    }
                    VfsAccess::ReadWrite => {
                        matches!(inode.body, Body::File { .. })
                            && inode.attr.owner_readable()
                            && inode.attr.owner_writable()
                    }
                })
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(false),
            Err(e) => Err(e),
        }
    }

    fn sync_dir(&self, path: &Path) -> io::Result<()> {
        let mut st = self.lock()?;
        st.apply_write("fsync dir", path, |st, _| st.sync_dir(path), |_| {})
    }

    fn rename_noreplace(&self, from: &Path, to: &Path) -> io::Result<()> {
        let mut st = self.lock()?;
        st.apply_write(
            "rename_noreplace",
            to,
            |st, _| st.rename_noreplace(from, to),
            |_| {},
        )
    }

    fn drop_should_apply(&self) -> bool {
        if self.life.is_dead() {
            return false;
        }
        self.st
            .lock()
            .map(|mut st| st.rng.chance(50))
            .unwrap_or(false)
    }

    fn next_init_id(&self) -> u64 {
        let mut st = self.st.lock().expect("storage lock");
        st.init_seq += 1;
        st.init_seq
    }

    fn list_dir_names(&self, dir: &Path) -> io::Result<Vec<String>> {
        let st = self.lock()?;
        let (fs, ino) = st.resolve(dir)?;
        let entries = st.fss[fs].entries(ino)?;
        if !st.fss[fs].inode(ino).attr.owner_readable() {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "directory is not readable",
            ));
        }
        Ok(entries.values().map(|(name, _)| name.clone()).collect())
    }

    fn checkpoint_should_cancel(&self) -> bool {
        if self.life.is_dead() {
            return false;
        }
        self.st
            .lock()
            .map(|mut st| st.rng.chance(15))
            .unwrap_or(false)
    }
}

struct WatchShared {
    fs: usize,
    root_keys: Vec<String>,
    root_ino: u64,
    watch_capacity: usize,
    watch_lag_us: u64,
    life: Arc<Life>,
    queue: Mutex<WatchQueue>,
    notify: Notify,
}

#[derive(Default)]
struct WatchQueue {
    paths: BTreeSet<PathBuf>,
    in_flight: Vec<InFlight>,
    /// The folders whose entries it hears of, by inode as inotify does.
    follows: BTreeSet<u64>,
    overflow: bool,
    degraded: Option<String>,
    lose_next_barrier: bool,
    /// It hears of nothing, its own barriers included. So does one whose root's name
    /// another folder took, because a watch follows the folder and not the name.
    is_deaf: bool,
}

/// What changed, and the folders to stop following.
type Event = (PathBuf, Vec<u64>);

struct InFlight {
    at: Instant,
    /// A barrier does not wait for it.
    is_late: bool,
    event: Event,
}

impl WatchQueue {
    fn deliver(&mut self, (path, moved): Event, cap: usize) {
        self.follows.retain(|f| !moved.contains(f));
        if !self.overflow {
            self.paths.insert(path);
            if self.paths.len() > cap {
                self.paths.clear();
                self.overflow = true;
            }
        }
    }

    fn flush_ready(&mut self, now: Instant, cap: usize) -> Option<Instant> {
        if self.in_flight.is_empty() {
            return None;
        }
        let mut next_at: Option<Instant> = None;
        let pending = std::mem::take(&mut self.in_flight);
        for coming in pending {
            let at = coming.at;
            if at <= now {
                self.deliver(coming.event, cap);
            } else {
                next_at = Some(match next_at {
                    Some(prev) => prev.min(at),
                    None => at,
                });
                self.in_flight.push(coming);
            }
        }
        next_at
    }
}

/// Changes in the folders it follows, with optional delivery lag
/// (`watch_lag_us`).
pub struct MemWatch(Arc<WatchShared>, MemDisk);

impl Watch for MemWatch {
    async fn follow(&self, dir: &Path) {
        let followed = self.1.read(|st| {
            let (fs, ino) = st.resolve(dir)?;
            st.fss[fs].entries(ino)?;
            if fs == self.0.fs {
                self.0.queue.lock().expect("watch lock").follows.insert(ino);
            }
            Ok(())
        });
        // Like a folder that is gone, a dead machine is reported elsewhere.
        let _ = followed.await;
    }

    async fn next(&self) -> io::Result<WatchEvent> {
        loop {
            if self.0.life.is_dead() {
                return Err(crashed());
            }
            let notified = self.0.notify.notified();
            tokio::pin!(notified);
            let wake_at = {
                let mut q = self.0.queue.lock().expect("watch lock");
                let next_at = q.flush_ready(sim_instant(), self.0.watch_capacity);
                if q.overflow {
                    q.overflow = false;
                    q.paths.clear();
                    return Ok(WatchEvent::Overflow);
                }
                if !q.paths.is_empty() {
                    let paths = std::mem::take(&mut q.paths).into_iter().collect();
                    return Ok(WatchEvent::Changed(paths));
                }
                notified.as_mut().enable();
                next_at
            };
            match wake_at {
                Some(at) => {
                    let wait = at.saturating_duration_since(sim_instant());
                    tokio::select! {
                        () = notified => {}
                        () = sleep(wait) => {}
                    }
                }
                None => notified.await,
            }
        }
    }

    fn pending(&self) -> bool {
        let mut q = self.0.queue.lock().expect("watch lock");
        q.flush_ready(sim_instant(), self.0.watch_capacity);
        q.overflow || !q.paths.is_empty()
    }

    async fn barrier(&self) -> io::Result<()> {
        if self.0.life.is_dead() {
            return Err(crashed());
        }
        let lose_cookie = {
            let mut q = self.0.queue.lock().expect("watch lock");
            if let Some(reason) = &q.degraded {
                return Err(io::Error::other(format!("watch degraded: {reason}")));
            }
            std::mem::take(&mut q.lose_next_barrier) || q.is_deaf
        };
        if lose_cookie {
            // Simulate a lost barrier cookie (e.g. replaced root): wait until
            // the machine dies or the caller's Clock deadline cancels us.
            loop {
                if self.0.life.is_dead() {
                    return Err(crashed());
                }
                let notified = self.0.notify.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                if self.0.life.is_dead() {
                    return Err(crashed());
                }
                notified.await;
            }
        }
        if self.0.watch_lag_us == 0 {
            return Ok(());
        }
        let target = {
            let q = self.0.queue.lock().expect("watch lock");
            let in_time = q.in_flight.iter().filter(|e| !e.is_late);
            let max_in_flight = in_time.map(|e| e.at).max();
            let floor = sim_instant() + Duration::from_micros(self.0.watch_lag_us);
            max_in_flight.map_or(floor, |m| m.max(floor))
        };
        let wait = target.saturating_duration_since(sim_instant());
        if !wait.is_zero() {
            sleep(wait).await;
        }
        if self.0.life.is_dead() {
            return Err(crashed());
        }
        let mut q = self.0.queue.lock().expect("watch lock");
        if let Some(reason) = &q.degraded {
            return Err(io::Error::other(format!("watch degraded: {reason}")));
        }
        q.flush_ready(target, self.0.watch_capacity);
        Ok(())
    }

    fn degraded(&self) -> Option<String> {
        self.0.queue.lock().expect("watch lock").degraded.clone()
    }
}
