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
//!   does. A rename between two folders is durable on each side separately, so
//!   after a power loss the file can be under both names or under neither: the
//!   pessimistic reading of POSIX, which an engine must survive.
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

use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsString;
use std::io;
use std::path::{Component, Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard, Weak};
use std::time::{Duration, SystemTime};

use attnsync_clock::Clock;
use attnsync_disk::{DirEntry, Disk, DiskFile, FileType, Meta, Watch, WatchEvent};
use tokio::sync::Notify;

use crate::clock::{SimClock, sleep};
use crate::life::Life;
use crate::rng::{Fnv, Rng};

#[derive(Clone, Debug)]
pub struct StorageConfig {
    /// Names that differ only by case are the same name, as on macOS.
    pub case_insensitive: bool,
    /// Mount a second filesystem at this path.
    pub second_fs: Option<PathBuf>,
    /// Bytes each filesystem holds.
    pub capacity: u64,
    /// The longest a call waits before it applies, in microseconds.
    pub max_latency_us: u64,
    /// Changes a watch holds before it reports an overflow.
    pub watch_capacity: usize,
}

impl Default for StorageConfig {
    fn default() -> Self {
        Self {
            case_insensitive: false,
            second_fs: None,
            capacity: 1 << 30,
            max_latency_us: 2_000,
            watch_capacity: 1_024,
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

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Item {
    File { content: Vec<u8>, exec: bool },
    Dir,
    Symlink(PathBuf),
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

struct State {
    fss: Vec<Fs>,
    /// Mount points as path components, longest first.
    mounts: Vec<(Vec<String>, usize)>,
    clock: SimClock,
    rng: Rng,
    max_latency_us: u64,
    watch_capacity: usize,
    life: Arc<Life>,
    death: Option<Death>,
    fault: Option<Armed>,
    watches: Vec<Weak<WatchShared>>,
    trace: Fnv,
    fired: Fired,
}

/// Faults that fired on a machine.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Fired {
    pub crashes: u64,
    /// Crashes that lost every write not yet durable.
    pub losses: u64,
    pub torn: u64,
    pub failed_writes: u64,
}

struct Armed {
    fault: Fault,
    seen: u64,
}

struct Fs {
    dev: u64,
    inodes: BTreeMap<u64, Inode>,
    next: u64,
    root: u64,
    capacity: u64,
    case_insensitive: bool,
    /// Folder syncs so far, to order them.
    syncs: u64,
}

#[derive(Clone)]
struct Inode {
    body: Body,
    attr: Attr,
    durable_attr: Attr,
    /// A folder's place in the order of folder syncs; 0 if never synced.
    synced: u64,
    /// Per byte of a file: a failed fsync dropped its write, so no later
    /// fsync makes it durable until it is written again (Linux marks the
    /// pages clean when write-back fails).
    writeback_lost: Vec<bool>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct Attr {
    exec: bool,
    mtime: SystemTime,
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
    fn new(dev: u64, cfg: &StorageConfig, now: SystemTime) -> Self {
        let attr = Attr {
            exec: false,
            mtime: now,
        };
        let root = Inode {
            body: Body::Dir {
                entries: Entries::new(),
                durable: Entries::new(),
            },
            attr,
            durable_attr: attr,
            synced: 0,
            writeback_lost: Vec::new(),
        };
        Self {
            dev,
            inodes: BTreeMap::from([(1, root)]),
            next: 2,
            root: 1,
            capacity: cfg.capacity,
            case_insensitive: cfg.case_insensitive,
            syncs: 0,
        }
    }

    fn key(&self, name: &str) -> String {
        if self.case_insensitive {
            name.to_lowercase()
        } else {
            name.to_owned()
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
            _ => Err(io::Error::new(io::ErrorKind::NotADirectory, "not a folder")),
        }
    }

    fn entries_mut(&mut self, ino: u64) -> io::Result<&mut Entries> {
        match &mut self.inode_mut(ino).body {
            Body::Dir { entries, .. } => Ok(entries),
            _ => Err(io::Error::new(io::ErrorKind::NotADirectory, "not a folder")),
        }
    }

    fn lookup(&self, dir: u64, name: &str) -> io::Result<Option<u64>> {
        Ok(self.entries(dir)?.get(&self.key(name)).map(|(_, ino)| *ino))
    }

    /// The inode at `comps`, following no symlink.
    fn walk(&self, comps: &[String]) -> io::Result<Option<u64>> {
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
        if let Body::File { durable, .. } = &mut body {
            durable.clear();
        }
        let ino = self.next;
        self.next += 1;
        let attr = Attr {
            exec: false,
            mtime: now,
        };
        self.inodes.insert(
            ino,
            Inode {
                body,
                attr,
                durable_attr: attr,
                synced: 0,
                writeback_lost: Vec::new(),
            },
        );
        ino
    }

    fn touch(&mut self, ino: u64, now: SystemTime) {
        self.inode_mut(ino).attr.mtime = now;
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

    /// Power loss: every change not durable is gone. A rename is one
    /// transaction on a real filesystem, so it never leaves an inode under
    /// two names: when two folders synced apart both name an inode, the
    /// folder synced last keeps it.
    fn lose_unsynced(&mut self) {
        // The winning durable name of every inode: (folder's sync, folder, key).
        let mut name: BTreeMap<u64, (u64, u64, String)> = BTreeMap::new();
        let mut seen = BTreeSet::from([self.root]);
        let mut stack = vec![self.root];
        while let Some(dir) = stack.pop() {
            let inode = self.inode(dir);
            let Body::Dir { durable, .. } = &inode.body else {
                continue;
            };
            for (key, (_, ino)) in durable {
                if name
                    .get(ino)
                    .is_none_or(|(synced, ..)| inode.synced > *synced)
                {
                    name.insert(*ino, (inode.synced, dir, key.clone()));
                }
                if seen.insert(*ino) {
                    stack.push(*ino);
                }
            }
        }
        let mut kept = BTreeMap::new();
        let mut stack = vec![self.root];
        while let Some(ino) = stack.pop() {
            let mut inode = self.inode(ino).clone();
            inode.attr = inode.durable_attr;
            inode.writeback_lost.clear();
            match &mut inode.body {
                Body::File { data, durable } => *data = durable.clone(),
                Body::Dir { entries, durable } => {
                    durable.retain(|key, (_, child)| {
                        name.get(child)
                            .is_some_and(|(_, d, k)| *d == ino && k == key)
                    });
                    *entries = durable.clone();
                    stack.extend(entries.values().map(|(_, i)| *i));
                }
                Body::Symlink(_) => {}
            }
            kept.insert(ino, inode);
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

    fn emit(&mut self, path: &Path) {
        let comps = match components(path) {
            Ok(c) => c,
            Err(_) => return,
        };
        let cap = self.watch_capacity;
        self.watches.retain(|w| {
            let Some(w) = w.upgrade() else { return false };
            if comps.starts_with(&w.root) {
                let mut q = w.queue.lock().expect("watch lock");
                if !q.overflow {
                    q.paths.push(path.to_path_buf());
                    if q.paths.len() > cap {
                        q.paths.clear();
                        q.overflow = true;
                    }
                }
                w.notify.notify_one();
            }
            true
        });
    }

    fn die(&mut self, lose_unsynced: bool) {
        self.death = Some(Death { lose_unsynced });
        self.life.end();
        if lose_unsynced {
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
            exec: inode.attr.exec,
            mtime: inode.attr.mtime,
            inode: ino,
            device: f.dev,
        }
    }

    fn resolve(&self, path: &Path) -> io::Result<(usize, u64)> {
        let (fs, comps) = self.route(path)?;
        let ino = self.fss[fs].walk(&comps)?.ok_or_else(|| not_found(path))?;
        Ok((fs, ino))
    }

    fn lstat(&self, path: &Path) -> io::Result<Meta> {
        let (fs, ino) = self.resolve(path)?;
        Ok(self.meta(fs, ino))
    }

    fn read_dir(&mut self, path: &Path) -> io::Result<Vec<DirEntry>> {
        let (fs, ino) = self.resolve(path)?;
        let f = &self.fss[fs];
        let mut out: Vec<DirEntry> = f
            .entries(ino)?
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

    fn open(&self, path: &Path) -> io::Result<(usize, u64)> {
        let (fs, ino) = self.resolve(path)?;
        match &self.fss[fs].inode(ino).body {
            Body::File { .. } => Ok((fs, ino)),
            Body::Dir { .. } => Err(io::Error::new(io::ErrorKind::IsADirectory, "is a folder")),
            Body::Symlink(_) => Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "is a symlink, which is never followed",
            )),
        }
    }

    fn create(&mut self, path: &Path, body: Body) -> io::Result<(usize, u64)> {
        let (fs, comps) = self.route(path)?;
        let now = self.now();
        let f = &mut self.fss[fs];
        let (dir, name) = f.parent(&comps, path)?;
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
        let now = self.now();
        let f = &mut self.fss[fs];
        let (da, na) = f.parent(&ca, a)?;
        let (db, nb) = f.parent(&cb, b)?;
        let ia = f.lookup(da, na)?.ok_or_else(|| not_found(a))?;
        let ib = f.lookup(db, nb)?.ok_or_else(|| not_found(b))?;
        let (ka, kb) = (f.key(na), f.key(nb));
        f.entries_mut(da)?.get_mut(&ka).expect("looked up").1 = ib;
        f.entries_mut(db)?.get_mut(&kb).expect("looked up").1 = ia;
        f.touch(da, now);
        f.touch(db, now);
        self.emit(a);
        self.emit(b);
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
        let ino = f.lookup(df, nf)?.ok_or_else(|| not_found(from))?;
        if f.lookup(dt, nt)?.is_some() {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                format!("{} exists", to.display()),
            ));
        }
        let kf = f.key(nf);
        let kt = f.key(nt);
        f.entries_mut(df)?.remove(&kf);
        f.entries_mut(dt)?.insert(kt, (nt.to_owned(), ino));
        f.touch(df, now);
        f.touch(dt, now);
        self.emit(from);
        self.emit(to);
        Ok(())
    }

    fn remove(&mut self, path: &Path, want_dir: bool) -> io::Result<()> {
        let (fs, comps) = self.route(path)?;
        let now = self.now();
        let f = &mut self.fss[fs];
        let (dir, name) = f.parent(&comps, path)?;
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
        f.touch(dir, now);
        self.emit(path);
        Ok(())
    }

    fn set_attr(
        &mut self,
        path: &Path,
        set: impl FnOnce(&mut Attr, bool) -> io::Result<()>,
    ) -> io::Result<()> {
        let (fs, ino) = self.resolve(path)?;
        let inode = self.fss[fs].inode_mut(ino);
        let is_file = matches!(inode.body, Body::File { .. });
        set(&mut inode.attr, is_file)?;
        self.emit(path);
        Ok(())
    }

    /// Makes durable the one entry at `path` in its folder, as it is now
    /// (present or gone), and nothing else in that folder. The workload's own
    /// writes use it, so they never make the engine's pending names durable.
    fn persist_entry(&mut self, path: &Path) -> io::Result<()> {
        let (fs, comps) = self.route(path)?;
        let f = &mut self.fss[fs];
        let (dir, name) = f.parent(&comps, path)?;
        let key = f.key(name);
        let Body::Dir { entries, durable } = &mut f.inode_mut(dir).body else {
            return Err(io::Error::new(io::ErrorKind::NotADirectory, "not a folder"));
        };
        match entries.get(&key) {
            Some(entry) => durable.insert(key, entry.clone()),
            None => durable.remove(&key),
        };
        Ok(())
    }

    fn sync_dir(&mut self, path: &Path) -> io::Result<()> {
        let (fs, ino) = self.resolve(path)?;
        let f = &mut self.fss[fs];
        f.syncs += 1;
        let synced = f.syncs;
        let inode = f.inode_mut(ino);
        match &mut inode.body {
            Body::Dir { entries, durable } => *durable = entries.clone(),
            _ => return Err(io::Error::new(io::ErrorKind::NotADirectory, "not a folder")),
        }
        inode.durable_attr = inode.attr;
        inode.synced = synced;
        Ok(())
    }

    /// A failed fsync: every byte of the file not yet durable is dropped
    /// from write-back for good.
    fn writeback_failed(&mut self, fs: usize, ino: u64) {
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
        let mut fss = vec![Fs::new(1, cfg, now)];
        let mut mounts = Vec::new();
        if let Some(at) = &cfg.second_fs {
            fss.push(Fs::new(2, cfg, now));
            mounts.push((components(at).expect("mount point is absolute"), 1));
        }
        let st = State {
            fss,
            mounts,
            clock,
            rng,
            max_latency_us: cfg.max_latency_us,
            watch_capacity: cfg.watch_capacity,
            life: Life::new(),
            death: None,
            fault: None,
            watches: Vec::new(),
            trace: Fnv::default(),
            fired: Fired::default(),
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

    pub fn trace(&self) -> u64 {
        self.lock().trace.value()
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
        inode.durable_attr = inode.attr;
        st.persist_entry(path)?;
        st.emit(path);
        Ok(())
    }

    /// A person deletes a file. Durable at once.
    pub fn user_remove(&self, path: &Path) -> io::Result<()> {
        let mut st = self.lock();
        st.trace
            .add(format!("user remove {}", path.display()).as_bytes());
        st.remove(path, false)?;
        st.persist_entry(path)
    }

    /// Creates a folder and the folders above it, durable at once.
    pub fn user_mkdir(&self, path: &Path) -> io::Result<()> {
        let mut st = self.lock();
        let mut at = PathBuf::from("/");
        for c in components(path)? {
            at.push(&c);
            match st.lstat(&at) {
                Ok(m) if m.file_type == FileType::Dir => continue,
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

    /// What a folder holds now, skipping the named entries at its top.
    pub fn tree(&self, root: &Path, skip: &[&str]) -> Tree {
        let st = self.lock();
        let mut tree = Tree::new();
        let Ok((fs, ino)) = st.resolve(root) else {
            return tree;
        };
        let f = &st.fss[fs];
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
                let item = match &inode.body {
                    Body::File { data, .. } => Item::File {
                        content: data.clone(),
                        exec: inode.attr.exec,
                    },
                    Body::Dir { .. } => {
                        stack.push((rel.clone(), *child));
                        Item::Dir
                    }
                    Body::Symlink(t) => Item::Symlink(t.clone()),
                };
                tree.insert(rel, item);
            }
        }
        tree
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
    /// fault fires on it.
    async fn write_or_fail<T>(
        &self,
        op: &str,
        path: &Path,
        f: impl FnOnce(&mut State, Option<Tear>) -> io::Result<T>,
        on_fail: impl FnOnce(&mut State),
    ) -> io::Result<T> {
        self.delay().await;
        let mut st = self.lock()?;
        // The time too, so a replay that drifts in time shows in the digest.
        let at = st.now();
        st.trace
            .add(format!("{op} {} {at:?}", path.display()).as_bytes());
        match st.fault_for(path) {
            None => f(&mut st, None),
            Some(FaultKind::Fail) => {
                on_fail(&mut st);
                Err(io::Error::other(format!(
                    "simulated write failure: {op} {}",
                    path.display()
                )))
            }
            Some(FaultKind::CrashBefore { lose_unsynced }) => {
                st.die(lose_unsynced);
                Err(crashed())
            }
            Some(FaultKind::CrashAfter { lose_unsynced }) => {
                let _ = f(&mut st, None);
                st.die(lose_unsynced);
                Err(crashed())
            }
            Some(FaultKind::Torn { lose_unsynced }) => {
                let _ = f(&mut st, Some(Tear { lose_unsynced }));
                st.die(lose_unsynced);
                Err(crashed())
            }
        }
    }

    fn file(&self, (fs, ino): (usize, u64), path: &Path, writable: bool) -> MemFile {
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

    async fn lstat(&self, path: &Path) -> io::Result<Meta> {
        self.read(|st| st.lstat(path)).await
    }

    async fn read_dir(&self, path: &Path) -> io::Result<Vec<DirEntry>> {
        self.read(|st| st.read_dir(path)).await
    }

    async fn read_link(&self, path: &Path) -> io::Result<PathBuf> {
        self.read(|st| st.read_link(path)).await
    }

    async fn open(&self, path: &Path) -> io::Result<MemFile> {
        let at = self.read(|st| st.open(path)).await?;
        Ok(self.file(at, path, false))
    }

    async fn open_rw(&self, path: &Path) -> io::Result<MemFile> {
        let at = self.read(|st| st.open(path)).await?;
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

    async fn set_exec(&self, path: &Path, exec: bool) -> io::Result<()> {
        self.write("chmod", path, |st, _| {
            st.set_attr(path, |attr, is_file| {
                if !is_file {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "only a file has an executable bit here",
                    ));
                }
                attr.exec = exec;
                Ok(())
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

    async fn free_space(&self, path: &Path) -> io::Result<u64> {
        self.read(|st| {
            let (fs, _) = st.route(path)?;
            let f = &st.fss[fs];
            Ok(f.capacity.saturating_sub(f.used()))
        })
        .await
    }

    async fn sync_dir(&self, path: &Path) -> io::Result<()> {
        self.write("fsync dir", path, |st, _| st.sync_dir(path))
            .await
    }

    async fn watch(&self, root: &Path) -> io::Result<MemWatch> {
        self.read(|st| {
            if st.lstat(root)?.file_type != FileType::Dir {
                return Err(io::Error::new(io::ErrorKind::NotADirectory, "not a folder"));
            }
            let shared = Arc::new(WatchShared {
                root: components(root)?,
                life: self.life.clone(),
                queue: Mutex::new(WatchQueue::default()),
                notify: Notify::new(),
            });
            st.watches.push(Arc::downgrade(&shared));
            Ok(MemWatch(shared))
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

impl DiskFile for MemFile {
    async fn read_at(&mut self, offset: u64, len: usize) -> io::Result<Vec<u8>> {
        let (fs, ino) = (self.fs, self.ino);
        self.disk
            .read(|st| {
                let data = st.file_mut(fs, ino).0;
                let start = usize::try_from(offset)
                    .unwrap_or(usize::MAX)
                    .min(data.len());
                let end = start.saturating_add(len).min(data.len());
                Ok(data[start..end].to_vec())
            })
            .await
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
                let len = usize::try_from(len)
                    .map_err(|_| io::Error::new(io::ErrorKind::FileTooLarge, "length"))?;
                let old = st.file_mut(fs, ino).0.len();
                st.fss[fs].room_for(len.saturating_sub(old) as u64)?;
                let now = st.now();
                st.file_mut(fs, ino).0.resize(len, 0);
                st.fss[fs].inode_mut(ino).writeback_lost.truncate(len);
                st.fss[fs].touch(ino, now);
                st.emit(&path);
                Ok(())
            })
            .await
    }

    async fn sync(&mut self) -> io::Result<()> {
        let (fs, ino) = (self.fs, self.ino);
        self.disk
            .write_or_fail(
                "fsync",
                &self.path,
                |st, _| {
                    let Inode {
                        body,
                        attr,
                        durable_attr,
                        writeback_lost,
                        ..
                    } = st.fss[fs].inode_mut(ino);
                    if let Body::File { data, durable } = body {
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
                },
                |st| st.writeback_failed(fs, ino),
            )
            .await
    }

    async fn meta(&mut self) -> io::Result<Meta> {
        let (fs, ino) = (self.fs, self.ino);
        self.disk.read(|st| Ok(st.meta(fs, ino))).await
    }
}

struct WatchShared {
    root: Vec<String>,
    life: Arc<Life>,
    queue: Mutex<WatchQueue>,
    notify: Notify,
}

#[derive(Default)]
struct WatchQueue {
    paths: Vec<PathBuf>,
    overflow: bool,
}

/// Changes under a folder, reported in the same instant they happen.
pub struct MemWatch(Arc<WatchShared>);

impl Watch for MemWatch {
    async fn next(&self) -> io::Result<WatchEvent> {
        loop {
            if self.0.life.is_dead() {
                return Err(crashed());
            }
            {
                let mut q = self.0.queue.lock().expect("watch lock");
                if q.overflow {
                    *q = WatchQueue::default();
                    return Ok(WatchEvent::Overflow);
                }
                if !q.paths.is_empty() {
                    return Ok(WatchEvent::Changed(std::mem::take(&mut q.paths)));
                }
            }
            self.0.notify.notified().await;
        }
    }

    fn pending(&self) -> bool {
        let q = self.0.queue.lock().expect("watch lock");
        q.overflow || !q.paths.is_empty()
    }
}
