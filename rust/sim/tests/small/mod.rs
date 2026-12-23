//! A small two-way engine: people write on every machine, and an outpost takes
//! what the home has or offers what it has itself. It exists to prove the
//! simulation: the correct one passes every seed, and each defect that `BUG`
//! plants must be caught.
//!
//! It is not a sketch of the engine. It keeps what it knows in memory, so it
//! runs without crashes, it does one thing at a time, and an offer carries its
//! content. The comparison is the real one (`attnsync_kernel::compare`).

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use attnsync_clock::{Clock, Instant};
use attnsync_disk::{Disk, DiskFile, FileType, Watch, is_symlink_error};
use attnsync_kernel::{
    Action, CONFLICT_MARKER, Hash, Kind, MachineTag, RelPath, Segment, Tree, Trust, compare,
    conflict_copy_path, fold_key,
};
use attnsync_link::{Heard, Link};
use attnsync_sim::{
    ENGINE_DIR, HOME, Item, Machine, MachineId, MemDisk, MemWatch, SimClock, SimLink, SimRead,
    SimWrite, System,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

pub const CORRECT: u8 = 0;
/// The home does not say that it is about to change its own disk, so for a
/// moment it calls an outpost in sync that lacks what it has just put in place.
pub const CLAIMS_WHILE_IT_WRITES: u8 = 1;
/// An outpost does not say that somebody has edited a file there.
pub const HIDES_AN_EDIT: u8 = 2;
/// The home never gives up on a connection that brings nothing.
pub const TRUSTS_SILENCE: u8 = 3;
/// An outpost forgets what it offered when the connection ends. If the home
/// took it and the answer was lost, a later edit there looks like a conflict.
pub const FORGETS_ITS_OFFERS: u8 = 4;
/// An outpost gives way to the home without keeping its own version.
pub const DROPS_THE_LOSER: u8 = 5;
/// An outpost does not remember what it got from the home, so a file that is
/// deleted there looks like a new one here.
pub const FORGETS_WHAT_IT_GOT: u8 = 6;
/// The home deletes a file for an outpost without a look at what it holds by
/// now. It keeps an edit that it finds there, but only as a conflict copy.
pub const DELETES_UNSEEN: u8 = 7;
/// The home keeps what it knows of an outpost when the connection ends.
pub const REMEMBERS_A_LOST_LINK: u8 = 8;
/// An outpost removes a new folder that is empty instead of offering it.
pub const TIDIES_UP: u8 = 9;
/// An outpost offers each new file as a conflict copy.
pub const COPIES_FOR_NOTHING: u8 = 10;
/// An outpost takes every file from the home again when it connects.
pub const REFETCHES_ALL: u8 = 11;
/// The home puts what an outpost offers in place without a look at what it holds
/// by now, and its own version becomes the conflict copy.
pub const HOME_GIVES_WAY: u8 = 12;
/// An outpost waits for minutes after a step that was refused, whatever happens.
pub const STALLS: u8 = 13;
/// A file ends after 64 bytes.
pub const READS_64_BYTES: u8 = 14;
/// A file without bytes is none.
pub const SKIPS_EMPTY_FILES: u8 = 15;
/// An outpost does not see that a file is no longer executable.
pub const MISSES_A_LOST_BIT: u8 = 16;
/// Two equal files that the machines had before they met are a conflict.
pub const EQUAL_IS_A_CONFLICT: u8 = 17;
/// The home asks only its monotonic clock how long it has heard nothing.
pub const FORGETS_ITS_SLEEP: u8 = 18;

/// How often each side says that it is there, and how long the other side
/// waits to hear anything.
const PING_EVERY: Duration = Duration::from_secs(20);
pub const SILENCE_LIMIT: Duration = Duration::from_secs(60);

/// How long an outpost waits after a step that was refused, unless something
/// changes first.
const RETRY: Duration = Duration::from_secs(1);

pub struct Small<const BUG: u8>;

impl<const BUG: u8> System for Small<BUG> {
    type Node = Arc<Node>;

    async fn start(m: Machine) -> io::Result<Arc<Node>> {
        Node::start(m, BUG).await
    }

    fn serve(
        node: &Arc<Node>,
        peer: MachineId,
        link: SimLink,
    ) -> impl Future<Output = ()> + Send + 'static {
        let node = node.clone();
        async move {
            // An error ends the connection; the simulation reconnects.
            let _ = if node.id == HOME {
                node.serve_outpost(peer, link).await
            } else {
                node.serve_home(link).await
            };
        }
    }

    fn in_sync(node: &Arc<Node>, peer: MachineId) -> bool {
        node.in_sync(peer)
    }
}

type Files = BTreeMap<RelPath, Item>;

pub struct Node {
    id: MachineId,
    bug: u8,
    tag: MachineTag,
    disk: MemDisk,
    folder: PathBuf,
    watch: MemWatch,
    clock: SimClock,
    ctx: CancellationToken,
    st: Mutex<State>,
    /// Held by whoever changes the folder or reads it whole.
    work: tokio::sync::Mutex<()>,
    /// Moves on whenever something in `st` that a connection waits for does.
    changed: watch::Sender<u64>,
    numbers: AtomicU64,
}

#[derive(Default)]
struct State {
    files: Arc<Files>,
    /// Counts the states of `files`.
    view: u64,
    /// Reports from the watcher, and how many of them `files` includes.
    reported: u64,
    scanned: u64,
    /// The home is changing its own disk for an outpost.
    applying: bool,
    /// The home: its live connections, and every offer it has ever taken.
    sessions: BTreeMap<MachineId, Session>,
    taken: BTreeSet<u64>,
    /// An outpost: what it and the home once had in common, and what it offered
    /// without an answer so far.
    agreed: Tree,
    offers: BTreeMap<u64, Change>,
}

struct Session {
    number: u64,
    heard: Heard,
    /// The view that the outpost has nothing left to do for.
    idle_at: Option<u64>,
}

#[derive(Clone, Debug)]
enum Change {
    Put {
        path: RelPath,
        base: Option<Kind>,
        new: Item,
    },
    Delete {
        path: RelPath,
        base: Kind,
    },
    RenameCase {
        from: RelPath,
        to: RelPath,
        base: Kind,
    },
}

#[derive(Debug)]
enum Msg {
    // From the home.
    View(u64, Vec<(RelPath, Kind)>),
    Recent(Vec<u64>),
    Answer(u64, bool),
    Content(Option<Item>),
    // From an outpost.
    Hello(Vec<u64>),
    Offer(u64, Change),
    Get(RelPath, Kind),
    Idle(u64),
    Busy,
    // From both.
    Ping,
}

fn invalid(what: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, what.to_owned())
}

fn kind_of(item: &Item) -> Kind {
    match item {
        Item::File { content, exec } => Kind::File {
            hash: Hash(*blake3::hash(content).as_bytes()),
            exec: *exec,
        },
        Item::Dir => Kind::Folder,
        Item::Symlink(target) => Kind::Symlink {
            target: target.to_string_lossy().into_owned(),
        },
    }
}

/// Whether the disk says only that an entry is not, or no longer, what the
/// caller took it for.
fn is_moved_on(e: &io::Error) -> bool {
    use io::ErrorKind::{
        AlreadyExists, DirectoryNotEmpty, InvalidInput, IsADirectory, NotADirectory, NotFound,
    };
    matches!(
        e.kind(),
        AlreadyExists | DirectoryNotEmpty | InvalidInput | IsADirectory | NotADirectory | NotFound
    ) || is_symlink_error(e)
}

/// `Ok(false)` when the disk has moved on.
fn done(result: io::Result<()>) -> io::Result<bool> {
    match result {
        Ok(()) => Ok(true),
        Err(e) if is_moved_on(&e) => Ok(false),
        Err(e) => Err(e),
    }
}

impl Node {
    async fn start(m: Machine, bug: u8) -> io::Result<Arc<Self>> {
        for dir in ["", "stage", "trash"] {
            done(m.disk.make_dir(&m.folder.join(ENGINE_DIR).join(dir)).await)?;
        }
        let node = Arc::new(Self {
            id: m.id,
            bug,
            tag: MachineTag::parse(&format!("m{}", m.id)).expect("a machine tag"),
            watch: m.disk.watch(&m.folder).await?,
            disk: m.disk,
            folder: m.folder,
            clock: m.clock,
            ctx: m.ctx,
            st: Mutex::default(),
            work: tokio::sync::Mutex::default(),
            changed: watch::Sender::new(0),
            numbers: AtomicU64::new(1),
        });
        node.refresh().await?;
        let follower = node.clone();
        m.tracker.spawn(async move { follower.follow().await });
        Ok(node)
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.st.lock().expect("state lock")
    }

    fn wake(&self) {
        self.changed.send_modify(|n| *n += 1);
    }

    fn number(&self) -> u64 {
        self.numbers.fetch_add(1, Ordering::SeqCst)
    }

    async fn follow(&self) {
        loop {
            tokio::select! {
                biased;
                () = self.ctx.cancelled() => return,
                event = self.watch.next() => if event.is_err() { return },
            }
            self.lock().reported += 1;
            self.wake();
            let _work = self.work.lock().await;
            // Whoever held `work` may have read the folder since. A second
            // read would only keep this task from hearing the next report.
            let is_read = {
                let st = self.lock();
                st.scanned == st.reported
            };
            if !is_read && self.refresh().await.is_err() {
                return;
            }
        }
    }

    /// Reads the whole folder. Call it with `work` held.
    async fn refresh(&self) -> io::Result<()> {
        let reported = self.lock().reported;
        // A folder that is renamed under a scan can be missing from it, with all
        // that is in it. Two scans that agree had nothing move under the second.
        let mut files = self.scan().await?;
        loop {
            let again = self.scan().await?;
            if again == files {
                break;
            }
            files = again;
        }
        let mut st = self.lock();
        st.scanned = reported;
        if *st.files != files {
            st.files = Arc::new(files);
            st.view += 1;
        }
        drop(st);
        self.wake();
        Ok(())
    }

    async fn scan(&self) -> io::Result<Files> {
        let mut files = Files::new();
        let mut dirs: Vec<Option<RelPath>> = vec![None];
        while let Some(dir) = dirs.pop() {
            let at = dir.as_ref().map_or(self.folder.clone(), |d| self.path(d));
            self.watch.follow(&at).await;
            let entries = match self.disk.read_dir(&at).await {
                Ok(entries) => entries,
                Err(e) if is_moved_on(&e) => continue,
                Err(e) => return Err(e),
            };
            for entry in entries {
                let name = entry.name.to_str().expect("the workload writes UTF-8");
                if dir.is_none() && name == ENGINE_DIR {
                    continue;
                }
                let name = Segment::parse(name).expect("a name from a disk");
                let path = match &dir {
                    Some(dir) => dir.join_segment(&name),
                    None => RelPath::from_segment(&name),
                };
                if let Some(item) = self.read(&self.path(&path)).await? {
                    if self.bug == SKIPS_EMPTY_FILES
                        && matches!(&item, Item::File { content, .. } if content.is_empty())
                    {
                        continue;
                    }
                    if item == Item::Dir {
                        dirs.push(Some(path.clone()));
                    }
                    files.insert(path, item);
                }
            }
        }
        Ok(files)
    }

    /// Whether `files` includes every change that the watcher has reported.
    fn is_current(&self) -> bool {
        let st = self.lock();
        st.scanned == st.reported && !st.applying && !self.watch.pending()
    }

    fn in_sync(&self, peer: MachineId) -> bool {
        let current = self.is_current();
        let st = self.lock();
        current
            && st
                .sessions
                .get(&peer)
                .is_some_and(|s| s.idle_at == Some(st.view) && !self.is_silent(&s.heard))
    }

    fn is_silent(&self, heard: &Heard) -> bool {
        heard.silence(&self.clock) >= SILENCE_LIMIT
            && ![TRUSTS_SILENCE, FORGETS_ITS_SLEEP].contains(&self.bug)
    }

    fn path(&self, path: &RelPath) -> PathBuf {
        self.folder.join(path.as_str())
    }

    fn engine_path(&self, dir: &str) -> PathBuf {
        let n = self.number();
        self.folder.join(ENGINE_DIR).join(dir).join(n.to_string())
    }

    async fn read(&self, path: &Path) -> io::Result<Option<Item>> {
        let read = async {
            let meta = self.disk.lstat(path).await?;
            Ok(match meta.file_type {
                FileType::Dir => Item::Dir,
                FileType::Symlink => Item::Symlink(self.disk.read_link(path).await?),
                FileType::File => {
                    let mut file = self.disk.open(path).await?;
                    // People's files are far shorter than a megabyte.
                    let most = if self.bug == READS_64_BYTES {
                        64
                    } else {
                        1 << 20
                    };
                    let content = file.read_at(0, most).await?;
                    let exec = file.meta().await?.exec;
                    Item::File { content, exec }
                }
            })
        };
        match read.await {
            Ok(item) => Ok(Some(item)),
            Err(e) if is_moved_on(&e) => Ok(None),
            Err(e) => Err(e),
        }
    }

    // The steps that change the folder. Each one answers whether it was done:
    // it is not if the disk no longer holds what the comparison saw.

    /// Whether the folder that holds `path` has a name that differs from it by
    /// case only.
    async fn is_name_taken(&self, path: &RelPath) -> io::Result<bool> {
        let at = self.path(path);
        let names = match self.disk.read_dir(at.parent().expect("a folder")).await {
            Ok(names) => names,
            Err(e) if is_moved_on(&e) => return Ok(false),
            Err(e) => return Err(e),
        };
        let name = path.file_name();
        Ok(names
            .iter()
            .filter_map(|e| e.name.to_str())
            .any(|other| other != name && fold_key(other) == fold_key(name)))
    }

    async fn put(&self, path: &RelPath, base: Option<&Kind>, new: &Item) -> io::Result<bool> {
        let target = self.path(path);
        let found = self.read(&target).await?;
        let gives_way = self.bug == HOME_GIVES_WAY
            && self.id == HOME
            && !matches!(base, None | Some(Kind::Folder))
            && !matches!(found, None | Some(Item::Dir));
        if (found.as_ref().map(kind_of).as_ref() != base && !gives_way)
            || (base.is_none() && self.is_name_taken(path).await?)
        {
            return Ok(false);
        }
        if base == Some(&Kind::Folder) && !done(self.disk.remove_empty_dir(&target).await)? {
            return Ok(false);
        }
        let staged = self.engine_path("stage");
        match new {
            Item::Dir => self.disk.make_dir(&staged).await?,
            Item::Symlink(to) => self.disk.make_symlink(to, &staged).await?,
            Item::File { content, exec } => {
                self.disk
                    .create_new(&staged)
                    .await?
                    .write_at(0, content)
                    .await?;
                if *exec {
                    self.disk.set_mode(&staged, 0o755).await?;
                }
            }
        }
        let base = match base {
            None | Some(Kind::Folder) => {
                return done(self.disk.rename_noreplace(&staged, &target).await);
            }
            Some(base) => base,
        };
        if !done(self.disk.swap(&staged, &target).await)? {
            return Ok(false);
        }
        self.discard(&staged, path, base).await?;
        Ok(true)
    }

    async fn delete(&self, path: &RelPath, base: &Kind) -> io::Result<bool> {
        let target = self.path(path);
        if *base == Kind::Folder {
            return done(self.disk.remove_empty_dir(&target).await);
        }
        let found = self.read(&target).await?;
        if found.as_ref().map(kind_of).as_ref() != Some(base) && self.bug != DELETES_UNSEEN {
            return Ok(false);
        }
        let aside = self.engine_path("stage");
        if !done(self.disk.rename_noreplace(&target, &aside).await)? {
            return Ok(false);
        }
        self.discard(&aside, path, base).await?;
        Ok(true)
    }

    /// Puts what was at `path` in the trash. If it is not `expected`, somebody
    /// has edited it since the check, so it becomes a conflict copy.
    async fn discard(&self, aside: &Path, path: &RelPath, expected: &Kind) -> io::Result<()> {
        let found = self.read(aside).await?.map(|item| kind_of(&item));
        if found.as_ref() == Some(expected) {
            return self
                .disk
                .rename_noreplace(aside, &self.engine_path("trash"))
                .await;
        }
        let short = match &found {
            Some(Kind::File { hash, .. }) => hash.short_bytes(),
            _ => [0; 4],
        };
        let mut tried = BTreeSet::new();
        loop {
            let copy = conflict_copy_path(path, &self.tag, short, |c| tried.contains(c));
            if done(self.disk.rename_noreplace(aside, &self.path(&copy)).await)? {
                return Ok(());
            }
            tried.insert(copy);
        }
    }

    async fn rename_case(&self, from: &RelPath, to: &RelPath, base: &Kind) -> io::Result<bool> {
        let (from, to) = (self.path(from), self.path(to));
        let found = self.read(&from).await?;
        if found.as_ref().map(kind_of).as_ref() != Some(base) {
            return Ok(false);
        }
        done(self.disk.rename_case(&from, &to).await)
    }

    async fn apply(&self, change: &Change) -> io::Result<bool> {
        match change {
            Change::Put { path, base, new } => self.put(path, base.as_ref(), new).await,
            Change::Delete { path, base } => self.delete(path, base).await,
            Change::RenameCase { from, to, base } => self.rename_case(from, to, base).await,
        }
    }

    // The home's side of a connection.

    fn set_idle(&self, peer: MachineId, number: u64, idle_at: Option<u64>) {
        if let Some(s) = self.lock().sessions.get_mut(&peer)
            && s.number == number
        {
            s.idle_at = idle_at;
        }
    }

    async fn serve_outpost(&self, peer: MachineId, link: SimLink) -> io::Result<()> {
        let number = self.number();
        let heard = Heard::now(&self.clock);
        let session = Session {
            number,
            heard: heard.clone(),
            idle_at: None,
        };
        self.lock().sessions.insert(peer, session);
        self.wake();
        let result = self.talk_to_outpost(peer, number, heard, link).await;
        let mut st = self.lock();
        if st.sessions.get(&peer).is_some_and(|s| s.number == number)
            && self.bug != REMEMBERS_A_LOST_LINK
        {
            st.sessions.remove(&peer);
        }
        result
    }

    async fn talk_to_outpost(
        &self,
        peer: MachineId,
        number: u64,
        heard: Heard,
        link: SimLink,
    ) -> io::Result<()> {
        let mut line = Line::new(self, link, heard, self.bug == TRUSTS_SILENCE);
        let mut changed = self.changed.subscribe();
        let mut sent = 0;
        loop {
            changed.mark_unchanged();
            {
                let st = self.lock();
                if st.sessions.get(&peer).is_none_or(|s| s.number != number) {
                    return Ok(());
                }
            }
            sent = self.send_view(&mut line, sent).await?;
            let msg = tokio::select! {
                biased;
                () = self.ctx.cancelled() => return Ok(()),
                msg = line.next() => msg?,
                _ = changed.changed() => continue,
            };
            match msg {
                Msg::Hello(offered) => {
                    // What an earlier connection began is over once `work` is
                    // free. The view goes first: an outpost that hears "taken"
                    // beside an older view would undo its own change.
                    let work = self.work.lock().await;
                    drop(work);
                    sent = self.send_view(&mut line, sent).await?;
                    let taken = {
                        let st = self.lock();
                        offered
                            .into_iter()
                            .filter(|op| st.taken.contains(op))
                            .collect()
                    };
                    line.send(Msg::Recent(taken)).await?;
                }
                Msg::Idle(view) => self.set_idle(peer, number, Some(view)),
                Msg::Busy => self.set_idle(peer, number, None),
                Msg::Get(path, kind) => {
                    let files = self.lock().files.clone();
                    let item = files.get(&path).filter(|i| kind_of(i) == kind).cloned();
                    line.send(Msg::Content(item)).await?;
                }
                Msg::Offer(op, change) => {
                    let work = self.work.lock().await;
                    self.lock().applying = self.bug != CLAIMS_WHILE_IT_WRITES;
                    let taken = self.apply(&change).await?;
                    if taken {
                        self.lock().taken.insert(op);
                    }
                    self.refresh().await?;
                    self.lock().applying = false;
                    drop(work);
                    sent = self.send_view(&mut line, sent).await?;
                    line.send(Msg::Answer(op, taken)).await?;
                }
                _ => return Err(invalid("not a message for the home")),
            }
        }
    }

    async fn send_view(&self, line: &mut Line, sent: u64) -> io::Result<u64> {
        let (view, files) = {
            let st = self.lock();
            (st.view, st.files.clone())
        };
        // An empty folder is view 0, which the outpost must hear of too.
        if view + 1 > sent {
            let kinds = files.iter().map(|(p, i)| (p.clone(), kind_of(i))).collect();
            line.send(Msg::View(view, kinds)).await?;
        }
        Ok(view + 1)
    }

    // An outpost's side of a connection.

    async fn serve_home(&self, link: SimLink) -> io::Result<()> {
        let mut line = Line::new(self, link, Heard::now(&self.clock), false);
        let mut changed = self.changed.subscribe();
        if self.bug == FORGETS_ITS_OFFERS {
            self.lock().offers.clear();
        }
        if self.bug == REFETCHES_ALL {
            self.remove_all_agreed().await?;
        }
        let offered = self.lock().offers.keys().copied().collect();
        line.send(Msg::Hello(offered)).await?;
        let mut home: Option<(u64, Tree)> = None;
        let mut heard_recent = false;
        let mut said_idle = None;
        // The step under way: an offer without an answer, or a file asked for.
        let mut fetching: Option<(RelPath, Kind, Option<Kind>)> = None;
        let mut retry_at: Option<Instant> = None;
        loop {
            changed.mark_unchanged();
            let current = self.is_current();
            if !current && said_idle.is_some() && self.bug != HIDES_AN_EDIT {
                line.send(Msg::Busy).await?;
                said_idle = None;
            }
            let free = fetching.is_none() && self.lock().offers.is_empty();
            if let Some((view, home)) = &home
                && current
                && heard_recent
                && free
                && retry_at.is_none()
            {
                let plan = {
                    let st = self.lock();
                    let own = st.files.iter().map(|(p, i)| {
                        let own = kind_of(i);
                        match (st.agreed.get(p), &own) {
                            (Some(Kind::File { hash, exec: true }), Kind::File { hash: h, .. })
                                if self.bug == MISSES_A_LOST_BIT && hash == *h =>
                            {
                                (p.clone(), Kind::File { hash, exec: true })
                            }
                            _ => (p.clone(), own),
                        }
                    });
                    // A scan while people work can miss a folder and find a file
                    // in it. The watcher has more to report then.
                    Tree::from_entries(own)
                        .map(|own| compare(&st.agreed, &own, home, Trust::Agreed, &self.tag))
                };
                match plan {
                    Ok(plan) => match plan.actions.into_iter().next() {
                        Some(action) => {
                            if said_idle.take().is_some() {
                                line.send(Msg::Busy).await?;
                            }
                            match self.step(action, &mut line, &mut fetching).await? {
                                true => continue,
                                false => retry_at = Some(self.clock.instant() + RETRY),
                            }
                        }
                        None if plan.name_errors.is_empty() && said_idle != Some(*view) => {
                            line.send(Msg::Idle(*view)).await?;
                            said_idle = Some(*view);
                        }
                        None => {}
                    },
                    Err(_) => retry_at = Some(self.clock.instant() + RETRY),
                }
            }
            let wait_until = retry_at.unwrap_or(self.clock.instant() + PING_EVERY);
            let msg = tokio::select! {
                biased;
                () = self.ctx.cancelled() => return Ok(()),
                msg = line.next() => msg?,
                _ = changed.changed() => {
                    if self.bug != STALLS { retry_at = None; }
                    continue
                }
                () = self.clock.sleep_until(wait_until) => { retry_at = None; continue }
            };
            match msg {
                Msg::View(view, kinds) => {
                    let tree = Tree::from_entries(kinds).map_err(|e| invalid(&e.to_string()))?;
                    home = Some((view, tree));
                    if self.bug != STALLS {
                        retry_at = None;
                    }
                }
                Msg::Recent(taken) => {
                    let mut st = self.lock();
                    for (op, change) in std::mem::take(&mut st.offers) {
                        if taken.contains(&op) {
                            agree(&mut st.agreed, &change);
                        }
                    }
                    heard_recent = true;
                }
                Msg::Answer(op, taken) => {
                    let mut st = self.lock();
                    let change = st
                        .offers
                        .remove(&op)
                        .ok_or_else(|| invalid("no such offer"))?;
                    if taken {
                        agree(&mut st.agreed, &change);
                    } else {
                        let wait = if self.bug == STALLS {
                            300 * RETRY
                        } else {
                            RETRY
                        };
                        retry_at = Some(self.clock.instant() + wait);
                    }
                }
                Msg::Content(item) => {
                    let (path, kind, expected) = fetching
                        .take()
                        .ok_or_else(|| invalid("nothing was asked for"))?;
                    let done = match item {
                        Some(item) if kind_of(&item) == kind => {
                            self.take_from_home(&path, expected.as_ref(), &item).await?
                        }
                        _ => false,
                    };
                    if !done {
                        retry_at = Some(self.clock.instant() + RETRY);
                    }
                }
                _ => return Err(invalid("not a message for an outpost")),
            }
        }
    }

    /// Forgets and deletes what it has from the home, for `REFETCHES_ALL`.
    async fn remove_all_agreed(&self) -> io::Result<()> {
        let _work = self.work.lock().await;
        let files = self.lock().files.clone();
        for (path, item) in files.iter().filter(|(_, i)| **i != Item::Dir) {
            let kind = kind_of(item);
            let is_agreed = self.lock().agreed.get(path).as_ref() == Some(&kind);
            if is_agreed && self.delete(path, &kind).await? {
                set(&mut self.lock().agreed, path, None);
            }
        }
        self.refresh().await
    }

    async fn take_from_home(
        &self,
        path: &RelPath,
        expected: Option<&Kind>,
        item: &Item,
    ) -> io::Result<bool> {
        let _work = self.work.lock().await;
        let done = self.put(path, expected, item).await?;
        if done && self.bug != FORGETS_WHAT_IT_GOT {
            set(&mut self.lock().agreed, path, Some(kind_of(item)));
        }
        self.refresh().await?;
        Ok(done)
    }

    /// Does or begins one action. `false` if the disk has moved on.
    async fn step(
        &self,
        action: Action,
        line: &mut Line,
        fetching: &mut Option<(RelPath, Kind, Option<Kind>)>,
    ) -> io::Result<bool> {
        let offer = match action {
            Action::Fetch {
                path,
                kind,
                expected,
            } => {
                let item = match &kind {
                    Kind::Folder => Item::Dir,
                    Kind::Symlink { target } => Item::Symlink(PathBuf::from(target)),
                    Kind::File { .. } => {
                        line.send(Msg::Get(path.clone(), kind.clone())).await?;
                        *fetching = Some((path, kind, expected));
                        return Ok(true);
                    }
                };
                return self.take_from_home(&path, expected.as_ref(), &item).await;
            }
            Action::RecordAgreed {
                path,
                kind: Some(Kind::File { hash, .. }),
            } if self.bug == EQUAL_IS_A_CONFLICT => {
                return self.move_aside(&path, hash).await;
            }
            Action::RecordAgreed { path, kind } => {
                set(&mut self.lock().agreed, &path, kind);
                return Ok(true);
            }
            Action::RemoveLocal { path, expected } => {
                let _work = self.work.lock().await;
                let done = self.delete(&path, &expected).await?;
                if done {
                    set(&mut self.lock().agreed, &path, None);
                }
                self.refresh().await?;
                return Ok(done);
            }
            Action::ConflictCopy { from, to, expected } => {
                let _work = self.work.lock().await;
                let done = if self.bug == DROPS_THE_LOSER {
                    self.delete(&from, &expected).await?
                } else {
                    let (from, to) = (self.path(&from), self.path(&to));
                    done(self.disk.rename_noreplace(&from, &to).await)?
                };
                if done {
                    self.lock().agreed.remove_subtree(&from);
                }
                self.refresh().await?;
                return Ok(done);
            }
            Action::RenameCase {
                from,
                to,
                expected,
                agreed_from,
            } => {
                let _work = self.work.lock().await;
                let done = self.rename_case(&from, &to, &expected).await?;
                if done && let Some(agreed_from) = agreed_from {
                    self.lock()
                        .agreed
                        .move_subtree(&agreed_from, &to)
                        .expect("the comparison read this list");
                }
                self.refresh().await?;
                return Ok(done);
            }
            Action::Offer {
                path,
                new: Some(Kind::Folder),
                base: None,
            } if self.bug == TIDIES_UP && self.delete(&path, &Kind::Folder).await? => {
                self.refresh().await?;
                return Ok(true);
            }
            Action::Offer {
                path,
                new: Some(Kind::File { hash, .. }),
                base: None,
            } if self.bug == COPIES_FOR_NOTHING && !path.as_str().contains(CONFLICT_MARKER) => {
                return self.move_aside(&path, hash).await;
            }
            Action::Offer { path, new, base } => match (new, base) {
                (Some(kind), base) => {
                    let new = self.lock().files.get(&path).cloned();
                    match new {
                        Some(new) if kind_of(&new) == kind => Change::Put { path, base, new },
                        _ => return Ok(false),
                    }
                }
                (None, Some(base)) => Change::Delete { path, base },
                (None, None) => unreachable!("an offer changes something"),
            },
            Action::OfferRenameCase { from, to, base } => Change::RenameCase { from, to, base },
        };
        // A number that no machine uses twice, on any machine.
        let op = self.number() * 100 + self.id as u64;
        self.lock().offers.insert(op, offer.clone());
        line.send(Msg::Offer(op, offer)).await?;
        Ok(true)
    }

    /// Makes a file a conflict copy that is none, for two of the defects.
    async fn move_aside(&self, path: &RelPath, hash: Hash) -> io::Result<bool> {
        let _work = self.work.lock().await;
        let to = conflict_copy_path(path, &self.tag, hash.short_bytes(), |_| false);
        let (from, to) = (self.path(path), self.path(&to));
        let done = done(self.disk.rename_noreplace(&from, &to).await)?;
        self.refresh().await?;
        Ok(done)
    }
}

fn set(agreed: &mut Tree, path: &RelPath, kind: Option<Kind>) {
    match kind {
        Some(kind) => agreed.set(path, kind).expect("its folder is agreed"),
        None => drop(agreed.remove(path).expect("nothing below it is agreed")),
    }
}

/// The home has taken `change`.
fn agree(agreed: &mut Tree, change: &Change) {
    match change {
        Change::Put { path, new, .. } => set(agreed, path, Some(kind_of(new))),
        Change::Delete { path, .. } => set(agreed, path, None),
        Change::RenameCase { from, to, .. } => {
            if agreed.contains(from) {
                agreed.move_subtree(from, to).expect("a free name");
            }
        }
    }
}

// The wire. Only the simulation's link carries it, inside one thread, so a frame
// is the number of a message that waits here. A message arrives when the last
// byte of its frame does, which is all that a cut can change.

const FRAME: usize = 24;

thread_local! {
    static MAIL: RefCell<(u64, BTreeMap<u64, Msg>)> = const { RefCell::new((0, BTreeMap::new())) };
}

struct Line {
    read: SimRead,
    write: SimWrite,
    got: VecDeque<u8>,
    clock: SimClock,
    ping_at: Instant,
    /// When the connection counts as dead, unless something arrives.
    dead_at: Instant,
    heard: Heard,
    trusts_silence: bool,
}

impl Line {
    fn new(node: &Node, link: SimLink, heard: Heard, trusts_silence: bool) -> Self {
        let (read, write) = link.split();
        let now = node.clock.instant();
        Self {
            read,
            write,
            got: VecDeque::new(),
            clock: node.clock.clone(),
            ping_at: now + PING_EVERY,
            dead_at: now + SILENCE_LIMIT,
            heard,
            trusts_silence,
        }
    }

    async fn send(&mut self, msg: Msg) -> io::Result<()> {
        let number = MAIL.with_borrow_mut(|(last, mail)| {
            *last += 1;
            mail.insert(*last, msg);
            *last
        });
        let mut frame = [0; FRAME];
        frame[FRAME - 8..].copy_from_slice(&number.to_be_bytes());
        self.write.write_all(&frame).await
    }

    /// The next message. It answers no pings, but sends them. Dropping the
    /// future loses nothing.
    async fn next(&mut self) -> io::Result<Msg> {
        loop {
            if self.got.len() >= FRAME {
                let frame: Vec<u8> = self.got.drain(..FRAME).collect();
                let number = u64::from_be_bytes(frame[FRAME - 8..].try_into().expect("8 bytes"));
                let msg = MAIL.with_borrow_mut(|(_, mail)| mail.remove(&number));
                match msg.ok_or_else(|| invalid("no such message"))? {
                    Msg::Ping => continue,
                    msg => return Ok(msg),
                }
            }
            let mut buf = [0; 256];
            tokio::select! {
                biased;
                n = self.read.read(&mut buf) => {
                    let n = n?;
                    if n == 0 {
                        return Err(invalid("the other side closed"));
                    }
                    self.got.extend(&buf[..n]);
                    self.dead_at = self.clock.instant() + SILENCE_LIMIT;
                    self.heard.note(&self.clock);
                }
                () = self.clock.sleep_until(self.dead_at), if !self.trusts_silence => {
                    return Err(invalid("the other side is silent"));
                }
                () = self.clock.sleep_until(self.ping_at) => {
                    self.ping_at = self.clock.instant() + PING_EVERY;
                    self.send(Msg::Ping).await?;
                }
            }
        }
    }
}
