//! A small two-way engine: people write on every machine, and an outpost takes
//! what the home has or offers what it has itself. It exists to prove the
//! simulation: the correct one passes every seed, and each defect that `BUG`
//! plants must be caught.
//!
//! It is not a sketch of the engine. It keeps what it knows in memory and writes it down
//! only when it is told to stop, so it runs without crashes, it does one thing at a time, and an offer carries its
//! content. The comparison is the real one (`attnsync_kernel::compare`).

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime};

use parking_lot::{Mutex, MutexGuard};

use attnsync_clock::{Clock, Instant};
use attnsync_disk::{Disk, DiskFile, FileType, Watch, is_symlink_error};
use attnsync_kernel::{
    Action, CONFLICT_MARKER, Hash, Kind, MachineTag, RelPath, Segment, Tree, Trust, compare,
    conflict_copy_path, fold_key,
};
use attnsync_link::{Heard, Link};
use attnsync_sim::{
    ENGINE_DIR, Item, Machine, MachineId, MemDisk, MemWatch, NewRole, SimClock, SimLink, SimRead,
    SimWrite, System, Tables,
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
/// The home trusts every list from a term that it knows, also one that was agreed after
/// the term had ended.
pub const TRUSTS_A_WHOLE_TERM: u8 = 19;
/// A new term begins only after the first scan, and the last one ends there.
pub const ENDS_ITS_TERM_LATE: u8 = 20;
/// The home stays in its term when it starts again.
pub const KEEPS_ITS_TERM: u8 = 21;
/// A new home does not know which offers the old one took.
pub const FORGETS_WHAT_WAS_TAKEN: u8 = 22;
/// A machine takes over the home without a look at what it holds.
pub const TAKES_OVER_BLINDLY: u8 = 23;
/// The home notes in its own agreed list what an outpost and it agreed on.
pub const WRITES_ITS_LIST_AS_HOME: u8 = 24;
/// The home freezes a moment after it has seen that the target is in sync.
pub const FREEZES_LATE: u8 = 25;
/// What gives way to another version becomes a conflict copy, and never goes to the trash.
pub const KEEPS_THE_OLD_VERSION: u8 = 26;
/// The target of a move forgets its agreed list when it gives the home back.
pub const GIVES_BACK_WITHOUT_ITS_LIST: u8 = 27;
/// The old home forgets every term before the next one when it resumes.
pub const RESUMES_WITHOUT_THE_TERMS: u8 = 28;
/// The target never becomes the home.
pub const REFUSES_TO_TAKE_OVER: u8 = 29;
/// In a conflict, the outpost's version takes the name and the home's becomes the copy.
pub const TAKES_THE_NAME: u8 = 30;
/// The home sends an outpost that has no list what it no longer has, once, and forgets it.
pub const SENDS_WHAT_IS_GONE: u8 = 31;
/// An outpost whose list the home does not trust puts back what is gone there, before it does
/// anything else.
pub const PUTS_BACK_WHAT_IS_GONE: u8 = 32;
/// The same, but only after it has had nothing to do for a while.
pub const PUTS_BACK_WHAT_IS_GONE_LATE: u8 = 33;
/// An outpost says that it has a view of the home before the files are there.
pub const SAYS_IT_HAS_WHAT_IS_TO_COME: u8 = 34;
/// An outpost says that it has a view with an offer in it before it knows that the home took it.
pub const SAYS_IT_HAS_WHAT_IT_OFFERED: u8 = 35;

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
            let _serving = node.serving.read().await;
            let _ = if node.is_home {
                node.serve_outpost(peer, link).await
            } else {
                let result = node.serve_home(link).await;
                node.lock().is_idle = false;
                result
            };
        }
    }

    fn in_sync(node: &Arc<Node>, peer: MachineId) -> bool {
        node.in_sync(peer)
    }

    fn is_done(node: &Arc<Node>) -> bool {
        node.lock().is_idle && node.is_current()
    }

    type Frozen = Frozen;

    fn follows(frozen: &Frozen) -> BTreeMap<String, u64> {
        frozen.follows.clone()
    }

    fn freeze(
        node: &Arc<Node>,
        target: MachineId,
        ctx: CancellationToken,
    ) -> impl Future<Output = io::Result<Option<Frozen>>> + Send + 'static {
        let node = node.clone();
        async move { node.freeze(target, &ctx).await }
    }

    async fn frozen(m: Machine) -> io::Result<Option<Frozen>> {
        let table = Table::read(&m.disk).await?;
        Ok((table.role == Role::Frozen).then(|| table.frozen()))
    }

    async fn change_role(m: Machine, to: NewRole<Frozen>) -> io::Result<bool> {
        let mut table = Table::read(&m.disk).await?;
        if !table.change_role(to, BUG) {
            return Ok(false);
        }
        table.write(&m.disk).await?;
        Ok(true)
    }

    const DATA: Option<&'static str> = Some(DATA);

    async fn tables(disk: MemDisk) -> Tables {
        let table = Table::read(&disk).await.expect("a table");
        let text = |(path, kind): (RelPath, Kind)| (path.as_str().to_owned(), kind);
        let files = table.files.iter().map(|(p, i)| (p.clone(), kind_of(i)));
        Tables {
            is_home: table.role == Role::Home,
            counter: table.view,
            rows: files.map(text).collect(),
            originals: BTreeMap::new(),
            agreed: table.agreed.entries().into_iter().map(text).collect(),
            agreed_at: table.agreed_at.unwrap_or_default(),
            offers: table.offers.len(),
            term: table.term,
        }
    }
}

type Files = BTreeMap<RelPath, Item>;

const DATA: &str = "/data";
const TABLE: &str = "/data/table";
const NEW_TABLE: &str = "/data/table.new";

/// The file of a table holds a digest, and the table waits here. So the engine needs no
/// format for it, and a copy of the file is a copy of the table.
static TABLES: Mutex<BTreeMap<[u8; 32], Table>> = Mutex::new(BTreeMap::new());

/// What the engine knows for longer than one life.
#[derive(Clone, Debug, Default, PartialEq)]
struct Table {
    role: Role,
    files: Arc<Files>,
    /// Counts the states of `files`.
    view: u64,
    /// The home: its term, and the last view of each term before it.
    term: String,
    follows: BTreeMap<String, u64>,
    /// The home: every offer that it or a home before it has ever taken.
    taken: BTreeSet<u64>,
    /// An outpost: what it and the home once had in common, and the term and the view of
    /// the home that this is from.
    agreed: Tree,
    agreed_at: Option<(String, u64)>,
    /// An outpost: what it offered without an answer so far.
    offers: BTreeMap<u64, Change>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum Role {
    /// The table is new.
    #[default]
    New,
    Home,
    /// It was the home, and has not met the next one. It opens as an outpost.
    Frozen,
    Outpost,
}

/// What a home that has ended its role hands to the next one.
#[derive(Clone, Debug)]
pub struct Frozen {
    term: String,
    view: u64,
    follows: BTreeMap<String, u64>,
    taken: BTreeSet<u64>,
    /// All that it had at `view`.
    list: Tree,
}

impl Table {
    async fn read(disk: &MemDisk) -> io::Result<Self> {
        let mut file = match disk.open(Path::new(TABLE)).await {
            Ok(file) => file,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(Self::default()),
            Err(e) => return Err(e),
        };
        let digest = file.read_at(0, 32).await?;
        let tables = TABLES.lock();
        let table = tables.get(digest.as_slice());
        Ok(table.ok_or_else(|| invalid("no such table"))?.clone())
    }

    async fn write(self, disk: &MemDisk) -> io::Result<()> {
        let digest = *blake3::hash(format!("{self:?}").as_bytes()).as_bytes();
        TABLES.lock().insert(digest, self);
        let (new, table) = (Path::new(NEW_TABLE), Path::new(TABLE));
        done(disk.remove_file(new).await)?;
        let mut file = disk.create_new(new).await?;
        file.write_at(0, &digest).await?;
        file.sync().await?;
        // A backup made at any moment has a whole table.
        if !done(disk.swap(new, table).await)? {
            disk.rename_noreplace(new, table).await?;
        }
        disk.sync_dir(Path::new(DATA)).await
    }

    /// The home has opened its table: its last term ends here, and a new one begins.
    fn begin_term(&mut self, name: String) {
        if !self.term.is_empty() {
            self.follows.insert(self.term.clone(), self.view);
        }
        self.term = name;
    }

    /// Whether a list that was agreed there is from this home's past.
    fn trusts(&self, (term, view): &(String, u64), bug: u8) -> bool {
        let end = if *term == self.term {
            Some(&self.view)
        } else {
            self.follows.get(term)
        };
        end.is_some_and(|end| view <= end || bug == TRUSTS_A_WHOLE_TERM)
    }

    /// Ends the role of the home at `view`. What it has now is what it agrees on with the
    /// next one.
    fn freeze(&mut self, view: u64) -> Frozen {
        let files = self.files.iter().map(|(p, i)| (p.clone(), kind_of(i)));
        self.agreed = Tree::from_entries(files).expect("a whole scan");
        let term = std::mem::take(&mut self.term);
        self.follows.insert(term.clone(), view);
        self.agreed_at = Some((term, view));
        self.offers.clear();
        self.role = Role::Frozen;
        self.frozen()
    }

    fn frozen(&self) -> Frozen {
        let (term, view) = self.agreed_at.clone().expect("the state it froze at");
        Frozen {
            term,
            view,
            follows: self.follows.clone(),
            taken: self.taken.clone(),
            list: self.agreed.clone(),
        }
    }

    /// False if it refuses. Asked again, it answers the same.
    fn change_role(&mut self, to: NewRole<Frozen>, bug: u8) -> bool {
        match to {
            NewRole::TakeOver(f) => {
                if self.role == Role::Home {
                    return self.follows.get(&f.term) == Some(&f.view);
                }
                if self.agreed != f.list && bug != TAKES_OVER_BLINDLY || bug == REFUSES_TO_TAKE_OVER
                {
                    return false;
                }
                self.role = Role::Home;
                self.follows = f.follows;
                if bug != FORGETS_WHAT_WAS_TAKEN {
                    self.taken = f.taken;
                }
            }
            NewRole::ResumeHome => {
                if !matches!(self.role, Role::Frozen | Role::Home) {
                    return false;
                }
                self.role = Role::Home;
                if bug == RESUMES_WITHOUT_THE_TERMS {
                    self.follows.clear();
                }
            }
            NewRole::GiveBack => {
                if self.role == Role::Frozen {
                    return false;
                }
                self.role = Role::Outpost;
                self.term.clear();
                if bug == GIVES_BACK_WITHOUT_ITS_LIST {
                    self.agreed = Tree::new();
                    self.agreed_at = None;
                }
            }
        }
        true
    }
}

pub struct Node {
    id: MachineId,
    is_home: bool,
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
    /// Held by each connection, and by a freeze. The table is written once more when all
    /// are over.
    serving: tokio::sync::RwLock<()>,
    /// The table as the disk has it.
    written: tokio::sync::Mutex<Table>,
    /// Moves on whenever something in `st` that a connection waits for does.
    changed: watch::Sender<u64>,
    numbers: AtomicU64,
}

#[derive(Default)]
struct State {
    table: Table,
    /// Reports from the watcher, and how many of them `files` includes.
    reported: u64,
    scanned: u64,
    /// The home is changing its own disk for an outpost.
    applying: bool,
    /// The home: its live connections.
    sessions: BTreeMap<MachineId, Session>,
    /// An outpost: it has said that it has nothing left to do, and heard nothing since.
    is_idle: bool,
    /// For the defects that bring back what is gone: what this machine had, and at the home who
    /// got it.
    gone: Files,
    got_it: BTreeSet<MachineId>,
}

struct Session {
    number: u64,
    heard: Heard,
    /// The view that the outpost has nothing left to do for.
    idle_at: Option<u64>,
    /// The view of which the outpost has everything, whatever people have changed there since.
    has: Option<u64>,
}

#[derive(Clone, Debug, PartialEq)]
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
    /// The home's term, whether it trusts the outpost's list, and which offers it took.
    Recent(String, bool, Vec<u64>),
    Answer(u64, bool),
    Content(Option<Item>),
    // From an outpost.
    /// Where its list is from, and what it offered.
    Hello(Option<(String, u64)>, Vec<u64>),
    Offer(u64, Change),
    Get(RelPath, Kind),
    Has(u64),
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
        done(m.disk.make_dir(Path::new(DATA)).await)?;
        let is_home = m.is_home();
        let mut table = Table::read(&m.disk).await?;
        match (table.role, is_home) {
            (Role::New, true) => table.role = Role::Home,
            (Role::New, false) => table.role = Role::Outpost,
            (Role::Home, true) | (Role::Frozen | Role::Outpost, false) => {}
            _ => return Err(invalid("the table is of another role")),
        }
        let started = m.clock.now().duration_since(SystemTime::UNIX_EPOCH);
        let started = started.expect("after 1970").as_micros();
        // Two lives of a home begin at two moments, whatever table each one finds.
        let term = format!("{}-{started}", m.id);
        let keeps = bug == KEEPS_ITS_TERM && !table.term.is_empty();
        if is_home && !keeps && bug != ENDS_ITS_TERM_LATE {
            table.begin_term(term.clone());
        }
        table.clone().write(&m.disk).await?;
        let node = Arc::new(Self {
            id: m.id,
            is_home,
            bug,
            tag: MachineTag::parse(&format!("m{}", m.id)).expect("a machine tag"),
            watch: m.disk.watch(&m.folder).await?,
            disk: m.disk,
            folder: m.folder,
            clock: m.clock,
            ctx: m.ctx,
            st: Mutex::new(State {
                table: table.clone(),
                ..State::default()
            }),
            work: tokio::sync::Mutex::default(),
            serving: tokio::sync::RwLock::default(),
            written: tokio::sync::Mutex::new(table),
            changed: watch::Sender::new(0),
            // No life of a machine uses the numbers of another.
            numbers: AtomicU64::new(u64::try_from(started).expect("not that late")),
        });
        node.refresh().await?;
        if is_home && bug == ENDS_ITS_TERM_LATE {
            node.lock().table.begin_term(term);
            node.commit().await?;
        }
        let follower = node.clone();
        m.tracker.spawn(async move {
            follower.follow().await;
            follower.ctx.cancelled().await;
            let _nobody = follower.serving.write().await;
            // It fails only if the machine is down, and this engine expects no crash.
            let _ = follower.commit().await;
        });
        Ok(node)
    }

    /// Writes the table if it has changed. Nobody hears of a state before the disk has it.
    async fn commit(&self) -> io::Result<()> {
        let mut written = self.written.lock().await;
        let table = self.lock().table.clone();
        if *written != table {
            table.clone().write(&self.disk).await?;
            *written = table;
        }
        Ok(())
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.st.lock()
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
        {
            let mut st = self.lock();
            st.scanned = reported;
            if *st.table.files != files {
                let had = st.table.files.clone();
                let gone = had.iter().filter(|(path, _)| !files.contains_key(path));
                st.gone.extend(gone.map(|(p, i)| (p.clone(), i.clone())));
                st.table.files = Arc::new(files);
                st.table.view += 1;
            }
        }
        self.commit().await?;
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
        self.is_at_this_view(peer, |s| s.idle_at)
    }

    fn is_at_this_view(&self, peer: MachineId, at: impl Fn(&Session) -> Option<u64>) -> bool {
        let current = self.is_current();
        let st = self.lock();
        let session = st.sessions.get(&peer);
        current
            && session.is_some_and(|s| at(s) == Some(st.table.view) && !self.is_silent(&s.heard))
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

    /// The home ends its role once `target` has all that is here.
    async fn freeze(
        &self,
        target: MachineId,
        ctx: &CancellationToken,
    ) -> io::Result<Option<Frozen>> {
        let _serving = self.serving.read().await;
        let mut changed = self.changed.subscribe();
        loop {
            changed.mark_unchanged();
            let work = self.work.lock().await;
            if self.is_at_this_view(target, |s| s.has) {
                let view = self.lock().table.view;
                if self.bug == FREEZES_LATE {
                    drop(work);
                    let later = self.clock.instant() + RETRY;
                    self.clock.sleep_until(later).await;
                }
                let frozen = {
                    let mut st = self.lock();
                    st.sessions.clear();
                    st.table.freeze(view)
                };
                self.wake();
                self.commit().await?;
                return Ok(Some(frozen));
            }
            drop(work);
            tokio::select! {
                biased;
                () = self.ctx.cancelled() => return Ok(None),
                () = ctx.cancelled() => return Ok(None),
                _ = changed.changed() => {}
            }
        }
    }

    async fn put(&self, path: &RelPath, base: Option<&Kind>, new: &Item) -> io::Result<bool> {
        let target = self.path(path);
        let found = self.read(&target).await?;
        let gives_way = [HOME_GIVES_WAY, TAKES_THE_NAME].contains(&self.bug)
            && self.is_home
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
        let replaced = base.filter(|base| **base != Kind::Folder);
        let is_there = match replaced {
            None => self.disk.rename_noreplace(&staged, &target).await,
            Some(_) => self.disk.swap(&staged, &target).await,
        };
        if !done(is_there)? {
            if *new == Item::Dir {
                self.disk.remove_empty_dir(&staged).await?;
            } else {
                self.disk.remove_file(&staged).await?;
            }
            return Ok(false);
        }
        if let Some(base) = replaced {
            self.discard(&staged, path, base).await?;
        }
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
        if found.as_ref() == Some(expected) && self.bug != KEEPS_THE_OLD_VERSION {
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

    fn hear_of(&self, peer: MachineId, number: u64, take_in: impl FnOnce(&mut Session)) {
        if let Some(s) = self.lock().sessions.get_mut(&peer)
            && s.number == number
        {
            take_in(s);
        }
    }

    async fn serve_outpost(&self, peer: MachineId, link: SimLink) -> io::Result<()> {
        let number = self.number();
        let heard = Heard::now(&self.clock);
        let session = Session {
            number,
            heard: heard.clone(),
            idle_at: None,
            has: None,
        };
        {
            let mut st = self.lock();
            // A frozen table serves nobody: it has no term to agree on.
            if st.table.role != Role::Home {
                return Ok(());
            }
            st.sessions.insert(peer, session);
        }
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
                Msg::Hello(agreed_at, offered) => {
                    // What an earlier connection began is over once `work` is
                    // free. The view goes first: an outpost that hears "taken"
                    // beside an older view would undo its own change.
                    let work = self.work.lock().await;
                    drop(work);
                    // A freeze may have come first.
                    if self.lock().table.role != Role::Home {
                        return Ok(());
                    }
                    sent = self.send_view(&mut line, sent).await?;
                    let recent = {
                        let table = &self.lock().table;
                        if table.role != Role::Home {
                            return Ok(());
                        }
                        let is_taken = |op: &u64| table.taken.contains(op);
                        let taken = offered.into_iter().filter(is_taken).collect();
                        let trusted = agreed_at.is_some_and(|at| table.trusts(&at, self.bug));
                        Msg::Recent(table.term.clone(), trusted, taken)
                    };
                    let is_lost = matches!(recent, Msg::Recent(_, false, _));
                    line.send(recent).await?;
                    let sends_it = {
                        let mut st = self.lock();
                        self.bug == SENDS_WHAT_IS_GONE
                            && is_lost
                            && !st.gone.is_empty()
                            && st.got_it.insert(peer)
                    };
                    if sends_it {
                        return self.send_what_is_gone(&mut line).await;
                    }
                }
                Msg::Has(view) => {
                    self.hear_of(peer, number, |s| s.has = Some(view));
                    // A freeze may wait for it.
                    self.wake();
                }
                Msg::Idle(view) => self.hear_of(peer, number, |s| s.idle_at = Some(view)),
                Msg::Busy => self.hear_of(peer, number, |s| s.idle_at = None),
                Msg::Get(path, kind) => {
                    let files = self.lock().table.files.clone();
                    let item = files.get(&path).filter(|i| kind_of(i) == kind).cloned();
                    line.send(Msg::Content(item)).await?;
                }
                Msg::Offer(op, change) => {
                    let work = self.work.lock().await;
                    if self.lock().table.role != Role::Home {
                        return Ok(());
                    }
                    let before_view = self.lock().table.view;
                    self.lock().applying = self.bug != CLAIMS_WHILE_IT_WRITES;
                    let taken = self.apply(&change).await?;
                    if taken {
                        let mut st = self.lock();
                        st.table.taken.insert(op);
                        if self.bug == WRITES_ITS_LIST_AS_HOME
                            && let Change::Put { path, new, .. } = &change
                        {
                            let _ = st.table.agreed.set(path, kind_of(new));
                        }
                    }
                    self.refresh().await?;
                    if taken && self.lock().table.view == before_view {
                        // A local edit undid the accepted offer before the scan; advance the
                        // view so a Has from before the offer no longer matches.
                        self.lock().table.view += 1;
                        self.commit().await?;
                        self.wake();
                    }
                    self.lock().applying = false;
                    drop(work);
                    sent = self.send_view(&mut line, sent).await?;
                    line.send(Msg::Answer(op, taken)).await?;
                }
                _ => return Err(invalid("not a message for the home")),
            }
        }
    }

    /// The outpost takes it all and notes a term that no home knows.
    async fn send_what_is_gone(&self, line: &mut Line) -> io::Result<()> {
        let (view, files) = {
            let st = self.lock();
            let mut files = st.gone.clone();
            files.extend((*st.table.files).clone());
            (st.table.view, files)
        };
        let kinds = files.iter().map(|(p, i)| (p.clone(), kind_of(i))).collect();
        line.send(Msg::View(view, kinds)).await?;
        line.send(Msg::Recent(String::new(), false, Vec::new()))
            .await?;
        let mut got_some = false;
        loop {
            match line.next().await? {
                Msg::Get(path, _) => {
                    line.send(Msg::Content(files.get(&path).cloned())).await?;
                    got_some = true;
                }
                // Until then it answers what came before.
                Msg::Has(_) | Msg::Idle(_) | Msg::Busy if !got_some => {}
                _ => return Ok(()),
            }
        }
    }

    async fn send_view(&self, line: &mut Line, sent: u64) -> io::Result<u64> {
        let (view, files) = {
            let st = self.lock();
            (st.table.view, st.table.files.clone())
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
            self.lock().table.offers.clear();
        }
        if self.bug == REFETCHES_ALL {
            self.remove_all_agreed().await?;
        }
        let offered = self.lock().table.offers.keys().copied().collect();
        let agreed_at = self.lock().table.agreed_at.clone();
        line.send(Msg::Hello(agreed_at, offered)).await?;
        let mut home: Option<(u64, Tree)> = None;
        let mut heard_recent = false;
        let mut was_lost = false;
        let mut said_idle = None;
        let mut said_has = None;
        // The step under way: an offer without an answer, or a file asked for.
        let mut fetching: Option<(RelPath, Kind, Option<Kind>)> = None;
        let mut retry_at: Option<Instant> = None;
        loop {
            changed.mark_unchanged();
            let current = self.is_current();
            if !current && said_idle.is_some() && self.bug != HIDES_AN_EDIT {
                line.send(Msg::Busy).await?;
                said_idle = None;
                self.lock().is_idle = false;
            }
            if let Some((view, home)) = &home
                && heard_recent
                && said_has != Some(*view)
                && self.has_all(home)
            {
                self.commit().await?;
                line.send(Msg::Has(*view)).await?;
                said_has = Some(*view);
            }
            let free = fetching.is_none() && self.lock().table.offers.is_empty();
            if let Some((view, home)) = &home
                && current
                && heard_recent
                && free
                && retry_at.is_none()
            {
                let plan = {
                    let st = self.lock();
                    let own = st.table.files.iter().map(|(p, i)| {
                        let own = kind_of(i);
                        match (st.table.agreed.get(p), &own) {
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
                        .map(|own| compare(&st.table.agreed, &own, home, Trust::Agreed, &self.tag))
                };
                // Whatever it does or says next is about this view.
                self.agreed_at(*view);
                match plan {
                    Ok(plan) => match plan.actions.into_iter().next() {
                        Some(action) => {
                            if said_idle.take().is_some() {
                                line.send(Msg::Busy).await?;
                            }
                            self.lock().is_idle = false;
                            match self.step(action, &mut line, &mut fetching).await? {
                                true => continue,
                                false => retry_at = Some(self.clock.instant() + RETRY),
                            }
                        }
                        None if plan.name_errors.is_empty() && said_idle != Some(*view) => {
                            self.commit().await?;
                            line.send(Msg::Idle(*view)).await?;
                            said_idle = Some(*view);
                            self.lock().is_idle = true;
                        }
                        None => {}
                    },
                    Err(_) => retry_at = Some(self.clock.instant() + RETRY),
                }
            }
            let nothing_to_do = if self.bug == PUTS_BACK_WHAT_IS_GONE_LATE {
                2 * RETRY
            } else {
                PING_EVERY
            };
            let wait_until = retry_at.unwrap_or(self.clock.instant() + nothing_to_do);
            let msg = tokio::select! {
                biased;
                () = self.ctx.cancelled() => return Ok(()),
                msg = line.next() => msg?,
                _ = changed.changed() => {
                    if self.bug != STALLS { retry_at = None; }
                    continue
                }
                () = self.clock.sleep_until(wait_until) => {
                    retry_at = None;
                    if self.bug == PUTS_BACK_WHAT_IS_GONE_LATE && was_lost {
                        self.put_back_what_is_gone().await?;
                    }
                    continue
                }
            };
            match msg {
                Msg::View(view, kinds) => {
                    let tree = Tree::from_entries(kinds).map_err(|e| invalid(&e.to_string()))?;
                    home = Some((view, tree));
                    self.lock().is_idle = false;
                    if self.bug != STALLS {
                        retry_at = None;
                    }
                }
                Msg::Recent(term, trusted, taken) => {
                    was_lost = !trusted;
                    if self.bug == PUTS_BACK_WHAT_IS_GONE && was_lost {
                        self.put_back_what_is_gone().await?;
                    }
                    let mut st = self.lock();
                    let offers = std::mem::take(&mut st.table.offers);
                    if trusted {
                        for (_, change) in offers.iter().filter(|(op, _)| taken.contains(op)) {
                            agree(&mut st.table.agreed, change);
                        }
                    } else {
                        st.table.agreed = Tree::new();
                    }
                    st.table.role = Role::Outpost;
                    // What it keeps was true at every view of the new term.
                    let view = match (&home, &st.table.agreed_at) {
                        (Some((view, _)), _) if !taken.is_empty() => *view,
                        // It says no less than before, and a home from a backup must know.
                        (_, Some((same, view))) if trusted && *same == term => *view,
                        _ => 0,
                    };
                    st.table.agreed_at = Some((term, view));
                    heard_recent = true;
                }
                Msg::Answer(op, taken) => {
                    let mut st = self.lock();
                    let change = st
                        .table
                        .offers
                        .remove(&op)
                        .ok_or_else(|| invalid("no such offer"))?;
                    if taken {
                        agree(&mut st.table.agreed, &change);
                        drop(st);
                        // The view with the change came before this answer.
                        self.agreed_at(home.as_ref().map_or(0, |(view, _)| *view));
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

    /// Whether the outpost and the home agree on all that the home has.
    fn has_all(&self, home: &Tree) -> bool {
        let table = &self.lock().table;
        let mut agreed = table.agreed.clone();
        if self.bug == SAYS_IT_HAS_WHAT_IT_OFFERED {
            table.offers.values().for_each(|c| agree(&mut agreed, c));
            return agreed == *home;
        }
        (agreed == *home && table.offers.is_empty()) || self.bug == SAYS_IT_HAS_WHAT_IS_TO_COME
    }

    async fn put_back_what_is_gone(&self) -> io::Result<()> {
        let _work = self.work.lock().await;
        let gone = std::mem::take(&mut self.lock().gone);
        for (path, item) in gone {
            self.put(&path, None, &item).await?;
        }
        self.refresh().await
    }

    /// What is agreed from now on is from this view of the home, or an older one.
    fn agreed_at(&self, view: u64) {
        if let Some((_, at)) = &mut self.lock().table.agreed_at {
            *at = view.max(*at);
        }
    }

    /// Forgets and deletes what it has from the home, for `REFETCHES_ALL`.
    async fn remove_all_agreed(&self) -> io::Result<()> {
        let _work = self.work.lock().await;
        let files = self.lock().table.files.clone();
        for (path, item) in files.iter().filter(|(_, i)| **i != Item::Dir) {
            let kind = kind_of(item);
            let is_agreed = self.lock().table.agreed.get(path).as_ref() == Some(&kind);
            if is_agreed && self.delete(path, &kind).await? {
                set(&mut self.lock().table.agreed, path, None);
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
            set(&mut self.lock().table.agreed, path, Some(kind_of(item)));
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
                set(&mut self.lock().table.agreed, &path, kind);
                return Ok(true);
            }
            Action::RemoveLocal { path, expected } => {
                let _work = self.work.lock().await;
                let done = self.delete(&path, &expected).await?;
                if done {
                    set(&mut self.lock().table.agreed, &path, None);
                }
                self.refresh().await?;
                return Ok(done);
            }
            Action::ConflictCopy { from, expected, .. } if self.bug == TAKES_THE_NAME => {
                let new = self.lock().table.files.get(&from).cloned();
                match new {
                    Some(new) if kind_of(&new) == expected => Change::Put {
                        path: from,
                        base: Some(expected),
                        new,
                    },
                    _ => return Ok(false),
                }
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
                    self.lock().table.agreed.remove_subtree(&from);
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
                        .table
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
                    let new = self.lock().table.files.get(&path).cloned();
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
        self.lock().table.offers.insert(op, offer.clone());
        self.commit().await?;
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
