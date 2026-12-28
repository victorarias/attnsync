use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::future::Future;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, SystemTime};

use attnsync_clock::{Clock, Instant};
use attnsync_kernel::fold_key;
use attnsync_store::caught;
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

use crate::claims::{Changes, INSTANT, Rule, Silence, TOLD};
use crate::clock::{SimClock, now, sleep};
use crate::handling::{Handling, NOTED, OPENED};
use crate::ledger::{Findings, Ledger, Value, twin, values};
use crate::link::{self, Conn, SimLink};
use crate::memdisk::{Fault, FaultKind, Item, MemDisk, Storage, StorageConfig, Tree};
use crate::rng::{Fnv, Rng};
use crate::tables::{History, Tables};
use crate::workload::{self, Act, Did};

mod moves;

use moves::{Move, Sent};
pub use moves::{NewRole, Turn};

pub type MachineId = usize;

/// The machine that is the home when a run begins. The others, up to `Plan::outposts`,
/// are outposts.
pub const HOME: MachineId = 0;

/// The synced folder, at the same path on every machine.
pub const FOLDER: &str = "/folder";

/// The engine's own folder at the top of the synced folder. It is not
/// compared between machines.
pub const ENGINE_DIR: &str = ".attn";

/// The trash of an engine that people work with, at the same path on every machine.
pub const TRASH: &str = "/trash";

/// The table of one machine is read after this many steps, and at the end all are.
const TABLES_EVERY: usize = 5;

/// How often the seed draws a turn of a home move, in percent of the steps. A run of 200
/// steps then gets 16 turns, which is about four moves.
const TURN_PERCENT: u64 = 8;

/// How often, in simulated time, the driver asks whether all is in sync while
/// it waits for convergence. Simulated time costs nothing.
const CONVERGE_POLL: Duration = Duration::from_millis(100);

/// How long the folders have to stay the same at the end. An engine waits up to 60 s
/// before it tries again what failed.
const QUIET: Duration = Duration::from_secs(65);

/// How often, in simulated time, a person resolves a name error at the end. An
/// engine that needs no person is done long before.
const RESOLVE_NAMES_EVERY: Duration = Duration::from_secs(10);

/// How often an engine looks at everything, whatever its watcher says.
const HOUR: Duration = Duration::from_secs(60 * 60);

/// Most runs go on for longer than this, in milliseconds of simulated time.
const LONG_RUN_MS: u64 = 60_000;

/// How long, in simulated time, an engine's tasks get to end once it is told
/// to stop. A task still running then has leaked. Receipt: the real engine takes 47 ms
/// at most in 5,320 runs (2026-12-23).
const DRAIN_DEADLINE: Duration = Duration::from_secs(1);

/// What one engine instance gets from its machine.
pub struct Machine {
    pub id: MachineId,
    /// Which machine is the home now.
    pub home: MachineId,
    pub disk: MemDisk,
    pub clock: SimClock,
    /// Every task the engine starts goes here. It must be empty soon after
    /// `ctx` is cancelled.
    pub tracker: TaskTracker,
    pub ctx: CancellationToken,
    pub folder: PathBuf,
    /// Names that this machine leaves out of the sync, wherever they are.
    pub ignores: Vec<String>,
}

impl Machine {
    pub fn is_home(&self) -> bool {
        self.id == self.home
    }
}

/// An engine as the simulation drives it.
pub trait System: 'static {
    /// One running instance on one machine.
    type Node: 'static;

    /// Starts an instance: recovery, first scan, its tasks. A crash during it
    /// is an error, and the simulation starts the machine again.
    fn start(machine: Machine) -> impl Future<Output = io::Result<Self::Node>>;

    /// Serves one connection to `peer` until it ends or `ctx` is cancelled.
    fn serve(
        node: &Self::Node,
        peer: MachineId,
        link: SimLink,
    ) -> impl Future<Output = ()> + Send + 'static;

    /// Whether the home says this outpost is in sync now. Checked after every
    /// step against the simulated disks.
    fn in_sync(node: &Self::Node, peer: MachineId) -> bool;

    /// Whether an outpost says that it has done everything it has heard of.
    fn is_done(node: &Self::Node) -> bool {
        let _ = node;
        false
    }

    /// Everything the engine says about itself, and a number that changes when it tells
    /// people to look again.
    fn says(node: &Self::Node) -> Option<(u64, String)> {
        let _ = node;
        None
    }

    /// Whether files keep the time of a person's edit, and a name is freed only once
    /// what comes there has arrived.
    const KEEPS_TIMES_AND_NAMES: bool = false;

    /// What the home says keeps this outpost from being in sync.
    fn errors(node: &Self::Node, peer: MachineId) -> Vec<String> {
        let _ = (node, peer);
        Vec::new()
    }

    /// What its last audits found, each as one text.
    fn audits(node: &Self::Node) -> Vec<String> {
        let _ = node;
        Vec::new()
    }

    /// What a home that has ended its role hands to the next one.
    type Frozen: Clone + Send + 'static;

    /// The terms that the next home follows, and the counter at the end of each.
    fn follows(frozen: &Self::Frozen) -> BTreeMap<String, u64> {
        let _ = frozen;
        BTreeMap::new()
    }

    /// Waits until `target` is in sync, and ends the home's role at that state. None once
    /// `ctx` is cancelled, or if it does not wait for what is missing: then nothing has
    /// changed. After an error [`System::frozen`] has the answer, if there is one.
    fn freeze(
        node: &Self::Node,
        target: MachineId,
        ctx: CancellationToken,
    ) -> impl Future<Output = io::Result<Option<Self::Frozen>>> + Send + 'static {
        let _ = (node, target, ctx);
        async { Ok(None) }
    }

    /// What `freeze` answered, read again from the table. None if this machine did not end
    /// its role. No engine has the folder open.
    fn frozen(machine: Machine) -> impl Future<Output = io::Result<Option<Self::Frozen>>> {
        drop(machine);
        async { Ok(None) }
    }

    /// Changes the role that the table says. False if it is refused. It can be asked again,
    /// also after a crash. No engine has the folder open.
    fn change_role(
        machine: Machine,
        to: NewRole<Self::Frozen>,
    ) -> impl Future<Output = io::Result<bool>> {
        drop((machine, to));
        async { Err(io::ErrorKind::Unsupported.into()) }
    }

    /// The folder with the engine's table, if it keeps one.
    const DATA: Option<&'static str> = None;

    /// What the table says. `disk` holds a copy of [`System::DATA`], as a crash at this
    /// moment would leave it.
    fn tables(disk: MemDisk) -> impl Future<Output = Tables> {
        async {
            drop(disk);
            Tables::default()
        }
    }
}

/// What one run does. The seed draws everything else.
#[derive(Clone, Debug)]
pub struct Plan {
    pub outposts: usize,
    pub steps: usize,
    /// The names the workload writes and deletes in the synced folder. Few
    /// names make edits collide often.
    pub names: Vec<String>,
    /// People work on every machine, with folders, moves, symlinks and the
    /// executable bit. Otherwise one person writes and deletes files on the home.
    pub everyone: bool,
    /// With `everyone`, people also change the case of names. The ledger can
    /// then say less about a replaced content that is still there.
    pub case_renames: bool,
    /// Crashes, power losses, torn and failed writes.
    pub crashes: bool,
    /// Cut connections. With `everyone`, outposts also stay away for a while.
    pub cuts: bool,
    /// The first hourly scan of each engine comes while people work.
    pub hour: bool,
    /// Links that go silent, for an engine that notices it within this time.
    /// Used with `everyone`.
    pub silence: Option<Duration>,
    /// Machines sleep for longer than `silence`. A sleep takes no simulated time,
    /// because a machine's own monotonic clock stands still in it. Only its wall
    /// clock is far ahead when it wakes. Used with `silence`.
    pub sleeps: bool,
    /// Machines lose their table, or outposts get an old one back. Used with `everyone`.
    pub table_losses: bool,
    /// The home moves to another machine and may come back. With `table_losses`, the home
    /// also gets an old table back, and any machine an old table with the old folder.
    pub home_moves: bool,
    /// How long, in simulated time, the engines get to converge once the workload
    /// and the faults stop.
    pub converge_within: Duration,
    pub storage: StorageConfig,
    /// The disks of the first machines, if they differ from `storage`.
    pub disks: Vec<StorageConfig>,
    /// With `everyone`, people also write files that no engine sends in one piece,
    /// copy files, and make symlinks to folders that are there.
    pub varied: bool,
    /// Bytes each direction of a connection buffers before the writer waits.
    pub link_buffer: usize,
    /// The largest wall clock skew between machines, in milliseconds.
    pub max_skew_ms: u64,
}

impl Default for Plan {
    fn default() -> Self {
        Self {
            outposts: 1,
            steps: 200,
            names: ["a", "b", "c.md", "d", "e"].map(String::from).to_vec(),
            everyone: false,
            case_renames: false,
            crashes: true,
            cuts: true,
            hour: false,
            silence: None,
            sleeps: false,
            table_losses: false,
            home_moves: false,
            // The copier needs well under a second.
            converge_within: Duration::from_secs(600),
            storage: StorageConfig::default(),
            disks: Vec::new(),
            varied: false,
            link_buffer: 64 * 1024,
            max_skew_ms: 0,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    /// The home said an outpost was in sync while their folders differed.
    FalseInSync,
    /// Once faults and edits stopped, the home never said all was in sync.
    NotConverged,
    /// At the end, an outpost's folder differs from the home's.
    Diverged,
    /// At the end, a machine lacks a content that nobody saw and replaced, or a
    /// folder that nobody removed.
    Lost,
    /// At the end, a machine holds a content that a person replaced.
    Returned,
    /// At the end, a machine holds a content or a folder that no person made.
    Unknown,
    /// At the end, a content is only in a conflict copy, and had no conflict.
    Renamed,
    /// An engine took a content away that nobody had replaced, and did not put it
    /// back at once.
    TakenAway,
    /// In a conflict, the home's version lost its name.
    GaveWay,
    /// What an engine took away is not in the trash.
    NotInTrash,
    /// At the end, a file has a time that no person's edit gave it.
    WrongTime,
    /// A table says something that is not true.
    FalseTable,
    /// All is in sync, and an engine keeps files that it will never need.
    Leftover,
    /// An engine says something new and did not tell people to look.
    OldAnswer,
    /// An audit found something wrong, and nothing was.
    FalseAudit,
    /// A task outlived the engine that started it.
    TaskLeak,
}

impl fmt::Display for Kind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Kind::FalseInSync => "false in-sync",
            Kind::NotConverged => "not converged",
            Kind::Diverged => "diverged",
            Kind::Lost => "lost content",
            Kind::Returned => "replaced content came back",
            Kind::Unknown => "content nobody wrote",
            Kind::Renamed => "conflict copy without a conflict",
            Kind::TakenAway => "taken away for a while",
            Kind::GaveWay => "the home gave way",
            Kind::NotInTrash => "not in the trash",
            Kind::WrongTime => "wrong time",
            Kind::FalseTable => "false table",
            Kind::Leftover => "leftover",
            Kind::OldAnswer => "old answer",
            Kind::FalseAudit => "false audit error",
            Kind::TaskLeak => "task leak",
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Failure {
    pub kind: Kind,
    pub step: usize,
    pub detail: String,
}

/// One step of a script, for a run that a seed would seldom draw.
#[derive(Clone, Debug)]
pub enum Step {
    /// A person does this, if it is possible there.
    Person(MachineId, Act),
    /// The same, and the system tells the engine nothing of it. Until the hourly scan the
    /// engines may say "in sync" when it is not true.
    Unnoticed(MachineId, Act),
    /// Milliseconds pass.
    Wait(u64),
    /// The outpost's connection breaks once one end has sent this many more bytes. The
    /// home's end is 0 and the outpost's is 1.
    Cut {
        outpost: MachineId,
        side: usize,
        after: u64,
    },
    Fault(MachineId, Fault),
    /// The outpost gives up its connection and dials again. The home still serves the
    /// old one.
    Leave(MachineId),
    /// What was on its way when an outpost left arrives.
    Resume,
    /// The outpost's link carries nothing from now on, or carries everything again.
    Silence(MachineId),
    /// The machine stops, and something happens to its table before it starts again.
    Table(MachineId, Table),
    /// The machine stops, and leaves out this name when it starts again.
    Ignore(MachineId, String),
    /// The next turn of a home move.
    Move(Turn),
}

/// What can happen to a table while no engine has it open.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Table {
    /// Nothing happens to it. A backup of it is made.
    Saved,
    /// It is gone.
    Lost,
    /// The backup takes its place, or it is gone if there is none.
    Restored,
    /// The same, and the folder goes back to what it was then too.
    AllRestored,
}

/// The result of one run. Two runs of one seed give equal outcomes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Outcome {
    pub seed: u64,
    /// What the home holds at the end.
    pub home: Tree,
    /// What each machine's table says at the end.
    pub tables: Vec<Tables>,
    /// What the home said at the end about each outpost, the first one first.
    pub errors: Vec<Vec<String>>,
    /// What the last audits of each machine had found at the end.
    pub audits: Vec<Vec<String>>,
    /// How many contents the engine took out of each machine's folder, for good or for
    /// a moment.
    pub taken: Vec<usize>,
    /// What each machine holds at the end that some machine leaves out.
    pub ignored: Vec<Tree>,
    /// The first failure of each kind.
    pub failures: Vec<Failure>,
    /// A digest of everything every machine did, to show a run repeats.
    pub trace: u64,
    pub stats: Stats,
}

/// What a run did, so a passing run can show it was not idle.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Stats {
    /// What people did, by kind.
    pub writes: u64,
    pub deletes: u64,
    pub moves: u64,
    pub case_renames: u64,
    /// New folders, symlinks and executable bits.
    pub others: u64,
    pub crashes: u64,
    pub losses: u64,
    pub torn: u64,
    pub failed_writes: u64,
    /// Tables that were lost or restored from a backup.
    pub tables_lost: u64,
    /// Of these, the ones of a home that got a backup back.
    pub homes_restored: u64,
    /// Machines that took over the home, and those that refused to.
    pub takeovers: u64,
    pub refused_takeovers: u64,
    /// Moves that were rolled back, and those of them in which the old home did not wait
    /// for the target.
    pub rollbacks: u64,
    pub alone: u64,
    /// Homes that moved on after they had moved before, with no rollback between.
    pub chains: u64,
    /// Rollbacks after an outpost had met the target as the home.
    pub met_target: u64,
    /// Outposts that met a new home with a list that is past the end of a term in its chain. At
    /// least: a table with a commit that is not synced yet is not read.
    pub past_the_end: u64,
    pub connections: u64,
    /// Over all of them, by both sides.
    pub bytes_sent: u64,
    pub cuts: u64,
    pub silences: u64,
    pub sleeps: u64,
    /// What people replaced before any table said that it had come.
    pub unnoted: u64,
    /// Conflict copies on the home at the end.
    pub conflict_copies: u64,
    /// How often a person had to settle how a name is spelled.
    pub spellings_settled: u64,
}

impl std::ops::AddAssign for Stats {
    fn add_assign(&mut self, o: Self) {
        self.writes += o.writes;
        self.deletes += o.deletes;
        self.moves += o.moves;
        self.case_renames += o.case_renames;
        self.others += o.others;
        self.crashes += o.crashes;
        self.losses += o.losses;
        self.torn += o.torn;
        self.failed_writes += o.failed_writes;
        self.tables_lost += o.tables_lost;
        self.homes_restored += o.homes_restored;
        self.takeovers += o.takeovers;
        self.refused_takeovers += o.refused_takeovers;
        self.rollbacks += o.rollbacks;
        self.alone += o.alone;
        self.chains += o.chains;
        self.met_target += o.met_target;
        self.past_the_end += o.past_the_end;
        self.connections += o.connections;
        self.bytes_sent += o.bytes_sent;
        self.cuts += o.cuts;
        self.silences += o.silences;
        self.sleeps += o.sleeps;
        self.unnoted += o.unnoted;
        self.conflict_copies += o.conflict_copies;
        self.spellings_settled += o.spellings_settled;
    }
}

impl Outcome {
    pub fn failed(&self) -> bool {
        !self.failures.is_empty()
    }

    pub fn has(&self, kind: Kind) -> bool {
        self.failures.iter().any(|f| f.kind == kind)
    }
}

impl fmt::Display for Outcome {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "seed {:#018x}: ", self.seed)?;
        if self.failures.is_empty() {
            return write!(f, "passed");
        }
        write!(f, "{} failure(s)", self.failures.len())?;
        for fail in &self.failures {
            write!(f, "\n  step {}, {}: {}", fail.step, fail.kind, fail.detail)?;
        }
        Ok(())
    }
}

#[cfg(not(tokio_unstable))]
compile_error!(
    "the simulation seeds tokio's select! from the run's seed, which needs --cfg tokio_unstable: \
     rust/.cargo/config.toml sets it, unless RUSTFLAGS in the environment replaces it"
);

/// Runs one seed on its own single-threaded runtime with paused time.
pub fn run<S: System>(seed: u64, plan: &Plan) -> Outcome {
    // Built inside the runtime, so every clock starts on its paused time.
    block_on(seed, async { Sim::<S>::new(seed, plan).run().await })
}

/// Runs a script in place of the steps that a seed draws. The same rules judge it, and
/// it begins the same way: every machine holds the same two files and has met the home.
pub fn play<S: System>(seed: u64, plan: &Plan, script: &[Step]) -> Outcome {
    block_on(seed, async { Sim::<S>::new(seed, plan).play(script).await })
}

/// Polls of the engine's tasks at one simulated instant past which the
/// simulation calls it a spin. Paused time moves only when every task waits,
/// so a task that loops without waiting on time or I/O would hang the run
/// instead of failing it. Receipt: the copier peaks at 9 polls at one instant
/// over 4,064 seeds (2026-12-20); an engine with many more tasks stays far
/// below a million, and a spinning task reaches it in well under a second.
const SPIN_POLLS: u64 = 1_000_000;

/// Runs a future the way the simulation runs engines: one thread, paused time,
/// tokio's random choices drawn from `seed`. Panics if a task does, and with the
/// replay line if the engine spins.
#[expect(
    clippy::disallowed_methods,
    reason = "the simulation builds and runs its own runtime, and reads its paused clock"
)]
pub fn block_on<F: Future>(seed: u64, fut: F) -> F::Output {
    let replay = crate::seeds::replay(seed);
    // The instant of the last poll, and the polls at it.
    let polls = std::sync::Mutex::new((None, 0_u64));
    let caught = caught();
    let done = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .rng_seed(tokio::runtime::RngSeed::from_bytes(&seed.to_le_bytes()))
        // Otherwise a task that panics just ends, and the run may still pass.
        .unhandled_panic(tokio::runtime::UnhandledPanic::ShutdownRuntime)
        .on_before_task_poll(move |_| {
            no_panic_since(caught);
            let at = tokio::time::Instant::now();
            let mut p = polls.lock().expect("poll count");
            if p.0 == Some(at) {
                p.1 += 1;
            } else {
                *p = (Some(at), 1);
            }
            let n = p.1;
            drop(p);
            assert!(
                n <= SPIN_POLLS,
                "seed {seed:#018x}: the engine's tasks were polled {n} times while no simulated time passed; a task loops without waiting\nreplay: {replay}"
            );
        })
        .build()
        .expect("a current-thread runtime builds")
        .block_on(fut);
    no_panic_since(caught);
    done
}

/// The engine catches its panics and stops. A test could then wait for ever, or pass.
fn no_panic_since(before: usize) {
    assert!(caught() == before, "the engine panicked, see above");
}

struct Running<S: System> {
    node: S::Node,
    /// Which machine it was told is the home.
    home: MachineId,
    tracker: TaskTracker,
    ctx: CancellationToken,
}

struct Slot<S: System> {
    storage: Storage,
    clock: SimClock,
    running: Option<Running<S>>,
}

/// A copy of a machine's table, and of its folder at the same moment.
#[derive(Clone, Default)]
struct Backup {
    table: Tree,
    folder: Tree,
}

/// A connection that the outpost has given up, and the home may not have yet.
struct Left {
    peer: MachineId,
    old: Connection,
    /// Whether what was on its way has arrived.
    resumed: bool,
}

struct Connection {
    conn: Arc<Conn>,
    /// Which ends have stopped serving: the home's is 1, the outpost's 2.
    ended: Arc<AtomicUsize>,
}

struct Sim<'p, S: System> {
    seed: u64,
    plan: &'p Plan,
    rng: Rng,
    slots: Vec<Slot<S>>,
    /// The machine that is the home, or was the last one while none is.
    home: MachineId,
    /// A home move that has not ended.
    moving: Option<Move<S::Frozen>>,
    /// By outpost id; the home has none.
    conns: Vec<Option<Connection>>,
    /// Every connection of the run.
    all_conns: Vec<Arc<link::Conn>>,
    /// By outpost id: the last time its link was silent, and the step until
    /// which it stays away.
    silences: Vec<Option<Silence>>,
    away_until: Vec<usize>,
    /// Told of every change on any disk.
    changed: Arc<Notify>,
    changes: Changes,
    /// What each disk counted when `changes` took in its folder.
    read_at: Vec<Option<u64>>,
    /// How many writes had failed on each machine.
    failed: Vec<u64>,
    saved: Vec<Backup>,
    /// Whether a machine has got a table from a backup, and nobody has looked at its role.
    has_backup: Vec<bool>,
    /// What each table said when somebody last looked.
    tables: Vec<Tables>,
    /// The names that each machine leaves out.
    ignores: Vec<Vec<String>>,
    /// When a table was lost, if the machines have not all agreed since.
    forgot: Option<Instant>,
    /// In which step each machine lost its table, for as long.
    lost_at: BTreeMap<MachineId, usize>,
    /// The machines whose table is gone or from a backup since then. The others in `lost_at`
    /// have theirs, and it is no use to the home they have now.
    lost_table: BTreeSet<MachineId>,
    /// The machines that have given the home back since then. Their lists are from before the
    /// move, so a new executable bit gives way there. Also what came to each of them in the
    /// move: until it is in sync, it does not know when a person replaces that elsewhere, nor
    /// the others when a person replaces it there.
    gave_back: BTreeMap<MachineId, BTreeSet<Value>>,
    /// What the old home and the target both had when the home last moved.
    had_before_move: BTreeSet<Value>,
    /// The first step whose acts the old home does not know, because it had frozen.
    froze_at: usize,
    /// When people did something, and in which step.
    acts: Vec<(Instant, usize)>,
    /// How often the home has moved since the last rollback. What it has followed since, and
    /// who has not met it yet.
    moves_in_a_row: usize,
    follows: BTreeMap<String, u64>,
    not_met: BTreeSet<MachineId>,
    /// What can still arrive at each outpost that a target has served before a rollback.
    sent_by_target: BTreeMap<MachineId, Sent>,
    /// What the home can have sent to each outpost before it lost its table, until the two are
    /// in sync again.
    sent_before_loss: BTreeMap<MachineId, BTreeSet<Value>>,
    /// One of them was the home.
    home_forgot: bool,
    /// When each machine was first seen dead, while it is.
    died: Vec<Option<Instant>>,
    /// When the home's engine last started.
    home_up: Instant,
    /// When the machine that is the home now became it, if it was not always.
    moved_at: Option<Instant>,
    /// By outpost id: since when the home serves no connection to it, while it
    /// does not.
    unserved: Vec<Option<Instant>>,
    /// What people see each machine's engine say: the number and the text when they were
    /// last told to look. And since when it says something else.
    seen: Vec<Option<(u64, String)>>,
    seen_old: Vec<Option<Instant>>,
    /// When something last changed that no engine was told of.
    unnoticed_at: Option<Instant>,
    /// When an audit first named it.
    noticed_at: Option<Instant>,
    ledger: Ledger,
    history: History,
    handling: Handling,
    /// When a person last did something.
    acted_at: Instant,
    left: Vec<Left>,
    failures: Vec<Failure>,
    step: usize,
    trace: Fnv,
    stats: Stats,
}

impl<'p, S: System> Sim<'p, S> {
    fn new(seed: u64, plan: &'p Plan) -> Self {
        let mut rng = Rng::new(seed);
        let changed = Arc::new(Notify::new());
        let slots: Vec<_> = (0..=plan.outposts)
            .map(|m| {
                let max = plan.max_skew_ms;
                let skew = i64::try_from(rng.below(2 * max + 1)).unwrap_or(0)
                    - i64::try_from(max).unwrap_or(0);
                let clock = SimClock::new(skew);
                let config = plan.disks.get(m).unwrap_or(&plan.storage);
                let storage = Storage::with(config, rng.fork(), clock.clone());
                storage
                    .user_mkdir(Path::new(FOLDER))
                    .expect("the synced folder");
                let folder = PathBuf::from(FOLDER);
                let engines = folder.join(ENGINE_DIR);
                storage.tell(changed.clone(), folder, engines);
                Slot {
                    storage,
                    clock,
                    running: None,
                }
            })
            .collect();
        Self {
            seed,
            plan,
            rng,
            home: HOME,
            moving: None,
            conns: slots.iter().map(|_| None).collect(),
            all_conns: Vec::new(),
            silences: vec![None; slots.len()],
            away_until: vec![0; slots.len()],
            changed,
            changes: Changes::new(slots.len()),
            read_at: vec![None; slots.len()],
            failed: vec![0; slots.len()],
            saved: vec![Backup::default(); slots.len()],
            has_backup: vec![false; slots.len()],
            tables: vec![Tables::default(); slots.len()],
            ignores: vec![Vec::new(); slots.len()],
            forgot: None,
            lost_at: BTreeMap::new(),
            lost_table: BTreeSet::new(),
            gave_back: BTreeMap::new(),
            had_before_move: BTreeSet::new(),
            froze_at: 0,
            acts: Vec::new(),
            moves_in_a_row: 0,
            follows: BTreeMap::new(),
            not_met: BTreeSet::new(),
            sent_by_target: BTreeMap::new(),
            sent_before_loss: BTreeMap::new(),
            home_forgot: false,
            died: vec![None; slots.len()],
            home_up: now(),
            moved_at: None,
            unserved: vec![None; slots.len()],
            seen: vec![None; slots.len()],
            seen_old: vec![None; slots.len()],
            unnoticed_at: None,
            noticed_at: None,
            history: History::new(slots.len()),
            handling: Handling::new(slots.len()),
            acted_at: now(),
            left: Vec::new(),
            slots,
            ledger: Ledger::default(),
            failures: Vec::new(),
            step: 0,
            trace: Fnv::default(),
            stats: Stats::default(),
        }
    }

    fn fail(&mut self, kind: Kind, detail: String) {
        if !self.failures.iter().any(|f| f.kind == kind) {
            self.failures.push(Failure {
                kind,
                step: self.step,
                detail,
            });
        }
    }

    fn note(&mut self, event: String) {
        self.trace.add(event.as_bytes());
    }

    /// Every machine starts with the same two files, as when people share a folder
    /// that each of them already has. Nobody edits them before the machines have
    /// met: without an agreed state, a new executable bit gives way to the home's.
    async fn share_what_all_have(&mut self) {
        for path in ["a", "d/x"] {
            let write = Act::Write {
                path: path.into(),
                content: format!("on every machine: {path}").into_bytes(),
                by_rename: false,
            };
            self.person(self.home, |storage| write.run(storage, Path::new(FOLDER)));
            for o in self.outposts() {
                write.run(&self.slots[o].storage, Path::new(FOLDER));
                let tree = self.tree(o);
                self.history.saw(o, self.changes.tree(o), &tree);
                self.ledger
                    .times(&self.times(o), self.changes.tree(o), &tree);
                self.changes.saw(o, tree, true);
            }
        }
        self.recover().await;
        self.wait(5_000, CONVERGE_POLL).await;
    }

    async fn run(mut self) -> Outcome {
        if self.plan.everyone {
            self.share_what_all_have().await;
        }
        if self.plan.hour {
            // Its own numbers, so that the rest of the run is the one of the other plans.
            let left = Duration::from_millis(Rng::new(!self.seed).below(LONG_RUN_MS));
            sleep((HOUR - left).saturating_sub(now() - self.home_up)).await;
        }
        for step in 0..self.plan.steps {
            self.step = step;
            self.recover().await;
            self.act().await;
            self.check_claims();
            if step % TABLES_EVERY == 0 {
                self.check_tables(step / TABLES_EVERY % self.slots.len());
            }
        }
        self.step = self.plan.steps;
        self.finish().await
    }

    async fn play(mut self, script: &[Step]) -> Outcome {
        self.share_what_all_have().await;
        for (i, step) in script.iter().enumerate() {
            self.step = i;
            self.recover().await;
            match step {
                Step::Person(m, act) => {
                    self.person(*m, |storage| act.run(storage, Path::new(FOLDER)));
                }
                Step::Unnoticed(m, act) => {
                    self.unnoticed_at = Some(now());
                    self.noticed_at = None;
                    self.person(*m, |storage| {
                        storage.without_a_report(|storage| act.run(storage, Path::new(FOLDER)))
                    });
                }
                Step::Wait(ms) => self.wait(*ms, CONVERGE_POLL).await,
                Step::Cut {
                    outpost,
                    side,
                    after,
                } => {
                    if let Some(c) = &self.conns[*outpost] {
                        c.conn.cut_after(*side, *after);
                    }
                }
                Step::Fault(m, fault) => self.slots[*m].storage.arm(fault.clone()),
                Step::Leave(o) => {
                    if let Some(c) = &self.conns[*o] {
                        c.conn.leave(1);
                        self.begin_silence(*o);
                    }
                }
                Step::Resume => while self.resume_left() {},
                Step::Silence(o) => self.silence_or_resume(*o),
                Step::Table(m, what) => self.change_table(*m, *what).await,
                Step::Ignore(m, name) => self.ignore(*m, name).await,
                Step::Move(turn) => self.turn(*turn).await,
            }
            self.check_claims();
            for m in 0..self.slots.len() {
                self.check_tables(m);
            }
        }
        self.step = script.len();
        self.finish().await
    }

    /// Faults and people stop, and the engines have to converge.
    async fn finish(mut self) -> Outcome {
        for slot in &self.slots {
            slot.storage.disarm();
        }
        while self.resume_left() {}
        while let Some(turn) = self.last_turn() {
            self.turn(turn).await;
        }
        let deadline = now() + self.plan.converge_within;
        let mut resolve_at = now() + RESOLVE_NAMES_EVERY;
        loop {
            self.recover().await;
            self.check_claims();
            if self.all_agree() {
                break;
            }
            if now() >= resolve_at {
                resolve_at = now() + RESOLVE_NAMES_EVERY;
                for o in 0..self.slots.len() {
                    let act = workload::agree_on_spelling(&self.tree(o), &self.tree(self.home));
                    if let Some(act) = act {
                        self.note(format!("{o} {act:?}"));
                        self.stats.spellings_settled += 1;
                        self.person(o, |storage| act.run(storage, Path::new(FOLDER)));
                    }
                }
            }
            if now() >= deadline {
                self.fail(
                    Kind::NotConverged,
                    format!(
                        "the home did not say all was in sync within {:?}",
                        self.plan.converge_within
                    ),
                );
                break;
            }
            self.pass(CONVERGE_POLL, CONVERGE_POLL).await;
        }
        let errors = |o| {
            let home = self.alive(self.home);
            home.map_or_else(Vec::new, |home| S::errors(&home.node, o))
        };
        let errors = self.outposts().into_iter().map(errors).collect();
        let audits = (0..self.slots.len()).map(|m| self.audits(m)).collect();
        if self.all_agree() {
            // An outpost's last word is what lets the home delete what it kept for it.
            self.pass(CONVERGE_POLL, CONVERGE_POLL).await;
            self.check_stages();
            if self.plan.everyone {
                self.stay_as_they_are().await;
            }
        }
        // First, because a task can still write while it ends.
        self.shutdown().await;
        self.check_trees();
        self.check_ledger();
        if self.plan.everyone {
            for m in 0..self.slots.len() {
                self.check_tables(m);
                self.check_times(m);
                self.check_trash(m);
            }
        }
        self.stats.bytes_sent = self.all_conns.iter().map(|conn| conn.sent()).sum();
        self.stats.conflict_copies = self
            .tree(HOME)
            .keys()
            .filter(|p| p.contains(attnsync_kernel::CONFLICT_MARKER))
            .count() as u64;
        let mut trace = self.trace;
        let mut stats = self.stats;
        for slot in &self.slots {
            trace.add(&slot.storage.trace().to_le_bytes());
            let fired = slot.storage.fired();
            stats.crashes += fired.crashes;
            stats.losses += fired.losses;
            stats.torn += fired.torn;
            stats.failed_writes += fired.failed_writes;
        }
        Outcome {
            seed: self.seed,
            home: self.tree(self.home),
            tables: self.tables.clone(),
            errors,
            audits,
            taken: (0..self.slots.len())
                .map(|m| self.handling.taken(m))
                .collect(),
            ignored: (0..self.slots.len()).map(|m| self.trees(m).1).collect(),
            failures: self.failures,
            trace: trace.value(),
            stats,
        }
    }

    fn outposts(&self) -> Vec<MachineId> {
        (0..self.slots.len()).filter(|m| *m != self.home).collect()
    }

    fn any_outpost(&mut self) -> MachineId {
        let n = self.rng.index(self.plan.outposts);
        self.outposts()[n]
    }

    fn alive(&self, id: MachineId) -> Option<&Running<S>> {
        let slot = &self.slots[id];
        if slot.storage.death().is_some() {
            return None;
        }
        slot.running.as_ref()
    }

    fn audits(&self, m: MachineId) -> Vec<String> {
        let running = self.alive(m);
        running.map_or_else(Vec::new, |running| S::audits(&running.node))
    }

    /// Everyone holds the same, and nobody edits anything. So no engine has a reason to
    /// change a folder. Something can still be waiting for its next try.
    async fn stay_as_they_are(&mut self) {
        let agreed = self.tree(self.home);
        let end = now() + QUIET;
        while now() < end {
            self.recover().await;
            self.pass(Duration::from_secs(1), CONVERGE_POLL).await;
        }
        for m in 0..self.slots.len() {
            let tree = self.tree(m);
            if tree != agreed {
                let detail = diff(&agreed, &tree, m);
                self.fail(Kind::Diverged, format!("after all was in sync: {detail}"));
            }
        }
    }

    /// Starts the machine if it does not run and may.
    async fn start(&mut self, id: MachineId) {
        while !self.stays_closed(id) {
            let dead = self.slots[id].storage.death().is_some();
            if self.slots[id].running.is_some() && !dead {
                break;
            }
            if let Some(r) = self.slots[id].running.take() {
                self.stop(id, r.tracker, r.ctx, "it crashed").await;
            }
            self.check_handling(id);
            self.look_at_backup(id);
            if self.has_frozen(id).await {
                break;
            }
            let machine = self.machine(id);
            let (tracker, ctx) = (machine.tracker.clone(), machine.ctx.clone());
            self.note(format!("start {id}"));
            let at = self.slots[id].clock.now();
            self.ledger.stopped(at..=at + OPENED);
            let started = self.look_until(S::start(machine)).await;
            let died = self.slots[id].storage.death().is_some();
            match started {
                Ok(node) => {
                    let home = self.home;
                    self.slots[id].running = Some(Running {
                        node,
                        home,
                        tracker,
                        ctx,
                    });
                    if id == self.home {
                        self.home_up = now();
                    }
                    if !died {
                        break;
                    }
                }
                Err(e) => {
                    self.stop(id, tracker, ctx, "its start failed").await;
                    if !died {
                        // Not a crash: an injected failure. Try again next step.
                        self.note(format!("start {id} failed: {e}"));
                        break;
                    }
                }
            }
        }
    }

    /// Starts every machine that is not running, and connects every outpost
    /// whose connection ended.
    async fn recover(&mut self) {
        self.hear_of_freeze().await;
        for id in 0..self.slots.len() {
            self.start(id).await;
        }
        self.ask_to_freeze();
        for o in self.outposts() {
            if let Some(c) = &self.conns[o] {
                let ended = c.ended.load(Ordering::SeqCst);
                // An outpost that gave up on a silent link dials again, while
                // the home may still serve the old connection.
                let silent = self.silences[o].is_some_and(|s| s.until.is_none());
                if ended != 3 && !(silent && ended == 2) {
                    continue;
                }
                if let Some(c) = self.conns[o].take()
                    && ended != 3
                {
                    self.left.push(Left {
                        peer: o,
                        old: c,
                        resumed: false,
                    });
                }
            }
            if self.is_cut_off(o) || self.step < self.away_until[o].min(self.plan.steps) {
                continue;
            }
            if self.alive(o).is_some_and(|r| r.home != self.home) {
                // Now that it can be reached, attn tells it that the home has moved.
                self.stop_machine(o).await;
                self.start(o).await;
            }
            let link_seed = self.rng.next_u64();
            let (Some(home), Some(outpost)) = (self.alive(self.home), self.alive(o)) else {
                continue;
            };
            let (a, b, conn) = link::connect(
                self.plan.link_buffer,
                link_seed,
                &self.slots[self.home].storage.life(),
                &self.slots[o].storage.life(),
            );
            let ended = Arc::new(AtomicUsize::new(0));
            for (running, peer, end, side) in [(home, o, a, 1), (outpost, self.home, b, 2)] {
                let serve = S::serve(&running.node, peer, end);
                let (conn, ended) = (conn.clone(), ended.clone());
                running.tracker.spawn(async move {
                    serve.await;
                    // One side stopped: the other sees the connection break.
                    conn.cut();
                    ended.fetch_add(side, Ordering::SeqCst);
                });
            }
            self.note(format!("connect {o}"));
            self.stats.connections += 1;
            self.all_conns.push(conn.clone());
            self.conns[o] = Some(Connection { conn, ended });
            self.handling.connects(o);
            self.meets(o);
            self.ends_silence(o);
        }
    }

    /// What an engine or a call on the closed folder of machine `id` gets. Whatever ran
    /// there has stopped.
    fn machine(&self, id: MachineId) -> Machine {
        let slot = &self.slots[id];
        Machine {
            id,
            home: if self.is_cut_off(id) { id } else { self.home },
            disk: slot.storage.restart(),
            clock: slot.clock.clone(),
            tracker: TaskTracker::new(),
            ctx: CancellationToken::new(),
            folder: PathBuf::from(FOLDER),
            ignores: self.ignores[id].clone(),
        }
    }

    async fn stop(
        &mut self,
        id: MachineId,
        tracker: TaskTracker,
        ctx: CancellationToken,
        why: &str,
    ) {
        ctx.cancel();
        tracker.close();
        let drain = async {
            tokio::select! {
                biased;
                () = tracker.wait() => true,
                () = sleep(DRAIN_DEADLINE) => false,
            }
        };
        let drained = self.look_until(drain).await;
        if !drained {
            self.fail(
                Kind::TaskLeak,
                format!(
                    "{} task(s) of machine {id}'s engine still ran {DRAIN_DEADLINE:?} after it was told to stop, because {why}",
                    tracker.len()
                ),
            );
        }
    }

    /// Waits for something that a machine does while it is not running. What it and the others
    /// do meanwhile is seen in its order.
    async fn look_until<T>(&mut self, done: impl Future<Output = T>) -> T {
        let mut done = std::pin::pin!(done);
        loop {
            let is_done = tokio::select! {
                biased;
                is_done = &mut done => Some(is_done),
                () = self.changed.notified() => None,
            };
            for other in 0..self.slots.len() {
                self.check_handling(other);
            }
            if let Some(done) = is_done {
                return done;
            }
        }
    }

    async fn stop_machine(&mut self, m: MachineId) {
        self.handling.stops(m);
        if let Some(r) = self.slots[m].running.take() {
            self.stop(m, r.tracker, r.ctx, "it was told to stop").await;
        }
        self.check_handling(m);
        self.handling.stopped(m);
    }

    async fn ignore(&mut self, m: MachineId, name: &str) {
        self.stop_machine(m).await;
        for m in 0..self.slots.len() {
            self.check_handling(m);
        }
        self.ignores[m].push(name.to_owned());
        // The judge sees less of the lists from now on.
        (0..self.slots.len()).for_each(|m| self.history.forgets(m));
        // For the judges it is as if people had taken it out of every folder.
        for m in 0..self.slots.len() {
            self.person(m, |_| None);
        }
    }

    async fn change_table(&mut self, m: MachineId, what: Table) {
        let Some(data) = S::DATA.map(Path::new) else {
            return;
        };
        // A backup is made while the engine works, so a home's term goes on after it.
        if what != Table::Saved {
            self.stop_machine(m).await;
        }
        self.check_tables(m);
        let storage = &self.slots[m].storage;
        if what == Table::Saved {
            self.saved[m] = Backup {
                table: storage.tree(data, &[]),
                folder: storage.tree(Path::new(FOLDER), &[ENGINE_DIR]),
            };
            return;
        }
        let table = match what {
            Table::Restored | Table::AllRestored => self.saved[m].table.clone(),
            Table::Saved | Table::Lost => Tree::new(),
        };
        self.has_backup[m] = !table.is_empty();
        put_back(storage, data, &table, &[]).expect("a table");
        if what == Table::AllRestored && self.has_backup[m] {
            self.folder_goes_back(m);
        }
        self.stats.tables_lost += 1;
        self.stats.homes_restored += u64::from(m == self.home && self.has_backup[m]);
        self.handling.missed_by_table(m);
        self.handling.crashed(m, self.changes.tree(m));
        self.history.forgets(m);
        self.loses_its_table(m);
    }

    fn loses_its_table(&mut self, m: MachineId) {
        self.lost_table.insert(m);
        // Its connections ended with it.
        self.sent_by_target.remove(&m);
        self.sent_before_loss.remove(&m);
        if m == self.home {
            self.home_forgot = true;
            for o in self.outposts() {
                let sent = self.changes.can_arrive(o).iter().cloned();
                self.sent_before_loss.entry(o).or_default().extend(sent);
            }
        }
        self.lost_what_was_agreed(m);
    }

    /// From now until all agree again, the agreed list of machine `m` is gone, or not
    /// trusted.
    fn lost_what_was_agreed(&mut self, m: MachineId) {
        self.forgot = Some(now());
        self.lost_at.insert(m, self.step);
        self.excuse_what_is_forgotten(None);
    }

    /// The folder of a machine that is stopped becomes what its backup says.
    fn folder_goes_back(&mut self, m: MachineId) {
        let before = self.changes.tree(m).clone();
        let folder = Path::new(FOLDER);
        put_back(
            &self.slots[m].storage,
            folder,
            &self.saved[m].folder,
            &[ENGINE_DIR],
        )
        .expect("a folder");
        let after = self.tree(m);
        let others = (0..self.slots.len()).filter(|other| *other != m);
        let others: Vec<&Tree> = others.map(|other| self.changes.tree(other)).collect();
        self.ledger.goes_back(&before, &after, &others);
        self.ledger.times(&self.times(m), &before, &after);
        self.history.saw(m, &before, &after);
        self.handling
            .saw(m, &before, &after, true, None, &self.ledger);
        self.changes.saw(m, after, true);
        self.acted_at = now();
    }

    /// What a person replaced on a machine just before it lost its table can have been on
    /// its way to the others. It comes back once it arrives. The same is true if the person
    /// replaced it just after: the machine no longer knows that it had sent it. And what a
    /// target had sent comes back after a rollback, wherever a person replaced it: `m` has no
    /// list then that says what became of it. If the old home still has the bytes, the two agree
    /// on them. What the home had sent before it lost its table comes back too, also if a person
    /// replaced it while it was on its way, but not what the home of now sends.
    fn excuse_what_was_on_its_way(&mut self, m: MachineId, arrived: &BTreeSet<Value>) {
        if self.lost_at.is_empty() {
            return;
        }
        let before_loss =
            |(step, by): (usize, MachineId)| self.lost_at.get(&by).is_some_and(|lost| step < *lost);
        for v in arrived {
            let Some(replaced) = self.ledger.replaced_by(v) else {
                continue;
            };
            let made = self.ledger.made_by(v);
            let made_there = made.filter(|(_, by)| *by == replaced.1);
            let has = |m| values(self.changes.tree(m));
            let from_target = self.sent_by_target.get(&m).is_some_and(|sent| {
                let has = has(sent.old_home);
                let has_the_bytes = has.contains(v) || twin(v).is_some_and(|v| has.contains(&v));
                sent.what.contains(v) && sent.steps.contains(&replaced.0) && !has_the_bytes
            });
            let from_home = self.sent_before_loss.get(&m).is_some_and(|sent| {
                let is_served =
                    (self.conns[m].iter()).any(|conn| conn.ended.load(Ordering::SeqCst) & 1 == 0);
                let from_home_now = is_served && has(self.home).contains(v);
                sent.contains(v) && !from_home_now
            });
            let from_itself = before_loss(replaced) || made_there.is_some_and(before_loss);
            if from_itself || from_target || from_home {
                self.ledger.excuse(v);
            }
        }
    }

    /// A machine without its table does not know that a person replaced what it still holds,
    /// nor that a person on it replaced what another one still holds. An edit becomes a
    /// conflict copy then, and a deleted file comes back. Without the home's table, that is
    /// so for every machine. `step` is the step in which a person did it, or None for all
    /// that was done before.
    fn excuse_what_is_forgotten(&mut self, step: Option<usize>) {
        if self.forgot.is_none() {
            return;
        }
        let lost = |m| self.home_forgot || self.lost_at.contains_key(&m);
        for m in 0..self.slots.len() {
            for v in values(self.changes.tree(m)) {
                let is_now = |at| step.is_none_or(|step| at == step);
                self.ledger
                    .forget(&v, |at, by| is_now(at) && (lost(m) || lost(by)));
                let came_to = |o| (self.gave_back.get(&o)).is_some_and(|came| came.contains(&v));
                if let Some((at, by)) = self.ledger.replaced_by(&v)
                    && is_now(at)
                    && (came_to(m) || came_to(by))
                {
                    self.ledger.excuse(&v);
                }
                if self.lost_at.contains_key(&m) {
                    self.ledger.forget_bit(&v, is_now);
                }
                if self.gave_back.contains_key(&m) {
                    self.ledger.forget_own_bit(&v, m, is_now);
                }
            }
        }
    }

    async fn act(&mut self) {
        if self.plan.everyone {
            return self.act_everyone().await;
        }
        // The draws here must not change: the corpus keeps seeds that catch the
        // copier's planted bugs.
        match self.rng.below(100) {
            0..35 => {
                let name = self.plan.names[self.rng.index(self.plan.names.len())].clone();
                let content =
                    format!("{HOME}/{}/{:x}", self.step, self.rng.next_u64()).into_bytes();
                let by_rename = self.rng.chance(50);
                let path = Path::new(FOLDER).join(&name);
                self.person(self.home, |storage| {
                    storage.user_write(&path, &content, by_rename).ok()?;
                    Some(Did::Write)
                });
            }
            35..45 => {
                let name = self.plan.names[self.rng.index(self.plan.names.len())].clone();
                self.person(self.home, |storage| {
                    storage.user_remove(&Path::new(FOLDER).join(&name)).ok()?;
                    Some(Did::Delete)
                });
            }
            45..53 if self.plan.crashes => self.arm_crash(),
            53..56 if self.plan.crashes => self.arm_failure(),
            56..64 if self.plan.cuts => self.arm_cut(),
            _ => {
                let ms = self.rng.below(3_000);
                self.wait(ms, CONVERGE_POLL).await;
            }
        }
    }

    /// A person does something that the seed draws.
    fn somebody_works(&mut self, m: MachineId) {
        self.check_handling(m);
        let act = workload::draw(
            &mut self.rng,
            &workload::At {
                step: self.step,
                m,
                tree: self.changes.tree(m),
                home: self.changes.tree(self.home),
            },
            self.plan,
            &self.ledger,
        );
        if let Some(act) = act {
            self.note(format!("{m} {}", act.describe()));
            self.person(m, |storage| act.run(storage, Path::new(FOLDER)));
        }
    }

    async fn act_everyone(&mut self) {
        if self.rng.chance(20) {
            self.resume_left();
        }
        if self.plan.home_moves && self.rng.chance(TURN_PERCENT) {
            self.draw_turn().await;
        }
        match self.rng.below(100) {
            0..50 => {
                let m = self.rng.index(self.slots.len());
                self.somebody_works(m);
            }
            50..56 if self.plan.crashes => self.arm_crash(),
            56..58 if self.plan.crashes => self.arm_failure(),
            58..63 if self.plan.cuts => self.arm_cut(),
            63..66 if self.plan.cuts => {
                let o = self.any_outpost();
                self.away_until[o] = self.step + 1 + self.rng.index(20);
                if let Some(c) = &self.conns[o] {
                    c.conn.cut();
                    self.stats.cuts += 1;
                }
                self.note(format!("away {o} until step {}", self.away_until[o]));
            }
            66..70 if self.plan.silence.is_some() => {
                let o = self.any_outpost();
                self.silence_or_resume(o);
            }
            70..73 if self.plan.silence.is_some() => {
                let o = self.any_outpost();
                if let Some(c) = &self.conns[o] {
                    c.conn.leave(1);
                    self.begin_silence(o);
                    self.note(format!("leave {o}"));
                }
            }
            73..76 if self.plan.sleeps => self.sleep_and_wake(),
            // Rare, because the judges know less after it.
            76..78
                if self.plan.table_losses
                    && self.rng.chance(if self.plan.home_moves { 50 } else { 10 }) =>
            {
                // A table that goes back does harm at the home, and at the target of a move.
                let m = match self.moving_to() {
                    _ if !self.plan.home_moves => self.rng.index(self.slots.len()),
                    Some(to) if self.rng.chance(33) => to,
                    _ if self.rng.chance(50) => self.home,
                    _ => self.rng.index(self.slots.len()),
                };
                let what = match self.rng.below(3) {
                    0 => Table::Saved,
                    1 if self.plan.home_moves && self.rng.chance(75) => Table::AllRestored,
                    1 => Table::Restored,
                    2 if self.plan.home_moves && self.rng.chance(50) => Table::AllRestored,
                    _ => Table::Lost,
                };
                self.note(format!("table of {m}: {what:?}"));
                if self.plan.home_moves && what == Table::Saved {
                    // The backup of every night.
                    for m in 0..self.slots.len() {
                        self.change_table(m, what).await;
                    }
                } else {
                    self.change_table(m, what).await;
                }
                if self.plan.home_moves && self.rng.chance(50) {
                    // Before the next engine looks.
                    self.somebody_works(m);
                }
            }
            _ => {
                let mut ms = self.rng.below(3_000);
                if let Some(limit) = self.plan.silence
                    && self.rng.chance(3)
                {
                    // A laptop sleeps: nobody dials again before the limit ends.
                    ms += 2 * u64::try_from(limit.as_millis()).unwrap_or(0);
                }
                // First as soon as a claim must know of the act before this one.
                self.wait(ms, self.rule().watch_lag + 2 * INSTANT).await;
            }
        }
    }

    async fn wait(&mut self, ms: u64, first: Duration) {
        self.note(format!("wait {ms}"));
        self.pass(Duration::from_millis(ms), first).await;
    }

    /// Time passes. The engines are judged after every change of a disk and in
    /// slices, so what they do or claim only for a moment is still seen.
    async fn pass(&mut self, time: Duration, first: Duration) {
        let end = now() + time;
        let mut slice_ends = now() + first;
        while now() < end {
            let until = slice_ends.min(end);
            tokio::select! {
                biased;
                () = sleep(until - now()) => slice_ends = until + CONVERGE_POLL,
                () = self.changed.notified() => {}
            }
            self.check_claims();
        }
    }

    /// A person does something on machine `m`, at once.
    fn person(&mut self, m: MachineId, act: impl FnOnce(&Storage) -> Option<Did>) {
        self.check_handling(m);
        let before = self.changes.tree(m).clone();
        let did = act(&self.slots[m].storage);
        let after = self.tree(m);
        let others = (0..self.slots.len()).filter(|other| *other != m);
        let others: Vec<&Tree> = others.map(|other| self.changes.tree(other)).collect();
        self.ledger.person(self.step, m, &before, &after, &others);
        self.ledger.times(&self.times(m), &before, &after);
        self.history.saw(m, &before, &after);
        let unnoted = self.handling.unnoted(m, &before, &after);
        self.excuse(&unnoted);
        self.handling
            .saw(m, &before, &after, true, None, &self.ledger);
        self.changes.saw(m, after, true);
        self.excuse_what_is_forgotten(Some(self.step));
        self.acted_at = now();
        self.acts.push((now(), self.step));
        let Some(did) = did else { return };
        match did {
            Did::Write => self.stats.writes += 1,
            Did::Delete => self.stats.deletes += 1,
            Did::Move => self.stats.moves += 1,
            Did::CaseRename => self.stats.case_renames += 1,
            Did::Other => self.stats.others += 1,
        }
    }

    /// People replaced these, and no engine can know that.
    fn excuse(&mut self, unnoted: &[Value]) {
        for v in unnoted {
            self.ledger.excuse(v);
            self.stats.unnoted += 1;
        }
    }

    fn arm_crash(&mut self) {
        let m = self.rng.index(self.slots.len());
        let lose_unsynced = self.rng.chance(50);
        let kind = match self.rng.below(3) {
            0 => FaultKind::CrashBefore { lose_unsynced },
            1 => FaultKind::CrashAfter { lose_unsynced },
            _ => FaultKind::Torn { lose_unsynced },
        };
        self.arm(m, kind);
    }

    fn arm_failure(&mut self) {
        let m = self.rng.index(self.slots.len());
        self.arm(m, FaultKind::Fail);
    }

    fn arm(&mut self, m: MachineId, kind: FaultKind) {
        let after = self.rng.below(16);
        self.note(format!("arm {m} {kind:?} after {after}"));
        self.slots[m].storage.arm(Fault {
            after,
            kind,
            under: None,
        });
    }

    fn arm_cut(&mut self) {
        let o = self.any_outpost();
        let side = self.rng.index(2);
        let bytes = self.rng.below(512);
        if let Some(c) = &self.conns[o] {
            c.conn.cut_after(side, bytes);
            self.stats.cuts += 1;
            self.note(format!("cut {o} side {side} after {bytes}"));
        }
    }

    /// What was on its way to the home before an outpost dialed again arrives.
    fn resume_left(&mut self) -> bool {
        let next = self.left.iter_mut().find(|l| !l.resumed);
        if let Some(l) = next {
            l.old.conn.resume();
            l.resumed = true;
            return true;
        }
        false
    }

    fn silence_or_resume(&mut self, o: MachineId) {
        let Some(c) = &self.conns[o] else { return };
        if self.silences[o].is_some_and(|s| s.until.is_none()) {
            c.conn.resume();
            self.ends_silence(o);
            self.note(format!("resume {o}"));
        } else {
            c.conn.silence();
            self.begin_silence(o);
            self.note(format!("silence {o}"));
        }
    }

    fn sleep_and_wake(&mut self) {
        let Some(limit) = self.plan.silence else {
            return;
        };
        let m = self.rng.index(self.slots.len());
        let ms = u64::try_from(limit.as_millis()).unwrap_or(0) * (1 + self.rng.below(3));
        self.slots[m].clock.jump(i64::try_from(ms).unwrap_or(0));
        self.stats.sleeps += 1;
        self.note(format!("{m} slept {ms}"));
        if m == self.home {
            // It can tell that it has heard from nobody for so long.
            for s in self.silences.iter_mut().flatten() {
                s.noticed_by = s.noticed_by.min(now());
            }
        }
    }

    /// The link to `o` speaks. If it goes silent again at once, both sides count from here.
    fn ends_silence(&mut self, o: MachineId) {
        if let Some(s) = &mut self.silences[o] {
            s.until.get_or_insert(now());
            s.spoke_at = now();
            s.noticed_by = now() + self.plan.silence.unwrap_or_default();
        }
    }

    /// The home hears nothing from `o` from now on.
    fn begin_silence(&mut self, o: MachineId) {
        // A link that spoke for no time at all brought no news.
        let (since, spoke_at, noticed_by) = match self.silences[o] {
            Some(s) if s.until.is_none_or(|u| now() <= u + INSTANT) => {
                (s.since, s.spoke_at, s.noticed_by)
            }
            _ => (now(), now(), now() + self.plan.silence.unwrap_or_default()),
        };
        self.silences[o] = Some(Silence {
            since,
            spoke_at,
            noticed_by,
            until: None,
        });
        self.stats.silences += 1;
    }

    /// What the machine syncs.
    fn tree(&self, id: MachineId) -> Tree {
        self.trees(id).0
    }

    /// What no machine leaves out, and the rest.
    fn trees(&self, id: MachineId) -> (Tree, Tree) {
        let storage = &self.slots[id].storage;
        self.not_ignored(storage.tree(Path::new(FOLDER), &[ENGINE_DIR]))
    }

    /// What no machine leaves out, and the rest.
    fn not_ignored(&self, all: Tree) -> (Tree, Tree) {
        all.into_iter()
            .partition(|(path, _)| !self.is_ignored(path))
    }

    /// Whether some machine leaves it out. Two others may still sync it.
    fn is_ignored(&self, path: &str) -> bool {
        let is_same = |m: MachineId, a: &str, b: &str| {
            let disk = self.plan.disks.get(m);
            a == b || disk.is_some_and(|d| d.case_insensitive) && fold_key(a) == fold_key(b)
        };
        let mut rules = self.ignores.iter().enumerate();
        rules.any(|(m, names)| {
            let mut names = names.iter();
            names.any(|name| path.split('/').any(|n| is_same(m, n, name)))
        })
    }

    /// Whether the home says that all are in sync, and has had time to hear of
    /// everything that could make that false.
    fn all_agree(&self) -> bool {
        // A silent link may still hold back news.
        let all_heard = self.conns.iter().zip(&self.silences).all(|(c, s)| {
            c.is_none() || s.is_none_or(|s| s.until.is_some_and(|u| now() > u + INSTANT))
        });
        let settled = now() > self.acted_at + self.rule().watch_lag + INSTANT;
        all_heard && settled && self.all_in_sync()
    }

    fn all_in_sync(&self) -> bool {
        let Some(home) = self.alive(self.home) else {
            return false;
        };
        self.outposts()
            .into_iter()
            .all(|o| S::in_sync(&home.node, o))
    }

    fn rule(&self) -> Rule {
        Rule {
            watch_lag: Duration::from_micros(self.plan.storage.watch_lag_us),
            home_up: self.home_up,
            moved_at: self.moved_at,
            deadline: self.plan.silence.unwrap_or_default(),
        }
    }

    /// Takes in what the engine of machine `m` did, and judges it.
    fn check_handling(&mut self, m: MachineId) {
        let changes = self.slots[m].storage.changes();
        if self.read_at[m] != Some(changes) {
            self.read_at[m] = Some(changes);
            let tree = self.tree(m);
            let at_loss = self.slots[m].storage.take_before_loss();
            let at_loss = at_loss.map(|all| self.not_ignored(all).0);
            let before = self.changes.tree(m);
            let arrived = &values(&tree) - &values(before);
            if self.plan.everyone && tree != *before {
                self.history.saw(m, before, &tree);
                self.ledger.engine(before, &tree);
                let found =
                    (self.handling).saw(m, before, &tree, false, at_loss.as_ref(), &self.ledger);
                if let Some((kind, detail)) = found {
                    self.fail(kind, detail);
                }
            }
            self.changes.saw(m, tree, false);
            self.excuse_what_was_on_its_way(m, &arrived);
        }
        if !self.plan.everyone {
            return;
        }
        let is_down = self.slots[m].storage.death().is_some();
        let failed = self.slots[m].storage.fired().failed_writes;
        if is_down || self.failed[m] != failed {
            self.failed[m] = failed;
            let unnoted = self.handling.missed_by_table(m);
            self.excuse(&unnoted);
            if self.died[m].is_none() {
                let at = self.slots[m].clock.now();
                self.ledger.stopped(at - NOTED..=at);
            }
        }
        if is_down {
            self.handling.crashed(m, self.changes.tree(m));
        }
        // One that is cut off is a home of its own: nobody brings it anything.
        let home = if self.is_cut_off(m) { m } else { self.home };
        let (tree, home) = (self.changes.tree(m), self.changes.tree(home));
        let away = self.handling.away_too_long(m, tree, home, &self.ledger);
        let empty = self.handling.empty_too_long(m, tree, home);
        let empty = empty.filter(|_| S::KEEPS_TIMES_AND_NAMES);
        for detail in away.into_iter().chain(empty) {
            self.fail(Kind::TakenAway, detail);
        }
    }

    fn check_claims(&mut self) {
        for m in 0..self.slots.len() {
            let dead = self.slots[m].storage.death().is_some();
            self.check_handling(m);
            self.died[m] = dead.then(|| self.died[m].unwrap_or_else(now));
            let left = self.left.iter().filter(|l| l.peer == m).map(|l| &l.old);
            let served = self.conns[m]
                .iter()
                .chain(left)
                .any(|c| c.ended.load(Ordering::SeqCst) & 1 == 0);
            self.unserved[m] = (!served).then(|| self.unserved[m].unwrap_or_else(now));
        }
        if self.plan.everyone && self.all_agree() {
            let home = self.changes.tree(self.home);
            if self
                .outposts()
                .into_iter()
                .all(|o| self.changes.tree(o) == home)
            {
                self.ledger.all_agree(home);
                // In the first moment each may still say what was true before. The
                // home can do so for longer: it needs its deadline to notice that an
                // outpost behind a silent link has lost its table and started again.
                // That outpost says it only once it has compared.
                let done = |o| self.alive(o).is_some_and(|r| S::is_done(&r.node));
                if self.outposts().into_iter().all(done) {
                    self.forgot = self.forgot.filter(|at| now() <= *at + INSTANT);
                    if self.forgot.is_none() {
                        self.lost_at.clear();
                        self.lost_table.clear();
                        self.gave_back.clear();
                        self.sent_by_target.clear();
                        self.sent_before_loss.clear();
                        self.home_forgot = false;
                        self.ledger.loss_is_over(self.changes.tree(self.home));
                    }
                }
            }
        }
        let is_in_sync = |o| (self.alive(self.home)).is_some_and(|home| S::in_sync(&home.node, o));
        let in_sync: Vec<MachineId> = self
            .outposts()
            .into_iter()
            .filter(|o| is_in_sync(*o))
            .collect();
        for o in in_sync {
            // Its list has all that it holds.
            if let Some(came) = self.gave_back.get_mut(&o) {
                came.clear();
            }
            self.sent_before_loss.remove(&o);
            self.changes.in_sync(o);
        }
        self.check_answers();
        let found = (0..self.slots.len()).flat_map(|m| self.audits(m)).next();
        if let Some(at) = self.unnoticed_at {
            if found.is_some() {
                self.noticed_at.get_or_insert_with(now);
            }
            // No engine can know of it before its next hourly scan. That machine then knows
            // it at once.
            let is_known = self.noticed_at.is_some_and(|at| now() > at + INSTANT);
            if !is_known && now() < at + HOUR + self.plan.converge_within {
                return;
            }
        } else if let Some(found) = found {
            self.fail(Kind::FalseAudit, found);
        }
        let Some(home) = self.alive(self.home) else {
            return;
        };
        let mut false_claims: Vec<String> = self
            .outposts()
            .into_iter()
            .filter(|o| S::in_sync(&home.node, *o))
            // A crash can undo writes, and the home hears of it at once, but not
            // before.
            .filter(|o| self.died[*o].is_none_or(|at| now() > at + INSTANT))
            .filter_map(|o| {
                // Also when the two folders are equal: that is only luck.
                if self.unserved[o].is_some_and(|since| now() > since + INSTANT) {
                    return Some(format!(
                        "the home said outpost {o} was in sync, and serves no connection to it"
                    ));
                }
                let why = self
                    .changes
                    .false_claim(self.home, o, self.silences[o], &self.rule())?;
                Some(format!(
                    "the home said outpost {o} was in sync, and {why}: {}",
                    diff(self.changes.tree(self.home), self.changes.tree(o), o)
                ))
            })
            .collect();
        for o in self.outposts() {
            let is_done = self
                .alive(o)
                .is_some_and(|outpost| S::is_done(&outpost.node));
            let is_new = |at: Option<Instant>| at.is_some_and(|at| now() <= at + INSTANT);
            if !is_done || is_new(self.died[self.home]) || self.unserved[o].is_some() {
                continue;
            }
            // What an audit has just found is on its way to the outpost, as any edit.
            if self.noticed_at.is_some_and(|at| now() <= at + TOLD) {
                continue;
            }
            let silence = self.silences[o];
            if let Some(why) = self.changes.false_idle(self.home, o, silence, &self.rule()) {
                false_claims.push(format!(
                    "outpost {o} said that it had nothing left to do, and {why}: {}",
                    diff(self.changes.tree(self.home), self.changes.tree(o), o)
                ));
            }
        }
        for detail in false_claims {
            self.fail(Kind::FalseInSync, detail);
        }
    }

    /// Whoever shows what an engine says looks again when the engine tells them to. So
    /// that must not be long after it says something new.
    fn check_answers(&mut self) {
        let Some(limit) = self.plan.silence else {
            return;
        };
        for m in 0..self.slots.len() {
            let says = self.alive(m).and_then(|running| S::says(&running.node));
            let told = says.as_ref().map(|(n, _)| *n) != self.seen[m].as_ref().map(|(n, _)| *n);
            if told || says == self.seen[m] {
                self.seen[m] = says;
                self.seen_old[m] = None;
                continue;
            }
            let since = *self.seen_old[m].get_or_insert_with(now);
            if now() > since + limit {
                let old = self.seen[m].as_ref().map(|(_, text)| text);
                let detail = format!("machine {m} told nobody that it no longer says {old:?}");
                self.fail(Kind::OldAnswer, detail);
            }
        }
    }

    /// Reads the table of machine `m` from a copy of its disk, on a thread of its own:
    /// no simulated time passes here meanwhile.
    #[expect(
        clippy::disallowed_methods,
        reason = "the judge reads a copy, and the engines wait meanwhile"
    )]
    fn read_tables(&self, m: MachineId) -> Option<Tables> {
        let data = S::DATA?;
        let storage = &self.slots[m].storage;
        // A commit that is not synced yet is in the file, and its engine has told nobody. A
        // power loss may still undo it. Opening the table syncs it first.
        if storage.has_unsynced(Path::new(data)) {
            return None;
        }
        let files = storage.tree(Path::new(data), &[]);
        if files.is_empty() {
            return Some(Tables::default());
        }
        let read = move || {
            block_on(0, async {
                let config = StorageConfig {
                    max_latency_us: 0,
                    ..StorageConfig::default()
                };
                let copy = Storage::new(&config, 0);
                for (path, item) in files {
                    if let Item::File { content, .. } = item {
                        let path = Path::new(data).join(path);
                        copy.user_write(&path, &content, false).expect("a copy");
                    }
                }
                S::tables(copy.disk()).await
            })
        };
        let tables = std::thread::scope(|threads| threads.spawn(read).join());
        Some(tables.expect("the table opens"))
    }

    fn check_tables(&mut self, m: MachineId) {
        let Some(mut tables) = self.read_tables(m) else {
            return;
        };
        tables.agreed.retain(|path, _| !self.is_ignored(path));
        let wrong = self.history.check(m, &tables);
        self.tables[m] = tables;
        if let Some(wrong) = wrong {
            self.fail(Kind::FalseTable, wrong);
        }
    }

    /// When each file of the synced folder was changed.
    fn times(&self, m: MachineId) -> BTreeMap<String, SystemTime> {
        self.slots[m].storage.times(Path::new(FOLDER))
    }

    fn check_times(&mut self, m: MachineId) {
        if !S::KEEPS_TIMES_AND_NAMES {
            return;
        }
        if let Some(wrong) = self.ledger.wrong_time(&self.times(m), &self.tree(m)) {
            self.fail(Kind::WrongTime, format!("machine {m} holds {wrong}"));
        }
    }

    fn check_trash(&mut self, m: MachineId) {
        let storage = &self.slots[m].storage;
        let kept = [TRASH, &format!("{FOLDER}/{ENGINE_DIR}")]
            .iter()
            .flat_map(|dir| storage.tree(Path::new(dir), &[]).into_values())
            .collect::<Vec<_>>();
        if let Some(gone) = self.handling.not_in(m, &kept, &self.tree(m)) {
            self.fail(
                Kind::NotInTrash,
                format!("the engine of machine {m} replaced or deleted {gone}"),
            );
        }
    }

    /// Once all is in sync, no engine keeps a part of a file that nobody will ask for. One
    /// that the disk did not delete stays until the folder is opened again.
    fn check_stages(&mut self) {
        let stage = Path::new(FOLDER).join(ENGINE_DIR).join("stage");
        for m in 0..self.slots.len() {
            let left = self.slots[m].storage.tree(&stage, &[]);
            let refused = self.slots[m].storage.fired().failed_deletes;
            if S::DATA.is_some() && left.len() as u64 > refused {
                let names: Vec<&String> = left.keys().collect();
                let detail = format!("machine {m} still has {names:?} in its stage");
                self.fail(Kind::Leftover, detail);
            }
        }
    }

    fn check_trees(&mut self) {
        let home = self.tree(self.home);
        for o in self.outposts() {
            let t = self.tree(o);
            if home != t {
                let detail = diff(&home, &t, o);
                self.fail(Kind::Diverged, detail);
            }
        }
    }

    fn check_ledger(&mut self) {
        let mut found = Findings::default();
        for m in 0..self.slots.len() {
            self.ledger.check(m, &self.tree(m), &mut found);
        }
        for (kind, found) in [
            (Kind::Lost, found.lost),
            (Kind::Returned, found.returned),
            (Kind::Unknown, found.unknown),
            (Kind::Renamed, found.renamed),
        ] {
            match found.as_slice() {
                [] => {}
                [one] => self.fail(kind, one.clone()),
                [first, more @ ..] => {
                    self.fail(kind, format!("{first}, and {} more", more.len()));
                }
            }
        }
    }

    async fn shutdown(&mut self) {
        for c in self.conns.iter().flatten() {
            c.conn.cut();
        }
        for id in 0..self.slots.len() {
            if let Some(r) = self.slots[id].running.take() {
                self.stop(id, r.tracker, r.ctx, "the run ended").await;
            }
        }
    }
}

/// Makes the folder `root` hold `tree`, and leaves alone what is the same. Names in `skip`
/// stay as they are.
fn put_back(storage: &Storage, root: &Path, tree: &Tree, skip: &[&str]) -> io::Result<()> {
    let now = storage.tree(root, skip);
    for (path, item) in now.iter().rev() {
        let at = root.join(path);
        match item {
            _ if tree.get(path) == Some(item) => {}
            Item::Dir => storage.user_remove_dir(&at)?,
            _ => storage.user_remove(&at)?,
        }
    }
    for (path, item) in tree.iter().filter(|(p, item)| now.get(*p) != Some(item)) {
        let at = root.join(path);
        match item {
            Item::Dir => storage.user_mkdir(&at)?,
            Item::Symlink(target) => storage.user_symlink(target, &at)?,
            Item::File { content, exec } => {
                storage.user_write(&at, content, false)?;
                if *exec {
                    storage.user_set_mode(&at, 0o755)?;
                }
            }
        }
    }
    Ok(())
}

fn describe(item: Option<&Item>) -> String {
    item.map_or_else(|| "nothing".into(), Item::describe)
}

fn diff(home: &Tree, other: &Tree, o: MachineId) -> String {
    let mut paths: Vec<&String> = home.keys().chain(other.keys()).collect();
    paths.sort();
    paths.dedup();
    let differing: Vec<String> = paths
        .into_iter()
        .filter(|p| home.get(*p) != other.get(*p))
        .map(|p| {
            format!(
                "{p}: home has {}, outpost {o} has {}",
                describe(home.get(p)),
                describe(other.get(p))
            )
        })
        .collect();
    let shown = differing
        .iter()
        .take(3)
        .cloned()
        .collect::<Vec<_>>()
        .join("; ");
    if differing.len() > 3 {
        format!("{shown}; and {} more", differing.len() - 3)
    } else {
        shown
    }
}
