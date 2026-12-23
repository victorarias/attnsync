use std::fmt;
use std::future::Future;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use attnsync_clock::Instant;
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

use crate::claims::{Changes, INSTANT, Rule, Silence};
use crate::clock::{SimClock, now, sleep};
use crate::handling::Handling;
use crate::ledger::{Findings, Ledger};
use crate::link::{self, Conn, SimLink};
use crate::memdisk::{Fault, FaultKind, Item, MemDisk, Storage, StorageConfig, Tree};
use crate::rng::{Fnv, Rng};
use crate::workload::{self, Act, Did};

pub type MachineId = usize;

/// The home is machine 0; outposts are 1 to `Plan::outposts`.
pub const HOME: MachineId = 0;

/// The synced folder, at the same path on every machine.
pub const FOLDER: &str = "/folder";

/// The engine's own folder at the top of the synced folder. It is not
/// compared between machines.
pub const ENGINE_DIR: &str = ".attn";

/// How often, in simulated time, the driver asks whether all is in sync while
/// it waits for convergence. Simulated time costs nothing.
const CONVERGE_POLL: Duration = Duration::from_millis(100);

/// How often, in simulated time, a person resolves a name error at the end. An
/// engine that needs no person is done long before.
const RESOLVE_NAMES_EVERY: Duration = Duration::from_secs(10);

/// How long, in simulated time, an engine's tasks get to end once it is told
/// to stop. The copier's end at once; a task still running then has leaked.
const DRAIN_DEADLINE: Duration = Duration::from_secs(60);

/// What one engine instance gets from its machine.
pub struct Machine {
    pub id: MachineId,
    pub disk: MemDisk,
    pub clock: SimClock,
    /// Every task the engine starts goes here. It must be empty soon after
    /// `ctx` is cancelled.
    pub tracker: TaskTracker,
    pub ctx: CancellationToken,
    pub folder: PathBuf,
}

impl Machine {
    pub fn is_home(&self) -> bool {
        self.id == HOME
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
    /// Links that go silent, for an engine that notices it within this time.
    /// Used with `everyone`.
    pub silence: Option<Duration>,
    /// How long, in simulated time, the engines get to converge once the workload
    /// and the faults stop.
    pub converge_within: Duration,
    pub storage: StorageConfig,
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
            silence: None,
            // The copier needs well under a second.
            converge_within: Duration::from_secs(600),
            storage: StorageConfig::default(),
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

/// The result of one run. Two runs of one seed give equal outcomes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Outcome {
    pub seed: u64,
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
    pub connections: u64,
    pub cuts: u64,
    pub silences: u64,
    /// Conflict copies on the home at the end.
    pub conflict_copies: u64,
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
        self.connections += o.connections;
        self.cuts += o.cuts;
        self.silences += o.silences;
        self.conflict_copies += o.conflict_copies;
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
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .rng_seed(tokio::runtime::RngSeed::from_bytes(&seed.to_le_bytes()))
        // Otherwise a task that panics just ends, and the run may still pass.
        .unhandled_panic(tokio::runtime::UnhandledPanic::ShutdownRuntime)
        .on_before_task_poll(move |_| {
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
        .block_on(fut)
}

struct Running<S: System> {
    node: S::Node,
    tracker: TaskTracker,
    ctx: CancellationToken,
}

struct Slot<S: System> {
    storage: Storage,
    clock: SimClock,
    running: Option<Running<S>>,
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
    /// By outpost id; index 0 is unused.
    conns: Vec<Option<Connection>>,
    /// By outpost id: the last time its link was silent, and the step until
    /// which it stays away.
    silences: Vec<Option<Silence>>,
    away_until: Vec<usize>,
    /// Told of every change on any disk.
    changed: Arc<Notify>,
    changes: Changes,
    /// When each machine was first seen dead, while it is.
    died: Vec<Option<Instant>>,
    /// By outpost id: since when the home serves no connection to it, while it
    /// does not.
    unserved: Vec<Option<Instant>>,
    ledger: Ledger,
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
            .map(|_| {
                let max = plan.max_skew_ms;
                let skew = i64::try_from(rng.below(2 * max + 1)).unwrap_or(0)
                    - i64::try_from(max).unwrap_or(0);
                let clock = SimClock::new(skew);
                let storage = Storage::with(&plan.storage, rng.fork(), clock.clone());
                storage
                    .user_mkdir(Path::new(FOLDER))
                    .expect("the synced folder");
                storage.tell(changed.clone());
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
            conns: slots.iter().map(|_| None).collect(),
            silences: vec![None; slots.len()],
            away_until: vec![0; slots.len()],
            changed,
            changes: Changes::new(slots.len()),
            died: vec![None; slots.len()],
            unserved: vec![None; slots.len()],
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
            self.person(HOME, |storage| write.run(storage, Path::new(FOLDER)));
            for o in 1..self.slots.len() {
                write.run(&self.slots[o].storage, Path::new(FOLDER));
                self.changes.saw(o, self.tree(o), true);
            }
        }
        self.recover().await;
        self.wait(5_000, CONVERGE_POLL).await;
    }

    async fn run(mut self) -> Outcome {
        if self.plan.everyone {
            self.share_what_all_have().await;
        }
        for step in 0..self.plan.steps {
            self.step = step;
            self.recover().await;
            self.act().await;
            self.check_claims();
        }
        self.step = self.plan.steps;
        for slot in &self.slots {
            slot.storage.disarm();
        }
        while self.resume_left() {}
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
                    let act = workload::agree_on_spelling(&self.tree(o), &self.tree(HOME));
                    if let Some(act) = act {
                        self.note(format!("{o} {act:?}"));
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
        // First, because a task can still write while it ends.
        self.shutdown().await;
        self.check_trees();
        self.check_ledger();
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
            failures: self.failures,
            trace: trace.value(),
            stats,
        }
    }

    fn alive(&self, id: MachineId) -> Option<&Running<S>> {
        let slot = &self.slots[id];
        if slot.storage.death().is_some() {
            return None;
        }
        slot.running.as_ref()
    }

    /// Starts every machine that is not running, and connects every outpost
    /// whose connection ended.
    async fn recover(&mut self) {
        for id in 0..self.slots.len() {
            loop {
                let dead = self.slots[id].storage.death().is_some();
                if self.slots[id].running.is_some() && !dead {
                    break;
                }
                if let Some(r) = self.slots[id].running.take() {
                    self.stop(id, r.tracker, r.ctx, "it crashed").await;
                }
                let disk = self.slots[id].storage.restart();
                let tracker = TaskTracker::new();
                let ctx = CancellationToken::new();
                let machine = Machine {
                    id,
                    disk,
                    clock: self.slots[id].clock.clone(),
                    tracker: tracker.clone(),
                    ctx: ctx.clone(),
                    folder: PathBuf::from(FOLDER),
                };
                self.note(format!("start {id}"));
                let started = S::start(machine).await;
                let died = self.slots[id].storage.death().is_some();
                match started {
                    Ok(node) => {
                        self.slots[id].running = Some(Running { node, tracker, ctx });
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
        for o in 1..self.slots.len() {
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
            if self.step < self.away_until[o].min(self.plan.steps) {
                continue;
            }
            let link_seed = self.rng.next_u64();
            let (Some(home), Some(outpost)) = (self.alive(HOME), self.alive(o)) else {
                continue;
            };
            let (a, b, conn) = link::connect(
                self.plan.link_buffer,
                link_seed,
                &self.slots[HOME].storage.life(),
                &self.slots[o].storage.life(),
            );
            let ended = Arc::new(AtomicUsize::new(0));
            for (running, peer, end, side) in [(home, o, a, 1), (outpost, HOME, b, 2)] {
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
            self.conns[o] = Some(Connection { conn, ended });
            if let Some(s) = &mut self.silences[o] {
                s.until.get_or_insert(now());
            }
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
        let drained = tokio::select! {
            biased;
            () = tracker.wait() => true,
            () = sleep(DRAIN_DEADLINE) => false,
        };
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
                self.person(HOME, |storage| {
                    storage.user_write(&path, &content, by_rename).ok()?;
                    Some(Did::Write)
                });
            }
            35..45 => {
                let name = self.plan.names[self.rng.index(self.plan.names.len())].clone();
                self.person(HOME, |storage| {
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

    async fn act_everyone(&mut self) {
        if self.rng.chance(20) {
            self.resume_left();
        }
        match self.rng.below(100) {
            0..50 => {
                let m = self.rng.index(self.slots.len());
                self.check_handling(m);
                let act = workload::draw(
                    &mut self.rng,
                    &workload::At {
                        step: self.step,
                        m,
                        tree: self.changes.tree(m),
                        home: self.changes.tree(HOME),
                    },
                    self.plan,
                    &self.ledger,
                );
                if let Some(act) = act {
                    self.note(format!("{m} {act:?}"));
                    self.person(m, |storage| act.run(storage, Path::new(FOLDER)));
                }
            }
            50..56 if self.plan.crashes => self.arm_crash(),
            56..58 if self.plan.crashes => self.arm_failure(),
            58..63 if self.plan.cuts => self.arm_cut(),
            63..66 if self.plan.cuts => {
                let o = 1 + self.rng.index(self.plan.outposts);
                self.away_until[o] = self.step + 1 + self.rng.index(20);
                if let Some(c) = &self.conns[o] {
                    c.conn.cut();
                    self.stats.cuts += 1;
                }
                self.note(format!("away {o} until step {}", self.away_until[o]));
            }
            66..70 if self.plan.silence.is_some() => self.silence_or_resume(),
            70..73 if self.plan.silence.is_some() => {
                let o = 1 + self.rng.index(self.plan.outposts);
                if let Some(c) = &self.conns[o] {
                    c.conn.leave(1);
                    self.begin_silence(o);
                    self.note(format!("leave {o}"));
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
        self.ledger.person(self.step, m, &before, &after);
        self.handling.saw(m, &before, &after, true, &self.ledger);
        self.changes.saw(m, after, true);
        self.acted_at = now();
        let Some(did) = did else { return };
        match did {
            Did::Write => self.stats.writes += 1,
            Did::Delete => self.stats.deletes += 1,
            Did::Move => self.stats.moves += 1,
            Did::CaseRename => self.stats.case_renames += 1,
            Did::Other => self.stats.others += 1,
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
        let o = 1 + self.rng.index(self.plan.outposts);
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

    fn silence_or_resume(&mut self) {
        let o = 1 + self.rng.index(self.plan.outposts);
        let Some(c) = &self.conns[o] else { return };
        if let Some(s) = &mut self.silences[o]
            && s.until.is_none()
        {
            c.conn.resume();
            s.until = Some(now());
            self.note(format!("resume {o}"));
        } else {
            c.conn.silence();
            self.begin_silence(o);
            self.note(format!("silence {o}"));
        }
    }

    /// The home hears nothing from `o` from now on.
    fn begin_silence(&mut self, o: MachineId) {
        // A link that spoke for no time at all brought no news.
        let since = match self.silences[o] {
            Some(s) if s.until.is_none_or(|u| now() <= u + INSTANT) => s.since,
            _ => now(),
        };
        self.silences[o] = Some(Silence { since, until: None });
        self.stats.silences += 1;
    }

    fn tree(&self, id: MachineId) -> Tree {
        self.slots[id]
            .storage
            .tree(Path::new(FOLDER), &[ENGINE_DIR])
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
        let Some(home) = self.alive(HOME) else {
            return false;
        };
        (1..self.slots.len()).all(|o| S::in_sync(&home.node, o))
    }

    fn rule(&self) -> Rule {
        Rule {
            watch_lag: Duration::from_micros(self.plan.storage.watch_lag_us),
            silence_limit: self.plan.silence.unwrap_or_default(),
        }
    }

    /// Takes in what the engine of machine `m` did, and judges it.
    fn check_handling(&mut self, m: MachineId) {
        let tree = self.tree(m);
        let is_down = self.slots[m].storage.death().is_some();
        if self.plan.everyone {
            let before = self.changes.tree(m);
            if tree != *before {
                let found = self.handling.saw(m, before, &tree, false, &self.ledger);
                if let Some((kind, detail)) = found {
                    self.fail(kind, detail);
                }
            }
            let home = self.changes.tree(HOME);
            let away = self
                .handling
                .away_too_long(m, &tree, home, is_down, &self.ledger);
            if let Some(detail) = away {
                self.fail(Kind::TakenAway, detail);
            }
        }
        self.changes.saw(m, tree, false);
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
            let home = self.changes.tree(HOME);
            if (1..self.slots.len()).all(|o| self.changes.tree(o) == home) {
                self.ledger.all_agree(home);
            }
        }
        let Some(home) = self.alive(HOME) else { return };
        let false_claims: Vec<String> = (1..self.slots.len())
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
                    .false_claim(HOME, o, self.silences[o], &self.rule())?;
                Some(format!(
                    "the home said outpost {o} was in sync, and {why}: {}",
                    diff(self.changes.tree(HOME), self.changes.tree(o), o)
                ))
            })
            .collect();
        for detail in false_claims {
            self.fail(Kind::FalseInSync, detail);
        }
    }

    fn check_trees(&mut self) {
        let home = self.tree(HOME);
        for o in 1..self.slots.len() {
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
