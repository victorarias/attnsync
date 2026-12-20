use std::fmt;
use std::future::Future;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

use crate::clock::{SimClock, now, sleep};
use crate::ledger::Ledger;
use crate::link::{self, Conn, SimLink};
use crate::memdisk::{Fault, FaultKind, Item, MemDisk, Storage, StorageConfig, Tree};
use crate::rng::{Fnv, Rng};

pub type MachineId = usize;

/// The home is machine 0; outposts are 1 to `Plan::outposts`.
pub const HOME: MachineId = 0;

/// The synced folder, at the same path on every machine.
pub const FOLDER: &str = "/folder";

/// The engine's own folder at the top of the synced folder. It is not
/// compared between machines.
pub const ENGINE_DIR: &str = ".attn";

/// How long, in simulated time, the engines get to converge once the
/// workload and the faults stop. The copier needs well under a second; this
/// is a tripwire for an engine that never converges.
const CONVERGE_DEADLINE: Duration = Duration::from_secs(600);

/// How often, in simulated time, the driver asks whether all is in sync while
/// it waits for convergence. Simulated time costs nothing.
const CONVERGE_POLL: Duration = Duration::from_millis(100);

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
    /// Crashes, power losses, torn and failed writes, and cut connections.
    pub faults: bool,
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
            faults: true,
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
    /// At the end, a machine lacks the last content written at a path.
    Lost,
    /// At the end, a machine holds a path whose last change was a delete.
    Present,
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
            Kind::Present => "deleted file present",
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
    pub writes: u64,
    pub deletes: u64,
    pub crashes: u64,
    pub losses: u64,
    pub torn: u64,
    pub failed_writes: u64,
    pub connections: u64,
    pub cuts: u64,
}

impl std::ops::AddAssign for Stats {
    fn add_assign(&mut self, o: Self) {
        self.writes += o.writes;
        self.deletes += o.deletes;
        self.crashes += o.crashes;
        self.losses += o.losses;
        self.torn += o.torn;
        self.failed_writes += o.failed_writes;
        self.connections += o.connections;
        self.cuts += o.cuts;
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
/// tokio's random choices drawn from `seed`. Panics with the replay line if
/// the engine spins.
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

struct Connection {
    conn: Arc<Conn>,
    /// How many of its two ends have stopped serving.
    ended: Arc<AtomicUsize>,
}

struct Sim<'p, S: System> {
    seed: u64,
    plan: &'p Plan,
    rng: Rng,
    slots: Vec<Slot<S>>,
    /// By outpost id; index 0 is unused.
    conns: Vec<Option<Connection>>,
    ledger: Ledger,
    failures: Vec<Failure>,
    step: usize,
    trace: Fnv,
    stats: Stats,
}

impl<'p, S: System> Sim<'p, S> {
    fn new(seed: u64, plan: &'p Plan) -> Self {
        let mut rng = Rng::new(seed);
        let slots = (0..=plan.outposts)
            .map(|_| {
                let max = plan.max_skew_ms;
                let skew = i64::try_from(rng.below(2 * max + 1)).unwrap_or(0)
                    - i64::try_from(max).unwrap_or(0);
                let clock = SimClock::new(skew);
                let storage = Storage::with(&plan.storage, rng.fork(), clock.clone());
                storage
                    .user_mkdir(Path::new(FOLDER))
                    .expect("the synced folder");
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
            slots,
            conns: (0..=plan.outposts).map(|_| None).collect(),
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

    async fn run(mut self) -> Outcome {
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
        let deadline = now() + CONVERGE_DEADLINE;
        loop {
            self.recover().await;
            self.check_claims();
            if self.all_in_sync() {
                break;
            }
            if now() >= deadline {
                self.fail(
                    Kind::NotConverged,
                    format!("the home did not say all was in sync within {CONVERGE_DEADLINE:?}"),
                );
                break;
            }
            sleep(CONVERGE_POLL).await;
        }
        self.check_trees();
        self.check_ledger();
        self.shutdown().await;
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
                if c.ended.load(Ordering::SeqCst) < 2 {
                    continue;
                }
                self.conns[o] = None;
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
            for (running, peer, end) in [(home, o, a), (outpost, HOME, b)] {
                let serve = S::serve(&running.node, peer, end);
                let (conn, ended) = (conn.clone(), ended.clone());
                running.tracker.spawn(async move {
                    serve.await;
                    // One side stopped: the other sees the connection break.
                    conn.cut();
                    ended.fetch_add(1, Ordering::SeqCst);
                });
            }
            self.note(format!("connect {o}"));
            self.stats.connections += 1;
            self.conns[o] = Some(Connection { conn, ended });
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
        let faults = self.plan.faults;
        let roll = self.rng.below(100);
        match roll {
            // The workload writes on the home only. With outposts writing, a
            // claim made just before an outpost's write could not be checked
            // until the two-way engine says when the home can know of it.
            0..35 => {
                let m = HOME;
                let name = self.plan.names[self.rng.index(self.plan.names.len())].clone();
                let content = format!("{m}/{}/{:x}", self.step, self.rng.next_u64()).into_bytes();
                let by_rename = self.rng.chance(50);
                let path = Path::new(FOLDER).join(&name);
                if self.slots[m]
                    .storage
                    .user_write(&path, &content, by_rename)
                    .is_ok()
                {
                    self.ledger.wrote(self.step, m, &name, &content);
                    self.stats.writes += 1;
                    self.note(format!("write {m} {name}"));
                }
            }
            35..45 => {
                let m = HOME;
                let name = self.plan.names[self.rng.index(self.plan.names.len())].clone();
                if self.slots[m]
                    .storage
                    .user_remove(&Path::new(FOLDER).join(&name))
                    .is_ok()
                {
                    self.ledger.deleted(self.step, m, &name);
                    self.stats.deletes += 1;
                    self.note(format!("delete {m} {name}"));
                }
            }
            45..53 if faults => {
                let m = self.rng.index(self.slots.len());
                let lose_unsynced = self.rng.chance(50);
                let kind = match self.rng.below(3) {
                    0 => FaultKind::CrashBefore { lose_unsynced },
                    1 => FaultKind::CrashAfter { lose_unsynced },
                    _ => FaultKind::Torn { lose_unsynced },
                };
                let after = self.rng.below(16);
                self.note(format!("arm {m} {kind:?} after {after}"));
                self.slots[m].storage.arm(Fault {
                    after,
                    kind,
                    under: None,
                });
            }
            53..56 if faults => {
                let m = self.rng.index(self.slots.len());
                let after = self.rng.below(16);
                self.note(format!("arm {m} fail after {after}"));
                self.slots[m].storage.arm(Fault {
                    after,
                    kind: FaultKind::Fail,
                    under: None,
                });
            }
            56..64 if faults => {
                let o = 1 + self.rng.index(self.plan.outposts);
                let side = self.rng.index(2);
                let bytes = self.rng.below(512);
                if let Some(c) = &self.conns[o] {
                    c.conn.cut_after(side, bytes);
                    self.stats.cuts += 1;
                    self.note(format!("cut {o} side {side} after {bytes}"));
                }
            }
            _ => {
                // Time passes in slices, and the home's claims are checked
                // after each, so a claim made only for a moment is still seen.
                let mut left = Duration::from_millis(self.rng.below(3_000));
                self.note(format!("wait {}", left.as_millis()));
                while !left.is_zero() {
                    let slice = left.min(CONVERGE_POLL);
                    sleep(slice).await;
                    self.check_claims();
                    left -= slice;
                }
            }
        }
    }

    fn tree(&self, id: MachineId) -> Tree {
        self.slots[id]
            .storage
            .tree(Path::new(FOLDER), &[ENGINE_DIR])
    }

    fn all_in_sync(&self) -> bool {
        let Some(home) = self.alive(HOME) else {
            return false;
        };
        (1..self.slots.len()).all(|o| S::in_sync(&home.node, o))
    }

    fn check_claims(&mut self) {
        let Some(home) = self.alive(HOME) else { return };
        let claimed: Vec<MachineId> = (1..self.slots.len())
            .filter(|o| S::in_sync(&home.node, *o))
            .collect();
        for o in claimed {
            let (h, t) = (self.tree(HOME), self.tree(o));
            if h != t {
                let detail = format!(
                    "the home said outpost {o} was in sync while {}",
                    diff(&h, &t, o)
                );
                self.fail(Kind::FalseInSync, detail);
            }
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

    /// Every machine ends with the last content written at each path, and
    /// without each path whose last change was a delete.
    fn check_ledger(&mut self) {
        let (mut lost, mut returned) = (Vec::new(), Vec::new());
        for id in 0..self.slots.len() {
            let tree = self.tree(id);
            for (path, w) in self.ledger.last_by_path() {
                match (&w.content, tree.get(path)) {
                    (Some(content), Some(Item::File { content: c, .. })) if c == content => {}
                    (Some(content), _) => lost.push(format!(
                        "machine {id} lacks {path} as written at step {} ({})",
                        w.step,
                        String::from_utf8_lossy(content)
                    )),
                    (None, None) => {}
                    (None, Some(item)) => returned.push(format!(
                        "machine {id} holds {path} ({}), deleted at step {}",
                        describe(Some(item)),
                        w.step
                    )),
                }
            }
        }
        for (kind, found) in [(Kind::Lost, lost), (Kind::Present, returned)] {
            if let Some(first) = found.first() {
                let more = if found.len() > 1 {
                    format!(", and {} more", found.len() - 1)
                } else {
                    String::new()
                };
                self.fail(kind, format!("{first}{more}"));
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
    match item {
        None => "nothing".into(),
        Some(Item::File { content, exec }) => {
            format!(
                "{}{:?}",
                if *exec { "executable " } else { "" },
                String::from_utf8_lossy(content)
            )
        }
        Some(Item::Dir) => "a folder".into(),
        Some(Item::Symlink(t)) => format!("a symlink to {}", t.display()),
    }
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
