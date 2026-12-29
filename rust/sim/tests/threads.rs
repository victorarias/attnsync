//! Two engines with real disks, and a runtime with several threads. The simulation has one
//! thread and runs its tasks in the order in which they wake. Here two of them can run at
//! once, and in every order.

#![expect(
    clippy::disallowed_methods,
    reason = "these tests are about real files, threads and time"
)]

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, SystemTime};

use attnsync_clock::{Clock, Instant, Random, RealClock};
use attnsync_disk::RealDisk;
use attnsync_engine::{
    Engine, EngineConfig, FolderSpec, RESCAN_EVERY, RoleSpec, SyncState, is_catching,
};
use attnsync_kernel::MachineTag;
use attnsync_link::{Ended, Link};
use tempfile::TempDir;
use tokio::io::{DuplexStream, ReadHalf, WriteHalf};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

const FOLDER: &str = "notes";
const HOME: &str = "home";
const OUTPOST: &str = "outpost";

/// What a socket holds here.
const BUFFER: usize = 200 << 10;

/// How long one wait may take. The longest of 1,836 took 23 s, on a disk that was so busy that
/// the tests needed three minutes.
const TRIPWIRE: Duration = Duration::from_secs(300);

/// Waits for the next sign of life, so a test that hangs says where, and one that is only slow
/// goes on. Two engines that report news for ever and never agree end with the job on CI.
async fn next<T>(what: &str, sign: impl Future<Output = T>) -> T {
    let Ok(sign) = tokio::time::timeout(TRIPWIRE, sign).await else {
        panic!("it stood still for {TRIPWIRE:?}: {what}");
    };
    sign
}

/// Panics whenever somebody looks at it, once it is broken.
#[derive(Clone, Default)]
struct FragileClock {
    is_broken: Arc<AtomicBool>,
    /// How many more looks it stands once it is broken.
    looks_left: Arc<AtomicUsize>,
}

const BROKEN: &str = "the clock of this test is broken";

impl FragileClock {
    fn look(&self) -> RealClock {
        if self.is_broken.load(Ordering::SeqCst) {
            let one_less = |left: usize| left.checked_sub(1);
            let left = &self.looks_left;
            let stands = left.try_update(Ordering::SeqCst, Ordering::SeqCst, one_less);
            assert!(stands.is_ok(), "{BROKEN}, caught: {}", is_catching());
        }
        RealClock
    }

    fn breaks_after(&self, looks: usize) {
        self.looks_left.store(looks, Ordering::SeqCst);
        self.is_broken.store(true, Ordering::SeqCst);
    }
}

impl Clock for FragileClock {
    fn now(&self) -> SystemTime {
        self.look().now()
    }

    fn instant(&self) -> Instant {
        self.look().instant()
    }

    fn sleep_until(&self, deadline: Instant) -> impl Future<Output = ()> + Send {
        let clock = self.look();
        async move { clock.sleep_until(deadline).await }
    }
}

struct Stream(DuplexStream);

impl Link for Stream {
    type Read = ReadHalf<DuplexStream>;
    type Write = WriteHalf<DuplexStream>;

    fn split(self) -> (Self::Read, Self::Write) {
        tokio::io::split(self.0)
    }
}

struct Machine {
    root: PathBuf,
    peer: &'static str,
    engine: Engine<RealDisk, FragileClock>,
    clock: FragileClock,
    _dir: TempDir,
}

impl Machine {
    /// `fill` puts files into the folder before the engine starts.
    fn new(two: &Tasks, name: &str, fill: impl FnOnce(&Path)) -> Self {
        Self::with(FragileClock::default(), two, name, fill)
    }

    fn with(clock: FragileClock, two: &Tasks, name: &str, fill: impl FnOnce(&Path)) -> Self {
        let dir = tempfile::tempdir().expect("a folder");
        let base = fs::canonicalize(dir.path()).expect("its real path");
        let (data_dir, trash_dir, root) = (base.join("data"), base.join("trash"), base.join("f"));
        for dir in [&data_dir, &trash_dir, &root.join(".attn")] {
            fs::create_dir_all(dir).expect("a folder");
        }
        fs::write(root.join(".attn/marker"), "").expect("a marker");
        fill(&root);
        let (peer, role) = match name {
            HOME => (OUTPOST, RoleSpec::Home),
            _ => (HOME, RoleSpec::OutpostOf(HOME.into())),
        };
        let cfg = EngineConfig {
            data_dir,
            trash_dir,
            machine: MachineTag::parse(name).expect("a machine tag"),
            random: Random::system(),
        };
        let folder = FolderSpec {
            id: FOLDER.into(),
            root: root.clone(),
            marker: ".attn/marker".into(),
            ignores: Vec::new(),
            rescan_every: RESCAN_EVERY,
            role,
            go: None,
        };
        let disk = RealDisk::new();
        let (tracker, ctx) = (&two.tracker, &two.ctx);
        let engine = Engine::open(&cfg, vec![folder], &disk, clock.clone(), tracker, ctx);
        Self {
            root,
            peer,
            engine,
            clock,
            _dir: dir,
        }
    }

    fn tree(&self) -> BTreeMap<PathBuf, Vec<u8>> {
        let mut files = BTreeMap::new();
        let mut dirs = vec![self.root.clone()];
        while let Some(dir) = dirs.pop() {
            for entry in fs::read_dir(&dir).into_iter().flatten().flatten() {
                let path = entry.path();
                if path == self.root.join(".attn") {
                    continue;
                }
                if path.is_dir() {
                    dirs.push(path);
                } else if let Ok(bytes) = fs::read(&path) {
                    let name = path.strip_prefix(&self.root).expect("in the folder");
                    files.insert(name.to_owned(), bytes);
                }
            }
        }
        files
    }

    /// Puts the new file there at once, as an editor does.
    fn write(&self, path: &str, content: &str) {
        let path = self.root.join(path);
        fs::create_dir_all(path.parent().expect("a folder")).expect("a folder");
        let new = self.root.join(".attn/new");
        fs::write(&new, content).expect("a file");
        fs::rename(new, path).expect("its name");
    }

    /// The folder closes, because its marker is gone, and opens again.
    async fn reopen(&self) {
        let is_open = || {
            let status = self.engine.status(FOLDER, self.peer).expect("the folder");
            status.state != SyncState::Opening && !status.errors.iter().any(|e| e.path.is_none())
        };
        let mut events = self.engine.events();
        let (marker, away) = (self.root.join(".attn/marker"), self.root.join(".attn/away"));
        fs::rename(&marker, &away).expect("a marker");
        self.write("this makes the engine look", "");
        while is_open() {
            let event = next("a folder without its marker closes", events.changed()).await;
            event.expect("the engine runs");
        }
        fs::rename(&away, &marker).expect("a marker");
    }

    async fn says_that_it_has_stopped(&self) {
        let mut events = self.engine.events();
        loop {
            let status = self.engine.status(FOLDER, self.peer).expect("the folder");
            if status
                .errors
                .iter()
                .any(|e| e.what == "the engine has stopped")
            {
                assert_eq!(status.state, SyncState::Away);
                return;
            }
            let event = next("the folder says that it is closed", events.changed()).await;
            event.expect("the engine is there");
        }
    }

    fn is_in_sync(&self) -> bool {
        let status = self.engine.status(FOLDER, self.peer).expect("the folder");
        status.state == SyncState::InSync
    }
}

#[derive(Default)]
struct Tasks {
    tracker: TaskTracker,
    ctx: CancellationToken,
}

impl Tasks {
    async fn stop(self) {
        self.ctx.cancel();
        self.tracker.close();
        next("the engines stop", self.tracker.wait()).await;
    }

    /// Connects the two until `ctx` ends.
    fn connect(&self, a: &Machine, b: &Machine, ctx: &CancellationToken) -> [JoinHandle<Ended>; 2] {
        let (one, other) = tokio::io::duplex(BUFFER);
        [(a, one), (b, other)].map(|(machine, end)| {
            let (engine, peer, ctx) = (machine.engine.clone(), machine.peer, ctx.clone());
            let serve = async move { engine.serve(peer, Stream(end), &ctx).await };
            self.tracker.spawn(serve)
        })
    }
}

/// Waits until both say that they are in sync, and have the same files.
async fn in_sync(home: &Machine, outpost: &Machine) {
    let (mut one, mut other) = (home.engine.events(), outpost.engine.events());
    loop {
        one.mark_unchanged();
        other.mark_unchanged();
        if home.is_in_sync() && outpost.is_in_sync() && home.tree() == outpost.tree() {
            return;
        }
        let event = async {
            tokio::select! {
                changed = one.changed() => changed.expect("the home runs"),
                changed = other.changed() => changed.expect("the outpost runs"),
            }
        };
        next("the machines agree", event).await;
    }
}

fn with_threads(test: impl Future<Output = ()>) {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .expect("a runtime");
    runtime.block_on(test);
}

/// An outpost offers as many files at once as it may, and the next one as soon as the home
/// has answered. The home never takes that for one too many.
#[test]
fn a_first_copy_needs_one_connection() {
    with_threads(async {
        let two = Tasks::default();
        let home = Machine::new(&two, HOME, |_| {});
        let outpost = Machine::new(&two, OUTPOST, |root| {
            for i in 0..1_000 {
                let path = root.join(format!("{}/{i}.md", i % 30));
                fs::create_dir_all(path.parent().expect("a folder")).expect("a folder");
                fs::write(path, format!("note {i}")).expect("a note");
            }
        });
        let connections = two.connect(&home, &outpost, &two.ctx);
        for ended in connections {
            tokio::select! {
                ended = ended => panic!("a connection ended: {ended:?}"),
                () = in_sync(&home, &outpost) => {}
            }
        }
        two.stop().await;
    });
}

/// People edit on both machines while connections end at any moment and folders close and
/// open again. In the end both have the same files, and no edit is gone.
#[test]
fn connections_and_folders_can_come_and_go() {
    with_threads(async {
        const ROUNDS: usize = 24;
        let two = Tasks::default();
        let machines = [HOME, OUTPOST].map(|name| Machine::new(&two, name, |_| {}));
        let [home, outpost] = &machines;
        let mut notes = Vec::new();
        for round in 0..ROUNDS {
            let link = two.ctx.child_token();
            let connections = two.connect(home, outpost, &link);
            let mut events = outpost.engine.events();
            for (machine, name) in [(home, HOME), (outpost, OUTPOST)] {
                for i in 0..20 {
                    let note = (
                        format!("{round}/{name} {i}.md"),
                        format!("{name} {round} {i}"),
                    );
                    machine.write(&note.0, &note.1);
                    notes.push(note);
                }
                machine.write("both.md", &format!("{name} {round}"));
            }
            if round % 4 == 3 {
                machines[round / 4 % 2].reopen().await;
            }
            // Each round ends at another point of the work.
            for _ in 0..round * 3 {
                if outpost.is_in_sync() {
                    break;
                }
                let event = next("the outpost works", events.changed()).await;
                event.expect("the outpost runs");
            }
            link.cancel();
            for ended in connections {
                let ended = next("the connection ends", ended).await.expect("no panic");
                assert!(
                    !matches!(ended, Ended::Invalid(_)),
                    "round {round}: {ended:?}"
                );
            }
        }
        // Both edit it while they are apart, so one of the two becomes a conflict copy.
        home.write("both.md", "the home's last word");
        outpost.write("both.md", "the outpost's last word");
        let _connections = two.connect(home, outpost, &two.ctx);
        in_sync(home, outpost).await;
        let files = home.tree();
        for (path, content) in notes {
            let there = files.get(Path::new(&path)).map(|bytes| bytes.as_slice());
            assert_eq!(there, Some(content.as_bytes()), "{path}");
        }
        for word in ["the home's last word", "the outpost's last word"] {
            assert!(
                files.values().any(|there| there == word.as_bytes()),
                "{word} is gone"
            );
        }
        two.stop().await;
    });
}

/// A panic in the engine is a fault of ours. The machine that has it stops as a whole, says why,
/// and leaves no task. It does not go on looking as if it were in sync.
#[test]
fn a_panic_stops_the_engine_and_is_told() {
    // Each look at the clock is at another place, some of them under a lock.
    for looks in 0..12 {
        with_threads(panics_after(looks));
    }
}

async fn panics_after(looks: usize) {
    let two = Tasks::default();
    let machines = [HOME, OUTPOST].map(|name| Machine::new(&two, name, |_| {}));
    let [home, outpost] = &machines;
    let connections = two.connect(home, outpost, &two.ctx);
    in_sync(home, outpost).await;
    assert_eq!(outpost.engine.failed(), None);

    let mut events = outpost.engine.events();
    outpost.clock.breaks_after(looks);
    outpost.write("new.md", "somebody saves a file");
    let why = loop {
        if let Some(why) = outpost.engine.failed() {
            break why;
        }
        // Another change makes the engine look at the clock again.
        home.write("more.md", "somebody writes on");
        outpost.write("new.md", "somebody saves it again");
        let event = next("the engine tells of its panic", events.changed()).await;
        event.expect("the engine is there");
    };
    assert_eq!(why, format!("it panicked: {BROKEN}, caught: true"));
    for ended in connections {
        next("the connection ends", ended).await.expect("no panic");
    }
    // This thread is no task of the engine: nothing catches a panic here.
    outpost.clock.is_broken.store(false, Ordering::SeqCst);
    outpost.says_that_it_has_stopped().await;
    assert_eq!(home.engine.failed(), None);
    two.stop().await;
}

/// The same while the folder opens. To try again would be to panic again.
#[test]
fn a_panic_while_a_folder_opens_stops_the_engine() {
    for looks in 0..12 {
        with_threads(async move {
            let two = Tasks::default();
            let clock = FragileClock::default();
            clock.breaks_after(looks);
            let home = Machine::with(clock, &two, HOME, |root| {
                fs::write(root.join("old.md"), "it was there").expect("a file");
            });
            let mut events = home.engine.events();
            let why = loop {
                if let Some(why) = home.engine.failed() {
                    break why;
                }
                home.write("new.md", "somebody saves a file");
                let event = next("the engine tells of its panic", events.changed()).await;
                event.expect("the engine is there");
            };
            assert_eq!(why, format!("it panicked: {BROKEN}, caught: true"));
            home.clock.is_broken.store(false, Ordering::SeqCst);
            home.says_that_it_has_stopped().await;
            two.stop().await;
        });
    }
}
