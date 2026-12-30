//! Two simulated machines, each with an engine.
#![allow(dead_code, reason = "each test file uses a part of it")]

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use attnsync_clock::Clock;
use attnsync_engine::{
    Engine, EngineConfig, FolderSpec, GoEra, RESCAN_EVERY, RoleSpec, SyncState, TIMING,
};
use attnsync_kernel::MachineTag;
use attnsync_link::Ended;
use attnsync_sim::{Conn, Item, MemDisk, Rng, SimClock, Storage, StorageConfig, connect};
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

pub struct Machine<C: Clock = SimClock> {
    pub name: &'static str,
    pub storage: Storage,
    pub clock: C,
    pub engine: Engine<MemDisk, C>,
    pub tracker: TaskTracker,
    pub ctx: CancellationToken,
}

impl Machine<SimClock> {
    /// Has a folder for each of `folders`: its name, and its home.
    pub fn start(name: &'static str, seed: u64, folders: &[(&str, &str)]) -> Self {
        let storage = Storage::new(&StorageConfig::default(), seed);
        Self::start_on(storage, name, seed, folders, None)
    }

    /// With what `storage` has. `go` is of all folders.
    pub fn start_on(
        storage: Storage,
        name: &'static str,
        seed: u64,
        folders: &[(&str, &str)],
        go: Option<GoEra>,
    ) -> Self {
        let clock = storage.clock();
        Self::start_with(storage, clock, name, seed, folders, go)
    }
}

impl<C: Clock> Machine<C> {
    /// The engine waits on `clock`, which tells the time of `storage`.
    pub fn start_with(
        storage: Storage,
        clock: C,
        name: &'static str,
        seed: u64,
        folders: &[(&str, &str)],
        go: Option<GoEra>,
    ) -> Self {
        for dir in ["/data", "/trash"] {
            storage.user_mkdir(Path::new(dir)).unwrap();
        }
        let spec = |&(id, home): &(&str, &str)| {
            let root = Path::new("/").join(id);
            storage.user_mkdir(&root.join(".attn")).unwrap();
            let marker = Path::new(".attn/marker");
            storage.user_write(&root.join(marker), b"", false).unwrap();
            FolderSpec {
                id: id.into(),
                root,
                marker: marker.into(),
                ignores: Vec::new(),
                rescan_every: RESCAN_EVERY,
                role: if home == name {
                    RoleSpec::Home
                } else {
                    RoleSpec::OutpostOf(home.into())
                },
                go: go.clone(),
            }
        };
        let specs = folders.iter().map(spec).collect();
        let cfg = EngineConfig {
            data_dir: "/data".into(),
            trash_dir: "/trash".into(),
            machine: MachineTag::parse(name).unwrap(),
            random: Rng::new(seed).into_random(),
        };
        let (tracker, ctx) = (TaskTracker::new(), CancellationToken::new());
        let disk = storage.disk();
        let engine = Engine::open(&cfg, specs, &disk, clock.clone(), &tracker, &ctx);
        Self {
            name,
            storage,
            clock,
            engine,
            tracker,
            ctx,
        }
    }

    pub fn write(&self, path: &str, content: &[u8]) {
        let path = Path::new("/").join(path);
        self.storage.user_write(&path, content, false).unwrap();
    }

    pub fn holds(&self, path: &str, content: &[u8]) -> bool {
        let path = PathBuf::from("/").join(path);
        let (dir, name) = (path.parent().unwrap(), path.file_name().unwrap());
        let tree = self.storage.tree(dir, &[]);
        let there = tree.get(name.to_str().unwrap());
        matches!(there, Some(Item::File { content: c, .. }) if c == content)
    }

    pub fn is_in_sync(&self, folder: &str, peer: &Self) -> bool {
        let state = self.engine.status(folder, peer.name);
        state.is_some_and(|s| s.state == SyncState::InSync)
    }

    /// In simulated time, so a slow computer changes nothing.
    pub async fn until(&self, what: &str, is_so: impl Fn() -> bool) {
        self.until_in(2 * TIMING.deadline, what, is_so).await;
    }

    /// For what takes longer than [`Self::until`] waits.
    pub async fn until_in(&self, limit: Duration, what: &str, is_so: impl Fn() -> bool) {
        let deadline = self.clock.instant() + limit;
        while !is_so() {
            assert!(self.clock.instant() < deadline, "not in time: {what}");
            self.pause(10).await;
        }
    }

    pub async fn pause(&self, ms: u64) {
        let until = self.clock.instant() + Duration::from_millis(ms);
        self.clock.sleep_until(until).await;
    }
}

/// Nothing in these tests ends a connection. It counts what goes over it.
pub fn join<C: Clock>(a: &Machine<C>, b: &Machine<C>) -> Arc<Conn> {
    let (to_b, to_a, conn) = connect(1 << 16, 1, &a.storage.life(), &b.storage.life());
    for (machine, peer, link) in [(a, b.name, to_b), (b, a.name, to_a)] {
        let (engine, ctx) = (machine.engine.clone(), machine.ctx.clone());
        machine.tracker.spawn(async move {
            let ended = engine.serve(peer, link, &ctx).await;
            let is_stopped = ctx.is_cancelled();
            assert!(is_stopped && !matches!(ended, Ended::Invalid(_)), "{ended}");
        });
    }
    conn
}

pub async fn stop<C: Clock, const N: usize>(machines: [Machine<C>; N]) {
    for machine in &machines {
        machine.ctx.cancel();
    }
    for machine in &machines {
        machine.tracker.close();
        machine.tracker.wait().await;
    }
}
