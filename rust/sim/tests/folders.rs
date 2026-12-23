//! Several folders on one connection between two simulated machines.

use std::path::{Path, PathBuf};
use std::time::Duration;

use attnsync_clock::Clock;
use attnsync_engine::{Engine, EngineConfig, FolderSpec, RoleSpec, SyncState, TIMING};
use attnsync_kernel::MachineTag;
use attnsync_link::Ended;
use attnsync_sim::{Item, MemDisk, Rng, SimClock, Storage, StorageConfig, block_on, connect};
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

struct Machine {
    name: &'static str,
    storage: Storage,
    clock: SimClock,
    engine: Engine<MemDisk, SimClock>,
    tracker: TaskTracker,
    ctx: CancellationToken,
}

impl Machine {
    /// Has a folder for each of `folders`: its name, and its home.
    fn start(name: &'static str, seed: u64, folders: &[(&str, &str)]) -> Self {
        let storage = Storage::new(&StorageConfig::default(), seed);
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
                role: if home == name {
                    RoleSpec::Home
                } else {
                    RoleSpec::OutpostOf(home.into())
                },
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
        let clock = storage.clock();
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

    fn write(&self, path: &str, content: &[u8]) {
        let path = Path::new("/").join(path);
        self.storage.user_write(&path, content, false).unwrap();
    }

    fn holds(&self, path: &str, content: &[u8]) -> bool {
        let path = PathBuf::from("/").join(path);
        let (dir, name) = (path.parent().unwrap(), path.file_name().unwrap());
        let tree = self.storage.tree(dir, &[]);
        let there = tree.get(name.to_str().unwrap());
        matches!(there, Some(Item::File { content: c, .. }) if c == content)
    }

    fn is_in_sync(&self, folder: &str, peer: &Self) -> bool {
        let state = self.engine.status(folder, peer.name);
        state.is_some_and(|s| s.state == SyncState::InSync)
    }

    /// In simulated time, so a slow computer changes nothing.
    async fn until(&self, what: &str, is_so: impl Fn() -> bool) {
        let deadline = self.clock.instant() + 2 * TIMING.deadline;
        while !is_so() {
            assert!(self.clock.instant() < deadline, "not in time: {what}");
            self.pause(10).await;
        }
    }

    async fn pause(&self, ms: u64) {
        let until = self.clock.instant() + Duration::from_millis(ms);
        self.clock.sleep_until(until).await;
    }
}

/// Nothing in these tests ends a connection.
fn join(a: &Machine, b: &Machine) {
    let (to_b, to_a, _) = connect(1 << 16, 1, &a.storage.life(), &b.storage.life());
    for (machine, peer, link) in [(a, b.name, to_b), (b, a.name, to_a)] {
        let (engine, ctx) = (machine.engine.clone(), machine.ctx.clone());
        machine.tracker.spawn(async move {
            let ended = engine.serve(peer, link, &ctx).await;
            let is_stopped = ctx.is_cancelled();
            assert!(is_stopped && !matches!(ended, Ended::Invalid(_)), "{ended}");
        });
    }
}

async fn stop(machines: [Machine; 2]) {
    for machine in &machines {
        machine.ctx.cancel();
    }
    for machine in &machines {
        machine.tracker.close();
        machine.tracker.wait().await;
    }
}

#[test]
fn each_of_two_machines_can_be_the_home_of_a_folder() {
    block_on(1, async {
        let folders = [("f", "a"), ("g", "b")];
        let a = Machine::start("a", 1, &folders);
        let b = Machine::start("b", 2, &folders);
        a.write("f/x", b"at its home");
        a.write("g/x", b"away");
        b.write("g/y", b"at its home");
        b.write("f/y", b"away");
        join(&a, &b);
        a.until("both folders are in sync", || {
            (a.is_in_sync("f", &b) && b.is_in_sync("f", &a))
                && (a.is_in_sync("g", &b) && b.is_in_sync("g", &a))
        })
        .await;
        assert!(b.holds("f/x", b"at its home") && a.holds("f/y", b"away"));
        assert!(b.holds("g/x", b"away") && a.holds("g/y", b"at its home"));
        stop([a, b]).await;
    });
}

/// One folder of an outpost loses its marker while the home fetches a file from it. The
/// places of that transfer are free again for the other folder.
#[test]
fn a_folder_that_stops_leaves_the_others_alone() {
    for seed in 0..20 {
        block_on(seed, async {
            let folders = [("n", "h"), ("p", "h")];
            let h = Machine::start("h", seed, &folders);
            let o = Machine::start("o", seed + 100, &folders);
            join(&h, &o);
            o.write("n/video", &vec![b'v'; 16 << 20]);
            let stage = Path::new("/n/.attn/stage");
            h.until("a part of the video has arrived", || {
                let mut parts = h.storage.tree(stage, &[]).into_values();
                parts.any(|part| matches!(part, Item::File { content, .. } if !content.is_empty()))
            })
            .await;
            let marker = Path::new("/n/.attn/marker");
            o.storage.user_remove(marker).unwrap();
            h.until("the home knows that the folder stopped", || {
                h.engine.status("n", "o").unwrap().state == SyncState::Away
            })
            .await;
            o.write("p/note", b"in the other folder");
            h.until("the note is at the home", || {
                h.holds("p/note", b"in the other folder")
            })
            .await;
            stop([h, o]).await;
        });
    }
}

/// A program at the home writes to one file all the time. Two people edit another one.
#[test]
fn a_file_that_never_rests_keeps_no_other_waiting() {
    for ms in (0..400).step_by(40) {
        block_on(ms, async {
            let h = Machine::start("h", 1, &[("n", "h")]);
            let o = Machine::start("o", 2, &[("n", "h")]);
            h.write("n/note", b"old");
            h.write("n/disk.img", &vec![0; 1 << 20]);
            join(&h, &o);
            h.until("both are in sync", || {
                h.is_in_sync("n", &o) && o.is_in_sync("n", &h)
            })
            .await;
            let program = CancellationToken::new();
            let (storage, clock, stopped) = (h.storage.clone(), h.clock.clone(), program.clone());
            h.tracker.spawn(async move {
                while !stopped.is_cancelled() {
                    let image = Path::new("/n/disk.img");
                    storage.user_set_mtime(image, clock.now()).unwrap();
                    let next = clock.instant() + Duration::from_millis(2);
                    clock.sleep_until(next).await;
                }
            });
            h.pause(1_000).await;
            o.write("n/note", b"by the outpost");
            h.pause(ms).await;
            h.write("n/note", b"by the home");
            h.until("the edits are on both machines", || {
                let at = |m: &Machine| m.storage.tree(Path::new("/n"), &[".attn", "disk.img"]);
                let is_saved = |content: &[u8]| {
                    at(&h)
                        .into_values()
                        .any(|item| matches!(item, Item::File { content: c, .. } if c == content))
                };
                h.holds("n/note", b"by the home")
                    && o.holds("n/note", b"by the home")
                    && (at(&h).keys().eq(at(&o).keys()))
                    && (at(&h).len() == 1 || is_saved(b"by the outpost"))
            })
            .await;
            program.cancel();
            stop([h, o]).await;
        });
    }
}
