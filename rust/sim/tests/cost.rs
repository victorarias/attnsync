//! What the engine may use, as counts that the load of the machine does not change. The
//! simulation runs on one thread and in simulated time, so each count is the same in every
//! run. A number that a change makes larger needs a reason, and the smaller one goes in here
//! when a change makes it smaller.
//!
//! `steady.rs` looks at what many edits leave behind, `disk/tests/scan_allocations.rs` counts
//! what a scan allocates, and `attnsync-peer/tests/two_machines.rs` the threads.

mod machines;

use std::sync::Arc;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::time::{Duration, SystemTime};

use attnsync_clock::{Clock, Instant};
use attnsync_sim::{SimClock, Storage, StorageConfig, block_on};
use machines::{Machine, join, stop};

/// Counts the timers that the engine arms.
#[derive(Clone)]
struct CountingClock {
    clock: SimClock,
    armed: Arc<AtomicU64>,
    waiting: Arc<AtomicI64>,
}

struct Waiting(Arc<AtomicI64>);

impl Drop for Waiting {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

impl Clock for CountingClock {
    fn now(&self) -> SystemTime {
        self.clock.now()
    }

    fn instant(&self) -> Instant {
        self.clock.instant()
    }

    async fn sleep_until(&self, deadline: Instant) {
        self.armed.fetch_add(1, Ordering::Relaxed);
        self.waiting.fetch_add(1, Ordering::Relaxed);
        let _waiting = Waiting(self.waiting.clone());
        self.clock.sleep_until(deadline).await;
    }
}

const FOLDERS: [(&str, &str); 1] = [("n", "home")];

fn storage(seed: u64) -> Storage {
    Storage::new(&StorageConfig::default(), seed)
}

async fn in_sync<C: Clock>(home: &Machine<C>, outpost: &Machine<C>) {
    home.until("the machines are in sync", || {
        home.is_in_sync("n", outpost) && outpost.is_in_sync("n", home)
    })
    .await;
}

/// The timers of two connected machines with nothing to do: how many wait at any moment, and
/// how many are armed in ten minutes.
///
/// At the home, one waits for the next ping to send, one for the peer's silence, one for the
/// hourly scan and one for the hourly audit. The outpost has no audit. Only the first two are
/// armed again and again, because a ping goes each way every 20 s: 90 times at the home and 60
/// at the outpost (2026-12-27).
#[test]
fn an_idle_machine_arms_no_other_timer() {
    block_on(1, async {
        let [home, outpost] = [("home", 1), ("outpost", 2)].map(|(name, seed)| {
            let storage = storage(seed);
            let clock = CountingClock {
                clock: storage.clock(),
                armed: Arc::default(),
                waiting: Arc::default(),
            };
            Machine::start_with(storage, clock, name, seed, &FOLDERS, None)
        });
        for i in 0..50 {
            home.write(&format!("n/{i}.md"), format!("note {i}").as_bytes());
        }
        join(&home, &outpost);
        in_sync(&home, &outpost).await;
        home.pause(60_000).await;

        // The test's own waits are on the same clock.
        let count = |machine: &Machine<CountingClock>| {
            let clock = &machine.clock;
            let armed = clock.armed.load(Ordering::Relaxed);
            (clock.waiting.load(Ordering::Relaxed), armed)
        };
        let time = home.storage.clock();
        let before = [&home, &outpost].map(count);
        time.sleep_until(time.instant() + Duration::from_secs(600))
            .await;
        let after = [&home, &outpost].map(count);
        for waiting in [before, after] {
            assert_eq!(
                waiting.map(|(waiting, _)| waiting),
                [4, 3],
                "timers that wait"
            );
        }
        let armed = [0, 1].map(|i| after[i].1 - before[i].1);
        assert_eq!(armed, [90, 60], "timers armed in 10 minutes");
        stop([home, outpost]).await;
    });
}

/// How often the outpost syncs its disk for each small file of a first copy. Each sync waits
/// for the disk, and the folder does one change at a time, so this decides how long a first
/// copy takes. Two are in the stage (the file and its folder), two for the folders that the file
/// leaves and enters, and two for the table (the intent and the row). The rest is the table's
/// checkpoints: 6.06 in all (2026-12-27).
#[test]
fn a_received_file_costs_few_syncs() {
    block_on(1, async {
        let syncs = async |files: usize| {
            let home = Machine::start("home", 1, &FOLDERS);
            let outpost = Machine::start("outpost", 2, &FOLDERS);
            for i in 0..files {
                home.write(&format!("n/{i}.md"), format!("note {i}").as_bytes());
            }
            home.pause(1_000).await;
            let before = outpost.storage.syncs();
            join(&home, &outpost);
            in_sync(&home, &outpost).await;
            let syncs = outpost.storage.syncs() - before;
            stop([home, outpost]).await;
            syncs
        };
        // The difference leaves out what a connection costs.
        let each = (syncs(600).await - syncs(200).await) as f64 / 400.0;
        assert!(each <= 6.1, "{each} syncs for each file");
    });
}
