//! What the engine may use, as counts that the load of the machine does not change. The
//! simulation runs on one thread and in simulated time, so each count is the same in every
//! run. A number that a change makes larger needs a reason, and the smaller one goes in here
//! when a change makes it smaller.
//!
//! `steady.rs` looks at what many edits leave behind, `disk/tests/scan_allocations.rs` counts
//! what a scan allocates, and `attnsync-peer/tests/two_machines.rs` the threads.

mod machines;

use std::path::Path;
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

/// How often the outpost syncs its disk for each small file that it receives. Each sync waits
/// for the disk, and the folder does one thing at a time, so this decides how long a first copy
/// takes.
///
/// One is of the file in the stage. The other five are for the stage before the intent, for the
/// folders that the file leaves and enters, and for the table (the intent and the row). Files
/// that go to their paths together share those five. The rest is the table's checkpoints. A file
/// that comes alone costs 6.04 in all, and one of many 1.34 (2026-12-28).
#[test]
fn a_received_file_costs_few_syncs() {
    block_on(1, async {
        let connected = async || {
            let home = Machine::start("home", 1, &FOLDERS);
            let outpost = Machine::start("outpost", 2, &FOLDERS);
            join(&home, &outpost);
            in_sync(&home, &outpost).await;
            (home, outpost)
        };
        let write = |home: &Machine, i: usize| {
            home.write(&format!("n/{i}.md"), format!("note {i}").as_bytes());
        };

        let (home, outpost) = connected().await;
        let before = outpost.storage.syncs();
        for i in 0..100 {
            write(&home, i);
            home.pause(1_000).await;
            in_sync(&home, &outpost).await;
        }
        let alone = (outpost.storage.syncs() - before) as f64 / 100.0;
        assert!(alone <= 6.1, "{alone} syncs for each file that comes alone");

        let before = outpost.storage.syncs();
        for i in 100..700 {
            write(&home, i);
        }
        home.pause(1_000).await;
        in_sync(&home, &outpost).await;
        let of_many = (outpost.storage.syncs() - before) as f64 / 600.0;
        assert!(of_many <= 1.4, "{of_many} syncs for each file of many");
        stop([home, outpost]).await;
    });
}

/// How often the outpost syncs its disk for each edit and delete, alone and in a burst.
/// Alone: an edit costs about 11 (9 disk + 2 table) and a delete about 9 (7 + 2).
/// Grouped (MAX_TOGETHER = 16, per-group trash ancestor cache, folder-sorted): an edit in
/// 25 folders costs about 2.8 syncs+table-writes, and a delete about 1.8.
#[test]
fn edited_and_deleted_files_cost_few_syncs() {
    block_on(1, async {
        let home = Machine::start("home", 1, &FOLDERS);
        let outpost = Machine::start("outpost", 2, &FOLDERS);
        for f in 0..25 {
            home.storage
                .user_mkdir(Path::new(&format!("/n/d{f:02}")))
                .unwrap();
        }
        for i in 0..300 {
            home.write(
                &format!("n/d{:02}/{i}.md", i % 25),
                format!("v0 {i}").as_bytes(),
            );
        }
        join(&home, &outpost);
        in_sync(&home, &outpost).await;

        let before = outpost.storage.syncs();
        for i in 0..300 {
            home.write(
                &format!("n/d{:02}/{i}.md", i % 25),
                format!("v1 {i}").as_bytes(),
            );
        }
        home.pause(1_000).await;
        in_sync(&home, &outpost).await;
        let per_edit = (outpost.storage.syncs() - before) as f64 / 300.0;
        println!("{per_edit:.2} syncs+table-writes per grouped edit (300 in 25 folders)");
        assert!(per_edit <= 3.2, "{per_edit:.2} syncs per grouped edit");

        let before = outpost.storage.syncs();
        for i in 0..300 {
            home.storage
                .user_remove(Path::new(&format!("/n/d{:02}/{i}.md", i % 25)))
                .unwrap();
        }
        home.pause(21_000).await;
        in_sync(&home, &outpost).await;
        let per_delete = (outpost.storage.syncs() - before) as f64 / 300.0;
        println!("{per_delete:.2} syncs+table-writes per grouped delete (300 in 25 folders)");
        assert!(
            per_delete <= 2.2,
            "{per_delete:.2} syncs per grouped delete"
        );

        stop([home, outpost]).await;
    });
}

/// A program writes a large file for three seconds, as a copy or a download does. The home
/// reads it once to know what it is and once to send it, and not after each write. Without
/// the wait for its end it read 8 times the size instead of 2, and a save took up to 1.05 s
/// instead of 0.18 s (2026-12-28). What the people on both machines save meanwhile is on the
/// other one as soon as at any other time.
#[test]
fn a_large_file_is_read_once_it_is_written() {
    block_on(1, async {
        let [home, outpost] =
            [("home", 1), ("outpost", 2)].map(|(name, seed)| Machine::start(name, seed, &FOLDERS));
        join(&home, &outpost);
        in_sync(&home, &outpost).await;

        let clock = home.storage.clock();
        // The longest that one of ten saves takes to the other machine.
        let saves = async |round: u8| {
            let mut longest = Duration::ZERO;
            for i in 0..10 {
                let (from, to) = [(&home, &outpost), (&outpost, &home)][i % 2];
                let saved = clock.instant();
                from.write("n/note.md", &[round, i as u8]);
                to.until("the note arrives", || {
                    to.holds("n/note.md", &[round, i as u8])
                })
                .await;
                longest = longest.max(clock.instant() - saved);
            }
            longest
        };
        let usual = saves(0).await;

        const SIZE: usize = 40 << 20;
        // The second time long after the first, when a new wait begins.
        for round in 1..=2 {
            let content = vec![round; SIZE];
            let before = home.storage.bytes_read();
            let is_written = std::cell::Cell::new(false);
            let write = async {
                for part in 15..=30 {
                    home.write("n/large", &content[..SIZE / 30 * part]);
                    home.pause(200).await;
                }
                home.write("n/large", &content);
                is_written.set(true);
            };
            let (longest, ()) = tokio::join!(
                async {
                    let longest = saves(round).await;
                    assert!(
                        !is_written.get(),
                        "the saves took longer than the large file"
                    );
                    longest
                },
                write
            );
            assert!(
                longest <= usual * 2,
                "a save took {longest:?}, and {usual:?} before"
            );
            outpost
                .until("the large file arrives", || {
                    outpost.holds("n/large", &content)
                })
                .await;
            let read = (home.storage.bytes_read() - before) as f64 / SIZE as f64;
            assert!(
                read < 2.01,
                "the home read {read} times the size of the file"
            );
            home.storage.user_remove(Path::new("/n/large")).unwrap();
            let rests = clock.instant() + Duration::from_secs(120);
            clock.sleep_until(rests).await;
        }
        stop([home, outpost]).await;
    });
}
