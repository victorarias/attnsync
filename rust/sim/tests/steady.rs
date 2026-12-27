//! Whether many edits leave something behind. Only this test runs in this program, because
//! SQLite counts its memory for the whole program.

mod machines;

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::path::Path;

use attnsync_disk::Disk;
use attnsync_sim::{Item, Storage, StorageConfig, block_on, is_thorough};
use machines::{Machine, join, stop};

/// Knows how many bytes each thread holds. A simulation is one thread.
struct Counting;

thread_local! {
    static HELD: Cell<i64> = const { Cell::new(0) };
}

fn hold(bytes: i64) {
    // A thread that ends has no counter any more.
    let _ = HELD.try_with(|held| held.set(held.get() + bytes));
}

#[expect(
    unsafe_code,
    reason = "it hands everything on to the system's allocator"
)]
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        hold(layout.size() as i64);
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        hold(-(layout.size() as i64));
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

#[expect(unsafe_code, reason = "SQLite has no other way to tell")]
fn sqlite_memory() -> i64 {
    unsafe { rusqlite::ffi::sqlite3_memory_used() }
}

const FOLDERS: [(&str, &str); 1] = [("n", "home")];

/// What two engines hold when they rest.
#[derive(Debug)]
struct Held {
    /// Without the files of the simulated disks.
    memory: i64,
    sqlite_memory: i64,
    open_files: [usize; 2],
    /// The write-ahead logs of the two tables, in bytes.
    logs: [usize; 2],
}

fn held(machines: [&Machine; 2]) -> Held {
    let log = |machine: &Machine| {
        let data = machine.storage.tree(Path::new("/data"), &[]);
        let logs = data.iter().filter(|(name, _)| name.ends_with("-wal"));
        logs.map(|(_, item)| match item {
            Item::File { content, .. } => content.len(),
            _ => 0,
        })
        .sum()
    };
    Held {
        sqlite_memory: sqlite_memory(),
        logs: machines.map(log),
        open_files: machines.map(|machine| machine.storage.open_files()),
        memory: HELD.with(Cell::get)
            - machines
                .map(|machine| machine.storage.content_memory() as i64)
                .iter()
                .sum::<i64>(),
    }
}

/// The simulated disk is in memory, and a file stays in the trash for 30 days.
async fn empty_trash(machine: &Machine) {
    let trash = Path::new("/trash");
    for (path, item) in machine.storage.tree(trash, &[]).iter().rev() {
        let path = trash.join(path);
        match item {
            Item::Dir => machine.storage.user_remove_dir(&path).unwrap(),
            _ => machine.storage.user_remove(&path).unwrap(),
        }
    }
    // Before that, a power loss could bring them back.
    machine.storage.disk().sync_dir(trash).await.unwrap();
}

/// After many edits on both machines, the engines hold no more than after a few. An edit is a
/// changed note, a new one, or one that is deleted. CI makes 10,000. That takes 40 s, so the
/// land gate makes 2,000 and finds only what leaves more than 16 bytes for each edit.
///
/// Receipt (2026-12-27): between 1,000 and 10,000 edits, the 550 KB of the two engines changed
/// by at most 4 KB with four seeds, the 435 KB of SQLite not at all, and no log had more than
/// 2.1 MB. An action that is never freed, about 4 bytes for each edit, left 34 KB.
#[test]
fn many_edits_leave_nothing_behind() {
    const NOTES: usize = 100;
    const EDITS: usize = 20;
    const EARLY: usize = 1_000;
    /// Four times what the receipt says.
    const MEMORY: i64 = 16_000;
    /// Twice the length at which the store empties its log.
    const LOG: usize = 2 * 512 * 4_120;
    let edits = if is_thorough() { 10_000 } else { 2_000 };
    block_on(1, async {
        let disk = StorageConfig {
            // Otherwise the simulated disk keeps every file that was ever deleted.
            reuse_inodes: true,
            ..StorageConfig::default()
        };
        let [home, outpost] = [("home", 1), ("outpost", 2)].map(|(name, seed)| {
            Machine::start_on(Storage::new(&disk, seed), name, seed, &FOLDERS, None)
        });
        let content = |round: usize, i: usize| format!("{round:05} {i:03} {:900}", "");
        let name = |i: usize| format!("n/{}/{i:03}.md", i % 7);
        for i in 0..NOTES {
            home.write(&name(i), content(0, i).as_bytes());
        }
        home.write("n/new 00000.md", content(0, 0).as_bytes());
        join(&home, &outpost);
        let in_sync = || {
            home.until("the machines are in sync", || {
                home.is_in_sync("n", &outpost) && outpost.is_in_sync("n", &home)
            })
        };
        in_sync().await;

        let mut early = None;
        for round in 1..=edits / EDITS {
            let (one, other) = match round % 2 {
                0 => (&home, &outpost),
                _ => (&outpost, &home),
            };
            for edit in 0..EDITS - 2 {
                let machine = if edit % 3 == 0 { other } else { one };
                let i = (round * (EDITS - 2) + edit) % NOTES;
                machine.write(&name(i), content(round, i).as_bytes());
            }
            let [new, old] = [round, round - 1].map(|round| format!("n/new {round:05}.md"));
            other.write(&new, content(round, 0).as_bytes());
            let old = Path::new("/").join(old);
            one.storage.user_remove(&old).unwrap();
            home.until("the edits arrive", || {
                let one = one.storage.tree(Path::new("/n"), &[".attn"]);
                one == other.storage.tree(Path::new("/n"), &[".attn"])
            })
            .await;
            in_sync().await;
            for machine in [&home, &outpost] {
                empty_trash(machine).await;
            }
            if round * EDITS == EARLY {
                early = Some(held([&home, &outpost]));
            }
        }
        let (early, late) = (early.unwrap(), held([&home, &outpost]));
        let what = format!("after {EARLY} edits {early:?}, after {edits} {late:?}");
        let grown = |held: fn(&Held) -> i64| held(&late) - held(&early);
        assert!(grown(|held| held.memory) < MEMORY, "{what}");
        assert!(grown(|held| held.sqlite_memory) < MEMORY, "{what}");
        assert_eq!(late.open_files, early.open_files, "{what}");
        assert!(late.logs.iter().all(|log| *log < LOG), "{what}");
        stop([home, outpost]).await;
    });
}
