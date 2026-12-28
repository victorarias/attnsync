//! What a first copy of many files costs, what does not wait for it, and what a move costs.

mod machines;

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use attnsync_clock::Clock;
use attnsync_sim::{Conn, Item, Storage, StorageConfig, block_on};
use machines::{Machine, join, stop};

const FOLDERS: [(&str, &str); 1] = [("n", "home")];

struct Counting;

thread_local! {
    // The simulation runs on the thread of its test.
    static ALLOCATED: Cell<u64> = const { Cell::new(0) };
}

#[expect(
    unsafe_code,
    reason = "it hands everything on to the system's allocator"
)]
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        ALLOCATED.set(ALLOCATED.get() + 1);
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

fn machines() -> [Machine; 2] {
    [("home", 1), ("outpost", 2)].map(|(name, seed)| Machine::start(name, seed, &FOLDERS))
}

async fn in_sync(home: &Machine, outpost: &Machine) {
    home.until("the machines are in sync", || {
        home.is_in_sync("n", outpost) && outpost.is_in_sync("n", home)
    })
    .await;
}

/// How many files or folders are in `folder`.
fn entries(machine: &Machine, folder: &str) -> usize {
    machine.storage.tree(Path::new(folder), &[]).len()
}

/// A person works on while many files arrive for the first time. What they do is on the other
/// machine long before those files are.
#[test]
fn a_change_does_not_wait_for_a_first_copy() {
    type Act = fn(&Machine, &Machine);
    type Seen = fn(&Machine, &Machine) -> bool;
    let changes: [(&str, Act, Seen); 7] = [
        (
            "a note at the home",
            |home, _| home.write("n/note.md", b"new"),
            |_, outpost| outpost.holds("n/note.md", b"new"),
        ),
        (
            "notes that change at the home while they arrive",
            |home, _| {
                for i in 1_700..1_800 {
                    home.write(&format!("n/old/{i}.md"), b"new");
                }
            },
            |_, outpost| {
                let there = outpost.storage.tree(Path::new("/n/old"), &[]);
                let is_new = |i| {
                    let note = there.get(&format!("{i}.md"));
                    matches!(note, Some(Item::File { content, .. }) if content == b"new")
                };
                (1_700..1_800).all(is_new)
            },
        ),
        (
            "a note in new folders at the home",
            |home, _| {
                home.storage.user_mkdir(Path::new("/n/a/b")).unwrap();
                home.write("n/a/b/note.md", b"new");
            },
            |_, outpost| {
                let there = outpost.storage.tree(Path::new("/n"), &[]);
                there.contains_key("a/b") && outpost.holds("n/a/b/note.md", b"new")
            },
        ),
        (
            "a folder that the home deletes",
            |home, _| {
                home.storage.user_remove(Path::new("/n/gone/x")).unwrap();
                home.storage.user_remove_dir(Path::new("/n/gone")).unwrap();
            },
            |_, outpost| {
                let there = outpost.storage.tree(Path::new("/n"), &[]);
                !there.contains_key("gone")
            },
        ),
        (
            "a folder with a new spelling, whose files arrive",
            |home, _| {
                let (old, new) = (Path::new("/n/side"), Path::new("/n/Side"));
                home.storage.user_rename(old, new).unwrap();
            },
            |_, outpost| {
                let there = outpost.storage.tree(Path::new("/n"), &[]);
                there.contains_key("Side")
            },
        ),
        (
            "a note at the outpost",
            |_, outpost| outpost.write("n/mine.md", b"new"),
            |home, _| home.holds("n/mine.md", b"new"),
        ),
        (
            "a note that the outpost deletes",
            |_, outpost| outpost.storage.user_remove(Path::new("/n/seen")).unwrap(),
            |home, _| {
                let there = home.storage.tree(Path::new("/n"), &[]);
                !there.contains_key("seen")
            },
        ),
    ];
    for (what, act, is_seen) in changes {
        block_on(1, async move {
            let [home, outpost] = machines();
            home.storage.user_mkdir(Path::new("/n/gone")).unwrap();
            home.write("n/gone/x", b"soon gone");
            home.write("n/seen", b"soon gone");
            join(&home, &outpost);
            in_sync(&home, &outpost).await;
            home.storage.user_mkdir(Path::new("/n/old")).unwrap();
            for i in 0..2_000 {
                home.write(&format!("n/old/{i}.md"), format!("note {i}").as_bytes());
            }
            // The newest arrive first.
            home.pause(1_000).await;
            home.storage.user_mkdir(Path::new("/n/side")).unwrap();
            for i in 0..300 {
                home.write(&format!("n/side/{i}.md"), format!("side {i}").as_bytes());
            }
            home.until("some files are here", || entries(&outpost, "/n/side") > 100)
                .await;
            act(&home, &outpost);
            let before = entries(&outpost, "/n/old");
            home.until(what, || is_seen(&home, &outpost)).await;
            let after = entries(&outpost, "/n/old");
            println!("{what}: {before} files before it, {after} when it is there");
            assert!(after - before < 400, "{after} files came first: {what}");
            in_sync(&home, &outpost).await;
            assert_eq!(entries(&outpost, "/n/old"), 2_000);
            stop([home, outpost]).await;
        });
    }
}

/// How often both machines ask for memory, for each file of a first copy. An outpost that
/// compared after each file would ask more often the more files there are.
#[test]
fn a_file_costs_the_same_among_many() {
    let copy = |files: usize| {
        let before = ALLOCATED.get();
        block_on(1, async move {
            let [home, outpost] = machines();
            for i in 0..files {
                if i % 20 == 0 {
                    let folder = format!("/n/{}", i / 20);
                    home.storage.user_mkdir(Path::new(&folder)).unwrap();
                }
                let note = format!("n/{}/{i}.md", i / 20);
                home.write(&note, format!("note {i}").as_bytes());
            }
            home.pause(1_000).await;
            join(&home, &outpost);
            in_sync(&home, &outpost).await;
            stop([home, outpost]).await;
        });
        ALLOCATED.get() - before
    };
    let [few, more, many] = [400, 800, 1_600].map(copy);
    let (among_few, among_many) = ((more - few) / 400, (many - more) / 800);
    // 721 and 723 (2026-12-28). With a comparison after each file it is 1,545 and 2,241.
    println!("{among_few} allocations for each file up to 800 files, {among_many} up to 1,600");
    assert!(
        among_many as f64 <= 1.1 * among_few as f64,
        "{among_few}, {among_many}"
    );
}

/// The bytes that go over the connection when the content is on the other machine already.
#[test]
fn content_that_is_here_is_copied() {
    block_on(1, async {
        let [home, outpost] = machines();
        for i in 0..1_000 {
            home.write(
                &format!("n/{i}.md"),
                format!("{:04}", i % 10).repeat(1_000).as_bytes(),
            );
        }
        home.pause(1_000).await;
        let conn = join(&home, &outpost);
        in_sync(&home, &outpost).await;
        // 328,519 (2026-12-28): a few of each content are on their way before the first is here.
        let sent = conn.sent();
        println!("{sent} bytes for 1,000 files of 4,000 bytes with 10 contents");
        assert!(sent < 500_000, "{sent} bytes for 10 contents");
        stop([home, outpost]).await;
    });
}

/// Machines with a disk that takes `latency_us` at most for each call and holds `capacity`
/// bytes. `n/a` has `files` files of 4,000 bytes on both.
async fn with_a_folder(latency_us: u64, capacity: u64, files: usize) -> ([Machine; 2], Arc<Conn>) {
    let machines = [("home", 1), ("outpost", 2)].map(|(name, seed)| {
        let config = StorageConfig {
            max_latency_us: latency_us,
            capacity: if name == "home" { 1 << 30 } else { capacity },
            ..StorageConfig::default()
        };
        Machine::start_on(Storage::new(&config, seed), name, seed, &FOLDERS, None)
    });
    let [home, outpost] = &machines;
    home.storage.user_mkdir(Path::new("/n/a")).unwrap();
    for i in 0..files {
        let content = format!("{i:04}").repeat(1_000);
        home.write(&format!("n/a/{i}.md"), content.as_bytes());
    }
    let conn = join(home, outpost);
    in_sync(home, outpost).await;
    (machines, conn)
}

fn has(machine: &Machine, name: &str) -> bool {
    machine
        .storage
        .tree(Path::new("/n"), &[])
        .contains_key(name)
}

/// The other machine makes the new files out of its old ones, also when that takes longer than
/// the 20 s after which it hears of so many deletes.
#[test]
fn a_moved_folder_is_not_sent_again() {
    // With 200, all old files are read before the deletes come.
    const FILES: usize = 800;
    block_on(1, async {
        let ([home, outpost], conn) = with_a_folder(8_000, 1 << 30, FILES).await;
        for (from, to, mover, other) in [("a", "b", &home, &outpost), ("b", "c", &outpost, &home)] {
            let (before, began) = (conn.sent(), home.clock.instant());
            let [old, new] = [from, to].map(|name| Path::new("/n").join(name));
            mover.storage.user_rename(&old, &new).unwrap();
            other
                .until_in(
                    Duration::from_secs(600),
                    "the folder has its new name only",
                    || {
                        for (machine, peer) in [(mover, other), (other, mover)] {
                            let status = machine.engine.status("n", peer.name).unwrap();
                            assert!(status.errors.is_empty(), "{:?}", status.errors);
                        }
                        entries(other, &format!("/n/{to}")) == FILES && !has(other, from)
                    },
                )
                .await;
            in_sync(&home, &outpost).await;
            let (sent, took) = (conn.sent() - before, home.clock.instant() - began);
            println!(
                "{sent} bytes and {took:?} for {FILES} files of 4,000 bytes, {} moved them",
                mover.name
            );
            assert!(
                took > Duration::from_secs(30),
                "{took:?} is too short to show it"
            );
            assert!(
                sent < 400 * FILES as u64,
                "{sent} bytes, {} moved the folder",
                mover.name
            );
        }
        stop([home, outpost]).await;
    });
}

/// During a first copy, a file that is moved has its old name until it has the new one.
#[test]
fn a_moved_file_is_never_gone() {
    block_on(1, async {
        let [home, outpost] = machines();
        home.write("n/before.md", b"moved");
        join(&home, &outpost);
        in_sync(&home, &outpost).await;
        home.storage.user_mkdir(Path::new("/n/many")).unwrap();
        for i in 0..1_000 {
            home.write(&format!("n/many/{i}.md"), format!("note {i}").as_bytes());
        }
        home.until("some files are here", || entries(&outpost, "/n/many") > 100)
            .await;
        let [old, new] = ["/n/before.md", "/n/after.md"].map(Path::new);
        home.storage.user_rename(old, new).unwrap();
        home.until("the file has its new name only", || {
            let names = ["before.md", "after.md"].map(|name| has(&outpost, name));
            assert_ne!(names, [false, false], "it is gone");
            names == [false, true]
        })
        .await;
        in_sync(&home, &outpost).await;
        stop([home, outpost]).await;
    });
}

/// The new file cannot come, as its folder is closed to everyone on the outpost. The old one
/// goes all the same.
#[test]
fn a_delete_does_not_wait_for_a_file_that_failed() {
    block_on(1, async {
        let [home, outpost] = machines();
        home.storage.user_mkdir(Path::new("/n/closed")).unwrap();
        home.write("n/note.md", b"moved");
        join(&home, &outpost);
        in_sync(&home, &outpost).await;
        (outpost.storage)
            .user_set_mode(Path::new("/n/closed"), 0o000)
            .unwrap();
        let [old, new] = ["/n/note.md", "/n/closed/note.md"].map(Path::new);
        home.storage.user_rename(old, new).unwrap();
        home.until("the old file is gone", || !has(&outpost, "note.md"))
            .await;
        let status = outpost.engine.status("n", home.name).unwrap();
        assert!(!status.errors.is_empty(), "the new file came");
        stop([home, outpost]).await;
    });
}

/// The new folder is gone again before its files have come. So the old one goes too.
#[test]
fn a_delete_does_not_wait_for_a_file_that_nobody_wants() {
    block_on(1, async {
        let ([home, outpost], _) = with_a_folder(8_000, 1 << 30, 200).await;
        let [old, new, away] = ["/n/a", "/n/b", "/away"].map(Path::new);
        home.storage.user_rename(old, new).unwrap();
        home.until("some files have come", || entries(&outpost, "/n/b") > 20)
            .await;
        home.storage.user_rename(new, away).unwrap();
        home.until("both folders are gone", || {
            !has(&outpost, "a") && !has(&outpost, "b")
        })
        .await;
        in_sync(&home, &outpost).await;
        stop([home, outpost]).await;
    });
}

/// One of many equal files is deleted while the others are still to come. The first of them frees
/// the delete, and an empty file frees it at once.
#[test]
fn a_delete_does_not_wait_for_every_equal_file() {
    let copy = |content: &'static [u8], deletes: bool| {
        let before = ALLOCATED.get();
        block_on(1, async move {
            let [home, outpost] = machines();
            home.write("n/first.md", content);
            join(&home, &outpost);
            in_sync(&home, &outpost).await;
            home.storage.user_mkdir(Path::new("/n/many")).unwrap();
            for i in 0..2_000 {
                home.write(&format!("n/many/{i}.md"), content);
            }
            if deletes {
                let first = Path::new("/n/first.md");
                home.storage.user_remove(first).unwrap();
                home.until("the file is gone", || !has(&outpost, "first.md"))
                    .await;
                let came = entries(&outpost, "/n/many");
                println!(
                    "{came} of 2,000 files with {} bytes came first",
                    content.len()
                );
                assert!(came < 400, "{came} files came first");
            }
            let have_come = || entries(&outpost, "/n/many") == 2_000;
            home.until("the files are here", have_come).await;
            in_sync(&home, &outpost).await;
            stop([home, outpost]).await;
        });
        ALLOCATED.get() - before
    };
    for content in [b"".as_slice(), b"the same"] {
        let [without, with] = [false, true].map(|deletes| copy(content, deletes));
        println!("{without} allocations without the delete, {with} with it");
        assert!(
            with as f64 <= 1.1 * without as f64,
            "{with} allocations, and {without} without the delete"
        );
    }
}

/// The new name is where the old one was, on a disk that takes `a` and `A` for one name.
#[test]
fn a_delete_does_not_wait_for_a_file_that_takes_its_place() {
    type Act = fn(&Machine);
    fn rename(machine: &Machine, from: &str, to: &str) {
        let [from, to] = [from, to].map(|name| Path::new("/n").join(name));
        machine.storage.user_rename(&from, &to).unwrap();
    }
    let moves: [(&str, Act); 6] = [
        ("a file in upper case", |m| rename(m, "p", "P")),
        ("a folder in upper case", |m| rename(m, "d", "D")),
        ("a folder becomes the file in it", |m| {
            rename(m, "d/x", "x");
            m.storage.user_remove_dir(Path::new("/n/d")).unwrap();
            rename(m, "x", "d");
        }),
        ("a file goes into a folder of its name", |m| {
            rename(m, "p", "x");
            m.storage.user_mkdir(Path::new("/n/p")).unwrap();
            rename(m, "x", "p/x");
        }),
        ("two files take each other's name, in upper case", |m| {
            rename(m, "p", "x");
            rename(m, "q", "P");
            rename(m, "x", "Q");
        }),
        ("a file takes the place of another in upper case", |m| {
            m.storage.user_remove(Path::new("/n/q")).unwrap();
            rename(m, "p", "Q");
        }),
    ];
    for (what, act) in moves {
        for home_moves in [true, false] {
            block_on(1, async move {
                let [home, outpost] = [("home", 1), ("outpost", 2)].map(|(name, seed)| {
                    let config = StorageConfig {
                        case_insensitive: true,
                        ..StorageConfig::default()
                    };
                    Machine::start_on(Storage::new(&config, seed), name, seed, &FOLDERS, None)
                });
                home.storage.user_mkdir(Path::new("/n/d")).unwrap();
                for (name, content) in [("d/x", "in d"), ("p", "one"), ("q", "two")] {
                    home.write(&format!("n/{name}"), content.as_bytes());
                }
                join(&home, &outpost);
                in_sync(&home, &outpost).await;
                let (mover, other) = if home_moves {
                    (&home, &outpost)
                } else {
                    (&outpost, &home)
                };
                act(mover);
                let began = home.clock.instant();
                let tree = |machine: &Machine| machine.storage.tree(Path::new("/n"), &[".attn"]);
                let is_same = || tree(other) == tree(mover);
                home.until(what, is_same).await;
                let took = home.clock.instant() - began;
                println!("{what}, {} moved it: {took:?}", mover.name);
                in_sync(&home, &outpost).await;
                stop([home, outpost]).await;
            });
        }
    }
}

/// There is no room for the moved file beside the old one. The old one goes all the same, to the
/// trash, which frees nothing.
#[test]
fn a_delete_does_not_wait_for_a_file_that_has_no_room() {
    block_on(1, async {
        let ([home, outpost], _) = with_a_folder(2_000, 12_000_000, 0).await;
        home.write("n/large", &vec![1; 8_000_000]);
        home.until("the file is here", || has(&outpost, "large"))
            .await;
        in_sync(&home, &outpost).await;
        let [old, new] = ["/n/large", "/n/moved"].map(Path::new);
        home.storage.user_rename(old, new).unwrap();
        home.until("the old file is gone", || !has(&outpost, "large"))
            .await;
        let status = outpost.engine.status("n", home.name).unwrap();
        assert!(!status.errors.is_empty(), "the new file came");
        stop([home, outpost]).await;
    });
}
