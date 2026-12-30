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

/// Deleting many files does not re-compare after each one, and still handles:
/// - a file deleted and a folder with its name created in the same burst;
/// - the last file of a folder deleted and the empty folder deleted after it;
/// - a person saving a file again while the burst is running.
#[test]
fn many_deletes_keep_the_plan_and_handle_follow_ups() {
    let delete_burst = |files: usize| {
        block_on(1, async move {
            let [home, outpost] = machines();
            for i in 0..files {
                if i % 20 == 0 {
                    let folder = format!("/n/d{}", i / 20);
                    home.storage.user_mkdir(Path::new(&folder)).unwrap();
                }
                let note = format!("n/d{}/{i}.md", i / 20);
                home.write(&note, format!("note {i}").as_bytes());
            }
            home.pause(1_000).await;
            join(&home, &outpost);
            in_sync(&home, &outpost).await;

            let before = ALLOCATED.get();
            for i in 0..files {
                let note = format!("/n/d{}/{i}.md", i / 20);
                home.storage.user_remove(Path::new(&note)).unwrap();
            }
            // Wait past MASS_DELETE_DELAY (20 s) so `in_sync` observes the delete burst.
            home.pause(21_000).await;
            in_sync(&home, &outpost).await;
            let spent = ALLOCATED.get() - before;
            for f in 0..files / 20 {
                assert_eq!(entries(&outpost, &format!("/n/d{f}")), 0);
            }
            stop([home, outpost]).await;
            spent
        })
    };
    let [few, more, many] = [400, 800, 1_600].map(delete_burst);
    let (among_few, among_many) = ((more - few) / 400, (many - more) / 800);
    println!("{among_few} allocations per delete up to 800, {among_many} up to 1,600");
    assert!(
        among_many as f64 <= 1.15 * among_few as f64,
        "deletes re-compare per file: {among_few} up to 800 vs {among_many} up to 1,600"
    );

    // 1. A file deleted and replaced by a folder with its name (+ child) in the same burst,
    //    a folder whose last files are deleted and replaced by a file, and a folder whose
    //    last files and the folder itself are deleted.
    block_on(2, async {
        let [home, outpost] = machines();
        home.storage.user_mkdir(Path::new("/n/gone")).unwrap();
        for i in 0..200 {
            home.write(&format!("n/gone/{i}.md"), format!("old {i}").as_bytes());
        }
        home.write("n/swap", b"was a file");
        home.storage
            .user_mkdir(Path::new("/n/dir_to_file"))
            .unwrap();
        home.write("n/dir_to_file/only.md", b"in folder");
        join(&home, &outpost);
        in_sync(&home, &outpost).await;

        for i in 0..200 {
            home.storage
                .user_remove(Path::new(&format!("/n/gone/{i}.md")))
                .unwrap();
        }
        home.storage.user_remove_dir(Path::new("/n/gone")).unwrap();
        home.storage.user_remove(Path::new("/n/swap")).unwrap();
        home.storage.user_mkdir(Path::new("/n/swap")).unwrap();
        home.write("n/swap/inside.md", b"now a folder");
        home.storage
            .user_remove(Path::new("/n/dir_to_file/only.md"))
            .unwrap();
        home.storage
            .user_remove_dir(Path::new("/n/dir_to_file"))
            .unwrap();
        home.write("n/dir_to_file", b"now a file");

        home.until_in(Duration::from_secs(120), "burst converged", || {
            !has(&outpost, "gone")
                && outpost.holds("n/swap/inside.md", b"now a folder")
                && outpost.holds("n/dir_to_file", b"now a file")
                && home.is_in_sync("n", &outpost)
                && outpost.is_in_sync("n", &home)
        })
        .await;
        assert!(
            !outpost
                .storage
                .tree(Path::new("/n"), &[".attn"])
                .contains_key("gone")
        );
        stop([home, outpost]).await;
    });

    // 2. A person at the outpost saves a file again while a burst of deletes is running
    //    (both a file not yet deleted and one already deleted in the same burst).
    block_on(3, async {
        let [home, outpost] = machines();
        home.storage.user_mkdir(Path::new("/n/many")).unwrap();
        for i in 0..250 {
            home.write(&format!("n/many/{i:03}.md"), format!("v0 {i}").as_bytes());
        }
        join(&home, &outpost);
        in_sync(&home, &outpost).await;

        for i in 0..250 {
            home.storage
                .user_remove(Path::new(&format!("/n/many/{i:03}.md")))
                .unwrap();
        }
        // Wait until the outpost has started deleting files from the burst.
        home.until_in(Duration::from_secs(60), "outpost started deleting", || {
            entries(&outpost, "/n/many") < 240 && entries(&outpost, "/n/many") > 50
        })
        .await;
        let tree = outpost.storage.tree(Path::new("/n/many"), &[]);
        let gone_name = (0..250)
            .map(|i| format!("{i:03}.md"))
            .find(|name| !tree.contains_key(name))
            .expect("some file already deleted");
        let still_name = (0..250)
            .map(|i| format!("{i:03}.md"))
            .find(|name| tree.contains_key(name))
            .expect("some file still present");
        outpost.write(&format!("n/many/{gone_name}"), b"saved after delete");
        outpost.write(&format!("n/many/{still_name}"), b"saved before delete");

        home.until_in(Duration::from_secs(120), "both saves synced back", || {
            entries(&outpost, "/n/many") == 2
                && home.holds(&format!("n/many/{gone_name}"), b"saved after delete")
                && home.holds(&format!("n/many/{still_name}"), b"saved before delete")
                && home.is_in_sync("n", &outpost)
                && outpost.is_in_sync("n", &home)
        })
        .await;
        assert!(outpost.holds(&format!("n/many/{gone_name}"), b"saved after delete"));
        assert!(outpost.holds(&format!("n/many/{still_name}"), b"saved before delete"));
        stop([home, outpost]).await;
    });
}

/// Files created across many folders in the same second stay grouped by parent folder so batches
/// share directory syncs, instead of interleaving folders by sub-second mtime.
#[test]
fn files_saved_in_the_same_second_group_by_folder() {
    block_on(1, async {
        let [home, outpost] = machines();
        for f in 0..20 {
            home.storage
                .user_mkdir(Path::new(&format!("/n/d{f:02}")))
                .unwrap();
        }
        join(&home, &outpost);
        in_sync(&home, &outpost).await;

        // Round-robin across 20 folders, 1 ms apart within the same second (written without
        // waiting past WATCH_DELAY so all 320 enter one comparison together).
        let before = outpost.storage.syncs();
        for i in 0..320 {
            home.write(
                &format!("n/d{:02}/{i}.md", i % 20),
                format!("note {i}").as_bytes(),
            );
            if i % 4 == 0 {
                home.pause(1).await;
            }
        }
        home.pause(1_000).await;
        in_sync(&home, &outpost).await;
        let per_file = (outpost.storage.syncs() - before) as f64 / 320.0;
        println!("{per_file:.2} syncs per file across 20 round-robin folders");
        // Interleaved by sub-second mtime, each batch hits ~16 folders (~2.3 syncs/file).
        // Grouped by folder, batches share parent syncs (~1.48 syncs/file).
        assert!(
            per_file <= 1.65,
            "batches did not group by parent folder: {per_file:.2} syncs/file"
        );
        stop([home, outpost]).await;
    });
}

/// Within the same whole second, edits of existing files run before new files (so a person's edit
/// does not wait behind an unpacked archive) and both stay grouped by kind so `LocalFolder`
/// batches are not chopped into tiny alternating groups.
#[test]
fn replaces_precede_creates_and_group_by_kind_within_the_same_second() {
    block_on(1, async {
        let [home, outpost] = machines();
        for f in 0..10 {
            home.storage
                .user_mkdir(Path::new(&format!("/n/d{f:02}")))
                .unwrap();
        }
        for i in 0..100 {
            home.write(
                &format!("n/d{:02}/old-{i:03}.md", i % 10),
                format!("v0 {i}").as_bytes(),
            );
        }
        join(&home, &outpost);
        in_sync(&home, &outpost).await;
        // Start right at a fresh second boundary so all 200 writes share one whole second.
        home.pause(1_000).await;

        let before = outpost.storage.syncs();
        for i in 0..100 {
            home.write(
                &format!("n/d{:02}/new-{i:03}.md", i % 10),
                format!("new {i}").as_bytes(),
            );
            home.write(
                &format!("n/d{:02}/old-{i:03}.md", i % 10),
                format!("v1 {i}").as_bytes(),
            );
        }
        // Wait until all 100 replaces have arrived; most creates should still be behind them.
        outpost
            .until("all replaces arrived", || {
                let tree = outpost.storage.tree(Path::new("/n"), &[".attn"]);
                (0..100).all(|i| {
                    let p = format!("d{:02}/old-{i:03}.md", i % 10);
                    matches!(
                        tree.get(&p),
                        Some(attnsync_sim::Item::File { content, .. })
                            if *content == format!("v1 {i}").as_bytes()
                    )
                })
            })
            .await;
        let tree = outpost.storage.tree(Path::new("/n"), &[".attn"]);
        let creates_when_replaces_done = (0..100)
            .filter(|i| tree.contains_key(&format!("d{:02}/new-{i:03}.md", i % 10)))
            .count();
        println!(
            "creates arrived when all 100 replaces finished: {creates_when_replaces_done}/100"
        );
        assert!(
            creates_when_replaces_done < 50,
            "replaces did not run ahead of creates in the same second: {creates_when_replaces_done}/100 creates already there"
        );

        in_sync(&home, &outpost).await;
        let per_file = (outpost.storage.syncs() - before) as f64 / 200.0;
        println!("{per_file:.2} syncs per file for 100 interleaved creates + 100 replaces");
        assert!(
            per_file <= 3.0,
            "mixed creates/replaces did not stay grouped by kind: {per_file:.2} syncs/file"
        );
        stop([home, outpost]).await;
    });
}
