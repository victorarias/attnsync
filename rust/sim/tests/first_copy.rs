//! What a first copy of many files costs, and what does not wait for it.

mod machines;

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::path::Path;

use attnsync_sim::{Item, block_on};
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
    let [few, more, many] = [200, 400, 800].map(copy);
    let (among_few, among_many) = ((more - few) / 200, (many - more) / 400);
    // 1,311 and 1,300 (2026-12-28). With a comparison after each file it was 1,657 and 2,101.
    println!("{among_few} allocations for each file up to 400 files, {among_many} up to 800");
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
        home.storage.user_mkdir(Path::new("/n/a")).unwrap();
        for i in 0..1_000 {
            home.write(
                &format!("n/a/{i}.md"),
                format!("{i:04}").repeat(1_000).as_bytes(),
            );
        }
        let conn = join(&home, &outpost);
        in_sync(&home, &outpost).await;
        let first = conn.sent();
        (home
            .storage
            .user_rename(Path::new("/n/a"), Path::new("/n/b")))
        .unwrap();
        home.until("the new name is here", || {
            outpost.storage.tree(Path::new("/n/b"), &[]).len() == 1_000
        })
        .await;
        in_sync(&home, &outpost).await;
        // The deletes go first, and a file whose old name is gone is sent again. 2,091,096
        // (2026-12-28).
        let moved = conn.sent() - first;
        println!("{first} bytes for 1,000 files of 4,000 bytes, {moved} after their folder moved");
        assert!(moved < 2_200_000, "{moved} bytes after the folder moved");
        stop([home, outpost]).await;
    });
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
