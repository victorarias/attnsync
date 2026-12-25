//! Several folders on one connection between two simulated machines.

mod machines;

use std::path::Path;
use std::time::Duration;

use attnsync_clock::Clock;
use attnsync_engine::SyncState;
use attnsync_sim::{Item, block_on};
use tokio_util::sync::CancellationToken;

use machines::{Machine, join, stop};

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

/// The home has lost its table, and its next first scan cannot read a file. The new table has
/// no row for it, which says nothing to an outpost that had agreed on the file.
#[test]
fn a_home_without_its_table_deletes_nothing_that_it_cannot_read() {
    block_on(1, async {
        let folders = [("n", "h")];
        let o = Machine::start("o", 2, &folders);
        let h = Machine::start("h", 1, &folders);
        h.write("n/note", b"on both");
        join(&h, &o);
        h.until("both are in sync", || {
            h.is_in_sync("n", &o) && o.is_in_sync("n", &h) && o.holds("n/note", b"on both")
        })
        .await;
        let (at_home, at_outpost) = (h.storage.clone(), o.storage.clone());
        stop([h, o]).await;
        for file in at_home.tree(Path::new("/data"), &[]).keys() {
            at_home.user_remove(&Path::new("/data").join(file)).unwrap();
        }
        at_home.user_set_mode(Path::new("/n/note"), 0).unwrap();
        let h = Machine::start_on(at_home, "h", 3, &folders, None);
        let o = Machine::start_on(at_outpost, "o", 4, &folders, None);
        join(&h, &o);
        o.pause(10_000).await;
        assert!(o.holds("n/note", b"on both"));
        let errors = h.engine.status("n", "o").unwrap().errors;
        assert!(errors.iter().any(|e| e.what == "it cannot be read"));
        stop([h, o]).await;
    });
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
