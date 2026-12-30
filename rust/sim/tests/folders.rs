//! Several folders on one connection between two simulated machines.

mod machines;

use std::path::Path;
use std::time::Duration;

use attnsync_clock::Clock;
use attnsync_engine::SyncState;
use attnsync_sim::{Item, Storage, StorageConfig, block_on};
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

/// Agents on the machine that is to be the home write a log every second, and its disk is so
/// slow that its folder never rests. The home has to give up its role all the same, because
/// nobody can use it until then.
#[test]
fn a_home_freezes_while_somebody_keeps_writing_at_the_next_one() {
    let slow = StorageConfig {
        max_latency_us: 30_000,
        ..StorageConfig::default()
    };
    for ms in (0..1_000).step_by(100) {
        block_on(ms, async {
            let start = |name, seed| {
                let storage = Storage::new(&slow, seed);
                Machine::start_on(storage, name, seed, &[("n", "h")], None)
            };
            let (h, o) = (start("h", 1), start("o", 2));
            h.write("n/note", b"at the home");
            join(&h, &o);
            h.until_in(Duration::from_secs(600), "both are in sync", || {
                h.is_in_sync("n", &o)
            })
            .await;
            let writes = async {
                let mut n = 0;
                loop {
                    n += 1;
                    o.write("n/log", format!("line {n}").as_bytes());
                    o.write(&format!("n/{n}"), b"a new file");
                    o.pause(1_000).await;
                }
            };
            let freezes = async {
                h.pause(5_000 + ms).await;
                let asked = h.clock.instant();
                let ctx = CancellationToken::new();
                let frozen = h.engine.freeze("n", "o", &ctx).await;
                assert!(matches!(frozen, Some(Ok(_))), "{frozen:?}");
                h.clock.instant() - asked
            };
            let took = tokio::select! {
                never = writes => never,
                took = freezes => took,
                () = h.pause(10_000) => panic!("{ms}: it waits for the writes to end"),
            };
            println!("{ms}: {took:?}");
            stop([h, o]).await;
        });
    }
}

/// The home waits to give up its role to a machine that is away, and takes nothing from anybody
/// meanwhile. Once nobody waits any more, what people have written elsewhere goes over.
#[test]
fn a_home_that_could_not_freeze_takes_edits_again() {
    for is_cancelled in [true, false] {
        block_on(1, async {
            let folders = [("n", "h")];
            let h = Machine::start("h", 1, &folders);
            let (o, p) = (
                Machine::start("o", 2, &folders),
                Machine::start("p", 3, &folders),
            );
            h.write("n/note", b"at the home");
            join(&h, &o);
            join(&h, &p);
            h.until("all are in sync", || {
                h.is_in_sync("n", &o) && h.is_in_sync("n", &p)
            })
            .await;
            let limit = CancellationToken::new();
            let meanwhile = async {
                h.pause(100).await;
                o.write("n/of o", b"written meanwhile");
                p.write("n/of p", b"written meanwhile");
                h.pause(5_000).await;
                let there = h.storage.tree(Path::new("/n"), &[]);
                assert!(!there.contains_key("of o") && !there.contains_key("of p"));
                assert!(!h.is_in_sync("n", &o) && !h.is_in_sync("n", &p));
                if is_cancelled {
                    limit.cancel();
                    std::future::pending::<()>().await;
                }
            };
            tokio::select! {
                ended = h.engine.freeze("n", "away", &limit) => {
                    assert!(is_cancelled && matches!(ended, Some(Err(_))), "{ended:?}");
                }
                () = meanwhile => {}
            }
            h.until("both edits are everywhere", || {
                let both = |m: &Machine| {
                    m.holds("n/of o", b"written meanwhile")
                        && m.holds("n/of p", b"written meanwhile")
                };
                both(&h) && both(&o) && both(&p)
            })
            .await;
            for m in [&o, &p] {
                assert!(h.engine.status("n", m.name).unwrap().peer_errors.is_empty());
            }
            stop([h, o, p]).await;
        });
    }
}

/// A home freezes cleanly in the middle of a burst of edits or deletes coming from the next
/// home, without waiting for the whole burst to finish.
#[test]
fn a_home_freezes_in_the_middle_of_a_burst_of_edits_and_deletes() {
    let slow = StorageConfig {
        max_latency_us: 15_000,
        ..StorageConfig::default()
    };
    for is_delete in [false, true] {
        block_on(10 + u64::from(is_delete), async {
            let start = |name, seed| {
                let storage = Storage::new(&slow, seed);
                Machine::start_on(storage, name, seed, &[("n", "h")], None)
            };
            let (h, o) = (start("h", 1), start("o", 2));
            h.storage.user_mkdir(Path::new("/n/d")).unwrap();
            for i in 0..200 {
                h.write(&format!("n/d/{i:03}.md"), format!("v0 {i}").as_bytes());
            }
            join(&h, &o);
            h.until_in(Duration::from_secs(600), "in sync before burst", || {
                h.is_in_sync("n", &o) && o.is_in_sync("n", &h)
            })
            .await;

            if is_delete {
                for i in 0..200 {
                    o.storage
                        .user_remove(Path::new(&format!("/n/d/{i:03}.md")))
                        .unwrap();
                }
                // Wait past MASS_DELETE_DELAY until the home starts deleting.
                h.until_in(Duration::from_secs(60), "home applying deletes", || {
                    h.storage.tree(Path::new("/n/d"), &[]).len() < 190
                })
                .await;
            } else {
                for i in 0..200 {
                    o.write(&format!("n/d/{i:03}.md"), format!("v1 {i}").as_bytes());
                }
                // Wait until the home starts applying edits from the outpost.
                h.until_in(Duration::from_secs(60), "home applying edits", || {
                    h.storage
                        .tree(Path::new("/n/d"), &[])
                        .values()
                        .filter(|item| matches!(item, attnsync_sim::Item::File { content, .. } if content.starts_with(b"v1 ")))
                        .count()
                        >= 16
                })
                .await;
            }

            let ctx = CancellationToken::new();
            // Up to OFFERS (64) changes were already in flight before freeze started; on a
            // 15 ms simulated disk those finish in ~10 s, well before the 200-file burst.
            let frozen = tokio::select! {
                frozen = h.engine.freeze("n", "o", &ctx) => frozen,
                () = h.pause(30_000) => panic!("freeze waited for the whole burst (delete={is_delete})"),
            };
            assert!(matches!(frozen, Some(Ok(_))), "{frozen:?}");
            let applied = if is_delete {
                200 - h.storage.tree(Path::new("/n/d"), &[]).len()
            } else {
                h.storage
                    .tree(Path::new("/n/d"), &[])
                    .values()
                    .filter(|item| matches!(item, attnsync_sim::Item::File { content, .. } if content.starts_with(b"v1 ")))
                    .count()
            };
            assert!(
                applied < 100,
                "freeze waited for too much of the burst: {applied}/200"
            );
            stop([h, o]).await;
        });
    }
}
