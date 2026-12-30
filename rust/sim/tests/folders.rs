//! Several folders on one connection between two simulated machines.

mod machines;

use std::collections::VecDeque;
use std::future::Future;
use std::io;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use attnsync_clock::Clock;
use attnsync_engine::{
    ClosedFolder, EngineConfig, FolderSpec, RESCAN_EVERY, RoleSpec, SyncState, TIMING,
};
use attnsync_kernel::MachineTag;
use attnsync_link::{Ended, Frame, Heard, Link, Msg, Outbox, outbox, run as run_link};
use attnsync_sim::{
    Conn, Item, Life, MemDisk, Rng, SimClock, SimRead, SimWrite, Storage, StorageConfig, block_on,
    connect,
};
use parking_lot::Mutex;
use tokio::io::AsyncWrite;
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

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

struct SlowLink {
    read: SimRead,
    write: SlowWrite,
}

struct SlowWrite {
    inner: SimWrite,
    clock: SimClock,
    bytes_per_sec: u64,
    chunk: usize,
    wait: Option<Pin<Box<dyn Future<Output = ()> + Send>>>,
}

impl Link for SlowLink {
    type Read = SimRead;
    type Write = SlowWrite;

    fn split(self) -> (Self::Read, Self::Write) {
        (self.read, self.write)
    }
}

impl AsyncWrite for SlowWrite {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        data: &[u8],
    ) -> Poll<io::Result<usize>> {
        if let Some(wait) = self.wait.as_mut() {
            if wait.as_mut().poll(cx).is_pending() {
                return Poll::Pending;
            }
            self.wait = None;
        }
        let slice = &data[..data.len().min(self.chunk)];
        match Pin::new(&mut self.inner).poll_write(cx, slice) {
            Poll::Ready(Ok(n)) if n > 0 => {
                let us = (n as u64 * 1_000_000).div_ceil(self.bytes_per_sec);
                let clock = self.clock.clone();
                let until = clock.instant() + Duration::from_micros(us);
                self.wait = Some(Box::pin(async move {
                    clock.sleep_until(until).await;
                }));
                Poll::Ready(Ok(n))
            }
            other => other,
        }
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

fn join_slow(a: &Machine, b: &Machine, bytes_per_sec: u64, chunk: usize) -> Arc<Conn> {
    let (to_b, to_a, conn) = connect(1 << 16, 1, &a.storage.life(), &b.storage.life());
    for (machine, peer, link) in [(a, b.name, to_b), (b, a.name, to_a)] {
        let (read, write) = link.split();
        let slow = SlowLink {
            read,
            write: SlowWrite {
                inner: write,
                clock: machine.clock.clone(),
                bytes_per_sec,
                chunk,
                wait: None,
            },
        };
        let (engine, ctx) = (machine.engine.clone(), machine.ctx.clone());
        machine.tracker.spawn(async move {
            let ended = engine.serve(peer, slow, &ctx).await;
            let is_stopped = ctx.is_cancelled();
            assert!(is_stopped && !matches!(ended, Ended::Invalid(_)), "{ended}");
        });
    }
    conn
}

async fn take_over(
    storage: &Storage,
    name: &str,
    frozen: attnsync_engine::Frozen,
) -> Result<(), attnsync_engine::MoveError> {
    let cfg = EngineConfig {
        data_dir: PathBuf::from("/data"),
        trash_dir: PathBuf::from("/trash"),
        machine: MachineTag::parse(name).unwrap(),
        random: Rng::new(99).into_random(),
    };
    let spec = FolderSpec {
        id: "n".into(),
        root: PathBuf::from("/n"),
        marker: PathBuf::from(".attn/marker"),
        ignores: Vec::new(),
        rescan_every: RESCAN_EVERY,
        role: RoleSpec::Home,
        go: None,
    };
    let (tracker, ctx) = (TaskTracker::new(), CancellationToken::new());
    let disk: MemDisk = storage.disk();
    let folder = ClosedFolder {
        cfg: &cfg,
        spec: &spec,
        disk: &disk,
        tracker: &tracker,
        ctx: &ctx,
    };
    let res = folder.take_over(frozen).await;
    tracker.close();
    tracker.wait().await;
    res
}

fn staged_bytes(m: &Machine) -> usize {
    m.storage
        .tree(Path::new("/n/.attn/stage"), &[])
        .into_values()
        .map(|item| match item {
            Item::File { content, .. } => content.len(),
            _ => 0,
        })
        .sum()
}

/// The next home uploads a large file over a slow line while the home gets a new edit and then
/// freezes. The freeze must not wait for the slow upload; the file arrives afterwards at whoever
/// is the home, and if a freeze fails instead, the upload goes on from what already arrived.
#[test]
fn a_home_freezes_without_waiting_for_a_slow_upload() {
    let big: Vec<u8> = (0..(4 << 20)).map(|i| (i % 251) as u8).collect();
    // 32 KiB/s -> 4 MiB takes ~128 s; one 128 KiB piece takes ~4 s.
    let bytes_per_sec = 32 << 10;
    let chunk = 4 << 10;

    // 1) Freeze succeeds and the next home takes over.
    block_on(1, async {
        let h = Machine::start("h", 1, &[("n", "h")]);
        let o = Machine::start("o", 2, &[("n", "h")]);
        h.write("n/note", b"initial");
        join_slow(&h, &o, bytes_per_sec, chunk);
        h.until("initial sync", || {
            h.is_in_sync("n", &o) && o.is_in_sync("n", &h)
        })
        .await;

        o.write("n/big", &big);
        h.until_in(Duration::from_secs(60), "some pieces arrived", || {
            staged_bytes(&h) >= (512 << 10)
        })
        .await;

        // A fresh edit at the home bumps its counter while `big` is still in flight, so `o`
        // must send a new `Has` while `big` is in `self.offers`.
        h.write("n/fresh", b"at the home");
        o.until_in(Duration::from_secs(60), "o fetched fresh", || {
            o.holds("n/fresh", b"at the home")
        })
        .await;

        let asked = h.clock.instant();
        let ctx = CancellationToken::new();
        let frozen = tokio::select! {
            frozen = h.engine.freeze("n", "o", &ctx) => frozen,
            () = h.pause(300_000) => panic!("freeze timed out (> 300 s)"),
        };
        let took = h.clock.instant() - asked;
        println!("slow upload freeze took: {took:?}");
        let frozen = frozen.expect("folder").expect("freeze succeeded");
        assert!(
            took < Duration::from_secs(20),
            "freeze waited for the slow upload: took {took:?}"
        );
        assert!(!h.holds("n/big", &big), "freeze waited for big to finish");

        let (h_storage, o_storage) = (h.storage.clone(), o.storage.clone());
        stop([h, o]).await;

        take_over(&o_storage, "o", frozen)
            .await
            .expect("o takes over");
        let o = Machine::start_on(o_storage, "o", 3, &[("n", "o")], None);
        let h = Machine::start_on(h_storage, "h", 4, &[("n", "o")], None);
        join(&o, &h);
        o.until_in(Duration::from_secs(120), "both hold big after move", || {
            o.is_in_sync("n", &h)
                && h.is_in_sync("n", &o)
                && o.holds("n/big", &big)
                && h.holds("n/big", &big)
                && o.holds("n/fresh", b"at the home")
                && h.holds("n/fresh", b"at the home")
        })
        .await;
        stop([o, h]).await;
    });

    // 2) Freeze is cancelled: the upload aborted with Refusal::Changed, kept its partial, and
    // resumes from that partial once the freeze ends.
    block_on(2, async {
        let h = Machine::start("h", 1, &[("n", "h")]);
        let o = Machine::start("o", 2, &[("n", "h")]);
        h.write("n/note", b"initial");
        let conn = join_slow(&h, &o, bytes_per_sec, chunk);
        h.until("initial sync", || {
            h.is_in_sync("n", &o) && o.is_in_sync("n", &h)
        })
        .await;

        o.write("n/big", &big);
        h.until_in(Duration::from_secs(120), "half arrived", || {
            staged_bytes(&h) >= (2 << 20)
        })
        .await;

        let cancel = CancellationToken::new();
        let meanwhile = async {
            // Wait long enough (120 s) that an unaborted upload would finish the remaining 2 MiB
            // (~64 s at 32 KiB/s), proving `home.rs` stopped fetching when freeze began.
            h.pause(120_000).await;
            assert!(!h.holds("n/big", &big));
            cancel.cancel();
            std::future::pending::<()>().await
        };
        tokio::select! {
            res = h.engine.freeze("n", "away", &cancel) => {
                assert!(matches!(res, Some(Err(_))), "{res:?}");
            }
            () = meanwhile => {}
        }

        h.until_in(Duration::from_secs(180), "big arrives after cancel", || {
            h.is_in_sync("n", &o) && o.is_in_sync("n", &h) && h.holds("n/big", &big)
        })
        .await;
        // Without keeping the partial, 2 MiB + 4 MiB = 6 MiB+ would have crossed the link.
        let sent = conn.sent();
        println!("slow upload resume total bytes sent: {sent}");
        assert!(
            sent < 5_500_000,
            "upload restarted instead of resuming partial: sent {sent} bytes"
        );
        stop([h, o]).await;
    });
}

#[derive(Default)]
struct GateState {
    paused: bool,
    waker: Option<Waker>,
}

#[derive(Clone, Default)]
struct Gate(Arc<Mutex<GateState>>);

impl Gate {
    fn pause(&self) {
        self.0.lock().paused = true;
    }

    fn resume(&self) {
        let mut st = self.0.lock();
        st.paused = false;
        if let Some(w) = st.waker.take() {
            w.wake();
        }
    }
}

struct GateLink {
    read: SimRead,
    write: GateWrite,
}

struct GateWrite {
    inner: SimWrite,
    gate: Gate,
}

impl Link for GateLink {
    type Read = SimRead;
    type Write = GateWrite;

    fn split(self) -> (Self::Read, Self::Write) {
        (self.read, self.write)
    }
}

impl AsyncWrite for GateWrite {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        data: &[u8],
    ) -> Poll<io::Result<usize>> {
        let mut st = self.gate.0.lock();
        if st.paused {
            st.waker = Some(cx.waker().clone());
            return Poll::Pending;
        }
        drop(st);
        Pin::new(&mut self.inner).poll_write(cx, data)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

#[derive(Default)]
struct RelayState {
    arm_answer: bool,
    saw_x_change: bool,
    last_at: Option<u64>,
    held_answer: Option<(u64, u64)>,
    hold_rest: bool,
    held: VecDeque<Frame>,
    to_o: Option<Outbox>,
}

/// An offer is accepted at counter N and deleted locally at counter N+1 before the home sends
/// counter N, so `At(N+1)` (without the file) goes on the wire ahead of `Answer(op, N, Ok)`.
/// If the outpost says `Has(N+1)` before hearing that answer, the home freezes without the file,
/// the answer then puts the file into the outpost's agreed list, and `take_over` fails with
/// `NotTheSame`.
#[test]
fn a_home_freezes_cleanly_when_an_accepted_offer_is_deleted_in_one_step() {
    block_on(1, async {
        let h = Machine::start("h", 1, &[("n", "h")]);
        let o = Machine::start("o", 2, &[("n", "h")]);
        let relay_life = Arc::new(Life::default());
        let (h_link, relay_h, _) = connect(1 << 16, 1, &h.storage.life(), &relay_life);
        let (relay_o, o_link, _) = connect(1 << 16, 2, &relay_life, &o.storage.life());
        let gate = Gate::default();
        let (h_read, h_write) = h_link.split();
        let gated_h = GateLink {
            read: h_read,
            write: GateWrite {
                inner: h_write,
                gate: gate.clone(),
            },
        };

        let (to_h_out, to_h_outgoing) = outbox();
        let (to_o_out, to_o_outgoing) = outbox();
        let relay_st = Arc::new(Mutex::new(RelayState {
            to_o: Some(to_o_out.clone()),
            ..RelayState::default()
        }));
        let answer_seen = Arc::new(Notify::new());
        let (h_tx, mut h_rx) = tokio::sync::mpsc::unbounded_channel::<Frame>();
        let (o_tx, mut o_rx) = tokio::sync::mpsc::unbounded_channel::<Frame>();

        // Run both engines.
        {
            let (engine, ctx) = (h.engine.clone(), h.ctx.clone());
            h.tracker.spawn(async move {
                let ended = engine.serve("o", gated_h, &ctx).await;
                assert!(
                    ctx.is_cancelled() && !matches!(ended, Ended::Invalid(_)),
                    "{ended}"
                );
            });
        }
        {
            let (engine, ctx) = (o.engine.clone(), o.ctx.clone());
            o.tracker.spawn(async move {
                let ended = engine.serve("h", o_link, &ctx).await;
                assert!(
                    ctx.is_cancelled() && !matches!(ended, Ended::Invalid(_)),
                    "{ended}"
                );
            });
        }

        // Relay tasks on h.tracker so stop([h, o]) ends them cleanly.
        {
            let (clock, ctx) = (h.clock.clone(), h.ctx.clone());
            h.tracker.spawn(async move {
                let heard = Heard::now(&clock);
                let _ = run_link(
                    relay_h,
                    &clock,
                    TIMING,
                    heard,
                    to_h_outgoing,
                    |frame| {
                        let _ = h_tx.send(frame);
                        Ok(())
                    },
                    &ctx,
                )
                .await;
            });
        }
        {
            let (clock, ctx) = (o.clock.clone(), o.ctx.clone());
            o.tracker.spawn(async move {
                let heard = Heard::now(&clock);
                let _ = run_link(
                    relay_o,
                    &clock,
                    TIMING,
                    heard,
                    to_o_outgoing,
                    |frame| {
                        let _ = o_tx.send(frame);
                        Ok(())
                    },
                    &ctx,
                )
                .await;
            });
        }
        // Forward o -> h unconditionally.
        {
            let ctx = h.ctx.clone();
            h.tracker.spawn(async move {
                loop {
                    let frame = tokio::select! {
                        () = ctx.cancelled() => return,
                        f = o_rx.recv() => match f {
                            Some(f) => f,
                            None => return,
                        },
                    };
                    if to_h_out.send(frame).await.is_err() {
                        return;
                    }
                }
            });
        }
        // Forward h -> o, intercepting the target `Answer` once armed.
        {
            let (ctx, st, notify) = (h.ctx.clone(), relay_st.clone(), answer_seen.clone());
            h.tracker.spawn(async move {
                loop {
                    let frame = tokio::select! {
                        () = ctx.cancelled() => return,
                        f = h_rx.recv() => match f {
                            Some(f) => f,
                            None => return,
                        },
                    };
                    let forward = {
                        let mut st = st.lock();
                        if st.arm_answer {
                            match &frame {
                                Frame::Folder(_, Msg::Changes { put, gone }) => {
                                    if put.iter().any(|e| e.path.as_str() == "x")
                                        || gone.iter().any(|p| p.as_str() == "x")
                                    {
                                        st.saw_x_change = true;
                                    }
                                }
                                Frame::Folder(_, Msg::At { counter }) => {
                                    st.last_at = Some(*counter);
                                }
                                Frame::Folder(
                                    _,
                                    Msg::Answer {
                                        counter,
                                        result: Ok(()),
                                        ..
                                    },
                                ) if !st.hold_rest => {
                                    let at = st.last_at.expect("At came before Answer");
                                    st.held_answer = Some((*counter, at));
                                    st.hold_rest = true;
                                    st.held.push_back(frame.clone());
                                    notify.notify_one();
                                }
                                _ => {}
                            }
                            if st.hold_rest {
                                let hold = matches!(
                                    &frame,
                                    Frame::Folder(_, Msg::Answer { .. }) | Frame::Closed(_, _)
                                );
                                if hold {
                                    if st.held.back() != Some(&frame) {
                                        st.held.push_back(frame.clone());
                                    }
                                    false
                                } else {
                                    true
                                }
                            } else {
                                true
                            }
                        } else {
                            true
                        }
                    };
                    if forward && to_o_out.send(frame).await.is_err() {
                        return;
                    }
                }
            });
        }

        h.write("n/note", b"initial");
        h.until("initial sync", || {
            h.is_in_sync("n", &o) && o.is_in_sync("n", &h)
        })
        .await;

        // Pause h -> o writes and push two distinct home scans into `say_what_is_there`:
        // the first fills `link::run::send` (`Changes`) and `Outbox::frames` (`At`), so the
        // second blocks `say_what_is_there` inside `conn.send` before `x` is ever accepted.
        gate.pause();
        h.write("n/pad1", b"");
        h.pause(200).await;
        h.write("n/pad2", b"");
        h.pause(200).await;
        h.write("n/pad3", b"");
        h.pause(200).await;

        // Outpost offers empty file `x` (needs zero `Msg::Get` frames from h).
        o.write("n/x", b"");
        h.until("home accepted x", || h.holds("n/x", b"")).await;

        // Delete `x` at the home before `say_what_is_there` can send the accept state.
        h.storage.user_remove(Path::new("/n/x")).unwrap();
        h.pause(500).await;

        // Arm interception of `Answer` and unpause `h -> o`.
        relay_st.lock().arm_answer = true;
        gate.resume();

        answer_seen.notified().await;
        let (ans_counter, at_counter, saw_x) = {
            let st = relay_st.lock();
            let (ans, at) = st.held_answer.expect("answer held");
            (ans, at, st.saw_x_change)
        };
        assert!(
            at_counter > ans_counter && !saw_x,
            "expected At({at_counter}) > Answer({ans_counter}) with x coalesced away (saw_x={saw_x})"
        );

        let ctx = CancellationToken::new();
        let frozen = {
            let freeze_fut = h.engine.freeze("n", "o", &ctx);
            tokio::pin!(freeze_fut);
            tokio::select! {
                res = &mut freeze_fut => {
                    // On unfixed code, freeze finishes before `Answer` reaches `o`. Deliver `Answer`
                    // followed right away by `Closed`, as on a real link once the frozen home closes
                    // the folder: `o` settles `Answer` into `agreed` and then closes before it can
                    // compare again.
                    let answer = relay_st.lock().held.pop_front().expect("held answer");
                    let out = relay_st.lock().to_o.clone().unwrap();
                    out.send(answer).await.unwrap();
                    o.pause(1).await;
                    let rest: Vec<Frame> = {
                        let mut st = relay_st.lock();
                        st.hold_rest = false;
                        st.held.drain(..).collect()
                    };
                    for f in rest {
                        let _ = out.send(f).await;
                    }
                    o.pause(50).await;
                    res
                }
                () = h.pause(500) => {
                    // With the fix, `o` waits for `Answer` before sending `Has`. Release `Answer` now.
                    let (out, rest): (Outbox, Vec<Frame>) = {
                        let mut st = relay_st.lock();
                        st.hold_rest = false;
                        (st.to_o.clone().unwrap(), st.held.drain(..).collect())
                    };
                    for f in rest {
                        let _ = out.send(f).await;
                    }
                    tokio::select! {
                        res = &mut freeze_fut => res,
                        () = h.pause(10_000) => panic!("freeze timed out after releasing Answer"),
                    }
                }
            }
        };
        let frozen = frozen.expect("folder").expect("freeze succeeded");
        let o_storage = o.storage.clone();
        stop([h, o]).await;

        take_over(&o_storage, "o", frozen)
            .await
            .expect("o takes over after coalesced accept+delete");
    });
}

/// Thousands of files wait to be offered at the next home while the home makes a fresh edit and
/// freezes. Offers sent after the home's newest state cannot change what it freezes at, so the
/// freeze finishes right away instead of draining the backlog.
#[test]
fn a_home_freezes_with_thousands_of_offers_waiting() {
    block_on(1, async {
        let h = Machine::start("h", 1, &[("n", "h")]);
        let o = Machine::start("o", 2, &[("n", "h")]);
        h.write("n/note", b"initial");
        join_slow(&h, &o, 100 << 10, 4 << 10);
        h.until_in(Duration::from_secs(60), "initial sync", || {
            h.is_in_sync("n", &o) && o.is_in_sync("n", &h)
        })
        .await;

        o.storage.user_mkdir(Path::new("/n/many")).unwrap();
        for i in 0..5_000 {
            o.write(
                &format!("n/many/f{i:04}.md"),
                format!("file {i}").as_bytes(),
            );
        }
        h.until_in(Duration::from_secs(60), "home taking first offers", || {
            h.storage.tree(Path::new("/n/many"), &[]).len() >= 10
        })
        .await;
        h.write("n/fresh", b"at home");
        h.pause(50).await;

        let asked = h.clock.instant();
        let ctx = CancellationToken::new();
        let frozen = tokio::select! {
            frozen = h.engine.freeze("n", "o", &ctx) => frozen,
            () = h.pause(20_000) => panic!("freeze waited for 5,000 waiting offers (> 20 s)"),
        };
        let took = h.clock.instant() - asked;
        assert!(matches!(frozen, Some(Ok(_))), "{frozen:?}");
        assert!(
            took < Duration::from_secs(5),
            "freeze took too long with 5,000 waiting offers: {took:?}"
        );
        stop([h, o]).await;
    });
}
