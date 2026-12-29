//! What the frames on a connection promise, over the simulated link: what is sent
//! arrives whole and in order up to a cut, a dead peer is noticed and a slow one
//! is not taken for dead, and a peer that breaks the rules gets no further.

use std::cell::{Cell, RefCell};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use attnsync_clock::{Clock, RealClock};
use attnsync_kernel::{Hash, Kind, RelPath};
use attnsync_link::{
    Change, Ended, Entry, Frame, GetId, Heard, Hello, Ignores, Link, MAX_FRAME_BYTES, Msg, OpId,
    Outbox, Outgoing, Port, Problem, Refusal, Status, TermId, Timing, Welcome, changes, outbox,
    run,
};
use attnsync_sim::{Conn, Life, SimClock, SimLink, block_on, connect};
use proptest::prelude::*;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio_util::sync::CancellationToken;

const TIMING: Timing = Timing {
    ping_every: Duration::from_secs(20),
    deadline: Duration::from_secs(60),
};

/// Smaller than most frames, so they cross in parts.
const BUFFER: usize = 48;

fn link(buffer: usize) -> (SimLink, SimLink, Arc<Conn>) {
    let (a, b) = (Arc::new(Life::default()), Arc::new(Life::default()));
    connect(buffer, 7, &a, &b)
}

/// Runs one side until the connection ends: what arrived, and why it ended.
async fn side(link: SimLink, outgoing: Outgoing) -> (Vec<Frame>, Ended) {
    side_with(&RealClock, link, outgoing).await
}

async fn side_with<C: Clock>(clock: &C, link: SimLink, outgoing: Outgoing) -> (Vec<Frame>, Ended) {
    let got = RefCell::new(Vec::new());
    let on_frame = |frame| {
        got.borrow_mut().push(frame);
        Ok(())
    };
    let ctx = CancellationToken::new();
    let heard = Heard::now(clock);
    let ended = run(link, clock, TIMING, heard, outgoing, on_frame, &ctx).await;
    (got.into_inner(), ended)
}

async fn send_all(outbox: Outbox, frames: &[Frame]) {
    for frame in frames {
        if outbox.send(frame.clone()).await.is_err() {
            return;
        }
    }
}

/// Sends `frames` over a link that `arm` prepares. What the peer got, and why
/// each side ended.
fn transfer(frames: &[Frame], arm: impl FnOnce(&Conn)) -> (Vec<Frame>, Ended, Ended) {
    block_on(0, async {
        let (near, far, conn) = link(BUFFER);
        arm(&conn);
        let (out, outgoing) = outbox();
        let (_far_out, far_outgoing) = outbox();
        let ((), (_, near_ended), (got, far_ended)) = tokio::join!(
            send_all(out, frames),
            side(near, outgoing),
            side(far, far_outgoing)
        );
        (got, near_ended, far_ended)
    })
}

fn path(s: &str) -> RelPath {
    RelPath::parse(s).unwrap()
}

fn kind() -> impl Strategy<Value = Kind> {
    prop_oneof![
        (any::<[u8; 32]>(), any::<bool>()).prop_map(|(h, exec)| Kind::File {
            hash: Hash(h),
            exec
        }),
        Just(Kind::Folder),
        any::<String>().prop_map(|target| Kind::Symlink { target }),
    ]
}

fn rel_path() -> impl Strategy<Value = RelPath> {
    "[a-zé ]{1,9}(/[a-z.]{3,9}x){0,3}".prop_map(|s| path(&s))
}

/// Before and after 1970, to the nanosecond.
fn time() -> impl Strategy<Value = SystemTime> {
    (any::<bool>(), 0..1_u64 << 40, 0..1_000_000_000_u32).prop_map(|(before, sec, nsec)| {
        let d = Duration::new(sec, nsec);
        if before {
            UNIX_EPOCH - d
        } else {
            UNIX_EPOCH + d
        }
    })
}

fn entry() -> impl Strategy<Value = Entry> {
    (rel_path(), kind(), any::<u64>(), time()).prop_map(|(path, kind, size, mtime)| Entry {
        path,
        kind,
        size,
        mtime,
    })
}

fn ignores() -> impl Strategy<Value = Ignores> {
    (any::<Vec<String>>(), any::<bool>(), any::<bool>()).prop_map(|(patterns, c, n)| Ignores {
        patterns,
        case_sensitive: c,
        normalization_sensitive: n,
    })
}

fn msg() -> impl Strategy<Value = Msg> {
    let op = || any::<u64>().prop_map(OpId);
    let ops = || prop::collection::vec(any::<u64>().prop_map(OpId), 0..5);
    let id = || any::<u32>().prop_map(GetId);
    let hash = || any::<[u8; 32]>().prop_map(Hash);
    let refusal = prop_oneof![
        Just(Refusal::Changed),
        rel_path().prop_map(|existing| Refusal::NameTaken { existing }),
        Just(Refusal::SourceGone),
        Just(Refusal::NoSpace),
        any::<String>().prop_map(Refusal::Failed),
    ];
    let result = prop_oneof![Just(Ok(())), refusal.prop_map(Err)];
    let change = prop_oneof![
        (
            entry(),
            prop::option::of(kind()),
            prop::option::of(rel_path())
        )
            .prop_map(|(new, base, original)| Change::Put {
                new,
                base,
                original
            }),
        (rel_path(), kind()).prop_map(|(path, base)| Change::Delete { path, base }),
        (rel_path(), rel_path(), kind()).prop_map(|(from, to, base)| Change::RenameCase {
            from,
            to,
            base
        }),
    ];
    let problem = (prop::option::of(rel_path()), any::<String>())
        .prop_map(|(path, what)| Problem { path, what });
    let status = prop_oneof![
        (
            any::<Option<u64>>(),
            any::<u64>(),
            prop::collection::vec(problem, 0..3)
        )
            .prop_map(|(has, left, problems)| Status::busy(has, left, problems)),
        any::<u64>().prop_map(|at| Status::Idle { at }),
    ];
    let lists = (
        prop::collection::vec(entry(), 0..4),
        prop::collection::vec(rel_path(), 0..4),
    );
    prop_oneof![
        lists.prop_map(|(put, gone)| Msg::Changes { put, gone }),
        any::<u64>().prop_map(|counter| Msg::At { counter }),
        (op(), any::<u64>(), result).prop_map(|(op, counter, result)| Msg::Answer {
            op,
            counter,
            result
        }),
        (any::<u64>(), ops())
            .prop_map(|(counter, accepted)| Msg::RecentAnswer { counter, accepted }),
        ops().prop_map(|ops| Msg::Recent { ops }),
        (op(), change).prop_map(|(op, change)| Msg::Offer { op, change }),
        status.prop_map(Msg::Status),
        (id(), rel_path(), hash(), any::<u32>()).prop_map(|(id, path, hash, piece)| Msg::Get {
            id,
            path,
            hash,
            piece
        }),
        id().prop_map(|id| Msg::NotThere { id }),
        (any::<u64>(), hash()).prop_map(|(counter, digest)| Msg::Audit { counter, digest }),
        (any::<u64>(), any::<Option<bool>>())
            .prop_map(|(counter, same)| Msg::AuditResult { counter, same }),
    ]
}

fn frame() -> impl Strategy<Value = Frame> {
    let port = || {
        let port = (any::<u16>(), any::<bool>());
        port.prop_map(|(n, mine)| {
            if mine {
                Port::mine(n)
            } else {
                Port::mine(n).turned()
            }
        })
    };
    let term = || any::<String>().prop_map(TermId);
    let agreed = prop::option::of((term(), any::<u64>()));
    let hello = (any::<String>(), agreed, ignores()).prop_map(|(folder, agreed, ignores)| Hello {
        folder,
        agreed,
        ignores,
    });
    let welcome = (term(), any::<bool>(), ignores()).prop_map(|(term, trusted, ignores)| Welcome {
        term,
        trusted,
        ignores,
    });
    prop_oneof![
        1 => (port(), hello).prop_map(|(p, h)| Frame::Hello(p, h)),
        1 => (port(), welcome).prop_map(|(p, w)| Frame::Welcome(p, w)),
        1 => (port(), any::<String>()).prop_map(|(p, why)| Frame::Closed(p, why)),
        9 => (port(), msg()).prop_map(|(p, m)| Frame::Folder(p, m)),
    ]
}

fn piece(n: u32, len: usize) -> Frame {
    let bytes = vec![b'p'; len];
    let id = GetId(n);
    let hash = Hash(*blake3::hash(&bytes).as_bytes());
    let msg = Msg::Piece {
        id,
        piece: n,
        hash,
        bytes,
    };
    Frame::Folder(Port::mine(1), msg)
}

fn at(counter: u64) -> Frame {
    Frame::Folder(Port::mine(1), Msg::At { counter })
}

proptest! {
    #[test]
    fn what_is_sent_arrives_whole_and_in_order(frames in prop::collection::vec(frame(), 0..8)) {
        let (got, near, far) = transfer(&frames, |_| {});
        prop_assert_eq!(got, frames);
        prop_assert!(matches!((near, far), (Ended::Finished, Ended::PeerClosed)));
    }

    /// A peer can send anything. The connection ends or waits for more, and
    /// this side is still there.
    #[test]
    fn no_bytes_from_a_peer_break_this_side(
        len in prop_oneof![Just(None), (0..64_u32).prop_map(Some)],
        bytes in prop::collection::vec(any::<u8>(), 0..64),
    ) {
        let mut stream = greeting();
        stream.extend(len.into_iter().flat_map(u32::to_le_bytes));
        stream.extend(bytes);
        let (_, ended) = receive_raw(&stream);
        prop_assert!(
            matches!(ended, Ended::Invalid(_) | Ended::Cut(_) | Ended::PeerClosed),
            "{ended}"
        );
    }
}

/// What a side sends for `frames`, as bytes.
fn on_the_wire(frames: &[Frame]) -> Vec<u8> {
    block_on(0, async {
        let (near, far, _) = link(BUFFER);
        let (out, outgoing) = outbox();
        let (mut read, _write) = far.split();
        let mut bytes = Vec::new();
        let ((), _, read) = tokio::join!(
            send_all(out, frames),
            side(near, outgoing),
            read.read_to_end(&mut bytes)
        );
        read.unwrap();
        bytes
    })
}

fn greeting() -> Vec<u8> {
    on_the_wire(&[])
}

/// What a side makes of `bytes` from a peer that then closes.
fn receive_raw(bytes: &[u8]) -> (Vec<Frame>, Ended) {
    block_on(0, async {
        let (near, far, _) = link(BUFFER);
        let (_out, outgoing) = outbox();
        // The peer reads nothing, and what this side greets it with fits.
        let (_read, mut write) = far.split();
        let peer = async move {
            // It fails once this side has ended the connection.
            let _ = write.write_all(bytes).await;
            let _ = write.shutdown().await;
        };
        tokio::join!(side(near, outgoing), peer).0
    })
}

/// Machines are updated one after the other, so a frame looks the same in every
/// engine that greets with the same version. If this test fails, the greeting
/// needs a new one.
#[test]
fn every_frame_looks_as_it_did_in_this_version() {
    let (op, id, hash) = (OpId(300), GetId(7), Hash([0xab; 32]));
    let ignores = || Ignores {
        patterns: vec!["*.tmp".into()],
        case_sensitive: true,
        normalization_sensitive: false,
    };
    let file = || Kind::File { hash, exec: true };
    let link = || Kind::Symlink { target: "t".into() };
    let entry = |kind, mtime| Entry {
        path: path("a"),
        kind,
        size: 5,
        mtime,
    };
    let after = UNIX_EPOCH + Duration::new(2, 3);
    let before = UNIX_EPOCH - Duration::new(2, 3);
    let answer = |result| Msg::Answer {
        op,
        counter: 9,
        result,
    };
    let offer = |change| Msg::Offer { op, change };
    let msgs = [
        Msg::Changes {
            put: vec![entry(file(), after), entry(link(), before)],
            gone: vec![path("b")],
        },
        Msg::At { counter: 9 },
        answer(Ok(())),
        answer(Err(Refusal::Changed)),
        answer(Err(Refusal::NameTaken {
            existing: path("A"),
        })),
        answer(Err(Refusal::SourceGone)),
        answer(Err(Refusal::NoSpace)),
        answer(Err(Refusal::Failed("no".into()))),
        Msg::RecentAnswer {
            counter: 9,
            accepted: vec![op],
        },
        Msg::Recent { ops: vec![op] },
        offer(Change::Put {
            new: entry(Kind::Folder, after),
            base: None,
            original: Some(path("o")),
        }),
        offer(Change::Delete {
            path: path("a"),
            base: Kind::Folder,
        }),
        offer(Change::RenameCase {
            from: path("a"),
            to: path("A"),
            base: Kind::Folder,
        }),
        Msg::Status(Status::busy(
            Some(7),
            4,
            [Problem {
                path: None,
                what: "no".into(),
            }],
        )),
        Msg::Status(Status::Idle { at: 9 }),
        Msg::Get {
            id,
            path: path("a"),
            hash,
            piece: 1,
        },
        Msg::Piece {
            id,
            piece: 1,
            hash,
            bytes: b"xyz".to_vec(),
        },
        Msg::NotThere { id },
        Msg::Audit {
            counter: 9,
            digest: hash,
        },
        Msg::AuditResult {
            counter: 9,
            same: Some(true),
        },
    ];
    let mut frames = vec![
        Frame::Hello(
            Port::mine(1),
            Hello {
                folder: "f".into(),
                agreed: Some((TermId("t".into()), 9)),
                ignores: ignores(),
            },
        ),
        Frame::Welcome(
            Port::mine(1),
            Welcome {
                term: TermId("t".into()),
                trusted: true,
                ignores: ignores(),
            },
        ),
        Frame::Closed(Port::mine(1), "no".into()),
    ];
    frames.extend(msgs.map(|msg| Frame::Folder(Port::mine(1), msg)));
    let greeting = greeting();
    assert_eq!(greeting, b"attnsync\x00\x01");
    let looks: Vec<String> = frames
        .iter()
        .map(|frame| {
            let bytes = on_the_wire(std::slice::from_ref(frame));
            let hex = bytes[greeting.len()..].iter().map(|b| format!("{b:02x}"));
            hex.collect()
        })
        .collect();
    let looked = [
        "1200000000000101660101740901052a2e746d700100",
        "0f00000001000101740101052a2e746d700100",
        "06000000020001026e6f",
        "390000000300010002016100abababababababababababababababababababababababababababababababab0105000203016102017405010203010162",
        "050000000300010109",
        "0800000003000102ac020900",
        "0900000003000102ac02090100",
        "0b00000003000102ac020901010141",
        "0900000003000102ac02090102",
        "0900000003000102ac02090103",
        "0c00000003000102ac02090104026e6f",
        "08000000030001030901ac02",
        "070000000300010401ac02",
        "1200000003000105ac0200016101050002030001016f",
        "0a00000003000105ac0201016101",
        "0c00000003000105ac02020161014101",
        "0e00000003000106000107040100026e6f01",
        "06000000030001060109",
        "2800000003000107070161abababababababababababababababababababababababababababababababab01",
        "2a000000030001080701abababababababababababababababababababababababababababababababab0378797a",
        "050000000300010907",
        "250000000300010a09abababababababababababababababababababababababababababababababab",
        "070000000300010b090101",
    ];
    assert_eq!(looks, looked);
}

/// A folder can have a problem with each of its files, and one frame has to hold
/// them.
#[test]
fn a_status_names_some_problems_and_counts_all() {
    let problem = |n: usize| Problem {
        path: Some(path(&format!("{n}.md"))),
        what: "cannot read the file".into(),
    };
    let status = Status::busy(None, 3, (0..50_000).map(problem));
    let frame = [Frame::Folder(Port::mine(1), Msg::Status(status.clone()))];
    assert_eq!(transfer(&frame, |_| {}).0, frame);
    let Status::Busy {
        problems,
        problem_count,
        ..
    } = status
    else {
        panic!("{status:?}");
    };
    assert_eq!(problem_count, 50_000);
    let first: Vec<Problem> = (0..problems.len()).map(problem).collect();
    assert!(!problems.is_empty() && problems == first);
}

#[test]
fn a_cut_at_any_byte_leaves_the_frames_before_it() {
    let frames = [at(1), piece(1, 100), at(2), piece(2, 0), at(3)];
    let len = on_the_wire(&frames).len() as u64;
    let mut arrived = Vec::new();
    for bytes in 0..=len {
        let (got, near, far) = transfer(&frames, |conn| conn.cut_after(0, bytes));
        assert_eq!(got, frames[..got.len()], "cut after {bytes} bytes");
        assert!(matches!(far, Ended::Cut(_)), "{far} after {bytes} bytes");
        // At the last byte everything was sent, so only the peer hears of it.
        assert!(
            matches!(near, Ended::Cut(_)) || bytes == len,
            "{near} after {bytes} bytes"
        );
        arrived.push(got.len());
    }
    assert!(
        arrived.contains(&0) && arrived.contains(&(frames.len() - 1)),
        "{arrived:?}"
    );
}

/// Only a stream that ends between two frames was closed on purpose.
#[test]
fn a_stream_that_ends_inside_a_frame_is_a_broken_one() {
    let frames = [at(1), piece(1, 20), at(2)];
    let whole: Vec<usize> = (0..=frames.len())
        .map(|n| on_the_wire(&frames[..n]).len())
        .collect();
    let bytes = on_the_wire(&frames);
    for len in 0..=bytes.len() {
        let (got, ended) = receive_raw(&bytes[..len]);
        let closed = matches!(ended, Ended::PeerClosed);
        assert!(closed || matches!(ended, Ended::Cut(_)), "{ended} at {len}");
        assert_eq!(closed, whole.contains(&len), "{ended} at {len}");
        assert_eq!(
            got.len(),
            whole
                .iter()
                .filter(|w| **w <= len)
                .count()
                .saturating_sub(1)
        );
    }
}

#[test]
fn an_idle_connection_lives_and_a_silent_one_ends_at_the_deadline() {
    block_on(0, async {
        let (near, far, conn) = link(BUFFER);
        let ((_a, a_out), (_b, b_out)) = (outbox(), outbox());
        let start = RealClock.instant();
        let day = Duration::from_secs(24 * 60 * 60);
        let silence = async {
            RealClock.sleep_until(start + day).await;
            conn.silence();
        };
        let (a, b, ()) = tokio::join!(side(near, a_out), side(far, b_out), silence);
        assert!(matches!((a.1, b.1), (Ended::Silent, Ended::Silent)));
        let ended = RealClock.instant() - start - day;
        assert!(
            ended <= TIMING.deadline,
            "noticed {ended:?} after the silence"
        );
        assert!(ended >= TIMING.deadline - TIMING.ping_every, "{ended:?}");
        assert!(a.0.is_empty() && b.0.is_empty(), "a ping is no frame");
    });
}

/// This machine sleeps, and its monotonic clock and its timers stand still
/// meanwhile. The peer was there before, so what it sent then may wait here.
#[test]
fn a_machine_that_slept_gives_up_the_connection() {
    let slept = i64::try_from(TIMING.deadline.as_millis()).unwrap();
    let before = greeting();
    // How long a side lives after its wall clock jumped, and whether something from
    // before the sleep waits for it.
    let lives = |jump: i64, waits: bool| {
        block_on(0, async {
            let clock = SimClock::new(0);
            let (near, far, _) = link(BUFFER);
            let (_out, outgoing) = outbox();
            let (_read, mut write) = far.split();
            let start = clock.instant();
            let wakes = async {
                clock.sleep_until(start + Duration::from_secs(1)).await;
                if waits {
                    write.write_all(&before).await.unwrap();
                }
                clock.jump(jump);
            };
            let ((_, ended), ()) = tokio::join!(side_with(&clock, near, outgoing), wakes);
            assert!(matches!(ended, Ended::Silent), "{ended}");
            clock.instant() - start
        })
    };
    assert_eq!(lives(slept, true), Duration::from_secs(1));
    assert_eq!(lives(slept, false), TIMING.ping_every);
    // Someone set the clock back.
    assert_eq!(lives(-slept, false), TIMING.deadline);
}

/// One frame can take far longer than the deadline on a slow line.
#[test]
fn a_slow_peer_is_not_a_silent_one() {
    let frame = piece(1, 100);
    let bytes = on_the_wire(std::slice::from_ref(&frame));
    let (got, ended) = block_on(0, async {
        let (near, far, _) = link(BUFFER);
        let (_out, outgoing) = outbox();
        let (mut read, mut write) = far.split();
        let peer = async move {
            for byte in bytes {
                RealClock
                    .sleep_until(RealClock.instant() + TIMING.deadline / 2)
                    .await;
                write.write_all(&[byte]).await.unwrap();
            }
        };
        let mut heard = Vec::new();
        let peer_reads = read.read_to_end(&mut heard);
        tokio::join!(side(near, outgoing), peer, peer_reads).0
    });
    assert_eq!(got, [frame]);
    assert!(matches!(ended, Ended::PeerClosed), "{ended}");
}

/// Each side has more to send than the link holds, and neither waits for the
/// other to stop.
#[test]
fn two_sides_that_send_at_once_do_not_block_each_other() {
    let frames: Vec<Frame> = (0..50).map(|n| piece(n, 1_000)).collect();
    block_on(0, async {
        let (near, far, _) = link(BUFFER);
        let ((a, a_out), (b, b_out)) = (outbox(), outbox());
        let all_arrived = CancellationToken::new();
        let left = Cell::new(2 * frames.len());
        let count = |_| {
            left.set(left.get() - 1);
            if left.get() == 0 {
                all_arrived.cancel();
            }
            Ok(())
        };
        let start = RealClock.instant();
        tokio::join!(
            run(
                near,
                &RealClock,
                TIMING,
                Heard::now(&RealClock),
                a_out,
                count,
                &all_arrived
            ),
            run(
                far,
                &RealClock,
                TIMING,
                Heard::now(&RealClock),
                b_out,
                count,
                &all_arrived
            ),
            send_all(a.clone(), &frames),
            send_all(b.clone(), &frames),
        );
        assert_eq!(left.get(), 0);
        assert_eq!(RealClock.instant(), start, "a side waited");
    });
}

#[test]
fn a_frame_waits_for_at_most_one_piece() {
    let got = block_on(0, async {
        let (near, far, conn) = link(BUFFER);
        let ((out, outgoing), (_far_out, far_outgoing)) = (outbox(), outbox());
        let later = |sec| RealClock.sleep_until(RealClock.instant() + Duration::from_secs(sec));
        let pieces_out = out.clone();
        conn.silence();
        let pieces: Vec<Frame> = (0..5).map(|n| piece(n, 1_000)).collect();
        // The first piece is on its way and the others wait, when the frame comes.
        let frame = async {
            later(1).await;
            send_all(out, &[at(1)]).await;
        };
        let resume = async {
            later(2).await;
            conn.resume();
        };
        let sides = async { tokio::join!(side(near, outgoing), side(far, far_outgoing)) };
        let ((_, (got, _)), ..) = tokio::join!(sides, send_all(pieces_out, &pieces), frame, resume);
        got
    });
    let order: Vec<Option<u32>> = got
        .iter()
        .map(|frame| match frame {
            Frame::Folder(_, Msg::Piece { piece, .. }) => Some(*piece),
            _ => None,
        })
        .collect();
    assert_eq!(order, [Some(0), None, Some(1), Some(2), Some(3), Some(4)]);
}

#[test]
fn a_path_that_leaves_the_folder_ends_the_connection() {
    let names = ["aa/b", "a/bb", "aaaa"];
    let bad = ["../b", "a/..", "/etc", "a//b", "a/b/", "a\0bb"];
    for (good, bad) in names.iter().flat_map(|n| bad.iter().map(move |b| (*n, *b))) {
        let msg = Msg::Changes {
            put: vec![],
            gone: vec![path(good)],
        };
        let mut bytes = on_the_wire(&[at(1), Frame::Folder(Port::mine(1), msg), at(2)]);
        let i = bytes
            .windows(4)
            .rposition(|w| w == good.as_bytes())
            .unwrap();
        bytes[i..i + 4].copy_from_slice(bad.as_bytes());
        let (got, ended) = receive_raw(&bytes);
        assert_eq!(got, [at(1)], "{bad:?}");
        assert!(matches!(ended, Ended::Invalid(_)), "{bad:?}: {ended}");
    }
}

#[test]
fn a_frame_that_is_too_long_ends_the_connection_before_it_arrives() {
    let mut bytes = greeting();
    bytes.extend(u32::MAX.to_le_bytes());
    let (got, ended) = receive_raw(&bytes);
    assert!(got.is_empty());
    assert!(matches!(ended, Ended::Invalid(_)), "{ended}");
}

/// A large piece crosses. The side that wants to send a frame that is too long ends the connection itself, and says
/// why. The peer did nothing wrong and is not told that it did.
#[test]
fn a_frame_that_is_too_long_is_not_sent() {
    let large = piece(1, 128 << 10);
    let frames = [large.clone(), piece(2, MAX_FRAME_BYTES)];
    let (got, near, far) = transfer(&frames, |_| {});
    assert!(got == [large]);
    assert!(matches!(near, Ended::Cut(_)), "{near}");
    assert!(matches!(far, Ended::PeerClosed), "{far}");
}

/// Both sides can tell, also the one whose greeting arrives first.
#[test]
fn a_peer_of_another_version_is_told_apart() {
    let mut bytes = on_the_wire(&[at(1)]);
    bytes[greeting().len() - 1] += 1;
    let (got, ended, heard) = block_on(0, async {
        let (near, far, _) = link(BUFFER);
        let (_out, outgoing) = outbox();
        let (mut read, mut write) = far.split();
        write.write_all(&bytes).await.unwrap();
        let mut heard = Vec::new();
        let ((got, ended), _) = tokio::join!(side(near, outgoing), read.read_to_end(&mut heard));
        (got, ended, heard)
    });
    assert!(got.is_empty());
    assert!(matches!(ended, Ended::OtherVersion), "{ended}");
    assert_eq!(heard, greeting());
}

/// The peer says something and closes while this side is still sending.
#[test]
fn what_a_peer_said_before_it_closed_arrives() {
    let last_words: Vec<Frame> = (0..5).map(at).collect();
    let bytes = on_the_wire(&last_words);
    let (got, ended) = block_on(0, async {
        let (near, far, _) = link(1_000);
        let (out, outgoing) = outbox();
        let (read, mut write) = far.split();
        write.write_all(&bytes).await.unwrap();
        write.shutdown().await.unwrap();
        drop((read, write));
        let endless = vec![piece(1, 10_000); 10];
        tokio::join!(side(near, outgoing), send_all(out, &endless)).0
    });
    assert_eq!(got, last_words);
    assert!(matches!(ended, Ended::PeerClosed), "{ended}");

    // The same once this side has nothing more to say.
    let (got, ended) = block_on(0, async {
        let (near, far, _) = link(1_000);
        let (out, outgoing) = outbox();
        drop(out);
        let (mut read, mut write) = far.split();
        let peer = async move {
            read.read_to_end(&mut Vec::new()).await.unwrap();
            write.write_all(&bytes).await.unwrap();
        };
        tokio::join!(side(near, outgoing), peer).0
    });
    assert_eq!(got, last_words);
    assert!(matches!(ended, Ended::Finished), "{ended}");
}

/// Its frames arrive as fast as this side takes them, and this side has
/// something to say too.
#[test]
fn a_peer_that_never_stops_sending_still_hears_from_this_side() {
    let many = 100_000;
    let flood = on_the_wire(&vec![at(0); many]);
    let word = on_the_wire(&[at(1)]);
    let taken = Cell::new(0);
    let taken_before = block_on(0, async {
        let (near, far, _) = link(flood.len());
        let (out, outgoing) = outbox();
        let (mut read, mut write) = far.split();
        write.write_all(&flood).await.unwrap();
        out.send(at(1)).await.unwrap();
        let count = |_| {
            taken.set(taken.get() + 1);
            Ok(())
        };
        let ctx = CancellationToken::new();
        let peer = async {
            let mut heard = vec![0; word.len()];
            read.read_exact(&mut heard).await.unwrap();
            assert_eq!(heard, word);
            ctx.cancel();
            taken.get()
        };
        let near = run(
            near,
            &RealClock,
            TIMING,
            Heard::now(&RealClock),
            outgoing,
            count,
            &ctx,
        );
        tokio::join!(near, peer).1
    });
    assert!(taken_before < many, "heard only after the last frame");
}

#[test]
fn what_the_engine_refuses_ends_the_connection() {
    let ended = block_on(0, async {
        let (near, far, _) = link(BUFFER);
        let ((out, outgoing), (_far_out, far_outgoing)) = (outbox(), outbox());
        let ctx = CancellationToken::new();
        let refuse = |_| Err("an answer to no offer".to_owned());
        let far = run(
            far,
            &RealClock,
            TIMING,
            Heard::now(&RealClock),
            far_outgoing,
            refuse,
            &ctx,
        );
        let frames = [at(1), at(2)];
        tokio::join!(far, side(near, outgoing), send_all(out, &frames)).0
    });
    assert!(matches!(&ended, Ended::Invalid(what) if what == "an answer to no offer"));
}

/// The first list of a Notebook has 50,000 entries. It goes out in parts, so
/// another folder's frame can go between them.
#[test]
fn a_long_list_goes_out_in_parts_and_loses_nothing() {
    // Long names and long targets, so what an entry holds counts too.
    let long = "n".repeat(200);
    let entry = |n: usize| Entry {
        path: path(&format!("{long}/{n}.md")),
        kind: match n % 3 {
            0 => Kind::Folder,
            1 => Kind::File {
                hash: Hash([1; 32]),
                exec: false,
            },
            _ => Kind::Symlink {
                target: long.repeat(10),
            },
        },
        size: 0,
        mtime: UNIX_EPOCH,
    };
    let put: Vec<Entry> = (0..50_000).map(entry).collect();
    let gone: Vec<RelPath> = (0..50_000).map(|n| path(&format!("old/{n}.md"))).collect();
    let (mut got_put, mut got_gone) = (Vec::new(), Vec::new());
    for msg in changes(put.clone(), gone.clone()) {
        let part = [Frame::Folder(Port::mine(1), msg.clone())];
        assert!(transfer(&part, |_| {}).0 == part, "a part does not arrive");
        let bytes = on_the_wire(&part).len();
        assert!(bytes <= 128 << 10, "a part of {bytes} bytes");
        let Msg::Changes { put, gone } = msg else {
            panic!("{msg:?}");
        };
        got_put.extend(put);
        got_gone.extend(gone);
    }
    assert!(got_put == put && got_gone == gone);
    assert_eq!(changes(vec![], vec![]).count(), 0);
}
