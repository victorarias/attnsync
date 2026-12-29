//! One engine, and a test that speaks as the machine on the other end of its connection. So
//! the test decides what arrives when, also what two engines would only rarely do.

use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use attnsync_clock::{Clock, Random};
use attnsync_disk::Disk;
use attnsync_engine::{
    AuditFound, ClosedFolder, Engine, EngineConfig, FolderSpec, FreezeRefused, MoveError,
    RESCAN_EVERY, RoleSpec, SyncState, WaitRefused, Want,
};
use attnsync_kernel::{Hash, Kind, MachineTag, RelPath};
use attnsync_link::{
    Change, Ended, Entry, Frame, Hello, Ignores, Link, Msg, OpId, Port, Problem, Refusal, Status,
    TermId, Welcome,
};
use attnsync_sim::{Fault, FaultKind, Item, MemDisk, SimClock, Storage, StorageConfig, block_on};
use attnsync_store::{Role, Store};
use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream, ReadHalf, WriteHalf};
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

const FOLDER: &str = "notes";
const ROOT: &str = "/notes";
const ENGINE: &str = "engine";
const OTHER: &str = "other";

/// Each side sends it first.
const PREAMBLE_BYTES: usize = 10;

struct Stream(DuplexStream);

impl Link for Stream {
    type Read = ReadHalf<DuplexStream>;
    type Write = WriteHalf<DuplexStream>;

    fn split(self) -> (Self::Read, Self::Write) {
        tokio::io::split(self.0)
    }
}

/// The engine, and the other end of its connection.
struct ByHand {
    engine: Engine<MemDisk, SimClock>,
    role: RoleSpec,
    storage: Storage,
    clock: SimClock,
    stream: DuplexStream,
    tracker: TaskTracker,
    ctx: CancellationToken,
}

impl ByHand {
    /// The stream holds `buffer` bytes that nobody has read.
    async fn new(role: RoleSpec, buffer: usize) -> Self {
        let storage = Storage::new(&StorageConfig::default(), 0);
        let disk = storage.disk();
        for dir in ["/data", "/trash", ROOT, "/notes/.attn"] {
            disk.make_dir(Path::new(dir)).await.expect("a folder");
        }
        let marker = Path::new("/notes/.attn/marker");
        disk.create_new(marker).await.expect("a marker");
        let mut by_hand = Self::start(storage, disk, role).await;
        by_hand.connect(buffer).await;
        by_hand
    }

    /// The engine starts on what `disk` holds, and has opened its folder. Nothing is
    /// connected.
    async fn start(storage: Storage, disk: MemDisk, role: RoleSpec) -> Self {
        let started = Self::begin(storage, disk, role);
        started.has_errors(<[_]>::is_empty).await;
        started
    }

    /// Waits until the folder's errors are as wanted.
    async fn has_errors(&self, wanted: impl Fn(&[Problem]) -> bool) {
        let mut events = self.engine.events();
        loop {
            let status = self.engine.status(FOLDER, OTHER).expect("the folder");
            if status.state != SyncState::Opening
                && wanted(&[status.errors, status.peer_errors].concat())
            {
                return;
            }
            events.changed().await.expect("the engine runs");
        }
    }

    fn begin(storage: Storage, disk: MemDisk, role: RoleSpec) -> Self {
        let (tracker, ctx, clock) = (
            TaskTracker::new(),
            CancellationToken::new(),
            storage.clock(),
        );
        let (cfg, folder) = config(role.clone());
        let engine = Engine::open(&cfg, vec![folder], &disk, clock.clone(), &tracker, &ctx);
        Self {
            engine,
            role,
            storage,
            clock,
            stream: tokio::io::duplex(1).0,
            tracker,
            ctx,
        }
    }

    /// Ends the connection, and starts another.
    async fn connect(&mut self, buffer: usize) {
        self.connect_as(OTHER, buffer).await;
    }

    async fn connect_as(&mut self, peer: &'static str, buffer: usize) {
        let (stream, its_end) = tokio::io::duplex(buffer);
        self.stream = stream;
        let (serving, ctx) = (self.engine.clone(), self.ctx.clone());
        self.tracker
            .spawn(async move { serving.serve(peer, Stream(its_end), &ctx).await });
        // Both sides send the same one.
        let mut preamble = [0; PREAMBLE_BYTES];
        let heard = self.stream.read_exact(&mut preamble).await;
        heard.expect("a preamble");
        let sent = self.stream.write_all(&preamble).await;
        sent.expect("the engine listens");
    }

    /// Sends the frames so that they arrive in one read.
    async fn say(&mut self, frames: &[Frame]) {
        let mut bytes = Vec::new();
        for frame in frames {
            let frame = postcard::to_stdvec(frame).expect("a frame");
            let len = u32::try_from(frame.len()).expect("a short frame");
            bytes.extend(len.to_le_bytes());
            bytes.extend(frame);
        }
        self.stream
            .write_all(&bytes)
            .await
            .expect("the engine listens");
    }

    /// The next frame, or none if the connection has ended.
    async fn hear(&mut self) -> Option<Frame> {
        loop {
            // One of no bytes is a ping.
            let len = self.stream.read_u32_le().await.ok()?;
            if len > 0 {
                let mut bytes = vec![0; len as usize];
                self.stream.read_exact(&mut bytes).await.ok()?;
                return Some(postcard::from_bytes(&bytes).expect("a frame"));
            }
        }
    }

    /// Whether such a frame comes within 10 s of the engine's time.
    async fn hears(&mut self, is_it: impl Fn(&Frame) -> bool) -> bool {
        let clock = self.clock.clone();
        let until = clock.instant() + Duration::from_secs(10);
        let next = async {
            while let Some(frame) = self.hear().await {
                if is_it(&frame) {
                    return true;
                }
            }
            false
        };
        tokio::select! {
            heard = next => heard,
            () = clock.sleep_until(until) => false,
        }
    }

    /// Answers the outpost's hello as a home without files.
    async fn greets(&mut self) {
        self.greets_with(1, Vec::new()).await;
    }

    /// Answers the outpost's hello as a home that has `files`. It took no offer that is
    /// still open.
    async fn greets_with(&mut self, counter: u64, files: Vec<Entry>) {
        let Some(Frame::Hello(port, hello)) = self.hear().await else {
            panic!("an outpost says hello first");
        };
        let port = port.turned();
        let welcome = Welcome {
            term: TermId("term".into()),
            trusted: hello.agreed.is_some(),
            ignores: ignores(),
        };
        let changes = Msg::Changes {
            put: files,
            gone: Vec::new(),
        };
        let recent = Msg::RecentAnswer {
            counter,
            accepted: Vec::new(),
        };
        self.say(&[
            Frame::Welcome(port, welcome),
            Frame::Folder(port, changes),
            Frame::Folder(port, Msg::At { counter }),
            Frame::Folder(port, recent),
        ])
        .await;
    }

    /// The outpost's next offer about `path`, and where the answer goes.
    async fn offers(&mut self, path: &str) -> (Port, OpId, Change) {
        while let Some(frame) = self.hear().await {
            if let Frame::Folder(port, Msg::Offer { op, change }) = frame {
                let (Change::Put {
                    new: Entry { path: p, .. },
                    ..
                }
                | Change::Delete { path: p, .. }
                | Change::RenameCase { from: p, .. }) = &change;
                if p.as_str() == path {
                    return (port.turned(), op, change);
                }
            }
        }
        panic!("the outpost has gone");
    }

    /// What the home has, as it says in its first state.
    async fn first_state(&mut self) -> Vec<Entry> {
        let recent = Msg::Recent { ops: Vec::new() };
        self.say(&[hello(0), Frame::Folder(Port::mine(0), recent)])
            .await;
        let mut has = Vec::new();
        while let Some(frame) = self.hear().await {
            match frame {
                Frame::Folder(_, Msg::Changes { put, .. }) => has.extend(put),
                Frame::Folder(_, Msg::At { .. }) => return has,
                _ => {}
            }
        }
        panic!("the home has gone");
    }

    /// The home's state after it accepted offer `op`.
    async fn accepts(&mut self, op: u64) -> u64 {
        while let Some(frame) = self.hear().await {
            if let Frame::Folder(
                _,
                Msg::Answer {
                    op: o,
                    counter,
                    result,
                },
            ) = frame
                && o == OpId(op)
            {
                assert_eq!(result, Ok(()), "offer {op}");
                return counter;
            }
        }
        panic!("no answer to offer {op}");
    }

    /// Waits for the outpost's next offer. Says where the answer goes.
    async fn is_offered(&mut self) -> (Port, OpId) {
        while let Some(frame) = self.hear().await {
            if let Frame::Folder(port, Msg::Offer { op, .. }) = frame {
                return (port.turned(), op);
            }
        }
        panic!("the outpost has gone");
    }

    fn offer(&self, port: u16, op: u64, path: &str, kind: Kind, size: u64) -> Frame {
        let new = Entry {
            path: RelPath::parse(path).expect("a path"),
            kind,
            size,
            mtime: self.clock.now(),
        };
        let change = Change::Put {
            new,
            base: None,
            original: None,
        };
        Frame::Folder(
            Port::mine(port),
            Msg::Offer {
                op: OpId(op),
                change,
            },
        )
    }

    /// Says nothing for so long, but that it is still there.
    async fn is_quiet_for(&mut self, time: Duration) {
        let until = self.clock.instant() + time;
        while self.clock.instant() < until {
            let ping = self.stream.write_all(&[0; 4]).await;
            ping.expect("the engine listens");
            let next = self.clock.instant() + Duration::from_secs(1);
            self.clock.sleep_until(next).await;
        }
    }

    /// Whether the engine shows people that an audit found a difference, and that it is in
    /// sync. It never shows both.
    fn shows(&self) -> (bool, bool) {
        let status = self.engine.status(FOLDER, OTHER).expect("the folder");
        let mut audits = status.audits.iter();
        (
            audits.any(|a| a.what == AuditFound::Differs),
            status.state == SyncState::InSync,
        )
    }

    /// Asks the outpost whether it has the home's state `counter`.
    async fn asks(&mut self, port: Port, counter: u64, digest: Hash) -> Option<bool> {
        self.say(&[Frame::Folder(port, Msg::Audit { counter, digest })])
            .await;
        while let Some(frame) = self.hear().await {
            assert!(!is_change(&frame), "it repairs something: {frame:?}");
            if let Frame::Folder(_, Msg::AuditResult { counter: c, same }) = frame {
                assert_eq!(c, counter);
                return same;
            }
        }
        panic!("the outpost has gone");
    }

    /// An outpost's hello, and that it has all that the home has. Waits for the audit.
    async fn is_audited(&mut self, port: u16) -> (u64, Hash) {
        self.say(&[
            hello(port),
            Frame::Folder(Port::mine(port), Msg::Recent { ops: Vec::new() }),
        ])
        .await;
        while let Some(frame) = self.hear().await {
            match frame {
                Frame::Folder(_, Msg::At { counter }) => {
                    let idle = Msg::Status(Status::Idle { at: counter });
                    self.say(&[Frame::Folder(Port::mine(port), idle)]).await;
                }
                Frame::Folder(_, Msg::Audit { counter, digest }) => return (counter, digest),
                _ => {}
            }
        }
        panic!("the home has gone");
    }

    async fn stop(self) {
        self.ctx.cancel();
        self.tracker.close();
        self.tracker.wait().await;
    }

    /// The program dies now, and starts again. Meanwhile a person does `act`.
    async fn dies(self, act: impl FnOnce(&Storage)) -> Self {
        // From here on, nothing it writes gets to the disk.
        let (storage, role) = (self.storage.clone(), self.role.clone());
        let disk = storage.restart();
        self.stop().await;
        act(&storage);
        let mut again = Self::start(storage, disk, role).await;
        again.connect(1 << 20).await;
        again
    }
}

fn config(role: RoleSpec) -> (EngineConfig, FolderSpec) {
    // An engine leaves out the lowest bit where SQLite has no room for it.
    let drawn = AtomicU64::new(2);
    let cfg = EngineConfig {
        data_dir: "/data".into(),
        trash_dir: "/trash".into(),
        machine: MachineTag::parse(ENGINE).expect("a machine tag"),
        random: Random::new(move || u128::from(drawn.fetch_add(2, Ordering::Relaxed))),
    };
    let folder = FolderSpec {
        id: FOLDER.into(),
        root: ROOT.into(),
        marker: ".attn/marker".into(),
        ignores: Vec::new(),
        rescan_every: RESCAN_EVERY,
        role,
        go: None,
    };
    (cfg, folder)
}

/// A step on the folder while no engine runs.
async fn at_rest<T>(
    storage: &Storage,
    step: impl AsyncFnOnce(ClosedFolder<'_, MemDisk>) -> T,
) -> T {
    let (cfg, spec) = config(RoleSpec::Home);
    let folder = ClosedFolder {
        cfg: &cfg,
        spec: &spec,
        disk: &storage.disk(),
        tracker: &TaskTracker::new(),
        ctx: &CancellationToken::new(),
    };
    step(folder).await
}

fn ignores() -> Ignores {
    Ignores {
        patterns: Vec::new(),
        case_sensitive: true,
        normalization_sensitive: true,
    }
}

fn hello(port: u16) -> Frame {
    let hello = Hello {
        folder: FOLDER.into(),
        agreed: None,
        ignores: ignores(),
    };
    Frame::Hello(Port::mine(port), hello)
}

fn closed(port: u16) -> Frame {
    Frame::Closed(Port::mine(port), "it opens again".into())
}

fn is_change(frame: &Frame) -> bool {
    let Frame::Folder(_, msg) = frame else {
        return false;
    };
    matches!(
        msg,
        Msg::Changes { .. } | Msg::Offer { .. } | Msg::Get { .. }
    )
}

fn is_welcome(frame: &Frame) -> bool {
    matches!(frame, Frame::Welcome(..))
}

/// One thread that runs the task that was woken last before the others, as each thread of
/// a runtime with several does. So of two tasks that begin at once, the second runs first.
fn newest_first(test: impl Future<Output = ()> + Send + 'static) {
    on_threads(1, test);
}

fn several_threads(test: impl Future<Output = ()> + Send + 'static) {
    on_threads(4, test);
}

#[expect(
    clippy::disallowed_methods,
    reason = "the test needs another order than the simulation's runtime has"
)]
fn on_threads(threads: usize, test: impl Future<Output = ()> + Send + 'static) {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(threads)
        .enable_all()
        .build()
        .expect("a runtime");
    runtime.block_on(async { runtime.spawn(test).await.expect("the test ends") });
}

/// An outpost's folder closes and opens again at once, and the home hears of the new one
/// first: its tasks run on several threads, so it can happen in either order. The old one
/// was waiting for as many pieces as may be on their way. They keep no place, and the home
/// can fetch the next file.
#[test]
fn a_folder_that_opens_again_leaves_no_places_taken() {
    block_on(0, async {
        let mut home = ByHand::new(RoleSpec::Home, 1 << 20).await;
        let asks = |frame: &Frame| matches!(frame, Frame::Folder(_, Msg::Get { .. }));
        home.say(&[hello(0)]).await;
        assert!(home.hears(is_welcome).await);
        let large = |hash| Kind::File { hash, exec: false };
        home.say(&[home.offer(0, 1, "large", large(Hash([7; 32])), 10 << 20)])
            .await;
        while home.hears(asks).await {}
        home.say(&[hello(1), closed(0)]).await;
        assert!(home.hears(is_welcome).await);
        let note = large(Hash(*blake3::hash(b"a note").as_bytes()));
        home.say(&[home.offer(1, 2, "note", note, 6)]).await;
        assert!(home.hears(asks).await, "the home does not ask for the note");
        home.stop().await;
    });
}

/// A file comes faster than the disk takes it, and then the connection breaks. Only a few
/// pieces were waiting for the disk, so only those are sent again.
#[test]
fn a_slow_disk_makes_few_pieces_come_again() {
    const PIECE: usize = 128 << 10;
    const PIECES: u32 = 200;
    block_on(0, async {
        let mut home = ByHand::new(RoleSpec::Home, 1 << 20).await;
        let piece = |n: u32| vec![u8::try_from(n).expect("few pieces"); PIECE];
        let whole: Vec<u8> = (0..PIECES).flat_map(piece).collect();
        let hash = Hash(*blake3::hash(&whole).as_bytes());
        let file = Kind::File { hash, exec: false };
        for sent_before in [150, 0] {
            home.say(&[hello(0)]).await;
            assert!(home.hears(is_welcome).await);
            let size = whole.len() as u64;
            home.say(&[home.offer(0, 1, "large", file.clone(), size)])
                .await;
            let mut sent = 0;
            let mut asked_again = false;
            while let Some(frame) = home.hear().await {
                let Frame::Folder(port, Msg::Get { id, piece: n, .. }) = frame else {
                    continue;
                };
                if sent_before == 0 {
                    let again = 150 - n;
                    assert!(again <= 8, "{again} pieces come again");
                    asked_again = true;
                    break;
                }
                let bytes = piece(n);
                let hash = Hash(*blake3::hash(&bytes).as_bytes());
                let answer = Msg::Piece {
                    id,
                    piece: n,
                    hash,
                    bytes,
                };
                home.say(&[Frame::Folder(port.turned(), answer)]).await;
                sent += 1;
                if sent == sent_before {
                    break;
                }
            }
            assert!(asked_again || sent_before > 0, "the home asks no more");
            home.connect(1 << 20).await;
        }
        home.stop().await;
    });
}

/// The link stood still while a folder at the outpost opened again, so both of its hellos
/// arrive in one read. The home answers the newer one.
#[test]
fn the_newer_of_two_hellos_is_answered() {
    newest_first(async {
        let mut home = ByHand::new(RoleSpec::Home, 1 << 20).await;
        // The order of the home's tasks differs from one round to the next.
        for port in (0..40).step_by(2) {
            home.say(&[hello(port), closed(port), hello(port + 1)])
                .await;
            let answers = |frame: &Frame| matches!(frame, Frame::Welcome(p, _) if p.turned() == Port::mine(port + 1));
            let is_answered = home.hears(answers).await;
            assert!(is_answered, "no answer to hello {}", port + 1);
        }
        home.stop().await;
    });
}

/// A program starts two connections to one peer, and the second one gets to run first. The
/// one that was started last stays.
#[test]
fn the_connection_that_was_started_last_stays() {
    block_on(0, async {
        let home = ByHand::new(RoleSpec::Home, 1 << 20).await;
        let start = || {
            let (own, its_end) = tokio::io::duplex(1 << 20);
            (own, home.engine.serve(OTHER, Stream(its_end), &home.ctx))
        };
        let (_one, older) = start();
        let (mut newers_end, newer) = start();
        let mut newer = home.tracker.spawn(newer);
        let older = home.tracker.spawn(older);
        tokio::select! {
            ended = older => assert!(matches!(ended, Ok(Ended::Cancelled)), "{ended:?}"),
            ended = &mut newer => panic!("the newer one ended: {ended:?}"),
        }
        let mut preamble = [0; PREAMBLE_BYTES];
        let served = newers_end.read_exact(&mut preamble).await;
        served.expect("the engine serves the newer one");
        home.stop().await;
    });
}

/// An outpost has as many offers open as it may, and makes the next one as soon as it hears
/// an answer. The home never takes that for one too many. Before the home counted right, it
/// did so once in 60,000 answers.
#[test]
fn the_next_offer_can_come_as_soon_as_an_answer_is_here() {
    several_threads(async {
        const OPEN: u64 = 64;
        let mut home = ByHand::new(RoleSpec::Home, 1 << 20).await;
        home.say(&[hello(0)]).await;
        assert!(home.hears(is_welcome).await);
        // The home refuses it at once, because there is no such folder.
        let offer = |n| {
            let change = Change::Delete {
                path: RelPath::parse("gone").expect("a path"),
                base: Kind::Folder,
            };
            Frame::Folder(
                Port::mine(0),
                Msg::Offer {
                    op: OpId(n),
                    change,
                },
            )
        };
        let first: Vec<_> = (0..OPEN).map(offer).collect();
        home.say(&first).await;
        for n in OPEN..300_000 {
            let is_answer = |frame: &Frame| matches!(frame, Frame::Folder(_, Msg::Answer { .. }));
            assert!(home.hears(is_answer).await, "no more before offer {n}");
            home.say(&[offer(n)]).await;
        }
        home.stop().await;
    });
}

/// The link stands still, so what an outpost says about itself does not get away. It still
/// takes back that it is in sync as soon as someone edits a file.
#[test]
fn an_outpost_that_cannot_send_takes_back_that_it_is_in_sync() {
    block_on(0, async {
        // The first frame is read, and then nothing more.
        let mut outpost = ByHand::new(RoleSpec::OutpostOf(OTHER.into()), 1).await;
        outpost.greets().await;
        let is_in_sync = |outpost: &ByHand| {
            let status = outpost.engine.status(FOLDER, OTHER).expect("the folder");
            status.state == SyncState::InSync
        };
        let mut events = outpost.engine.events();
        while !is_in_sync(&outpost) {
            events.changed().await.expect("the outpost runs");
        }
        let note = Path::new("/notes/note.md");
        outpost
            .storage
            .user_write(note, b"a note", true)
            .expect("an edit");
        outpost
            .clock
            .sleep_until(outpost.clock.instant() + Duration::from_secs(1))
            .await;
        assert!(!is_in_sync(&outpost), "nobody else has the note");
        outpost.stop().await;
    });
}

/// The home edited the file that an offer replaces. It says no without asking for any of
/// the new content.
#[test]
fn a_refused_offer_is_not_fetched() {
    block_on(0, async {
        let mut home = ByHand::new(RoleSpec::Home, 1 << 20).await;
        home.say(&[hello(0)]).await;
        assert!(home.hears(is_welcome).await);
        let file = |n| Kind::File {
            hash: Hash([n; 32]),
            exec: false,
        };
        let mut offer = home.offer(0, 1, "video", file(1), 1 << 30);
        if let Frame::Folder(
            _,
            Msg::Offer {
                change: Change::Put { base, .. },
                ..
            },
        ) = &mut offer
        {
            *base = Some(file(2));
        }
        home.say(&[offer]).await;
        loop {
            match home.hear().await.expect("the engine listens") {
                Frame::Folder(_, Msg::Get { .. }) => panic!("the home asked for a piece"),
                Frame::Folder(_, Msg::Answer { result, .. }) => {
                    assert_eq!(result, Err(Refusal::Changed));
                    break;
                }
                _ => {}
            }
        }
        home.stop().await;
    });
}

/// A folder that this machine cannot read can hold anything. Whoever waits for a file in it
/// hears that at once, also when no other machine is connected.
#[test]
fn a_wait_says_what_cannot_be_read_here() {
    block_on(0, async {
        let mut home = ByHand::new(RoleSpec::Home, 1 << 20).await;
        home.stream = tokio::io::duplex(1).0;
        let shut = Path::new("/notes/shut");
        home.storage.user_mkdir(shut).expect("a folder");
        home.storage.user_set_mode(shut, 0).expect("a mode");
        let path = RelPath::parse("shut/note.md").expect("a path");
        let want = Want::Hash(Hash([7; 32]));
        let answer = home.engine.wait_path(FOLDER, &path, want, &home.ctx).await;
        let why = WaitRefused::Error("it cannot be read".into());
        assert_eq!(answer, Some(Err(why)));
        home.stop().await;
    });
}

/// The disk of one outpost is full, so it cannot take the note. Another outpost brings the
/// note to the home. Whoever waits there gets it, and hears of the full disk only once
/// nobody can bring anything.
#[test]
fn what_one_outpost_cannot_do_is_no_answer_while_another_works() {
    block_on(0, async {
        let mut home = ByHand::new(RoleSpec::Home, 1 << 20).await;
        let path = RelPath::parse("note.md").expect("a path");
        let status = |status| Frame::Folder(Port::mine(0), Msg::Status(status));
        let full = "the disk is full";
        let problem = Problem {
            path: Some(path.clone()),
            what: full.into(),
        };
        home.say(&[hello(0), status(Status::busy(None, 1, vec![problem]))])
            .await;
        assert!(home.hears(is_welcome).await);
        let _full = std::mem::replace(&mut home.stream, tokio::io::duplex(1).0);
        home.connect_as("another", 1 << 20).await;
        home.say(&[hello(0), status(Status::busy(None, 1, []))])
            .await;
        assert!(home.hears(is_welcome).await);

        let (engine, ctx) = (home.engine.clone(), home.ctx.clone());
        let wait = |hash| {
            let want = Want::Hash(hash);
            let (engine, path, ctx) = (&engine, &path, &ctx);
            async move { engine.wait_path(FOLDER, path, want, ctx).await }
        };
        let hash = Hash(*blake3::hash(b"").as_bytes());
        let offer = home.offer(0, 1, "note.md", Kind::File { hash, exec: false }, 0);
        let comes = async {
            // The one who waits has looked by then.
            let looked = home.clock.instant() + Duration::from_secs(1);
            home.clock.sleep_until(looked).await;
            home.say(&[offer]).await;
            home.accepts(1).await
        };
        let (answer, at) = tokio::join!(wait(hash), comes);
        assert_eq!(answer, Some(Ok(())));

        home.say(&[status(Status::Idle { at })]).await;
        let never = wait(Hash([7; 32])).await;
        assert_eq!(never, Some(Err(WaitRefused::Error(full.into()))));
        home.stop().await;
    });
}

/// A program stops the engine while somebody waits, who gets an answer.
#[test]
fn nobody_waits_for_an_engine_that_has_stopped() {
    block_on(0, async {
        let home = ByHand::new(RoleSpec::Home, 1 << 20).await;
        let path = RelPath::parse("note.md").expect("a path");
        let (engine, theirs) = (home.engine.clone(), CancellationToken::new());
        let want = Want::Hash(Hash([7; 32]));
        let wait = engine.wait_path(FOLDER, &path, want, &theirs);
        let (answer, ()) = tokio::join!(wait, home.stop());
        let why = WaitRefused::Error("the engine has stopped".into());
        assert_eq!(answer, Some(Err(why)));
    });
}

/// A program drops the connection instead of cancelling it, and starts another one. The
/// tasks of the old one end first, or they would take the new one for theirs, and the
/// outpost would look disconnected from then on.
#[test]
fn a_dropped_connection_ends_before_the_next_one_begins() {
    newest_first(async {
        let mut outpost = ByHand::new(RoleSpec::OutpostOf(OTHER.into()), 1 << 20).await;
        let mut events = outpost.engine.events();
        // The order of the tasks differs from one round to the next.
        for round in 0..20 {
            let [(own, first), (next, second)] = [0, 1].map(|_| tokio::io::duplex(1 << 20));
            let (engine, ctx) = (outpost.engine.clone(), outpost.ctx.clone());
            let dropped = CancellationToken::new();
            let is_dropped = dropped.clone();
            outpost.tracker.spawn(async move {
                tokio::select! {
                    _ = engine.serve(OTHER, Stream(first), &ctx) => {}
                    () = is_dropped.cancelled() => {}
                }
                engine.serve(OTHER, Stream(second), &ctx).await;
            });
            for mut stream in [own, next] {
                // As with a socket, what the engine writes wakes nobody here. So its own
                // tasks run in their own order.
                let later = outpost.clock.instant() + Duration::from_millis(50);
                outpost.clock.sleep_until(later).await;
                let mut preamble = [0; PREAMBLE_BYTES];
                stream.read_exact(&mut preamble).await.expect("a preamble");
                stream
                    .write_all(&preamble)
                    .await
                    .expect("the engine listens");
                outpost.stream = stream;
                outpost.greets().await;
                let until = outpost.clock.instant() + Duration::from_secs(10);
                while outpost
                    .engine
                    .status(FOLDER, OTHER)
                    .expect("the folder")
                    .state
                    != SyncState::InSync
                {
                    tokio::select! {
                        news = events.changed() => news.expect("the engine runs"),
                        () = outpost.clock.sleep_until(until) => panic!("round {round}: not in sync"),
                    }
                }
                dropped.cancel();
            }
        }
        outpost.stop().await;
    });
}

/// Someone at an outpost settles a conflict: they put the text of the conflict copy back into
/// the note and leave the copy there. Whoever waits for the note at the home hears of no
/// conflict while the edit is on its way. If it does not come, they do, and also if the copy
/// comes while they wait.
#[test]
fn an_older_conflict_copy_is_no_answer_while_an_edit_is_on_its_way() {
    block_on(0, async {
        let mut home = ByHand::new(RoleSpec::Home, 1 << 20).await;
        let note = Path::new("/notes/note.md");
        home.storage
            .user_write(note, b"the home's", true)
            .expect("an edit");
        home.say(&[hello(0)]).await;
        assert!(home.hears(is_welcome).await);
        let [path, copy] = ["note.md", "note.sync-conflict-other-12345678.md"]
            .map(|p| RelPath::parse(p).expect("a path"));
        let [homes, mine] = [&b"the home's"[..], b""].map(|b| Hash(*blake3::hash(b).as_bytes()));
        let file = |hash| Kind::File { hash, exec: false };
        let (engine, ctx) = (home.engine.clone(), home.ctx.clone());
        let wait = |hash| {
            let (engine, ctx, path) = (engine.clone(), ctx.clone(), path.clone());
            async move {
                let answer = engine
                    .wait_path(FOLDER, &path, Want::Hash(hash), &ctx)
                    .await;
                answer.expect("the folder")
            }
        };
        assert_eq!(wait(homes).await, Ok(()));
        let status = |status| Frame::Folder(Port::mine(0), Msg::Status(status));
        let put = |home: &ByHand, op, path: &str, base, original| {
            let mut frame = home.offer(0, op, path, file(mine), 0);
            if let Frame::Folder(
                _,
                Msg::Offer {
                    change:
                        Change::Put {
                            base: b,
                            original: o,
                            ..
                        },
                    ..
                },
            ) = &mut frame
            {
                (*b, *o) = (base, original);
            }
            frame
        };
        let conflict = Err(WaitRefused::Conflict { copy: copy.clone() });

        // The copy comes while someone waits.
        let the_copy = put(&home, 1, copy.as_str(), None, Some(path.clone()));
        let comes = async {
            // The one who waits has looked by then.
            let looked = home.clock.instant() + Duration::from_secs(1);
            home.clock.sleep_until(looked).await;
            home.say(&[status(Status::busy(None, 1, [])), the_copy])
                .await;
            home.accepts(1).await
        };
        let (answer, at) = tokio::join!(wait(mine), comes);
        assert_eq!(answer, conflict, "the copy came");

        // It is there, and nothing more comes.
        home.say(&[status(Status::Idle { at })]).await;
        assert_eq!(wait(mine).await, conflict, "both are in sync");

        // It is there, and an edit is on its way.
        home.say(&[status(Status::busy(None, 1, []))]).await;
        let mut events = home.engine.events();
        while home.engine.status(FOLDER, OTHER).expect("the folder").state == SyncState::InSync {
            events.changed().await.expect("the engine runs");
        }
        let the_edit = put(&home, 2, "note.md", Some(file(homes)), None);
        let comes = async {
            home.say(&[the_edit]).await;
            home.accepts(2).await
        };
        let (answer, _) = tokio::join!(wait(mine), comes);
        assert_eq!(answer, Ok(()), "the edit came");
        home.stop().await;
    });
}

/// An outpost comes back with its list of what both had. The home may trust it only if it is
/// about this very table and about a time that this table has seen. An older list would let
/// old files replace newer ones.
#[test]
fn the_home_trusts_only_a_list_about_its_own_table() {
    block_on(0, async {
        let mut home = ByHand::new(RoleSpec::Home, 1 << 20).await;
        home.say(&[hello(0)]).await;
        let Some(Frame::Welcome(_, Welcome { term, trusted, .. })) = home.hear().await else {
            panic!("a home answers a hello first");
        };
        assert!(!trusted, "there is no list");
        let lost = TermId("a table that is gone".into());
        for (agreed, is_right) in [
            ((term.clone(), 0), true),
            ((term, 1 << 40), false),
            ((lost, 0), false),
        ] {
            home.connect(1 << 20).await;
            let mut hello = hello(0);
            if let Frame::Hello(_, hello) = &mut hello {
                hello.agreed = Some(agreed.clone());
            }
            home.say(&[hello]).await;
            let Some(Frame::Welcome(_, welcome)) = home.hear().await else {
                panic!("a home answers a hello first");
            };
            assert_eq!(welcome.trusted, is_right, "{agreed:?}");
        }
        home.stop().await;
    });
}

/// The home could not take a note, and the outpost waits longer and longer before it tries
/// again. Then someone edits the note. The new text does not have to wait.
#[test]
fn an_edit_does_not_wait_for_what_failed_before() {
    block_on(0, async {
        let mut outpost = ByHand::new(RoleSpec::OutpostOf(OTHER.into()), 1 << 20).await;
        outpost.greets().await;
        let note = Path::new("/notes/note.md");
        let write = |outpost: &ByHand, text: &[u8]| {
            let written = outpost.storage.user_write(note, text, true);
            written.expect("an edit");
        };
        write(&outpost, b"a note");
        // The next try would come after 32 s.
        for _ in 0..6 {
            let (port, op) = outpost.is_offered().await;
            let result = Err(Refusal::Failed("no".into()));
            let answer = Msg::Answer {
                op,
                counter: 1,
                result,
            };
            outpost.say(&[Frame::Folder(port, answer)]).await;
        }
        let wait = outpost.clock.instant() + Duration::from_secs(1);
        outpost.clock.sleep_until(wait).await;
        write(&outpost, b"another text");
        let is_offer = |frame: &Frame| matches!(frame, Frame::Folder(_, Msg::Offer { .. }));
        assert!(outpost.hears(is_offer).await, "the edit waits");
        outpost.stop().await;
    });
}

/// The program dies just after an offer has left. The home may have accepted it, so the
/// outpost asks about it when it is back. Without that, the next edit would become a
/// conflict copy.
#[test]
fn an_outpost_that_dies_still_knows_what_it_offered() {
    block_on(0, async {
        let mut outpost = ByHand::new(RoleSpec::OutpostOf(OTHER.into()), 1 << 20).await;
        outpost.greets().await;
        let note = Path::new("/notes/note.md");
        let written = outpost.storage.user_write(note, b"a note", true);
        written.expect("an edit");
        let (_, op) = outpost.is_offered().await;
        let mut outpost = outpost.dies(|_| ()).await;
        outpost.greets().await;
        let asks = |frame: &Frame| matches!(frame, Frame::Folder(_, Msg::Recent { ops }) if ops.contains(&op));
        assert!(outpost.hears(asks).await, "it has forgotten {op:?}");
        outpost.stop().await;
    });
}

/// So many new files that a first scan takes much longer than a connection.
fn write_many(storage: &Storage) {
    for n in 0..300 {
        let path = format!("/notes/many/{n}");
        let written = storage.user_write(Path::new(&path), path.as_bytes(), true);
        written.expect("an edit");
    }
}

/// Someone deletes a note on an outpost. Before the home has taken that, the program ends,
/// and the note is put back. The table still says that it is deleted. When the program
/// starts, it first looks at the disk. Otherwise the home would delete the note.
#[test]
fn an_outpost_that_starts_offers_what_is_on_its_disk() {
    block_on(0, async {
        let mut outpost = ByHand::new(RoleSpec::OutpostOf(OTHER.into()), 1 << 20).await;
        outpost.greets().await;
        let note = Path::new("/notes/note.md");
        let written = outpost.storage.user_write(note, b"a note", true);
        written.expect("an edit");
        let (port, op, Change::Put { new, .. }) = outpost.offers("note.md").await else {
            panic!("it offers a new file");
        };
        let changes = Msg::Changes {
            put: vec![new.clone()],
            gone: Vec::new(),
        };
        let answer = Msg::Answer {
            op,
            counter: 2,
            result: Ok(()),
        };
        let accepted = [changes, Msg::At { counter: 2 }, answer];
        let accepted = accepted.map(|msg| Frame::Folder(port, msg));
        outpost.say(&accepted).await;
        outpost.storage.user_remove(note).expect("a delete");
        let (_, _, change) = outpost.offers("note.md").await;
        assert!(matches!(change, Change::Delete { .. }), "{change:?}");

        let back = b"it is back";
        let mut outpost = outpost
            .dies(|storage| {
                write_many(storage);
                storage.user_write(note, back, true).expect("an edit");
            })
            .await;
        outpost.greets_with(2, vec![new]).await;
        let (_, _, change) = outpost.offers("note.md").await;
        let is_right = |new: &Entry| new.size == back.len() as u64;
        assert!(
            matches!(&change, Change::Put { new, .. } if is_right(new)),
            "{change:?}"
        );
        outpost.stop().await;
    });
}

/// The same at the home: one note was edited and a deleted one put back while the program
/// did not run. The first state that an outpost hears has both. Otherwise it would delete
/// the one, and get the old text of the other.
#[test]
fn a_home_that_starts_says_what_is_on_its_disk() {
    block_on(0, async {
        let mut home = ByHand::new(RoleSpec::Home, 1 << 20).await;
        let (edited, deleted) = (Path::new("/notes/a.md"), Path::new("/notes/z.md"));
        for note in [edited, deleted] {
            let written = home.storage.user_write(note, b"a note", true);
            written.expect("an edit");
        }
        home.say(&[hello(0)]).await;
        let has_both = |frame: &Frame| matches!(frame, Frame::Folder(_, Msg::Changes { put, .. }) if put.len() == 2);
        assert!(home.hears(has_both).await);
        home.storage.user_remove(deleted).expect("a delete");
        let has_one = |frame: &Frame| matches!(frame, Frame::Folder(_, Msg::Changes { gone, .. }) if gone.len() == 1);
        assert!(home.hears(has_one).await);

        let text = b"another text";
        let mut home = home
            .dies(|storage| {
                write_many(storage);
                for note in [edited, deleted] {
                    storage.user_write(note, text, true).expect("an edit");
                }
            })
            .await;
        let has = home.first_state().await;
        for name in ["a.md", "z.md"] {
            let entry = has.iter().find(|entry| entry.path.as_str() == name);
            let size = entry.map(|entry| entry.size);
            assert_eq!(size, Some(text.len() as u64), "{name}");
        }
        home.stop().await;
    });
}

/// The table is damaged on the disk, at its start or further in. The engine says so. It does
/// not take the table for an empty one, tells nobody anything, and touches no file. Once
/// someone deletes the table, the folder goes on.
#[test]
fn a_table_that_cannot_be_read_is_an_error_and_not_an_empty_one() {
    let outpost = RoleSpec::OutpostOf(OTHER.into());
    for (role, from) in [
        (RoleSpec::Home, 0),
        (RoleSpec::Home, 4096),
        (outpost.clone(), 0),
        (outpost, 4096),
    ] {
        block_on(0, async {
            let before = ByHand::new(role.clone(), 1 << 20).await;
            let storage = before.storage.clone();
            let note = Path::new("/notes/note.md");
            storage.user_write(note, b"a note", true).expect("an edit");
            before.stop().await;

            let (data, table) = (Path::new("/data"), Path::new("/data/notes.sqlite"));
            let Some(Item::File { mut content, .. }) =
                storage.tree(data, &[]).remove("notes.sqlite")
            else {
                panic!("it has a table");
            };
            content[from..].fill(0x5a);
            let written = storage.user_write(table, &content, false);
            written.expect("damage");
            let files = |storage: &Storage| {
                let notes = storage.tree(Path::new(ROOT), &[".attn"]);
                (storage.tree(data, &[]).remove("notes.sqlite"), notes)
            };
            let damaged = files(&storage);

            let mut after = ByHand::begin(storage.clone(), storage.restart(), role.clone());
            let about_the_table = |e: &Problem| e.what.contains("database");
            after
                .has_errors(|all| all.iter().any(about_the_table))
                .await;
            after.connect(1 << 20).await;
            after.say(&[hello(0)]).await;
            let minute = after.clock.instant() + Duration::from_secs(60);
            let clock = after.clock.clone();
            tokio::select! {
                said = after.hears(is_change) => assert!(!said, "{role:?} says what it has"),
                () = clock.sleep_until(minute) => {}
            }
            assert!(files(&storage) == damaged, "{role:?} changed a file");

            storage.user_remove(table).expect("a delete");
            after.has_errors(<[_]>::is_empty).await;
            after.stop().await;
        });
    }
}

/// A laptop was in sync, slept for ten minutes, and wakes up. Until it has heard from the
/// home again, it does not say that it is in sync.
#[test]
fn an_outpost_that_wakes_up_does_not_say_what_was_true_before() {
    block_on(0, async {
        let mut outpost = ByHand::new(RoleSpec::OutpostOf(OTHER.into()), 1 << 20).await;
        outpost.greets().await;
        let state = |outpost: &ByHand| {
            let status = outpost.engine.status(FOLDER, OTHER);
            status.expect("the folder").state
        };
        let mut events = outpost.engine.events();
        while state(&outpost) != SyncState::InSync {
            events.changed().await.expect("the outpost runs");
        }
        outpost.clock.jump(600_000);
        assert_eq!(state(&outpost), SyncState::Away);
        outpost.stop().await;
    });
}

/// The home says what it has, and this outpost has something else, though it had nothing
/// left to do. Both say so, nothing is repaired, and the next audit that agrees ends it.
#[test]
fn an_outpost_that_has_something_else_says_so() {
    block_on(0, async {
        let mut outpost = ByHand::new(RoleSpec::OutpostOf(OTHER.into()), 1 << 20).await;
        outpost.greets().await;
        let idle =
            |frame: &Frame| matches!(frame, Frame::Folder(_, Msg::Status(Status::Idle { .. })));
        assert!(outpost.hears(idle).await);
        assert_eq!(outpost.shows(), (false, true));
        let nothing = Hash(*blake3::hash(b"").as_bytes());
        let port = Port::mine(0).turned();
        assert_eq!(outpost.asks(port, 1, Hash([7; 32])).await, Some(false));
        assert_eq!(outpost.shows(), (true, false));
        assert_eq!(outpost.asks(port, 1, nothing).await, Some(true));
        assert_eq!(outpost.shows(), (false, true));
        // The home has gone on. What it asked about is not there to compare any more.
        outpost
            .say(&[Frame::Folder(port, Msg::At { counter: 2 })])
            .await;
        assert_eq!(outpost.asks(port, 1, nothing).await, None);
        assert!(outpost.hears(idle).await);
        assert_eq!(outpost.shows(), (false, true));
        // A person saves a note while the question is on its way.
        let note = Path::new("/notes/note.md");
        let written = outpost.storage.user_write(note, b"a note", true);
        written.expect("a person can write");
        let is_offer = |frame: &Frame| matches!(frame, Frame::Folder(_, Msg::Offer { .. }));
        assert!(outpost.hears(is_offer).await);
        let digest = nothing;
        let audit = Msg::Audit { counter: 2, digest };
        outpost.say(&[Frame::Folder(port, audit)]).await;
        let is_result = |frame: &Frame| matches!(frame, Frame::Folder(_, Msg::AuditResult { .. }));
        assert!(
            !outpost.hears(is_result).await,
            "it still has something to do"
        );
        assert_eq!(outpost.shows(), (false, false));
        outpost.stop().await;
    });
}

/// The same on the home. Its error outlives the connection, and it asks every hour.
#[test]
fn a_home_shows_that_an_outpost_has_something_else() {
    block_on(0, async {
        let mut home = ByHand::new(RoleSpec::Home, 1 << 20).await;
        let answer = |port, counter, same| {
            Frame::Folder(Port::mine(port), Msg::AuditResult { counter, same })
        };
        let asks = |frame: &Frame| matches!(frame, Frame::Folder(_, Msg::Audit { .. }));
        let (counter, _) = home.is_audited(0).await;
        assert_eq!(home.shows(), (false, true));
        // The outpost had moved on, and is back where it was. So it can say now.
        home.say(&[answer(0, counter, None)]).await;
        assert!(home.hears(asks).await, "it does not ask again");
        home.say(&[answer(0, counter, Some(false))]).await;
        assert!(!home.hears(is_change).await, "it repairs something");
        assert_eq!(home.shows(), (true, false));
        let frozen = home.engine.freeze(FOLDER, OTHER, &home.ctx).await;
        assert!(matches!(frozen, Some(Err(FreezeRefused::Trouble(_)))));
        home.connect(1 << 20).await;
        let (counter, _) = home.is_audited(1).await;
        assert_eq!(home.shows(), (true, false));
        home.say(&[answer(1, counter, Some(true))]).await;
        assert!(!home.hears(asks).await, "it asks again at once");
        assert_eq!(home.shows(), (false, true));
        home.is_quiet_for(Duration::from_secs(60 * 60)).await;
        assert!(home.hears(asks).await, "it does not ask again");
        home.stop().await;
    });
}

/// What the home asks an outpost to compare: one hash over all that has to be the same. An
/// outpost of another version computes it too, so it is part of what two machines say.
#[test]
fn an_audit_covers_everything_that_syncs() {
    block_on(0, async {
        let mut home = ByHand::new(RoleSpec::Home, 1 << 20).await;
        let at = |rel: &str| Path::new(ROOT).join(rel);
        let person = home.storage.clone();
        person
            .user_write(&at("d/note.md"), b"a note", true)
            .unwrap();
        person.user_write(&at("run.sh"), b"a script", true).unwrap();
        person.user_set_mode(&at("run.sh"), 0o755).unwrap();
        person
            .user_symlink(Path::new("d/note.md"), &at("today"))
            .unwrap();
        let wait = home.clock.instant() + Duration::from_secs(1);
        home.clock.sleep_until(wait).await;

        let mut expected = blake3::Hasher::new();
        expected.update(b"d\0\x02");
        expected.update(b"d/note.md\0\x01\x00");
        expected.update(blake3::hash(b"a note").as_bytes());
        expected.update(b"run.sh\0\x01\x01");
        expected.update(blake3::hash(b"a script").as_bytes());
        expected.update(b"today\0\x03d/note.md\0");
        let (_, digest) = home.is_audited(0).await;
        assert_eq!(digest, Hash(*expected.finalize().as_bytes()));
        home.stop().await;
    });
}

/// A folder that opens and fails again and again begins a new term each time at the home,
/// and an outpost forgets old terms. So the engine waits longer each time, up to a minute.
/// Once the folder has held for a minute, a failure is a new one.
#[test]
fn a_folder_that_fails_soon_after_it_opens_waits_longer_each_time() {
    block_on(1, async {
        let home = ByHand::new(RoleSpec::Home, 1 << 16).await;
        let fails_for = async |n: usize| {
            home.storage.arm(Fault {
                after: 0,
                kind: FaultKind::Fail,
                under: Some("/data".into()),
            });
            let file = Path::new(ROOT).join(format!("{n}.md"));
            home.storage.user_write(&file, b"new", false).unwrap();
            home.has_errors(|errors| !errors.is_empty()).await;
            let failed = home.clock.instant();
            home.has_errors(<[_]>::is_empty).await;
            (home.clock.instant() - failed).as_secs()
        };
        let mut waits = Vec::new();
        for n in 0..8 {
            waits.push(fails_for(n).await);
        }
        assert_eq!(waits, [1, 2, 4, 8, 16, 32, 60, 60]);

        for (n, held_for, wait) in [(8, 59, 60), (9, 60, 1)] {
            let until = home.clock.instant() + Duration::from_secs(held_for);
            home.clock.sleep_until(until).await;
            assert_eq!(fails_for(n).await, wait, "after {held_for} s");
        }
        home.stop().await;
    });
}

/// The table of a home is no use to an outpost, nor the other way round. The engine says
/// so, and changes nothing: a person may have started it with the wrong settings.
#[test]
fn a_table_of_another_role_is_an_error() {
    let outpost = RoleSpec::OutpostOf(OTHER.into());
    for (was, is) in [(RoleSpec::Home, outpost.clone()), (outpost, RoleSpec::Home)] {
        block_on(0, async {
            let before = ByHand::new(was.clone(), 1 << 20).await;
            let storage = before.storage.clone();
            before.stop().await;
            let table = || storage.tree(Path::new("/data"), &[]);
            let held = table();

            let after = ByHand::begin(storage.clone(), storage.restart(), is.clone());
            let about_the_role = |e: &Problem| e.what.contains("table is the one of");
            after.has_errors(|all| all.iter().any(about_the_role)).await;
            after.stop().await;
            assert!(table() == held, "{was:?} as {is:?} changed the table");

            let again = ByHand::start(storage.clone(), storage.restart(), was.clone()).await;
            again.stop().await;
        });
    }
}

impl ByHand {
    /// The other end tells the home how it is doing.
    async fn reports(&mut self, status: Status) {
        self.say(&[Frame::Folder(Port::mine(0), Msg::Status(status))])
            .await;
    }
}

/// The home keeps its role until the next one says that it has everything. Then it ends the
/// role and serves nobody. If a wait can end nothing, it says so at once.
#[test]
fn a_home_freezes_once_the_next_one_has_everything() {
    let busy = |problems: Vec<Problem>| Status::Busy {
        has: None,
        left: 1,
        problem_count: problems.len() as u64,
        problems,
    };
    block_on(0, async {
        let mut home = ByHand::new(RoleSpec::Home, 1 << 20).await;
        let note = Path::new("/notes/a.md");
        let written = home.storage.user_write(note, b"a note", true);
        written.expect("an edit");
        home.say(&[hello(0)]).await;
        let mut counter = 0;
        while counter == 0 {
            if let Some(Frame::Folder(_, Msg::At { counter: at })) = home.hear().await {
                counter = at;
            }
        }
        let freeze = |home: &ByHand| {
            let (engine, ctx) = (home.engine.clone(), CancellationToken::new());
            let asked = ctx.clone();
            let asked = async move { engine.freeze(FOLDER, OTHER, &asked).await };
            let asked = home.tracker.spawn(asked);
            let answer = async move { asked.await.expect("it runs").expect("the folder") };
            (ctx, answer)
        };

        home.reports(busy(Vec::new())).await;
        let (ctx, answer) = freeze(&home);
        home.is_quiet_for(Duration::from_secs(10)).await;
        ctx.cancel();
        assert_eq!(answer.await, Err(FreezeRefused::Cancelled));

        let full = Problem {
            path: None,
            what: "the disk is full".into(),
        };
        home.reports(busy(vec![full.clone()])).await;
        let is_told = |home: &ByHand| {
            let status = home.engine.status(FOLDER, OTHER).expect("the folder");
            status.peer_errors.contains(&full)
        };
        let mut events = home.engine.events();
        while !is_told(&home) {
            events.changed().await.expect("the home runs");
        }
        let (_ctx, answer) = freeze(&home);
        assert_eq!(
            answer.await,
            Err(FreezeRefused::Trouble(vec![full.clone()]))
        );

        home.reports(busy(Vec::new())).await;
        while is_told(&home) {
            events.changed().await.expect("the home runs");
        }
        let (_ctx, answer) = freeze(&home);
        home.reports(Status::Idle { at: counter }).await;
        let frozen = answer.await.expect("it has everything");
        assert!(home.hears(|frame| matches!(frame, Frame::Closed(..))).await);
        // Whoever lost the answer and asks again does not hear that the home goes on.
        let (ctx, answer) = freeze(&home);
        ctx.cancel();
        assert!(matches!(answer.await, Err(FreezeRefused::Unknown(_))));
        let storage = home.storage.clone();
        home.stop().await;
        let again = at_rest(&storage, async |folder| folder.frozen().await).await;
        assert_eq!(again.expect("the table"), Some(frozen));

        let outpost = ByHand::new(RoleSpec::OutpostOf(OTHER.into()), 1 << 20).await;
        let (_ctx, answer) = freeze(&outpost);
        assert!(matches!(answer.await, Err(FreezeRefused::Trouble(_))));
        outpost.stop().await;
    });
}

/// The home's copy of a large file that a program writes to, more often than once a second.
async fn keeps_writing(storage: Storage, clock: SimClock) {
    let mut byte = 0_u8;
    loop {
        byte = byte.wrapping_add(1);
        let log = Path::new("/notes/log");
        let written = storage.user_write(log, &vec![byte; 17 << 20], false);
        written.expect("a write");
        clock
            .sleep_until(clock.instant() + Duration::from_millis(800))
            .await;
    }
}

/// The folder waits up to a minute before it reads such a file, but not if somebody moves
/// the home.
#[test]
fn a_home_freezes_while_a_large_file_is_written() {
    block_on(0, async {
        let mut home = ByHand::new(RoleSpec::Home, 1 << 20).await;
        home.say(&[hello(0)]).await;
        let (engine, clock) = (home.engine.clone(), home.clock.clone());
        let writes = keeps_writing(home.storage.clone(), clock.clone());
        let freezes = async {
            clock
                .sleep_until(clock.instant() + Duration::from_secs(3))
                .await;
            let frozen = engine
                .freeze(FOLDER, OTHER, &CancellationToken::new())
                .await;
            assert!(matches!(frozen, Some(Ok(_))));
        };
        // The outpost says that it has everything as soon as it hears of it.
        let has_everything = async {
            while let Some(frame) = home.hear().await {
                if let Frame::Folder(_, Msg::At { counter }) = frame {
                    home.reports(Status::Idle { at: counter }).await;
                }
            }
            std::future::pending::<()>().await;
        };
        tokio::select! {
            () = writes => {}
            () = has_everything => {}
            () = freezes => {}
            () = clock.sleep_until(clock.instant() + Duration::from_secs(8)) => {
                panic!("it waits for the file");
            }
        }
        home.stop().await;
    });
}

/// An outpost has changed a large file that a program at the home writes to. The home refuses
/// that at once and not when the file rests, and takes the outpost's note as at any time.
#[test]
fn a_change_to_a_large_file_that_is_written_is_refused_at_once() {
    block_on(0, async {
        let mut home = ByHand::new(RoleSpec::Home, 1 << 20).await;
        let first = vec![0; 17 << 20];
        let written = home
            .storage
            .user_write(Path::new("/notes/log"), &first, false);
        written.expect("a write");
        let time = home.clock.clone();
        let pause = |ms| {
            let clock = time.clone();
            async move {
                clock
                    .sleep_until(clock.instant() + Duration::from_millis(ms))
                    .await
            }
        };
        pause(5_000).await;
        let ours = b"written at the outpost";
        let kind = |content: &[u8]| Kind::File {
            hash: Hash(*blake3::hash(content).as_bytes()),
            exec: false,
        };
        home.say(&[hello(0)]).await;
        assert!(home.hears(is_welcome).await);
        let writes = keeps_writing(home.storage.clone(), home.clock.clone());
        let offers = async {
            pause(3_000).await;
            let size = ours.len() as u64;
            let mut change = home.offer(0, 1, "log", kind(ours), size);
            if let Frame::Folder(
                _,
                Msg::Offer {
                    change: Change::Put { base, .. },
                    ..
                },
            ) = &mut change
            {
                *base = Some(kind(&first));
            }
            let note = home.offer(0, 2, "note.md", kind(ours), size);
            home.say(&[change, note]).await;
            let offered = home.clock.instant();
            let mut answers = std::collections::BTreeMap::new();
            while answers.len() < 2 {
                match home.hear().await.expect("the engine listens") {
                    Frame::Folder(port, Msg::Get { id, piece, .. }) => {
                        let piece = Msg::Piece {
                            id,
                            piece,
                            hash: Hash(*blake3::hash(ours).as_bytes()),
                            bytes: ours.to_vec(),
                        };
                        home.say(&[Frame::Folder(port.turned(), piece)]).await;
                    }
                    Frame::Folder(_, Msg::Answer { op, result, .. }) => {
                        answers.insert(op.0, (result, home.clock.instant() - offered));
                    }
                    _ => {}
                }
            }
            let (refused, after) = &answers[&1];
            assert_eq!(*refused, Err(Refusal::Changed));
            assert!(*after < Duration::from_secs(3), "refused after {after:?}");
            let (taken, after) = &answers[&2];
            assert_eq!(*taken, Ok(()));
            assert!(*after < Duration::from_secs(1), "taken after {after:?}");
        };
        tokio::select! {
            () = writes => {}
            () = offers => {}
        }
        home.stop().await;
    });
}

/// Each write of a freeze in turn is the last one before the machine goes down, or fails.
/// Whoever asked cannot know whether the role has ended, and the table says it.
#[test]
fn after_a_failed_freeze_the_table_says_whether_it_froze() {
    let crash = FaultKind::CrashAfter {
        lose_unsynced: false,
    };
    for (kind, expected) in [(crash, [true, true]), (FaultKind::Fail, [true, false])] {
        // Whether some freeze did not happen, and whether some did.
        let mut seen = [false; 2];
        for after in 0.. {
            let Some(has_frozen) = block_on(0, freeze_with_fault(after, kind)) else {
                break;
            };
            seen[usize::from(has_frozen)] = true;
        }
        assert_eq!(seen, expected, "{kind:?}");
    }
}

/// Whether the home has frozen although the answer was an error. None if there was no error.
async fn freeze_with_fault(after: u64, kind: FaultKind) -> Option<bool> {
    let mut home = ByHand::new(RoleSpec::Home, 1 << 20).await;
    home.say(&[hello(0)]).await;
    home.reports(Status::Idle { at: 0 }).await;
    let under = Some("/data".into());
    home.storage.arm(Fault { after, kind, under });
    let a_while = home.clock.instant() + Duration::from_secs(10);
    let asked = tokio::select! {
        asked = home.engine.freeze(FOLDER, OTHER, &home.ctx) => asked,
        // A machine that is down answers nothing.
        () = home.clock.sleep_until(a_while) => None,
    };
    home.storage.disarm();
    let storage = home.storage.clone();
    home.stop().await;
    let is_down = storage.death().is_some();
    if is_down {
        storage.restart();
    }
    let frozen = at_rest(&storage, async |folder| folder.frozen().await).await;
    let frozen = frozen.expect("the table");
    match asked {
        Some(Ok(asked)) if !is_down => {
            assert_eq!(frozen, Some(asked));
            return None;
        }
        Some(Err(FreezeRefused::Unknown(_))) => {}
        asked => assert!(is_down, "{asked:?}"),
    }
    if frozen.is_some() {
        let resumed = at_rest(&storage, async |folder| folder.resume_home().await).await;
        resumed.expect("no other machine has taken over");
    }
    let home = ByHand::start(storage.clone(), storage.disk(), RoleSpec::Home).await;
    home.has_errors(<[_]>::is_empty).await;
    home.stop().await;
    Some(frozen.is_some())
}

/// As soon as the old home has met the next one, what it holds is no longer what the others
/// agreed on with it. It cannot go on as the home, and nobody can be told that it froze.
#[test]
fn an_old_home_that_has_met_the_next_one_does_not_go_on() {
    block_on(0, async {
        let mut home = ByHand::new(RoleSpec::Home, 1 << 20).await;
        home.say(&[hello(0)]).await;
        home.reports(Status::Idle { at: 0 }).await;
        let frozen = home.engine.freeze(FOLDER, OTHER, &home.ctx).await;
        frozen.expect("the folder").expect("it has everything");
        let storage = home.storage.clone();
        home.stop().await;

        let role = RoleSpec::OutpostOf(OTHER.into());
        let mut outpost = ByHand::start(storage.clone(), storage.disk(), role).await;
        outpost.connect(1 << 20).await;
        outpost.greets().await;
        let idle =
            |frame: &Frame| matches!(frame, Frame::Folder(_, Msg::Status(Status::Idle { .. })));
        assert!(outpost.hears(idle).await);
        outpost.stop().await;

        let gone_on = at_rest(&storage, async |folder| folder.resume_home().await).await;
        assert!(matches!(gone_on, Err(MoveError::Refused(_))), "{gone_on:?}");
        let frozen = at_rest(&storage, async |folder| folder.frozen().await).await;
        assert_eq!(frozen.expect("the table"), None);
    });
}

/// A home dies in the middle of a change that an outpost had offered, and the move that made
/// it the home is taken back. What it had begun is no reason to refuse that, and as an
/// outpost it opens its folder and ends it.
#[test]
fn a_home_that_died_in_a_change_can_give_the_home_back() {
    let mut open = 0;
    for after in 0..40 {
        block_on(after, async {
            let mut home = ByHand::new(RoleSpec::Home, 1 << 20).await;
            let note = Path::new("/notes/a.md");
            let written = home.storage.user_write(note, b"a note", true);
            written.expect("an edit");
            home.say(&[hello(0)]).await;
            let note = loop {
                let frame = home.hear().await.expect("the home runs");
                if let Frame::Folder(_, Msg::Changes { put, .. }) = frame
                    && let Some(note) = put.into_iter().next()
                {
                    break note;
                }
            };
            let change = Change::Delete {
                path: note.path,
                base: note.kind,
            };
            home.storage.arm(Fault {
                after,
                kind: FaultKind::CrashAfter {
                    lose_unsynced: false,
                },
                under: None,
            });
            let op = OpId(2);
            home.say(&[Frame::Folder(Port::mine(0), Msg::Offer { op, change })])
                .await;
            let is_answer = |frame: &Frame| matches!(frame, Frame::Folder(_, Msg::Answer { .. }));
            home.hears(is_answer).await;
            let storage = home.storage.clone();
            if storage.death().is_none() {
                // It took fewer writes.
                home.stop().await;
                return;
            }
            let disk = storage.restart();
            home.stop().await;

            let (table, backend) = (Path::new("/data/notes.sqlite"), disk.db_backend());
            let store = Store::open(table, backend, Role::Home, CancellationToken::new());
            let store = store.await.expect("the table");
            open += store.list_intents().await.expect("the table").len();
            store.close().await.expect("the table");

            let given = at_rest(&storage, async |folder| folder.give_back().await).await;
            given.unwrap_or_else(|e| panic!("after {after} writes: {e}"));
            let role = RoleSpec::OutpostOf(OTHER.into());
            let outpost = ByHand::start(storage.clone(), disk, role).await;
            outpost.stop().await;
        });
    }
    // Otherwise this showed nothing.
    assert!(open > 0);
}

/// The next home leaves a name out, so it never had that file. It is not among what the two
/// agreed on. If the next home syncs the name later, the old home offers the file, and does not
/// take its own for one that the home has deleted.
#[test]
fn what_the_next_home_left_out_is_not_deleted_later() {
    block_on(0, async {
        let mut home = ByHand::new(RoleSpec::Home, 1 << 20).await;
        let draft = Path::new("/notes/draft");
        let written = home.storage.user_write(draft, b"only here", true);
        written.expect("an edit");
        let next = Hello {
            folder: FOLDER.into(),
            agreed: None,
            ignores: Ignores {
                patterns: vec!["draft".into()],
                ..ignores()
            },
        };
        home.say(&[Frame::Hello(Port::mine(0), next)]).await;
        let at = loop {
            match home.hear().await.expect("the home runs") {
                Frame::Folder(_, Msg::At { counter }) if counter > 0 => break counter,
                _ => {}
            }
        };
        home.reports(Status::Idle { at }).await;
        let frozen = home.engine.freeze(FOLDER, OTHER, &home.ctx).await;
        frozen.expect("the folder").expect("it has everything");
        let storage = home.storage.clone();
        home.stop().await;

        let role = RoleSpec::OutpostOf(OTHER.into());
        let mut outpost = ByHand::start(storage.clone(), storage.disk(), role).await;
        outpost.connect(1 << 20).await;
        outpost.greets_with(at, Vec::new()).await;
        let (_, _, change) = outpost.offers("draft").await;
        assert!(
            matches!(change, Change::Put { base: None, .. }),
            "{change:?}"
        );
        outpost.stop().await;
    });
}

/// A machine that has lost its table, or all of its tables, has no role to give up.
#[test]
fn a_machine_without_a_table_has_no_role() {
    block_on(0, async {
        let storage = Storage::new(&StorageConfig::default(), 0);
        for has_place_for_one in [false, true] {
            if has_place_for_one {
                let data = storage.disk();
                data.make_dir(Path::new("/data")).await.expect("a folder");
            }
            let frozen = at_rest(&storage, async |folder| folder.frozen().await).await;
            assert_eq!(frozen.expect("no table"), None);
            let back = at_rest(&storage, async |folder| folder.give_back().await).await;
            back.expect("no role");
            let on = at_rest(&storage, async |folder| folder.resume_home().await).await;
            on.expect("no role");
        }
    });
}
