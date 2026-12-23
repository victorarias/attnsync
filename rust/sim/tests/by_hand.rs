//! One engine, and a test that speaks as the machine on the other end of its connection. So
//! the test decides what arrives when, also what two engines would only rarely do.

use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use attnsync_clock::{Clock, Random};
use attnsync_disk::Disk;
use attnsync_engine::{Engine, EngineConfig, FolderSpec, RoleSpec, SyncState};
use attnsync_kernel::{Hash, Kind, MachineTag, RelPath};
use attnsync_link::{
    Change, Ended, Entry, Frame, Hello, Ignores, Link, Msg, OpId, Port, TermId, Welcome,
};
use attnsync_sim::{MemDisk, SimClock, Storage, StorageConfig, block_on};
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
        let (tracker, ctx, clock) = (
            TaskTracker::new(),
            CancellationToken::new(),
            storage.clock(),
        );
        let drawn = AtomicU64::new(1);
        let cfg = EngineConfig {
            data_dir: "/data".into(),
            trash_dir: "/trash".into(),
            machine: MachineTag::parse(ENGINE).expect("a machine tag"),
            random: Random::new(move || u128::from(drawn.fetch_add(1, Ordering::Relaxed))),
        };
        let folder = FolderSpec {
            id: FOLDER.into(),
            root: ROOT.into(),
            marker: ".attn/marker".into(),
            ignores: Vec::new(),
            role,
        };
        let engine = Engine::open(&cfg, vec![folder], &disk, clock.clone(), &tracker, &ctx);
        let mut events = engine.events();
        while !engine
            .status(FOLDER, OTHER)
            .expect("the folder")
            .errors
            .is_empty()
        {
            events.changed().await.expect("the engine runs");
        }
        let mut by_hand = Self {
            engine,
            storage,
            clock,
            stream: tokio::io::duplex(1).0,
            tracker,
            ctx,
        };
        by_hand.connect(buffer).await;
        by_hand
    }

    /// Ends the connection, and starts another.
    async fn connect(&mut self, buffer: usize) {
        let (stream, its_end) = tokio::io::duplex(buffer);
        self.stream = stream;
        let (serving, ctx) = (self.engine.clone(), self.ctx.clone());
        self.tracker
            .spawn(async move { serving.serve(OTHER, Stream(its_end), &ctx).await });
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

    async fn stop(self) {
        self.ctx.cancel();
        self.tracker.close();
        self.tracker.wait().await;
    }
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
            while let Some(frame) = home.hear().await {
                let Frame::Folder(port, Msg::Get { id, piece: n, .. }) = frame else {
                    continue;
                };
                if sent_before == 0 {
                    let again = 150 - n;
                    assert!(again <= 8, "{again} pieces come again");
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
        let (_other, newer) = start();
        let mut newer = home.tracker.spawn(newer);
        let older = home.tracker.spawn(older);
        tokio::select! {
            ended = older => assert!(matches!(ended, Ok(Ended::Cancelled)), "{ended:?}"),
            ended = &mut newer => panic!("the newer one ended: {ended:?}"),
        }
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
        let Some(Frame::Hello(port, _)) = outpost.hear().await else {
            panic!("an outpost says hello first");
        };
        let port = port.turned();
        let welcome = Welcome {
            term: TermId("term".into()),
            trusted: false,
            ignores: ignores(),
        };
        let recent = Msg::RecentAnswer {
            counter: 1,
            accepted: Vec::new(),
        };
        outpost
            .say(&[
                Frame::Welcome(port, welcome),
                Frame::Folder(port, Msg::At { counter: 1 }),
                Frame::Folder(port, recent),
            ])
            .await;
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
