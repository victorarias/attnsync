//! Two engines on real disks, each in a process of its own. The test is the wire between
//! them: it counts what each side sends, holds it back, or cuts it.
#![expect(
    clippy::disallowed_methods,
    clippy::disallowed_types,
    reason = "the test is the people and the wire around two real programs"
)]

mod apart;

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::Shutdown;
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::time::Duration;

use serde_json::{Value, json};
use tempfile::TempDir;

const HOME: usize = 0;
const OUTPOST: usize = 1;
const SIDES: [&str; 2] = ["home", "outpost"];

/// Two folders that the machines share over one stream.
const NOTES: &str = "notes";
const MEDIA: &str = "media";

const MB: usize = 1_000_000;

/// How the engine cuts a file, see `PIECE_BYTES`.
const PIECE: u64 = 128 << 10;

/// Far past the slowest test, so that one that hangs says where.
const TRIPWIRE: Duration = Duration::from_secs(120);

/// What can be on its way when the wire stops: the 8 pieces that a machine has asked for,
/// and what the sockets on both sides of the test hold.
const ON_THE_WAY: u64 = 16 * PIECE;

/// What one side sends, on its way through the test.
#[derive(Default)]
struct Gate {
    flow: Mutex<Flow>,
    moved: Condvar,
}

struct Flow {
    passed: u64,
    until: u64,
    ended: bool,
    /// Bytes to look for, and how much had passed when they came.
    mark: Vec<u8>,
    marked_at: Option<u64>,
}

impl Default for Flow {
    fn default() -> Self {
        Self {
            passed: 0,
            until: u64::MAX,
            ended: false,
            mark: Vec::new(),
            marked_at: None,
        }
    }
}

impl Flow {
    fn look_in(&mut self, bytes: &mut Vec<u8>) {
        let len = self.mark.len();
        if len > 0 && self.marked_at.is_none() && bytes.windows(len).any(|w| w == self.mark) {
            self.marked_at = Some(self.passed);
        }
        bytes.drain(..bytes.len().saturating_sub(len));
    }
}

impl Gate {
    fn lock(&self) -> MutexGuard<'_, Flow> {
        self.flow.lock().unwrap()
    }

    fn change(&self, change: impl FnOnce(&mut Flow)) {
        change(&mut self.lock());
        self.moved.notify_all();
    }

    /// Nothing more passes.
    fn hold(&self) {
        self.change(|flow| flow.until = flow.passed);
    }

    fn open(&self) {
        self.change(|flow| flow.until = u64::MAX);
    }

    fn passed(&self) -> u64 {
        self.lock().passed
    }

    /// Waits until all has passed that may pass.
    fn wait_held(&self) {
        let held = |flow: &mut Flow| flow.passed < flow.until;
        drop(self.moved.wait_while(self.lock(), held).unwrap());
    }

    fn look_for(&self, bytes: &[u8]) {
        self.change(|flow| {
            flow.mark = bytes.to_vec();
            flow.marked_at = None;
        });
    }

    /// Waits until they come, and returns how much had passed before them.
    fn wait_seen(&self) -> u64 {
        let not_seen = |flow: &mut Flow| flow.marked_at.is_none();
        let waited = self
            .moved
            .wait_timeout_while(self.lock(), TRIPWIRE, not_seen);
        let (flow, _) = waited.unwrap();
        flow.marked_at.expect("what was looked for has come")
    }

    fn carry(&self, mut from: UnixStream, mut to: UnixStream) {
        let mut buf = [0; 64 << 10];
        // The end of what came before, because the mark can come in two reads.
        let mut before = Vec::new();
        while let Ok(read @ 1..) = from.read(&mut buf) {
            let mut left = &buf[..read];
            before.extend_from_slice(left);
            self.change(|flow| flow.look_in(&mut before));
            while !left.is_empty() {
                let is_held = |flow: &mut Flow| flow.passed == flow.until && !flow.ended;
                let mut flow = self.moved.wait_while(self.lock(), is_held).unwrap();
                if flow.ended {
                    return;
                }
                let room = usize::try_from(flow.until - flow.passed).unwrap_or(usize::MAX);
                let (now, later) = left.split_at(room.min(left.len()));
                // Counted first: the engine can act on them before this thread goes on,
                // and then `hold` would let too few through.
                flow.passed += now.len() as u64;
                drop(flow);
                self.moved.notify_all();
                if to.write_all(now).is_err() {
                    return;
                }
                left = later;
            }
        }
        let _ = to.shutdown(Shutdown::Write);
    }
}

/// One connection. `gates[side]` carries what that side sends.
struct Wire {
    gates: [Arc<Gate>; 2],
    ends: [UnixStream; 2],
}

impl Wire {
    fn cut(&self) {
        for gate in &self.gates {
            gate.change(|flow| flow.ended = true);
        }
        for end in &self.ends {
            let _ = end.shutdown(Shutdown::Both);
        }
    }
}

struct Machine {
    child: Child,
    stdin: ChildStdin,
}

struct Pair {
    machines: [Machine; 2],
    tell: Sender<(usize, Value)>,
    lines: Receiver<(usize, Value)>,
    replies: BTreeMap<i64, Value>,
    last_id: i64,
    /// How often an engine said that something is new.
    news: u64,
    dir: TempDir,
}

impl Drop for Pair {
    fn drop(&mut self) {
        for machine in &mut self.machines {
            // This is the child that this test started.
            let _ = machine.child.kill();
            let _ = machine.child.wait();
        }
    }
}

fn start(side: usize, dir: &Path, lines: Sender<(usize, Value)>) -> Machine {
    let own = dir.join(SIDES[side]);
    for path in ["index", "trash"] {
        std::fs::create_dir_all(own.join(path)).unwrap();
    }
    for folder in [NOTES, MEDIA] {
        std::fs::create_dir_all(own.join(folder).join(".attn")).unwrap();
        std::fs::write(own.join(folder).join(".attn/notebook-sync"), "").unwrap();
    }
    let config = json!({
        "index_dir": own.join("index"),
        "trash_dir": own.join("trash"),
        "device_id": SIDES[side],
        "peer_device_id": SIDES[1 - side],
        "role": SIDES[side],
        "folder_id": NOTES,
        "folder_path": own.join(NOTES),
        "more_folders": [{"folder_id": MEDIA, "folder_path": own.join(MEDIA)}],
    });
    std::fs::write(own.join("config.json"), config.to_string()).unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_attnsync-peer"))
        .arg(own.join("config.json"))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let stdout = BufReader::new(child.stdout.take().unwrap());
    std::thread::spawn(move || {
        for line in stdout.lines().map_while(Result::ok) {
            let line = serde_json::from_str(&line).unwrap();
            if lines.send((side, line)).is_err() {
                return;
            }
        }
    });
    Machine {
        stdin: child.stdin.take().unwrap(),
        child,
    }
}

impl Pair {
    /// Two machines that are not connected. `prepare` gets the folder of a side.
    fn new(prepare: impl FnOnce(&dyn Fn(usize, &str) -> PathBuf)) -> Self {
        let dir = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
        for side in SIDES {
            for folder in [NOTES, MEDIA] {
                std::fs::create_dir_all(dir.path().join(side).join(folder)).unwrap();
            }
        }
        prepare(&|side, folder| dir.path().join(SIDES[side]).join(folder));
        let (tell, lines) = mpsc::channel();
        let machines = [HOME, OUTPOST].map(|side| start(side, dir.path(), tell.clone()));
        Self {
            machines,
            tell,
            lines,
            replies: BTreeMap::new(),
            last_id: 0,
            news: 0,
            dir,
        }
    }

    /// Both programs end by themselves.
    fn stop(&mut self) {
        for side in [HOME, OUTPOST] {
            self.done(side, json!({"cmd": "shutdown"}));
            assert!(self.machines[side].child.wait().unwrap().success());
        }
    }

    /// After [`Self::stop`]. Returns once both have looked at all of their folders.
    fn start_again(&mut self) {
        for side in [HOME, OUTPOST] {
            self.machines[side] = start(side, self.dir.path(), self.tell.clone());
        }
        for side in [HOME, OUTPOST] {
            for folder in [NOTES, MEDIA] {
                self.wait_state(side, folder, "away");
            }
        }
    }

    /// Two machines that are connected and in sync.
    fn in_sync(prepare: impl FnOnce(&dyn Fn(usize, &str) -> PathBuf)) -> (Self, Wire) {
        let mut pair = Self::new(prepare);
        let wire = pair.connect(u64::MAX);
        pair.wait_in_sync();
        (pair, wire)
    }

    fn path(&self, side: usize, folder: &str, path: &str) -> PathBuf {
        self.dir.path().join(SIDES[side]).join(folder).join(path)
    }

    fn ask(&mut self, side: usize, mut command: Value) -> i64 {
        self.last_id += 1;
        command["id"] = self.last_id.into();
        writeln!(self.machines[side].stdin, "{command}").unwrap();
        self.last_id
    }

    fn hear(&mut self) {
        let line = self.lines.recv_timeout(TRIPWIRE);
        let (side, line) = line.expect("both programs run, and one has news");
        match line["kind"].as_str() {
            Some("reply") => {
                self.replies.insert(line["id"].as_i64().unwrap(), line);
            }
            Some("event") => self.news += 1,
            Some("ready" | "conn_ended") => {}
            _ => panic!("{} says {line}", SIDES[side]),
        }
    }

    fn reply(&mut self, id: i64) -> Value {
        loop {
            if let Some(reply) = self.replies.remove(&id) {
                return reply;
            }
            self.hear();
        }
    }

    fn done(&mut self, side: usize, command: Value) -> Value {
        let id = self.ask(side, command);
        let reply = self.reply(id);
        assert_eq!(reply["error"], Value::Null, "{}: {reply}", SIDES[side]);
        reply
    }

    /// Connects the two. The home can send `home_until` bytes before the wire stops.
    fn connect(&mut self, home_until: u64) -> Wire {
        // Not below the target folder: the name of a socket is short.
        let sockets = tempfile::tempdir().unwrap();
        let ends = [HOME, OUTPOST].map(|side| {
            let socket = sockets.path().join(SIDES[side]);
            let listener = UnixListener::bind(&socket).unwrap();
            // The program serves one stream at a time, and may still end the last one.
            self.done(side, json!({"cmd": "disconnect"}));
            self.done(side, json!({"cmd": "connect", "socket": socket}));
            listener.accept().unwrap().0
        });
        let gates = [HOME, OUTPOST].map(|_| Arc::new(Gate::default()));
        gates[HOME].change(|flow| flow.until = home_until);
        for side in [HOME, OUTPOST] {
            let gate = gates[side].clone();
            let [from, to] = [side, 1 - side].map(|side| ends[side].try_clone().unwrap());
            std::thread::spawn(move || gate.carry(from, to));
        }
        Wire { gates, ends }
    }

    /// Waits until the home says that all is in sync, in both folders.
    fn wait_in_sync(&mut self) {
        self.wait_until(|pair| [NOTES, MEDIA].iter().all(|f| pair.state(HOME, f) == "idle"));
    }

    fn wait_state(&mut self, side: usize, folder: &str, state: &str) {
        self.wait_until(|pair| pair.state(side, folder) == state);
    }

    fn state(&mut self, side: usize, folder: &str) -> Value {
        let mut now = self.done(side, json!({"cmd": "snapshot", "folder": folder}));
        now["snapshot"]["state"].take()
    }

    fn wait_until(&mut self, is_so: impl Fn(&mut Self) -> bool) {
        loop {
            let news = self.news;
            if is_so(self) {
                return;
            }
            while self.news == news {
                self.hear();
            }
        }
    }

    /// Asks a side to say when `path` has `content` there, or nothing.
    fn ask_for(&mut self, side: usize, folder: &str, path: &str, content: Option<&[u8]>) -> i64 {
        let hash = content.map(|content| blake3::hash(content).to_hex().to_string());
        let wait = json!({"cmd": "wait_path", "folder": folder, "path": path, "hash": hash});
        self.ask(side, wait)
    }

    fn wait_for(&mut self, side: usize, folder: &str, path: &str, content: Option<&[u8]>) {
        let id = self.ask_for(side, folder, path, content);
        let reply = self.reply(id);
        assert_eq!(reply["error"], Value::Null, "{}: {reply}", SIDES[side]);
        let there = std::fs::read(self.path(side, folder, path)).ok();
        assert!(
            there.as_deref() == content,
            "{} has another {path}",
            SIDES[side]
        );
    }

    /// Someone changes a file there, and that machine's engine has seen it.
    fn change(&mut self, side: usize, folder: &str, path: &str, content: Option<&[u8]>) {
        let abs = self.path(side, folder, path);
        match content {
            Some(content) => std::fs::write(abs, content).unwrap(),
            None => std::fs::remove_file(abs).unwrap(),
        }
        self.wait_for(side, folder, path, content);
    }

    /// What people see in a folder.
    fn files(&self, side: usize, folder: &str) -> Vec<String> {
        let dir = std::fs::read_dir(self.path(side, folder, "")).unwrap();
        let names = dir.map(|entry| entry.unwrap().file_name().into_string().unwrap());
        let mut names: Vec<String> = names.filter(|name| name != ".attn").collect();
        names.sort();
        names
    }
}

/// Bytes that no other call makes, and nothing makes smaller.
fn bytes(what: &str, len: usize) -> Vec<u8> {
    let mut bytes = vec![0; len];
    blake3::Hasher::new_derive_key(what)
        .finalize_xof()
        .fill(&mut bytes);
    bytes
}

/// The home accepted a note, and the answer got lost. What someone does with the note at
/// the home next is no conflict. The note is empty, so the home asks for no piece of it,
/// and nothing that it sends has to pass.
#[test]
fn a_lost_answer_makes_no_conflict() {
    for then in [Some(&b"edited at the home"[..]), None] {
        let (mut pair, wire) = Pair::in_sync(|_| {});
        wire.gates[HOME].hold();
        pair.change(OUTPOST, NOTES, "note.md", Some(b""));
        pair.wait_for(HOME, NOTES, "note.md", Some(b""));
        wire.cut();
        pair.change(HOME, NOTES, "note.md", then);
        let _wire = pair.connect(u64::MAX);
        pair.wait_for(OUTPOST, NOTES, "note.md", then);
        pair.wait_in_sync();
        let left: &[&str] = if then.is_some() { &["note.md"] } else { &[] };
        for side in [HOME, OUTPOST] {
            assert_eq!(
                pair.files(side, NOTES),
                left,
                "{}, then {then:?}",
                SIDES[side]
            );
            assert_eq!(
                pair.done(side, json!({"cmd": "conflicts"}))["conflicts"],
                json!([])
            );
        }
    }
}

#[test]
fn a_large_file_goes_on_where_the_connection_broke() {
    let video = bytes("video", 500 * MB);
    let mut pair =
        Pair::new(|folder| std::fs::write(folder(HOME, MEDIA).join("video"), &video).unwrap());
    let first = pair.connect(200 * MB as u64);
    first.gates[HOME].wait_held();
    first.cut();
    let second = pair.connect(u64::MAX);
    pair.wait_for(OUTPOST, MEDIA, "video", Some(&video));
    let sent = first.gates[HOME].passed() + second.gates[HOME].passed();
    let again = sent - video.len() as u64;
    println!("{again} bytes came again");
    assert!(
        again < ON_THE_WAY,
        "sent {again} bytes more than the file has"
    );
}

#[test]
fn a_file_that_changes_on_the_way_is_given_up_at_once() {
    let video = bytes("video", 500 * MB);
    let mut pair =
        Pair::new(|folder| std::fs::write(folder(HOME, MEDIA).join("video"), &video).unwrap());
    let half = 200 * MB as u64;
    let wire = pair.connect(half);
    wire.gates[HOME].wait_held();
    pair.change(HOME, MEDIA, "video", Some(b"a short one now"));
    wire.gates[HOME].open();
    pair.wait_for(OUTPOST, MEDIA, "video", Some(b"a short one now"));
    let after = wire.gates[HOME].passed() - half;
    assert!(after < ON_THE_WAY, "sent {after} bytes after the change");
}

/// Both sides edit a file at once. The outpost offers its version of a file that the home
/// no longer has. The file goes once, for the conflict copy after that. The first offer of the
/// copy can end early, because its table still has the times from before the new name.
#[test]
fn a_refused_offer_sends_no_bytes() {
    let mine = bytes("mine", 50 * MB);
    let (mut pair, wire) = Pair::in_sync(|folder| {
        std::fs::write(folder(HOME, MEDIA).join("photo"), "the first one").unwrap();
    });
    for gate in &wire.gates {
        gate.hold();
    }
    let before = wire.gates[OUTPOST].passed();
    pair.change(HOME, MEDIA, "photo", Some(b"edited at the home"));
    pair.change(OUTPOST, MEDIA, "photo", Some(&mine));
    let refused = pair.ask_for(HOME, MEDIA, "photo", Some(&mine));
    wire.gates[OUTPOST].open();
    wire.gates[HOME].open();

    let refused = pair.reply(refused);
    let copy = refused["conflict"].as_str().expect("a conflict").to_owned();
    pair.wait_in_sync();
    for side in [HOME, OUTPOST] {
        pair.wait_for(side, MEDIA, "photo", Some(b"edited at the home"));
        pair.wait_for(side, MEDIA, &copy, Some(&mine));
        let copies = pair.done(side, json!({"cmd": "conflicts", "folder": MEDIA}));
        assert_eq!(
            copies["conflicts"],
            json!([{"path": copy, "original": "photo"}])
        );
    }
    let more = wire.gates[OUTPOST].passed() - before - mine.len() as u64;
    assert!(
        more < ON_THE_WAY,
        "sent {more} bytes more than the copy has"
    );
}

/// More large files than may be under way at once go one way, and a note goes the same way,
/// in their folder or in another one. It waits for the pieces that are on their way
/// already, and for no more. When it is on the disk there depends on that disk too.
///
/// The other side's questions wait until the note is offered, so none of the large files can
/// end before that. A disk can take as long as it likes to note the offer.
///
/// In 36 passes, with a sync that took up to 200 ms longer, at most 16 pieces went before the
/// note. With 1,000 pieces on the way, or no places kept for notes, it was more than 1,000.
#[test]
fn a_note_passes_large_files() {
    let note = &bytes("a note", 100)[..];
    for (from, folder) in [
        (HOME, NOTES),
        (OUTPOST, NOTES),
        (HOME, MEDIA),
        (OUTPOST, MEDIA),
    ] {
        let (mut pair, wire) = Pair::in_sync(|_| {});
        let gate = &wire.gates[from];
        let questions = &wire.gates[1 - from];
        gate.change(|flow| flow.until = flow.passed + 50 * MB as u64);
        for n in 0..12 {
            let size = if n == 0 { 500 * MB } else { 20 * MB };
            let file = bytes(&format!("video {n}"), size);
            std::fs::write(pair.path(from, MEDIA, &format!("video {n}")), file).unwrap();
        }
        gate.wait_held();
        questions.hold();
        gate.look_for(b"note.md");
        pair.change(from, folder, "note.md", Some(note));

        gate.open();
        let offered = gate.wait_seen();
        gate.look_for(note);
        questions.open();
        pair.wait_for(1 - from, folder, "note.md", Some(note));

        let pieces = (gate.wait_seen() - offered) / PIECE;
        println!(
            "{pieces} pieces before the note in {folder} from the {}",
            SIDES[from]
        );
        assert!(pieces < 250, "{pieces} pieces before the note");
    }
}

#[test]
fn a_moved_file_is_not_sent_again() {
    let video = bytes("video", 50 * MB);
    for by in [HOME, OUTPOST] {
        let (mut pair, wire) = Pair::in_sync(|folder| {
            std::fs::write(folder(by, MEDIA).join("video"), &video).unwrap();
        });
        let before = wire.gates[by].passed();
        let [old, new] = ["video", "a better name"].map(|name| pair.path(by, MEDIA, name));
        std::fs::rename(old, new).unwrap();
        pair.wait_for(1 - by, MEDIA, "a better name", Some(&video));
        pair.wait_for(1 - by, MEDIA, "video", None);
        let sent = wire.gates[by].passed() - before;
        assert!(
            sent < PIECE,
            "moved on the {}: sent {sent} bytes",
            SIDES[by]
        );
    }
}

/// The threads of a program that has two folders and nothing to do.
#[cfg(target_os = "linux")]
#[test]
fn a_machine_at_rest_has_few_threads() {
    let (pair, _wire) = Pair::in_sync(|folder| {
        for i in 0..100 {
            std::fs::write(folder(HOME, NOTES).join(format!("{i}.md")), "a note").unwrap();
        }
    });
    for (side, machine) in SIDES.iter().zip(&pair.machines) {
        let threads = std::fs::read_dir(format!("/proc/{}/task", machine.child.id())).unwrap();
        let mut own: Vec<String> = threads
            .map(|thread| std::fs::read_to_string(thread.unwrap().path().join("comm")).unwrap())
            .collect();
        own.sort();
        // Linux cuts a name after 15 bytes. Each folder has one for its table and a watcher.
        let expected = [
            "attnsync-disk-0\n",
            "attnsync-disk-1\n",
            "attnsync-peer\n",
            "attnsync-stdin\n",
            "attnsync-store\n",
            "attnsync-store\n",
            "notify-rs inoti\n",
            "notify-rs inoti\n",
            "tokio-rt-worker\n",
            "tokio-rt-worker\n",
        ];
        assert_eq!(own, expected, "{side}");
    }
}

/// A machine that is not connected still knows its own files.
#[test]
fn someone_can_wait_without_a_connection() {
    let mut pair = Pair::new(|_| {});
    for side in [HOME, OUTPOST] {
        pair.change(side, NOTES, "note.md", Some(b"a note"));
        pair.change(side, NOTES, "note.md", None);
    }
    let _wire = pair.connect(u64::MAX);
    pair.wait_in_sync();
}

#[test]
fn someone_can_wait_for_a_path() {
    let (mut pair, _wire) = Pair::in_sync(|folder| {
        std::fs::create_dir(folder(HOME, NOTES).join("drafts")).unwrap();
    });
    // Before there is anything.
    let arrives = pair.ask_for(HOME, NOTES, "note.md", Some(b"a note"));
    pair.change(OUTPOST, NOTES, "note.md", Some(b"a note"));
    assert_eq!(pair.reply(arrives)["error"], Value::Null);
    // It is so already.
    pair.wait_for(HOME, NOTES, "note.md", Some(b"a note"));
    let goes = pair.ask_for(HOME, NOTES, "note.md", None);
    pair.change(OUTPOST, NOTES, "note.md", None);
    assert_eq!(pair.reply(goes)["error"], Value::Null);
    pair.wait_for(HOME, NOTES, "note.md", None);

    // The home refuses it: a file that does not sync is in the folder.
    let draft = pair.path(HOME, NOTES, "drafts/.note.tmp.1");
    std::fs::write(&draft, "a draft").unwrap();
    std::fs::remove_dir(pair.path(OUTPOST, NOTES, "drafts")).unwrap();
    let refused = pair.ask_for(HOME, NOTES, "drafts", None);
    let refused = pair.reply(refused);
    let why = refused["error"].as_str().expect("a reason");
    assert!(why.contains("do not sync"), "{refused}");
    std::fs::remove_file(draft).unwrap();
    pair.wait_in_sync();
    pair.wait_for(HOME, NOTES, "drafts", None);
}

/// A file `a` and a file `a/b` cannot both have their names there.
#[test]
fn the_trash_takes_a_file_and_then_a_folder_of_its_name() {
    let (mut pair, _wire) = Pair::in_sync(|_| {});
    pair.change(HOME, NOTES, "a", Some(b"file"));
    pair.wait_for(OUTPOST, NOTES, "a", Some(b"file"));
    pair.change(HOME, NOTES, "a", None);
    std::fs::create_dir(pair.path(HOME, NOTES, "a")).unwrap();
    for text in ["in the folder", "new"] {
        pair.change(HOME, NOTES, "a/b", Some(text.as_bytes()));
        pair.wait_for(OUTPOST, NOTES, "a/b", Some(text.as_bytes()));
    }
    pair.wait_in_sync();
    let mut left = vec![pair.dir.path().join("outpost/trash")];
    let mut texts = Vec::new();
    while let Some(path) = left.pop() {
        if path.is_dir() {
            left.extend(
                std::fs::read_dir(path)
                    .unwrap()
                    .map(|entry| entry.unwrap().path()),
            );
        } else {
            texts.push(std::fs::read_to_string(path).unwrap());
        }
    }
    texts.sort();
    assert_eq!(texts, ["file", "in the folder"]);
}
