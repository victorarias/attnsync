//! Two peer programs of one engine, the Go one or this one, that sync one folder over a
//! stream which the test can cut. `lib/attnsync/INTEROP.md` has the commands.

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::Shutdown;
use std::os::fd::OwnedFd;
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, OnceLock};
use std::thread::JoinHandle;
use std::time::{Duration, Instant, SystemTime};

use serde_json::{Value, json};

use crate::people::read_part;

pub const HOME: usize = 0;
pub const OUTPOST: usize = 1;
pub const SIDES: [&str; 2] = ["home", "outpost"];

/// The Go engine takes only ids of this form. The last characters of each part are check
/// digits. This engine takes any text.
const DEVICES: [&str; 2] = [
    "NGAAAEC-XXTYCIM-AER4622-HLWYULP-XBHHGP2-TLYP7OV-EWDQC6Z-U7R24AV",
    "MDVD6B5-GNHEA4P-T6M2KC7-A5FFDLF-Q2L5USD-3E3XUM3-3MKSR6X-RTFE4A4",
];

/// How long the engines may have no news while somebody waits for some, and how long two of
/// them may take in all to come to rest. It decides nothing: a run in which it goes off has
/// failed. The longest that a pair took to rest was 43 s, for 58 small cases on a disk that
/// others kept busy.
pub const TRIPWIRE: Duration = Duration::from_secs(600);

/// After how long without news the test looks at what the programs do. That is after the
/// first ping of a quiet connection and before its deadline, so the connection still stands.
/// In 33 runs on macOS no pair had no news for so long.
const LOOK_AFTER: Duration = Duration::from_secs(30);

/// How long the test waits at a time. If one wait takes much longer, the machine stood still.
const WAKE: Duration = Duration::from_secs(1);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Engine {
    Go,
    Attnsync,
}

/// Built once for each run of the tests. Without Go they fail.
fn go_peer() -> &'static Path {
    static BUILT: OnceLock<PathBuf> = OnceLock::new();
    BUILT.get_or_init(|| {
        let program = Path::new(env!("CARGO_TARGET_TMPDIR")).join("go-attnsync-peer");
        let built = Command::new("go")
            .args(["build", "-o"])
            .arg(&program)
            .arg("./cmd/attnsync-peer")
            .current_dir(concat!(env!("CARGO_MANIFEST_DIR"), "/../.."))
            .status()
            .expect("the differential test compares with the Go engine, so it needs Go");
        assert!(built.success(), "the Go peer does not build");
        program
    })
}

struct Machine {
    child: Child,
    stdin: ChildStdin,
    /// Ends when the program has.
    reader: JoinHandle<()>,
}

pub struct Pair {
    engine: Engine,
    dir: PathBuf,
    machines: Vec<Machine>,
    tell: Sender<(usize, Value)>,
    lines: Receiver<(usize, Value)>,
    replies: BTreeMap<i64, Value>,
    last_id: i64,
    /// How often an engine said that something is new.
    news: u64,
    /// See [`TRIPWIRE`].
    tripwire: Duration,
    /// The settings of the outpost for what Go left behind, if this pair comes after it.
    go_index: Option<Value>,
    /// How many bytes went over the streams of [`Self::connect`], both ways.
    carried: Arc<AtomicU64>,
    /// Nobody has asked for the end of the stream.
    is_connected: bool,
    began: (Instant, SystemTime),
    // For whoever reads why a run failed.
    ended: Vec<String>,
    snapshots: [Option<String>; 2],
    /// The longest that one wait of [`WAKE`] took, and when it was over.
    longest_wait: (Duration, String),
}

/// What a program has used since it started.
#[derive(Clone, Copy, Debug)]
pub struct Cost {
    pub cpu: Duration,
    pub memory_kib: u64,
    pub peak_memory_kib: u64,
    pub threads: u64,
    /// How often one of its threads went to wait for something.
    pub waits: u64,
}

impl Drop for Pair {
    fn drop(&mut self) {
        for machine in &mut self.machines {
            // These are the children that this test started.
            let _ = machine.child.kill();
            let _ = machine.child.wait();
        }
    }
}

fn is_done(snapshot: &Value) -> bool {
    let nothing = |field: &str| snapshot[field] == 0;
    snapshot["scan_complete"] == true
        && snapshot["state"] == "idle"
        && snapshot["error"].is_null()
        && snapshot["errors"] == json!([])
        && nothing("need_files")
        && nothing("need_items")
        && nothing("need_deletes")
}

impl Pair {
    /// Two machines with the folders `dir/home/notes` and `dir/outpost/notes`, which are empty
    /// if nobody has made them. They are connected.
    pub fn new(engine: Engine, dir: PathBuf) -> Self {
        let mut pair = Self::prepare(engine, dir, TRIPWIRE, None);
        pair.start();
        pair
    }

    /// Like [`Self::new`], but nothing runs before [`Self::start`] or
    /// [`Self::connect_all_seen`].
    pub fn prepare(
        engine: Engine,
        dir: PathBuf,
        tripwire: Duration,
        go_index: Option<Value>,
    ) -> Self {
        if engine == Engine::Go {
            // Now, and not while somebody measures the time.
            go_peer();
        }
        let (tell, lines) = mpsc::channel();
        let pair = Self {
            engine,
            dir,
            machines: Vec::new(),
            tell,
            lines,
            replies: BTreeMap::new(),
            last_id: 0,
            news: 0,
            tripwire,
            go_index,
            carried: Arc::default(),
            is_connected: false,
            began: (Instant::now(), SystemTime::now()),
            ended: Vec::new(),
            snapshots: [None, None],
            longest_wait: (Duration::ZERO, String::new()),
        };
        for side in SIDES {
            let own = pair.dir.join(side);
            for path in ["index", "trash", "notes/.attn"] {
                std::fs::create_dir_all(own.join(path)).unwrap();
            }
            let marker = own.join("notes/.attn/notebook-sync");
            if !marker.exists() {
                std::fs::write(marker, "").unwrap();
            }
        }
        pair
    }

    pub fn engine(&self) -> Engine {
        self.engine
    }

    pub fn carried(&self) -> u64 {
        self.carried.load(Ordering::Relaxed)
    }

    /// Only on Linux.
    pub fn cost(&self, side: usize) -> Cost {
        let process = format!("/proc/{}", self.machines[side].child.id());
        let read = |path: String| std::fs::read_to_string(path).unwrap();
        let field = |status: &str, name: &str| -> u64 {
            let line = status.lines().find_map(|line| line.strip_prefix(name));
            let line = line.unwrap().trim_start_matches(':');
            line.split_whitespace().next().unwrap().parse().unwrap()
        };
        let stat = read(format!("{process}/stat"));
        // After the name of the program, which may have spaces in it.
        let stat: Vec<&str> = stat
            .rsplit_once(')')
            .unwrap()
            .1
            .split_whitespace()
            .collect();
        let ticks: u64 = stat[11..13].iter().map(|n| n.parse::<u64>().unwrap()).sum();
        let status = read(format!("{process}/status"));
        let threads = std::fs::read_dir(format!("{process}/task")).unwrap();
        // A thread can end while this looks.
        let waits = threads.filter_map(|thread| {
            let status = std::fs::read_to_string(thread.ok()?.path().join("status")).ok()?;
            Some(field(&status, "voluntary_ctxt_switches"))
        });
        Cost {
            // Linux counts it in hundredths of a second for every program.
            cpu: Duration::from_millis(ticks * 10),
            memory_kib: field(&status, "VmRSS"),
            peak_memory_kib: field(&status, "VmHWM"),
            threads: field(&status, "Threads"),
            waits: waits.sum(),
        }
    }

    pub fn root(&self, side: usize) -> PathBuf {
        self.dir.join(SIDES[side]).join("notes")
    }

    /// The Go engine cannot put a file `a/b` into a trash that has a file `a`, and tries for
    /// ever. So a person empties it now and then. This engine has to do without.
    pub fn empty_trash_of_go(&self) {
        if self.engine != Engine::Go {
            return;
        }
        for side in [HOME, OUTPOST] {
            let trash = self.trash(side);
            std::fs::remove_dir_all(&trash).unwrap();
            std::fs::create_dir(trash).unwrap();
        }
    }

    pub fn trash(&self, side: usize) -> PathBuf {
        self.dir.join(SIDES[side]).join("trash")
    }

    pub fn start(&mut self) {
        let (home, outpost) = UnixStream::pair().unwrap();
        self.is_connected = true;
        for (side, stream) in [home, outpost].into_iter().enumerate() {
            let machine = self.start_one(side, stream);
            self.machines.push(machine);
        }
    }

    fn start_one(&self, side: usize, stream: UnixStream) -> Machine {
        let own = self.dir.join(SIDES[side]);
        let mut config = json!({
            "index_dir": own.join("index"),
            "trash_dir": own.join("trash"),
            "device_id": DEVICES[side],
            "peer_device_id": DEVICES[1 - side],
            "role": SIDES[side],
            "folder_id": "notes",
            "folder_path": self.root(side),
        });
        if let Some(index) = &self.go_index {
            let index = (side == OUTPOST).then_some(index);
            config["go"] = json!({"home": "the home under Go", "index": index});
        }
        std::fs::write(own.join("config.json"), config.to_string()).unwrap();
        let program = match self.engine {
            Engine::Go => go_peer(),
            Engine::Attnsync => Path::new(env!("CARGO_BIN_EXE_attnsync-peer")),
        };
        // The peer wants the stream as its descriptor 3. A child can be given only the first
        // three without unsafe code, so the shell gets it as the third one and moves it.
        let mut child = Command::new("sh")
            .args(["-c", r#"exec "$0" "$1" 3>&2 2>>"$2""#])
            .arg(program)
            .arg(own.join("config.json"))
            .arg(own.join("log"))
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::from(OwnedFd::from(stream)))
            .spawn()
            .unwrap();
        let stdout = BufReader::new(child.stdout.take().unwrap());
        let lines = self.tell.clone();
        let reader = std::thread::spawn(move || {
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
            reader,
        }
    }

    /// Both programs end by themselves, which they do only if no task is left.
    pub fn stop(&mut self) {
        self.will_end();
        for mut machine in std::mem::take(&mut self.machines) {
            writeln!(machine.stdin, "{}", json!({"id": 0, "cmd": "shutdown"})).unwrap();
            assert!(machine.child.wait().unwrap().success());
            machine.reader.join().unwrap();
        }
        // The next programs did not say this.
        self.take_all();
    }

    fn ask(&mut self, side: usize, mut command: Value) -> i64 {
        self.last_id += 1;
        command["id"] = self.last_id.into();
        writeln!(self.machines[side].stdin, "{command}").unwrap();
        self.last_id
    }

    /// `missing` is for whoever reads why nothing came.
    fn hear(&mut self, missing: impl Fn(&Self) -> Vec<String>) {
        let quiet = Instant::now();
        let mut looks = None;
        loop {
            let waits = Instant::now();
            let heard = self.lines.recv_timeout(WAKE);
            if waits.elapsed() > self.longest_wait.0 {
                self.longest_wait = (waits.elapsed(), self.clocks());
            }
            if let Ok((side, line)) = heard {
                let id = line["id"].as_i64();
                self.take(side, line);
                let look = id.filter(|id| looks.is_some_and(|looks: [i64; 2]| looks.contains(id)));
                let Some(look) = look else {
                    return;
                };
                self.replies.remove(&look);
            } else if quiet.elapsed() >= self.tripwire {
                panic!(
                    "no news from {:?}, not the same on both machines: {:?}\n{}",
                    self.engine,
                    missing(self),
                    self.report()
                );
            } else if looks.is_none() && quiet.elapsed() >= LOOK_AFTER {
                looks = Some(self.look());
            }
        }
    }

    /// The test is about to end the stream. A reply comes after all that its program said
    /// before, so an end that nobody asked for is heard first.
    fn will_end(&mut self) {
        if self.is_connected && self.engine == Engine::Attnsync {
            self.both(&json!({"cmd": "snapshot"}));
        }
        self.is_connected = false;
    }

    fn take_all(&mut self) {
        while let Ok((side, line)) = self.lines.try_recv() {
            self.take(side, line);
        }
    }

    fn take(&mut self, side: usize, line: Value) {
        if !line["snapshot"].is_null() {
            self.snapshots[side] = Some(format!("{}: {}", self.clocks(), line["snapshot"]));
        }
        if line["kind"] == "conn_ended" {
            let ended = format!("{}, {}: {}", self.clocks(), SIDES[side], line["error"]);
            self.ended.push(ended);
            // Nobody but this test ends a stream. The Go program can say it after its reply.
            assert!(
                self.engine == Engine::Go || !self.is_connected,
                "a connection of {:?} ended, and nobody asked for it\n{}",
                self.engine,
                self.report()
            );
        }
        if line["kind"] == "ready" && self.engine == Engine::Attnsync {
            assert_eq!(line["has_stream"], true, "{} has no stream", SIDES[side]);
        }
        match line["kind"].as_str() {
            Some("reply") => {
                // The Go program does not number its last reply.
                let id = line["id"].as_i64().unwrap_or(0);
                self.replies.insert(id, line);
            }
            Some("ready" | "conn_ended" | "event" | "overflow") => self.news += 1,
            _ => panic!("{} says {line}", SIDES[side]),
        }
    }

    /// Shows what the programs do while nobody says anything. It decides nothing. Returns the
    /// ids of what it asked them.
    fn look(&mut self) -> [i64; 2] {
        println!(
            "{}: {:?} has had no news for a while",
            self.clocks(),
            self.engine
        );
        if cfg!(target_os = "macos") {
            let show = |program: &str, args: &[&str]| {
                let shown = Command::new(program).args(args).output();
                let shown = shown.map_or_else(
                    |e| e.to_string(),
                    |shown| String::from_utf8_lossy(&shown.stdout).into_owned(),
                );
                println!("{program} {args:?}\n{shown}");
            };
            // The bytes that wait in each socket.
            show("netstat", &["-f", "unix"]);
            for machine in &self.machines {
                let pid = machine.child.id().to_string();
                show("lsof", &["-a", "-U", "-p", &pid]);
                show("sample", &[&pid, "3", "-mayDie"]);
            }
        }
        [HOME, OUTPOST].map(|side| self.ask(side, json!({"cmd": "snapshot"})))
    }

    /// The time since this pair began, on the clock that never jumps and on the wall clock.
    fn clocks(&self) -> String {
        let (steady, wall) = self.began;
        let wall = wall.elapsed().unwrap_or_default();
        format!(
            "at {:.1} s ({:.1} s on the wall clock)",
            steady.elapsed().as_secs_f64(),
            wall.as_secs_f64()
        )
    }

    /// What helps to see why a run failed.
    fn report(&self) -> String {
        let (longest, when) = &self.longest_wait;
        format!(
            "now: {}\nconnections that ended: {:#?}\nlast snapshots: {:#?}\n\
             longest wait of 1 s: {:.1} s, over {when}\nlogs: {:?}",
            self.clocks(),
            self.ended,
            self.snapshots,
            longest.as_secs_f64(),
            [HOME, OUTPOST].map(|side| self.logged(side))
        )
    }

    /// What each machine of a Go pair has in its trash at `top`, and what its index says of the
    /// paths there. The `fiprotobuf` has the hash of the content that a version was made from,
    /// by which Go decides whether two versions are in conflict.
    pub fn go_knows(&self, top: &str) -> String {
        let mut all = String::new();
        for (side, name) in SIDES.into_iter().enumerate() {
            let trash = read_part(&self.trash(side), top);
            all += &format!("{name}, trash: {trash:#?}\n");
            let index = self.dir.join(name).join("index");
            for entry in std::fs::read_dir(index).unwrap() {
                let file = entry.unwrap().path();
                let is_folder = file.file_name().unwrap().to_string_lossy();
                if is_folder.starts_with("folder") && is_folder.ends_with(".db") {
                    let rows = index_rows(&file, top);
                    all += &rows.unwrap_or_else(|e| format!("{}: {e}\n", file.display()));
                }
            }
        }
        all
    }

    fn logged(&self, side: usize) -> String {
        let log = std::fs::read_to_string(self.dir.join(SIDES[side]).join("log"));
        let log = log.unwrap_or_default();
        let from = log.len().saturating_sub(2_000);
        log[log.ceil_char_boundary(from)..].to_owned()
    }

    fn reply(&mut self, id: i64) -> Value {
        loop {
            if let Some(reply) = self.replies.remove(&id) {
                assert_eq!(reply["error"], Value::Null, "{:?}: {reply}", self.engine);
                return reply;
            }
            self.hear(|_| Vec::new());
        }
    }

    fn both(&mut self, command: &Value) -> [Value; 2] {
        let ids = [HOME, OUTPOST].map(|side| self.ask(side, command.clone()));
        ids.map(|id| self.reply(id))
    }

    pub fn disconnect(&mut self) {
        if self.machines.is_empty() {
            return;
        }
        self.will_end();
        self.both(&json!({"cmd": "disconnect"}));
    }

    pub fn connect(&mut self) {
        self.is_connected = true;
        // The name of a socket can have only about 100 bytes.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("s");
        let listener = UnixListener::bind(&path).unwrap();
        let connect = json!({"cmd": "connect", "socket": path});
        let ids = [HOME, OUTPOST].map(|side| self.ask(side, connect.clone()));
        let [one, other] = [(); 2].map(|()| listener.accept().unwrap().0);
        for (from, to) in [(&one, &other), (&other, &one)] {
            let (mut from, mut to) = (from.try_clone().unwrap(), to.try_clone().unwrap());
            let carried = self.carried.clone();
            std::thread::spawn(move || {
                let mut bytes = vec![0; 64 << 10];
                while let Ok(len @ 1..) = from.read(&mut bytes) {
                    carried.fetch_add(len as u64, Ordering::Relaxed);
                    if to.write_all(&bytes[..len]).is_err() {
                        break;
                    }
                }
                let _ = to.shutdown(Shutdown::Write);
            });
        }
        for id in ids {
            self.reply(id);
        }
    }

    /// Waits until the engine of `side` knows that these files have this content there, or
    /// are gone. The Go engine cannot be asked for a file, so it looks at the whole folder.
    pub fn wait_seen(&mut self, side: usize, files: &BTreeMap<String, Option<blake3::Hash>>) {
        if self.engine == Engine::Go {
            let scan = self.ask(side, json!({"cmd": "scan"}));
            self.reply(scan);
            return;
        }
        let ids: Vec<i64> = files
            .iter()
            .map(|(path, hash)| {
                let hash = hash.map(|hash| hash.to_hex().to_string());
                self.ask(
                    side,
                    json!({"cmd": "wait_path", "path": path, "hash": hash}),
                )
            })
            .collect();
        for id in ids {
            self.reply(id);
        }
    }

    /// Connects two machines that know all that is on their disks, also what `wait_path`
    /// cannot ask for. This engine opens a folder only once it has scanned all of it, so its
    /// programs start again.
    pub fn connect_all_seen(&mut self) {
        match self.engine {
            Engine::Go => {
                self.both(&json!({"cmd": "scan"}));
                self.connect();
            }
            Engine::Attnsync => {
                self.stop();
                self.start();
            }
        }
    }

    /// Waits until neither engine has anything left to do, and `missing` has nothing that
    /// nobody could wait for and that has not arrived.
    pub fn rest(&mut self, missing: impl Fn(&Self) -> Vec<String>) {
        self.rest_after(true, missing);
    }

    /// The same, but without a scan that nobody but this test asks for. It is for the first
    /// sync, whose cost somebody measures.
    pub fn rest_unasked(&mut self) {
        self.rest_after(false, |_| Vec::new());
    }

    fn rest_after(&mut self, scans: bool, missing: impl Fn(&Self) -> Vec<String>) {
        // The Go engine looks at its own conflict copies only after the pull that made them. It
        // rests if another scan finds nothing.
        let mut before = None;
        let started = Instant::now();
        loop {
            // The Go engine has news as long as somebody makes it scan.
            assert!(
                started.elapsed() < self.tripwire,
                "{:?} does not come to rest\n{}",
                self.engine,
                self.report()
            );
            if scans && self.engine == Engine::Go {
                self.both(&json!({"cmd": "scan"}));
            }
            let news = self.news;
            // The outpost first. At the home, "idle" is about both.
            let now = [OUTPOST, HOME].map(|side| {
                let id = self.ask(side, json!({"cmd": "snapshot"}));
                self.reply(id)["snapshot"].take()
            });
            match self.engine {
                Engine::Attnsync => {
                    if now.iter().all(|now| now["state"] == "idle") && missing(self).is_empty() {
                        return;
                    }
                }
                Engine::Go => {
                    let [outpost, home] = &now;
                    let is_even = home["local_sequence"] == outpost["peer_sequence"]
                        && outpost["local_sequence"] == home["peer_sequence"];
                    if is_even && now.iter().all(is_done) {
                        let at = now.each_ref().map(|now| now["local_sequence"].clone());
                        if before.as_ref() == Some(&at) && missing(self).is_empty() {
                            return;
                        }
                        if before.as_ref() != Some(&at) {
                            before = Some(at);
                            continue;
                        }
                    }
                }
            }
            while self.news == news {
                self.hear(&missing);
            }
        }
    }
}

fn index_rows(file: &Path, top: &str) -> rusqlite::Result<String> {
    let flags = rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY;
    let db = rusqlite::Connection::open_with_flags(file, flags)?;
    let mut rows = db.prepare(
        "SELECT format('%s: device %d, sequence %d, version %s, deleted %d, flags %d, size %d, \
         modified %d, fiprotobuf %s', n.name, f.device_idx, f.sequence, v.version, f.deleted, \
         f.local_flags, f.size, f.modified, hex(i.fiprotobuf))
         FROM files f
         JOIN file_names n ON n.idx = f.name_idx
         JOIN file_versions v ON v.idx = f.version_idx
         LEFT JOIN fileinfos i ON i.sequence = f.sequence
         WHERE n.name = ?1 OR n.name LIKE ?1 || '/%'
         ORDER BY n.name, f.device_idx",
    )?;
    let rows = rows.query_map([top], |row| row.get::<_, String>(0))?;
    rows.map(|row| Ok(row? + "\n")).collect()
}
