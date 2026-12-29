//! One engine in a process of its own, for tests. `lib/attnsync/INTEROP.md` has the
//! interface: a file of settings, a command on each line of stdin, an answer on each line
//! of stdout. A test holds the stream between two of these, so it can count the bytes on
//! it, stop them, or cut it.

use std::io::{self, Write};
use std::os::fd::{BorrowedFd, FromRawFd};
use std::os::unix::fs::FileTypeExt;
use std::path::PathBuf;

use attnsync_clock::{Random, RealClock};
use attnsync_disk::{IgnoreRule, RealDisk};
use attnsync_engine::{
    AuditError, AuditFound, Engine, EngineConfig, FolderSpec, GoEra, GoIndex, RESCAN_EVERY,
    RoleSpec, SyncState, WaitRefused, Want,
};
use attnsync_kernel::{Hash, MachineTag, RelPath};
use attnsync_link::Link;
use serde::Deserialize;
use serde_json::{Map, Value, json};
use tokio::net::UnixStream;
use tokio::net::unix::{OwnedReadHalf, OwnedWriteHalf};
use tokio::sync::mpsc;
use tokio::task::{AbortHandle, JoinHandle};
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

/// The first stream, if whoever started this program gave it one.
const STREAM_FD: i32 = 3;

/// No such descriptor, on Linux and on macOS.
const EBADF: i32 = 9;

/// attn writes it into each folder that it syncs.
const MARKER: &str = ".attn/notebook-sync";

type AnyError = Box<dyn std::error::Error + Send + Sync>;

#[derive(Deserialize)]
struct Config {
    index_dir: PathBuf,
    trash_dir: PathBuf,
    device_id: String,
    peer_device_id: String,
    role: Role,
    #[serde(flatten)]
    folder: Folder,
    #[serde(default)]
    more_folders: Vec<Folder>,
}

#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "lowercase")]
enum Role {
    Home,
    Outpost,
}

#[derive(Deserialize)]
struct Folder {
    folder_id: String,
    folder_path: PathBuf,
    /// If the Go engine synced the folder before.
    go: Option<Go>,
}

#[derive(Deserialize)]
struct Go {
    home: String,
    index: Option<Index>,
}

#[derive(Deserialize)]
struct Index {
    dir: PathBuf,
    folder: String,
    home_device: String,
}

impl From<Go> for GoEra {
    fn from(go: Go) -> Self {
        Self {
            home: go.home,
            index: go.index.map(|index| GoIndex {
                dir: index.dir,
                folder: index.folder,
                home_device: index.home_device,
            }),
        }
    }
}

#[derive(Deserialize)]
struct Command {
    id: i64,
    /// The folder of the settings if there is none here.
    folder: Option<String>,
    #[serde(flatten)]
    what: What,
}

#[derive(Deserialize)]
#[serde(tag = "cmd", rename_all = "snake_case")]
enum What {
    Snapshot,
    Conflicts,
    /// Until `path` has the content `hash`, or is gone if there is no `hash`.
    WaitPath {
        path: String,
        hash: Option<String>,
    },
    Connect {
        socket: PathBuf,
    },
    Disconnect,
    Shutdown,
}

impl What {
    fn name(&self) -> &'static str {
        match self {
            What::Snapshot => "snapshot",
            What::Conflicts => "conflicts",
            What::WaitPath { .. } => "wait_path",
            What::Connect { .. } => "connect",
            What::Disconnect => "disconnect",
            What::Shutdown => "shutdown",
        }
    }
}

struct Stream(UnixStream);

impl Link for Stream {
    type Read = OwnedReadHalf;
    type Write = OwnedWriteHalf;

    fn split(self) -> (OwnedReadHalf, OwnedWriteHalf) {
        self.0.into_split()
    }
}

fn main() -> Result<(), AnyError> {
    // First of all, before this process opens anything that could get the number.
    let stream = inherited_stream()?;
    let path = std::env::args_os().nth(1);
    let path = path.ok_or("usage: attnsync-peer CONFIG.json")?;
    #[expect(clippy::disallowed_methods, reason = "the engine does not run yet")]
    let config: Config = serde_json::from_slice(&std::fs::read(path)?)?;
    let runtime = attnsync_engine::runtime()?;
    #[expect(clippy::disallowed_methods, reason = "this is the program")]
    let done = runtime.block_on(run(config, stream));
    // `run` has waited for the engine. Nothing else keeps the program from its end.
    runtime.shutdown_background();
    done
}

/// The lines of stdin, read on a thread of its own. Tokio would read them on threads that
/// it starts as it needs them, and then nobody could say how many this program has.
#[expect(clippy::disallowed_methods, reason = "it reads no file of the folder")]
fn commands() -> io::Result<mpsc::UnboundedReceiver<io::Result<String>>> {
    let (told, lines) = mpsc::unbounded_channel();
    std::thread::Builder::new()
        .name("attnsync-stdin".into())
        .spawn(move || {
            // Nobody takes the lines any more once the program ends.
            let _ = io::stdin().lines().try_for_each(|line| told.send(line));
        })?;
    Ok(lines)
}

/// None if there is no such descriptor. If it is anything but a socket, this program ends: to go
/// on without a word would look like a connection that stands still.
#[expect(clippy::disallowed_types, reason = "it is no file of the folder")]
fn inherited_stream() -> Result<Option<std::os::unix::net::UnixStream>, AnyError> {
    #[expect(
        unsafe_code,
        reason = "it is only copied, and a closed one is an error"
    )]
    let copy = unsafe { BorrowedFd::borrow_raw(STREAM_FD) }.try_clone_to_owned();
    let copy = match copy {
        Err(e) if e.raw_os_error() == Some(EBADF) => return Ok(None),
        copy => copy.map_err(|e| format!("descriptor {STREAM_FD}: {e}"))?,
    };
    // Of the descriptor itself, not of a path such as /dev/fd/3.
    let meta = std::fs::File::from(copy).metadata();
    let kind = meta
        .map_err(|e| format!("descriptor {STREAM_FD}: {e}"))?
        .file_type();
    if !kind.is_socket() {
        return Err(format!("descriptor {STREAM_FD} is no socket: {kind:?}").into());
    }
    #[expect(unsafe_code, reason = "nothing else in this process owns the number")]
    Ok(Some(unsafe {
        std::os::unix::net::UnixStream::from_raw_fd(STREAM_FD)
    }))
}

/// Writes a line for each audit error that is not in `told`. Returns those there are now.
fn tell_audits(
    engine: &Engine<RealDisk, RealClock>,
    folders: &[String],
    peer: &str,
    told: &[(String, AuditError)],
) -> Vec<(String, AuditError)> {
    let mut now = Vec::new();
    for folder in folders {
        let audits = engine.status(folder, peer).map(|s| s.audits);
        let audits = audits.unwrap_or_default().into_iter();
        now.extend(audits.map(|error| (folder.clone(), error)));
    }
    for (folder, error) in now.iter().filter(|error| !told.contains(error)) {
        let mut line = audit_line(error);
        line["kind"] = "audit_failed".into();
        line["folder"] = folder.as_str().into();
        emit(&line);
    }
    now
}

fn audit_line(error: &AuditError) -> Value {
    match &error.what {
        AuditFound::Unnoticed { count, paths } => {
            let paths: Vec<&str> = paths.iter().map(RelPath::as_str).collect();
            json!({"what": "unnoticed", "count": count, "paths": paths})
        }
        AuditFound::Differs => json!({"what": "differs"}),
    }
}

fn emit(line: &Value) {
    // If nobody reads any more, stdin ends too, and with it this program.
    let _ = writeln!(io::stdout().lock(), "{line}");
}

struct Serving {
    ctx: CancellationToken,
    stream: AbortHandle,
    /// Ends once it has written how the stream ended.
    told: JoinHandle<()>,
}

struct Peer {
    engine: Engine<RealDisk, RealClock>,
    other: String,
    first_folder: String,
    tracker: TaskTracker,
    ctx: CancellationToken,
    /// How many streams there were.
    streams: u64,
    serving: Option<Serving>,
}

async fn run(
    config: Config,
    stream: Option<std::os::unix::net::UnixStream>,
) -> Result<(), AnyError> {
    let tracker = TaskTracker::new();
    let ctx = CancellationToken::new();
    let _ends_with_this = ctx.clone().drop_guard();
    let first_folder = config.folder.folder_id.clone();
    let role = match config.role {
        Role::Home => RoleSpec::Home,
        Role::Outpost => RoleSpec::OutpostOf(config.peer_device_id.clone()),
    };
    let folders = [config.folder].into_iter().chain(config.more_folders);
    let folders: Vec<Folder> = folders.collect();
    let ids: Vec<String> = folders.iter().map(|f| f.folder_id.clone()).collect();
    let folders = folders.into_iter();
    let folders = folders.map(|folder| FolderSpec {
        id: folder.folder_id,
        root: folder.folder_path,
        marker: MARKER.into(),
        ignores: vec![
            IgnoreRule::new(".*.tmp.*", false),
            IgnoreRule::new(".seed-transfer-*", false),
            IgnoreRule::new(".DS_Store", true),
        ],
        rescan_every: RESCAN_EVERY,
        role: role.clone(),
        go: folder.go.map(GoEra::from),
    });
    // As in the names that the Go engine gives to conflict copies.
    let tag: String = config.device_id.chars().take(7).collect();
    let engine = EngineConfig {
        data_dir: config.index_dir,
        trash_dir: config.trash_dir,
        machine: MachineTag::parse(&tag).map_err(|e| format!("device_id: {e:?}"))?,
        random: Random::system(),
    };
    let engine = Engine::open(
        &engine,
        folders.collect(),
        &RealDisk::new(),
        RealClock,
        &tracker,
        &ctx,
    );
    let mut events = engine.events();
    let ended = ctx.clone();
    let (about, other) = (engine.clone(), config.peer_device_id.clone());
    tracker.spawn(async move {
        let mut told = Vec::new();
        while let Some(Ok(())) = ended.run_until_cancelled(events.changed()).await {
            told = tell_audits(&about, &ids, &other, &told);
            emit(&json!({"kind": "event", "type": "StateChanged", "folder": ""}));
        }
    });
    let mut peer = Peer {
        engine,
        other: config.peer_device_id,
        first_folder,
        tracker,
        ctx,
        streams: 0,
        serving: None,
    };
    let has_stream = stream.is_some();
    emit(&json!({"kind": "ready", "device_id": config.device_id, "has_stream": has_stream}));
    if let Some(stream) = stream {
        stream.set_nonblocking(true)?;
        peer.serve(UnixStream::from_std(stream)?);
    }
    let mut last = json!({"kind": "reply", "cmd": "shutdown"});
    let mut lines = commands()?;
    while let Some(line) = lines.recv().await {
        let command: Command = match serde_json::from_str(&line?) {
            Ok(command) => command,
            Err(e) => {
                emit(&json!({"kind": "reply", "id": 0, "error": format!("a command: {e}")}));
                continue;
            }
        };
        if matches!(command.what, What::Shutdown) {
            last["id"] = command.id.into();
            break;
        }
        peer.obey(command).await;
    }
    peer.disconnect().await;
    peer.ctx.cancel();
    peer.tracker.close();
    peer.tracker.wait().await;
    emit(&last);
    Ok(())
}

impl Peer {
    async fn obey(&mut self, command: Command) {
        let Command { id, folder, what } = command;
        let folder = folder.unwrap_or_else(|| self.first_folder.clone());
        let mut reply = Map::new();
        reply.insert("kind".into(), "reply".into());
        reply.insert("id".into(), id.into());
        reply.insert("cmd".into(), what.name().into());
        let done = match what {
            What::Snapshot => self.snapshot(&folder, &mut reply),
            What::Conflicts => self.conflicts(&folder, &mut reply).await,
            What::Connect { socket } => self.connect(socket).await,
            What::Disconnect => {
                self.disconnect().await;
                Ok(())
            }
            What::Shutdown => Ok(()),
            What::WaitPath { path, hash } => match parse_want(&path, hash.as_deref()) {
                Err(e) => Err(e),
                Ok((path, want)) => {
                    // Its answer comes when it comes. Other commands go on.
                    let (engine, ctx) = (self.engine.clone(), self.ctx.clone());
                    self.tracker.spawn(async move {
                        let answer = engine.wait_path(&folder, &path, want, &ctx).await;
                        answer_wait(answer, reply);
                    });
                    return;
                }
            },
        };
        if let Err(e) = done {
            reply.insert("error".into(), e.to_string().into());
        }
        emit(&reply.into());
    }

    fn snapshot(&self, folder: &str, reply: &mut Map<String, Value>) -> Result<(), AnyError> {
        let now = self.engine.status(folder, &self.other);
        let now = now.ok_or("no such folder")?;
        let (state, left) = match now.state {
            SyncState::Opening => ("opening", 0),
            SyncState::Away => ("away", 0),
            SyncState::Syncing { left } => ("syncing", left),
            SyncState::InSync => ("idle", 0),
        };
        let (of_files, of_folder): (Vec<_>, Vec<_>) =
            (now.errors.iter().chain(&now.peer_errors)).partition(|e| e.path.is_some());
        let of_files: Vec<Value> = of_files
            .iter()
            .map(|e| json!({"path": e.path.as_ref().map(RelPath::as_str), "error": e.what}))
            .collect();
        let snapshot = json!({
            "state": state,
            "need_items": left,
            "error": of_folder.first().map(|e| &e.what),
            "errors": of_files,
            "audits": now.audits.iter().map(audit_line).collect::<Vec<_>>(),
        });
        reply.insert("snapshot".into(), snapshot);
        Ok(())
    }

    async fn conflicts(
        &self,
        folder: &str,
        reply: &mut Map<String, Value>,
    ) -> Result<(), AnyError> {
        let copies = self
            .engine
            .conflicts(folder)
            .await
            .ok_or("no such folder")??;
        let copies: Vec<Value> = copies
            .iter()
            .map(|copy| {
                let original = copy.original.as_ref().map(RelPath::as_str);
                json!({"path": copy.path.as_str(), "original": original})
            })
            .collect();
        reply.insert("conflicts".into(), copies.into());
        Ok(())
    }

    async fn connect(&mut self, socket: PathBuf) -> Result<(), AnyError> {
        if self
            .serving
            .as_ref()
            .is_some_and(|s| !s.stream.is_finished())
        {
            return Err("a stream is already being served".into());
        }
        let stream = UnixStream::connect(socket).await?;
        self.serve(stream);
        Ok(())
    }

    fn serve(&mut self, stream: UnixStream) {
        self.streams += 1;
        let (engine, other, n) = (self.engine.clone(), self.other.clone(), self.streams);
        let ctx = self.ctx.child_token();
        let ended = ctx.clone();
        let stream = self
            .tracker
            .spawn(async move { engine.serve(&other, Stream(stream), &ended).await });
        let is_served = stream.abort_handle();
        // Whoever reads the line can connect again at once.
        let told = self.tracker.spawn(async move {
            let why = stream.await;
            let why = why.map_or_else(|e| e.to_string(), |why| format!("{why:?}"));
            emit(&json!({"kind": "conn_ended", "conn": n, "error": why}));
        });
        self.serving = Some(Serving {
            ctx,
            stream: is_served,
            told,
        });
    }

    async fn disconnect(&mut self) {
        if let Some(serving) = self.serving.take() {
            serving.ctx.cancel();
            let _ = serving.told.await;
        }
    }
}

fn parse_want(path: &str, hash: Option<&str>) -> Result<(RelPath, Want), AnyError> {
    let path = RelPath::parse(path).map_err(|e| format!("path: {e:?}"))?;
    let Some(hash) = hash else {
        return Ok((path, Want::Gone));
    };
    let mut bytes = [0; 32];
    if hash.len() != 64 || !hash.is_ascii() {
        return Err("hash: not 64 hexadecimal digits".into());
    }
    for (byte, digits) in bytes.iter_mut().zip(hash.as_bytes().chunks(2)) {
        *byte = u8::from_str_radix(std::str::from_utf8(digits)?, 16)?;
    }
    Ok((path, Want::Hash(Hash(bytes))))
}

fn answer_wait(answer: Option<Result<(), WaitRefused>>, mut reply: Map<String, Value>) {
    let error = match answer {
        Some(Ok(())) => None,
        Some(Err(WaitRefused::Conflict { copy })) => {
            reply.insert("conflict".into(), copy.as_str().into());
            Some("somebody else had changed it".into())
        }
        Some(Err(WaitRefused::Error(why))) => Some(why),
        Some(Err(WaitRefused::Cancelled)) => Some("cancelled".into()),
        None => Some("no such folder".into()),
    };
    if let Some(error) = error {
        reply.insert("error".into(), error.into());
    }
    emit(&reply.into());
}
