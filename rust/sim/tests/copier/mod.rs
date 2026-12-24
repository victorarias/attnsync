//! A trivial one-way copier: the home's folder is copied to every outpost.
//! It exists to prove the simulation, so it is written like a real engine:
//! it reaches the disk, the peer and the clock only through the traits, it
//! stages and swaps, syncs before it acknowledges, and keeps a record of what
//! each outpost holds. The `BUG` parameter plants one of three defects the
//! simulation must catch.

use std::collections::BTreeMap;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use attnsync_clock::Clock;
use attnsync_disk::{Disk, DiskFile, FileType, Watch};
use attnsync_link::Link;
use attnsync_sim::{ENGINE_DIR, HOME, Machine, MachineId, MemDisk, MemWatch, SimLink, System};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

pub const CORRECT: u8 = 0;
/// The outpost keeps a record of what it holds and trusts it after a restart,
/// and records a file before it puts the file in place: a crash between the
/// two writes drops the file for good.
pub const RECORDS_BEFORE_PLACING: u8 = 1;
/// The home says "in sync" without asking whether its watcher has seen
/// every change, so it says so while an edit is still unsent.
pub const IN_SYNC_IGNORES_WATCHER: u8 = 2;
/// A heartbeat task ignores cancellation and outlives the engine.
pub const LEAKS_A_TASK: u8 = 3;
/// A task loops without ever waiting, so simulated time cannot pass.
pub const SPINS: u8 = 4;

pub struct Copier<const BUG: u8>;

#[derive(Clone)]
pub enum Node {
    Source(Arc<Source>),
    Sink(Arc<Sink>),
}

impl<const BUG: u8> System for Copier<BUG> {
    type Node = Node;
    type Frozen = ();

    async fn start(m: Machine) -> io::Result<Node> {
        if BUG == LEAKS_A_TASK {
            let clock = m.clock.clone();
            m.tracker.spawn(async move {
                loop {
                    clock
                        .sleep_until(clock.instant() + Duration::from_secs(1))
                        .await;
                }
            });
        }
        if BUG == SPINS {
            let ctx = m.ctx.clone();
            m.tracker.spawn(async move {
                while !ctx.is_cancelled() {
                    tokio::task::yield_now().await;
                }
            });
        }
        if m.id == HOME {
            Ok(Node::Source(Source::start(m).await?))
        } else {
            Ok(Node::Sink(Sink::start(m, BUG).await?))
        }
    }

    fn serve(
        node: &Node,
        peer: MachineId,
        link: SimLink,
    ) -> impl Future<Output = ()> + Send + 'static {
        let node = node.clone();
        async move {
            // An error ends the connection; the simulation reconnects.
            let _ = match node {
                Node::Source(s) => s.serve(peer, link).await,
                Node::Sink(s) => s.serve(link).await,
            };
        }
    }

    fn in_sync(node: &Node, peer: MachineId) -> bool {
        match node {
            Node::Source(s) => s.in_sync(peer, BUG != IN_SYNC_IGNORES_WATCHER),
            Node::Sink(_) => false,
        }
    }
}

fn hash(content: &[u8]) -> u64 {
    attnsync_sim::Fnv::of(content)
}

// The home: watches its folder and sends every difference to each outpost.

pub struct Source {
    disk: MemDisk,
    folder: PathBuf,
    watch: MemWatch,
    ctx: CancellationToken,
    state: Mutex<SourceState>,
    scans: watch::Sender<u64>,
}

struct SourceState {
    files: BTreeMap<String, Vec<u8>>,
    rescanning: bool,
    peers: BTreeMap<MachineId, Peer>,
}

struct Peer {
    held: BTreeMap<String, u64>,
    busy: bool,
}

enum Op {
    Put(String, Vec<u8>),
    Del(String),
}

impl Source {
    async fn start(m: Machine) -> io::Result<Arc<Self>> {
        let watch = m.disk.watch(&m.folder).await?;
        let files = scan(&m.disk, &m.folder).await?;
        let source = Arc::new(Self {
            disk: m.disk,
            folder: m.folder,
            watch,
            ctx: m.ctx,
            state: Mutex::new(SourceState {
                files,
                rescanning: false,
                peers: BTreeMap::new(),
            }),
            scans: watch::Sender::new(0),
        });
        let follower = source.clone();
        m.tracker.spawn(async move { follower.follow().await });
        Ok(source)
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, SourceState> {
        self.state.lock().expect("source lock")
    }

    /// Rescans after every change the watcher reports.
    async fn follow(&self) {
        loop {
            tokio::select! {
                biased;
                () = self.ctx.cancelled() => return,
                event = self.watch.next() => {
                    if event.is_err() {
                        return;
                    }
                    self.lock().rescanning = true;
                }
            }
            let Ok(files) = scan(&self.disk, &self.folder).await else {
                return;
            };
            let mut st = self.lock();
            st.files = files;
            st.rescanning = false;
            drop(st);
            self.scans.send_modify(|n| *n += 1);
        }
    }

    fn in_sync(&self, peer: MachineId, ask_watcher: bool) -> bool {
        let st = self.lock();
        if ask_watcher && (self.watch.pending() || st.rescanning) {
            return false;
        }
        let Some(p) = st.peers.get(&peer) else {
            return false;
        };
        !p.busy
            && p.held.len() == st.files.len()
            && st
                .files
                .iter()
                .all(|(name, content)| p.held.get(name) == Some(&hash(content)))
    }

    fn next_op(&self, peer: MachineId) -> Option<Op> {
        let mut st = self.lock();
        let st = &mut *st;
        let p = st.peers.get_mut(&peer)?;
        let op = st
            .files
            .iter()
            .find(|(name, content)| p.held.get(*name) != Some(&hash(content)))
            .map(|(name, content)| Op::Put(name.clone(), content.clone()))
            .or_else(|| {
                p.held
                    .keys()
                    .find(|name| !st.files.contains_key(*name))
                    .map(|name| Op::Del(name.clone()))
            });
        p.busy = op.is_some();
        op
    }

    async fn serve(&self, peer: MachineId, link: SimLink) -> io::Result<()> {
        let (mut r, mut w) = link.split();
        let result = async {
            let Frame::Have(held) = read_frame(&mut r).await? else { return Err(invalid("expected Have")) };
            self.lock().peers.insert(peer, Peer { held, busy: false });
            let mut scans = self.scans.subscribe();
            loop {
                match self.next_op(peer) {
                    Some(op) => {
                        let frame = match op {
                            Op::Put(name, content) => Frame::Put(name, content),
                            Op::Del(name) => Frame::Del(name),
                        };
                        write_frame(&mut w, &frame).await?;
                        let reply = tokio::select! {
                            biased;
                            () = self.ctx.cancelled() => return Ok(()),
                            f = read_frame(&mut r) => f?,
                        };
                        let Frame::Ack(name, held) = reply else { return Err(invalid("expected Ack")) };
                        let mut st = self.lock();
                        let p = st.peers.get_mut(&peer).expect("this connection's peer");
                        match held {
                            Some(h) => p.held.insert(name, h),
                            None => p.held.remove(&name),
                        };
                        p.busy = false;
                    }
                    None => {
                        let mut probe = [0u8; 1];
                        tokio::select! {
                            biased;
                            () = self.ctx.cancelled() => return Ok(()),
                            _ = scans.changed() => {}
                            // The outpost sends nothing unasked: this ends when the link does.
                            _ = r.read(&mut probe) => return Err(invalid("the outpost spoke unasked or left")),
                        }
                    }
                }
            }
        }
        .await;
        self.lock().peers.remove(&peer);
        result
    }
}

/// The regular files at the top of the folder.
async fn scan(disk: &MemDisk, folder: &Path) -> io::Result<BTreeMap<String, Vec<u8>>> {
    let mut files = BTreeMap::new();
    for entry in disk.read_dir(folder).await? {
        let Ok(name) = entry.name.into_string() else {
            continue;
        };
        if entry.file_type != FileType::File || name == ENGINE_DIR {
            continue;
        }
        match read_all(disk, &folder.join(&name)).await {
            Ok(content) => {
                files.insert(name, content);
            }
            // Gone since the listing: the watcher reports it again.
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => return Err(e),
        }
    }
    Ok(files)
}

async fn read_all(disk: &MemDisk, path: &Path) -> io::Result<Vec<u8>> {
    let mut file = disk.open(path).await?;
    let mut out = Vec::new();
    loop {
        let chunk = file.read_at(out.len() as u64, 4096).await?;
        if chunk.is_empty() {
            return Ok(out);
        }
        out.extend(chunk);
    }
}

// An outpost: puts each file in place. On each connection it tells the home
// what its disk holds, scanned afresh, so neither a crash nor a failed write
// leaves the home with a wrong idea of it. Only the planted bug keeps a record
// and trusts it instead.

pub struct Sink {
    disk: MemDisk,
    folder: PathBuf,
    ctx: CancellationToken,
    bug: u8,
    /// The planted bug's record of what it holds.
    held: Mutex<BTreeMap<String, u64>>,
    next: AtomicU64,
}

impl Sink {
    fn engine_dir(&self) -> PathBuf {
        self.folder.join(ENGINE_DIR)
    }
    fn stage(&self) -> PathBuf {
        self.engine_dir().join("stage")
    }
    fn trash(&self) -> PathBuf {
        self.engine_dir().join("trash")
    }
    fn record(&self) -> PathBuf {
        self.engine_dir().join("record")
    }

    async fn start(m: Machine, bug: u8) -> io::Result<Arc<Self>> {
        let sink = Self {
            disk: m.disk,
            folder: m.folder,
            ctx: m.ctx,
            bug,
            held: Mutex::new(BTreeMap::new()),
            next: AtomicU64::new(0),
        };
        for (dir, parent) in [
            (sink.engine_dir(), sink.folder.clone()),
            (sink.stage(), sink.engine_dir()),
            (sink.trash(), sink.engine_dir()),
        ] {
            match sink.disk.make_dir(&dir).await {
                Ok(()) => sink.disk.sync_dir(&parent).await?,
                Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {}
                Err(e) => return Err(e),
            }
        }
        // A file left in the stage is a copy that never went in place, or an
        // old version on its way to the trash: neither is needed.
        for entry in sink.disk.read_dir(&sink.stage()).await? {
            sink.disk
                .remove_file(&sink.stage().join(&entry.name))
                .await?;
        }
        let mut next = 0;
        for entry in sink.disk.read_dir(&sink.trash()).await? {
            if let Some(n) = entry.name.to_str().and_then(|n| n.parse::<u64>().ok()) {
                next = next.max(n + 1);
            }
        }
        sink.next.store(next, Ordering::SeqCst);
        if bug == RECORDS_BEFORE_PLACING {
            let held = match read_all(&sink.disk, &sink.record()).await {
                Ok(bytes) => parse_record(&bytes)?,
                Err(e) if e.kind() == io::ErrorKind::NotFound => BTreeMap::new(),
                Err(e) => return Err(e),
            };
            *sink.held.lock().expect("sink lock") = held;
        }
        Ok(Arc::new(sink))
    }

    fn take_number(&self) -> u64 {
        self.next.fetch_add(1, Ordering::SeqCst)
    }

    async fn serve(&self, link: SimLink) -> io::Result<()> {
        let (mut r, mut w) = link.split();
        let held = if self.bug == RECORDS_BEFORE_PLACING {
            self.held.lock().expect("sink lock").clone()
        } else {
            let files = scan(&self.disk, &self.folder).await?;
            files
                .into_iter()
                .map(|(name, content)| (name, hash(&content)))
                .collect()
        };
        write_frame(&mut w, &Frame::Have(held)).await?;
        loop {
            let frame = tokio::select! {
                biased;
                () = self.ctx.cancelled() => return Ok(()),
                f = read_frame(&mut r) => f?,
            };
            let ack = match frame {
                Frame::Put(name, content) => {
                    let h = hash(&content);
                    if self.bug == RECORDS_BEFORE_PLACING {
                        self.set_held(&name, Some(h)).await?;
                        self.place(&name, &content).await?;
                    } else {
                        self.place(&name, &content).await?;
                        self.set_held(&name, Some(h)).await?;
                    }
                    Frame::Ack(name, Some(h))
                }
                Frame::Del(name) => {
                    self.discard(&name).await?;
                    self.set_held(&name, None).await?;
                    Frame::Ack(name, None)
                }
                _ => return Err(invalid("expected Put or Del")),
            };
            write_frame(&mut w, &ack).await?;
        }
    }

    /// Writes a durable staged copy, then puts it at `target`: swapped with
    /// what is there (which goes to the trash), or renamed to a free name.
    async fn put_in_place(&self, target: &Path, content: &[u8]) -> io::Result<()> {
        let n = self.take_number();
        let staged = self.stage().join(n.to_string());
        let mut file = self.disk.create_new(&staged).await?;
        file.write_at(0, content).await?;
        file.sync().await?;
        let dir = target.parent().expect("a file has a folder");
        match self.disk.lstat(target).await {
            Ok(_) => {
                self.disk.swap(&staged, target).await?;
                self.disk.sync_dir(dir).await?;
                self.disk
                    .rename_noreplace(&staged, &self.trash().join(n.to_string()))
                    .await
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                self.disk.rename_noreplace(&staged, target).await?;
                self.disk.sync_dir(dir).await
            }
            Err(e) => Err(e),
        }
    }

    async fn place(&self, name: &str, content: &[u8]) -> io::Result<()> {
        self.put_in_place(&self.folder.join(name), content).await
    }

    async fn discard(&self, name: &str) -> io::Result<()> {
        let n = self.take_number();
        match self
            .disk
            .rename_noreplace(&self.folder.join(name), &self.trash().join(n.to_string()))
            .await
        {
            Ok(()) => self.disk.sync_dir(&self.folder).await,
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(e),
        }
    }

    /// The planted bug writes down what the outpost now holds.
    async fn set_held(&self, name: &str, h: Option<u64>) -> io::Result<()> {
        if self.bug != RECORDS_BEFORE_PLACING {
            return Ok(());
        }
        let record = {
            let mut held = self.held.lock().expect("sink lock");
            match h {
                Some(h) => held.insert(name.to_owned(), h),
                None => held.remove(name),
            };
            held.iter()
                .map(|(n, h)| format!("{h:016x} {n}\n"))
                .collect::<String>()
        };
        let n = self.take_number();
        let staged = self.stage().join(n.to_string());
        let mut file = self.disk.create_new(&staged).await?;
        file.write_at(0, record.as_bytes()).await?;
        file.sync().await?;
        match self.disk.lstat(&self.record()).await {
            Ok(_) => {
                self.disk.swap(&staged, &self.record()).await?;
                self.disk.sync_dir(&self.engine_dir()).await?;
                self.disk.remove_file(&staged).await
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                self.disk.rename_noreplace(&staged, &self.record()).await?;
                self.disk.sync_dir(&self.engine_dir()).await
            }
            Err(e) => Err(e),
        }
    }
}

fn parse_record(bytes: &[u8]) -> io::Result<BTreeMap<String, u64>> {
    let text = std::str::from_utf8(bytes).map_err(|_| invalid("record is not UTF-8"))?;
    text.lines()
        .map(|line| {
            let (h, name) = line.split_once(' ').ok_or_else(|| invalid("record line"))?;
            let h = u64::from_str_radix(h, 16).map_err(|_| invalid("record hash"))?;
            Ok((name.to_owned(), h))
        })
        .collect()
}

// The wire: a 4-byte length, then a tagged body.

enum Frame {
    Have(BTreeMap<String, u64>),
    Put(String, Vec<u8>),
    Del(String),
    Ack(String, Option<u64>),
}

/// Far past any frame the copier sends (a few hundred bytes).
const MAX_FRAME: usize = 1 << 20;

fn invalid(what: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, what.to_owned())
}

fn put_bytes(out: &mut Vec<u8>, b: &[u8]) {
    out.extend((b.len() as u32).to_be_bytes());
    out.extend(b);
}

struct Reader<'a>(&'a [u8]);

impl Reader<'_> {
    fn take(&mut self, n: usize) -> io::Result<&[u8]> {
        if self.0.len() < n {
            return Err(invalid("short frame"));
        }
        let (head, rest) = self.0.split_at(n);
        self.0 = rest;
        Ok(head)
    }
    fn u64(&mut self) -> io::Result<u64> {
        Ok(u64::from_be_bytes(
            self.take(8)?.try_into().expect("8 bytes"),
        ))
    }
    fn bytes(&mut self) -> io::Result<Vec<u8>> {
        let n = u32::from_be_bytes(self.take(4)?.try_into().expect("4 bytes")) as usize;
        Ok(self.take(n)?.to_vec())
    }
    fn string(&mut self) -> io::Result<String> {
        String::from_utf8(self.bytes()?).map_err(|_| invalid("name is not UTF-8"))
    }
}

fn encode(frame: &Frame) -> Vec<u8> {
    let mut out = Vec::new();
    match frame {
        Frame::Have(held) => {
            out.push(0);
            out.extend((held.len() as u32).to_be_bytes());
            for (name, h) in held {
                put_bytes(&mut out, name.as_bytes());
                out.extend(h.to_be_bytes());
            }
        }
        Frame::Put(name, content) => {
            out.push(1);
            put_bytes(&mut out, name.as_bytes());
            put_bytes(&mut out, content);
        }
        Frame::Del(name) => {
            out.push(2);
            put_bytes(&mut out, name.as_bytes());
        }
        Frame::Ack(name, held) => {
            out.push(3);
            put_bytes(&mut out, name.as_bytes());
            match held {
                Some(h) => {
                    out.push(1);
                    out.extend(h.to_be_bytes());
                }
                None => out.push(0),
            }
        }
    }
    out
}

fn decode(body: &[u8]) -> io::Result<Frame> {
    let mut r = Reader(body);
    let frame = match r.take(1)?[0] {
        0 => {
            let n = u32::from_be_bytes(r.take(4)?.try_into().expect("4 bytes"));
            let mut held = BTreeMap::new();
            for _ in 0..n {
                let name = r.string()?;
                held.insert(name, r.u64()?);
            }
            Frame::Have(held)
        }
        1 => Frame::Put(r.string()?, r.bytes()?),
        2 => Frame::Del(r.string()?),
        3 => {
            let name = r.string()?;
            let held = if r.take(1)?[0] == 1 {
                Some(r.u64()?)
            } else {
                None
            };
            Frame::Ack(name, held)
        }
        _ => return Err(invalid("unknown frame")),
    };
    if !r.0.is_empty() {
        return Err(invalid("trailing bytes"));
    }
    Ok(frame)
}

async fn write_frame(w: &mut (impl AsyncWrite + Unpin), frame: &Frame) -> io::Result<()> {
    let body = encode(frame);
    w.write_all(&(body.len() as u32).to_be_bytes()).await?;
    w.write_all(&body).await?;
    w.flush().await
}

async fn read_frame(r: &mut (impl AsyncRead + Unpin)) -> io::Result<Frame> {
    let mut len = [0u8; 4];
    r.read_exact(&mut len).await?;
    let n = u32::from_be_bytes(len) as usize;
    if n > MAX_FRAME {
        return Err(invalid("frame too large"));
    }
    let mut body = vec![0u8; n];
    r.read_exact(&mut body).await?;
    decode(&body)
}
