//! Files between two machines. Whoever needs one asks for it, one piece at a time, and
//! the other side only answers.

use std::collections::{BTreeMap, VecDeque};
use std::sync::Mutex;
use std::sync::atomic::{AtomicU32, Ordering};

use attnsync_clock::Clock;
use attnsync_disk::{Disk, DiskFile, FolderError, StagedFile, SwapError};
use attnsync_kernel::{Hash, Kind, RelPath};
use attnsync_link::{Entry, Frame, GetId, Msg, Port};
use tokio::sync::{Semaphore, oneshot};

use crate::conn::{Conn, End, Mailbox};
use crate::open::{Open, Partial, PartialKey, View};

/// How a file is cut. Both sides count in it, so another size needs a new version of
/// the stream. Receipt (2026-12-23, the middle of 5 runs): 200 MB over a link with 20 ms
/// there and back take 6.2 s, with pieces of 32 KiB 21 s, and with 512 KiB 3.4 s. Without a
/// delay it is 2.4, 4.3 and 2.7 s. Larger pieces make a note wait longer on a slow link.
pub const PIECE_BYTES: u64 = 128 << 10;

/// Pieces asked for and not here yet, over all folders of a connection. A note waits
/// behind at most this many pieces of a large file. One file has at most as many that are
/// not written yet, or a slow disk would leave the rest of the file waiting in memory.
/// With 32 the 200 MB above take 3.1 s and not 6.2 s. But over 10 Mbit/s a note would wait
/// 3.4 s and not 0.8 s, and notes come first.
const PIECES_ON_THE_WAY: usize = 8;

type Arrived = Option<(u32, Hash, Vec<u8>)>;

/// The pieces that this side has asked for and the peer has not answered.
pub struct Transfers {
    asked: Mutex<BTreeMap<GetId, Asked>>,
    last: AtomicU32,
    /// It serves in the order of asking, so the next piece goes to each transfer in
    /// turn. A piece has its place until it is here, also if its transfer has ended:
    /// the peer still sends it.
    room: Semaphore,
}

struct Asked {
    port: Port,
    waiting: oneshot::Sender<Arrived>,
}

impl Default for Transfers {
    fn default() -> Self {
        Self {
            asked: Mutex::default(),
            last: AtomicU32::new(0),
            room: Semaphore::new(PIECES_ON_THE_WAY),
        }
    }
}

impl Transfers {
    /// Notes a piece that is asked for next, in a place that the caller has taken from
    /// `room` for good.
    fn ask(&self, port: Port) -> (GetId, oneshot::Receiver<Arrived>) {
        let id = GetId(self.last.fetch_add(1, Ordering::Relaxed));
        let (waiting, answer) = oneshot::channel();
        let asked = Asked { port, waiting };
        self.asked.lock().expect("transfers lock").insert(id, asked);
        (id, answer)
    }

    /// An answer that nobody waits for any more is dropped.
    pub fn arrived(&self, id: GetId, piece: Arrived) {
        let asked = self.asked.lock().expect("transfers lock").remove(&id);
        if let Some(asked) = asked {
            self.room.add_permits(1);
            let _ = asked.waiting.send(piece);
        }
    }

    /// Nothing more comes for the folder on `port`.
    pub fn closed(&self, port: Port) {
        let mut asked = self.asked.lock().expect("transfers lock");
        let before = asked.len();
        asked.retain(|_, asked| asked.port != port);
        self.room.add_permits(before - asked.len());
    }
}

/// Why a file did not arrive.
#[derive(Debug)]
pub enum NotFetched {
    /// The peer no longer has that content.
    NotThere,
    /// What came is not what was asked for.
    Wrong(String),
    Folder(FolderError),
    Gone,
}

impl From<End> for NotFetched {
    fn from(_: End) -> Self {
        NotFetched::Gone
    }
}

/// Puts a partial file back when its transfer is dropped, for the next one.
struct Kept<'a, D: Disk, C: Clock> {
    open: &'a Open<D, C>,
    key: PartialKey,
    partial: Option<Partial<D>>,
}

impl<D: Disk, C: Clock> Drop for Kept<'_, D, C> {
    fn drop(&mut self) {
        if let Some(partial) = self.partial.take() {
            self.open.keep_partial(self.key.clone(), partial);
        }
    }
}

/// Brings the file `entry` of the peer into the stage.
pub async fn fetch<D: Disk, C: Clock>(
    conn: &Conn,
    port: Port,
    open: &Open<D, C>,
    entry: &Entry,
) -> Result<StagedFile, NotFetched> {
    let Kind::File { hash, exec } = &entry.kind else {
        return Err(NotFetched::Wrong("not a file".into()));
    };
    let pieces = u32::try_from(entry.size.div_ceil(PIECE_BYTES))
        .map_err(|_| NotFetched::Wrong(format!("a file of {} bytes", entry.size)))?;
    let key = (conn.peer.clone(), entry.path.clone(), *hash);
    let partial = open.take_partial(&key);
    if partial.is_none()
        && pieces > 0
        && let Some(copy) = copy_here(open, entry, *hash, *exec).await
    {
        return Ok(copy);
    }
    let partial = match partial {
        Some(partial) => partial,
        None => Partial {
            writer: open
                .folder
                .begin_stage(entry.size)
                .await
                .map_err(NotFetched::Folder)?,
            next_piece: 0,
        },
    };
    let mut kept = Kept {
        open,
        key,
        partial: Some(partial),
    };
    let arrived = receive(conn, port, entry, *hash, pieces, &mut kept).await;
    if !matches!(arrived, Ok(()) | Err(NotFetched::Gone)) {
        // The rest of it will never come.
        kept.partial = None;
    }
    arrived?;
    let whole = kept.partial.take().expect("only a drop takes it").writer;
    let hash = attnsync_store::Hash(hash.0);
    match whole.finish(hash, *exec, entry.mtime).await {
        Ok(staged) => Ok(staged),
        Err(SwapError::HashMismatch { .. }) => Err(NotFetched::Wrong(
            "the file changed while it was on its way".into(),
        )),
        Err(e) => Err(NotFetched::Folder(FolderError::Swap(e))),
    }
}

/// Makes the file out of one that is here already, as after a move. None if there is
/// none, or it cannot be read, or it has changed: only the content that arrives in the
/// stage counts.
async fn copy_here<D: Disk, C: Clock>(
    open: &Open<D, C>,
    entry: &Entry,
    hash: Hash,
    exec: bool,
) -> Option<StagedFile> {
    let view = open.view();
    let from = open.folder.root().join(view.file_with(&hash)?.as_str());
    // Before anything else: in a move, the old name is about to go. An open file stays.
    let mut file = open.disk.open(&from).await.ok()?;
    let mut writer = open.folder.begin_stage(entry.size).await.ok()?;
    let mut done = 0;
    while done < entry.size {
        let len = usize::try_from(PIECE_BYTES.min(entry.size - done)).ok()?;
        let bytes = file.read_at(done, len).await.ok()?;
        if bytes.is_empty() {
            return None;
        }
        writer.write_chunk(&bytes).await.ok()?;
        done += bytes.len() as u64;
    }
    let hash = attnsync_store::Hash(hash.0);
    writer.finish(hash, exec, entry.mtime).await.ok()
}

async fn receive<D: Disk, C: Clock>(
    conn: &Conn,
    port: Port,
    entry: &Entry,
    hash: Hash,
    pieces: u32,
    kept: &mut Kept<'_, D, C>,
) -> Result<(), NotFetched> {
    let transfers = &conn.transfers;
    let partial = kept.partial.as_mut().expect("only a drop takes it");
    let mut asked: VecDeque<(u32, oneshot::Receiver<Arrived>)> = VecDeque::new();
    let mut next = partial.next_piece;
    while partial.next_piece < pieces {
        while next < pieces && asked.len() < PIECES_ON_THE_WAY {
            let room = if asked.is_empty() {
                transfers.room.acquire().await.ok()
            } else {
                transfers.room.try_acquire().ok()
            };
            // Others wait for their turn too.
            let Some(room) = room else { break };
            let place = conn.place().await?;
            // From here on the piece will come, so nothing may wait before the question
            // is out: a transfer can end at every wait.
            room.forget();
            let (id, answer) = transfers.ask(port);
            asked.push_back((next, answer));
            let get = Msg::Get {
                id,
                path: entry.path.clone(),
                hash,
                piece: next,
            };
            place.send(Frame::Folder(port, get));
            next += 1;
        }
        let (expected, answer) = asked.pop_front().expect("one was asked for");
        let (piece, piece_hash, bytes) = match answer.await {
            Ok(Some(arrived)) => arrived,
            Ok(None) => return Err(NotFetched::NotThere),
            Err(_) => return Err(NotFetched::Gone),
        };
        let len = piece_len(entry.size, expected);
        if piece != expected
            || bytes.len() as u64 != len
            || *blake3::hash(&bytes).as_bytes() != piece_hash.0
        {
            let what = format!("piece {expected} is not what its sender says");
            return Err(NotFetched::Wrong(what));
        }
        partial
            .writer
            .write_chunk(&bytes)
            .await
            .map_err(|e| NotFetched::Folder(FolderError::Swap(e)))?;
        partial.next_piece += 1;
    }
    Ok(())
}

fn piece_len(size: u64, piece: u32) -> u64 {
    size.saturating_sub(u64::from(piece) * PIECE_BYTES)
        .min(PIECE_BYTES)
}

#[derive(Debug)]
struct Get {
    id: GetId,
    path: RelPath,
    hash: Hash,
    piece: u32,
}

/// The pieces that the peer has asked for.
#[derive(Debug, Default)]
pub struct Gets(Mailbox<VecDeque<Get>>);

impl Gets {
    pub fn asked(&self, id: GetId, path: RelPath, hash: Hash, piece: u32) -> Result<(), String> {
        self.0.put(|gets| {
            if gets.len() == PIECES_ON_THE_WAY {
                return Err("asks for too many pieces at once".into());
            }
            gets.push_back(Get {
                id,
                path,
                hash,
                piece,
            });
            Ok(())
        })
    }

    /// Answers until the connection or the folder ends.
    pub async fn serve<D: Disk, C: Clock>(
        &self,
        conn: &Conn,
        port: Port,
        open: &Open<D, C>,
    ) -> End {
        loop {
            let get = self.0.take(VecDeque::pop_front).await;
            let sent = match read_piece(open, &get).await {
                Ok(Some(bytes)) => {
                    let msg = Msg::Piece {
                        id: get.id,
                        piece: get.piece,
                        hash: Hash(*blake3::hash(&bytes).as_bytes()),
                        bytes,
                    };
                    conn.send(port, msg).await
                }
                Ok(None) => conn.send(port, Msg::NotThere { id: get.id }).await,
                Err(e) => Err(e.into()),
            };
            if let Err(end) = sent {
                return end;
            }
        }
    }
}

/// None if the file no longer holds that content.
async fn read_piece<D: Disk, C: Clock>(
    open: &Open<D, C>,
    get: &Get,
) -> Result<Option<Vec<u8>>, FolderError> {
    if let Some(bytes) = read_as_in(open, &open.view(), get).await {
        return Ok(Some(bytes));
    }
    // A new time on the same content is no change to tell anybody, so the view can
    // be older than the file.
    let view = open.look_again().await?;
    Ok(read_as_in(open, &view, get).await)
}

/// Reads the piece if the file is the one in `view`, before the read and after it.
async fn read_as_in<D: Disk, C: Clock>(
    open: &Open<D, C>,
    view: &View,
    get: &Get,
) -> Option<Vec<u8>> {
    let row = view.rows.get(&get.path)?;
    if !matches!(&row.kind, Kind::File { hash, .. } if *hash == get.hash) {
        return None;
    }
    let abs = open.folder.root().join(get.path.as_str());
    let mut file = open.disk.open(&abs).await.ok()?;
    if !row.is_of(&file.meta().await.ok()?) {
        return None;
    }
    let len = piece_len(row.size, get.piece);
    let offset = u64::from(get.piece) * PIECE_BYTES;
    let bytes = file
        .read_at(offset, usize::try_from(len).ok()?)
        .await
        .ok()?;
    let unchanged = row.is_of(&file.meta().await.ok()?);
    (unchanged && bytes.len() as u64 == len).then_some(bytes)
}
