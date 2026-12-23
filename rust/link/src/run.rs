//! Carries frames over one connection until it ends.

use std::fmt;
use std::io;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use attnsync_clock::{Clock, Instant};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::Link;
use crate::frame::{Frame, MAX_FRAME_BYTES, Msg, PREAMBLE};

/// Room made for each read.
const READ_BYTES: usize = 64 << 10;

/// When a connection counts as dead. `ping_every` is well below the peer's
/// `deadline`.
#[derive(Clone, Copy, Debug)]
pub struct Timing {
    /// Something is sent at least this often.
    pub ping_every: Duration,
    /// The connection ends when not one byte arrives for this long, by [`Heard`].
    pub deadline: Duration,
}

/// When the last byte of a connection arrived. A machine that sleeps can stop its
/// monotonic clock, and people set the wall clock back. So it is noted on both,
/// and the longer silence counts.
#[derive(Clone, Debug)]
pub struct Heard(Arc<Mutex<(Instant, SystemTime)>>);

impl Heard {
    /// For a connection that starts now.
    pub fn now<C: Clock>(clock: &C) -> Self {
        Self(Arc::new(Mutex::new((clock.instant(), clock.now()))))
    }

    /// Something arrived.
    pub fn note<C: Clock>(&self, clock: &C) {
        *self.0.lock().expect("heard lock") = (clock.instant(), clock.now());
    }

    /// Whoever says something about the peer asks this first. After a sleep, the
    /// connection itself may take until its next look to end.
    pub fn silence<C: Clock>(&self, clock: &C) -> Duration {
        let (instant, wall) = *self.0.lock().expect("heard lock");
        let by_wall = clock.now().duration_since(wall).unwrap_or_default();
        clock.instant().duration_since(instant).max(by_wall)
    }
}

/// Why a connection ended.
#[derive(Debug)]
pub enum Ended {
    /// Every [`Outbox`] is gone, all that they took is sent, and the peer closed
    /// after that.
    Finished,
    /// The peer closed the stream after a whole frame.
    PeerClosed,
    Cut(io::Error),
    /// Nothing arrived for the deadline.
    Silent,
    OtherVersion,
    /// The peer sent something that it may not.
    Invalid(String),
    Cancelled,
}

impl fmt::Display for Ended {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Finished => write!(f, "this side finished"),
            Self::PeerClosed => write!(f, "the peer closed the connection"),
            Self::Cut(e) => write!(f, "the connection broke: {e}"),
            Self::Silent => write!(f, "the peer went silent"),
            Self::OtherVersion => write!(
                f,
                "the peer speaks another version of attnsync: update the older machine"
            ),
            Self::Invalid(what) => write!(f, "the peer broke the protocol: {what}"),
            Self::Cancelled => write!(f, "cancelled"),
        }
    }
}

/// The connection has ended, so nothing can be sent.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Gone;

/// Where the engine puts frames to send. Each kind of frame has one place, so a
/// sender waits while the peer is slow, and senders take turns.
#[derive(Clone, Debug)]
pub struct Outbox {
    frames: mpsc::Sender<Frame>,
    pieces: mpsc::Sender<Frame>,
}

/// The other end of an [`Outbox`], for [`run`].
#[derive(Debug)]
pub struct Outgoing {
    frames: mpsc::Receiver<Frame>,
    pieces: mpsc::Receiver<Frame>,
}

pub fn outbox() -> (Outbox, Outgoing) {
    let (frames, frames_out) = mpsc::channel(1);
    let (pieces, pieces_out) = mpsc::channel(1);
    (
        Outbox { frames, pieces },
        Outgoing {
            frames: frames_out,
            pieces: pieces_out,
        },
    )
}

impl Outbox {
    /// Waits until the frame is the next of its kind. When it returns, the peer may
    /// still never get it: only an answer says that it did.
    ///
    /// A piece of a file goes only when no other frame waits. So at most one piece
    /// is ahead of a frame, and a frame can overtake a piece that the same sender
    /// sent before it. Never call this where frames arrive: two machines that send
    /// at once would wait for each other.
    pub async fn send(&self, frame: Frame) -> Result<(), Gone> {
        let to = match frame {
            Frame::Folder(_, Msg::Piece { .. }) => &self.pieces,
            _ => &self.frames,
        };
        to.send(frame).await.map_err(|_| Gone)
    }

    /// Waits until a frame that is no piece can go. The frame itself then goes without a
    /// wait, so whoever notes what it sends is never stopped between the two.
    pub async fn place(&self) -> Result<Place<'_>, Gone> {
        self.frames.reserve().await.map(Place).map_err(|_| Gone)
    }
}

/// Room for one frame that is no piece of a file.
#[derive(Debug)]
pub struct Place<'a>(mpsc::Permit<'a, Frame>);

impl Place<'_> {
    pub fn send(self, frame: Frame) {
        self.0.send(frame);
    }
}

/// Sends what `outgoing` brings and gives `on_frame` each frame that arrives,
/// until the connection ends. `on_frame` cannot wait, so this side always reads.
/// It has to be short, because nothing is sent meanwhile. An error from it says
/// what the peer did wrong, and ends the connection.
pub async fn run<L: Link, C: Clock>(
    link: L,
    clock: &C,
    timing: Timing,
    heard: Heard,
    outgoing: Outgoing,
    on_frame: impl FnMut(Frame) -> Result<(), String>,
    ctx: &CancellationToken,
) -> Ended {
    tokio::select! {
        biased;
        () = ctx.cancelled() => Ended::Cancelled,
        ended = carry(link, clock, timing, heard, outgoing, on_frame) => ended,
    }
}

async fn carry<L: Link, C: Clock>(
    link: L,
    clock: &C,
    timing: Timing,
    heard: Heard,
    outgoing: Outgoing,
    on_frame: impl FnMut(Frame) -> Result<(), String>,
) -> Ended {
    let (read, write) = link.split();
    let receive = receive(read, clock, timing, &heard, on_frame);
    tokio::pin!(receive);
    let all_sent = tokio::select! {
        biased;
        ended = &mut receive => return ended,
        sent = send(write, clock, timing.ping_every, outgoing) => match sent {
            Ok(all) => all,
            Err(own_fault) => return own_fault,
        },
    };
    // What the peer sent before it closed can still be on its way. To close now
    // could also take back what this side has just sent.
    match receive.await {
        Ended::PeerClosed if all_sent => Ended::Finished,
        ended => ended,
    }
}

async fn receive<R: AsyncRead + Unpin, C: Clock>(
    mut read: R,
    clock: &C,
    timing: Timing,
    heard: &Heard,
    mut on_frame: impl FnMut(Frame) -> Result<(), String>,
) -> Ended {
    let mut greeted = false;
    let mut buf = Vec::new();
    loop {
        let mut rest = buf.as_slice();
        if !greeted {
            let known = rest.len().min(PREAMBLE.len());
            if rest[..known] != PREAMBLE[..known] {
                return Ended::OtherVersion;
            }
            if let Some(after) = rest.strip_prefix(&PREAMBLE) {
                greeted = true;
                rest = after;
            }
        }
        if greeted {
            loop {
                let (frame, after) = match split_frame(rest) {
                    Ok(Some(split)) => split,
                    Ok(None) => break,
                    Err(what) => return Ended::Invalid(what),
                };
                // One of no bytes is a ping, which says only that the peer lives.
                if !frame.is_empty()
                    && let Err(what) = decode(frame).and_then(&mut on_frame)
                {
                    return Ended::Invalid(what);
                }
                rest = after;
            }
        }
        let used = buf.len() - rest.len();
        buf.drain(..used);

        // This side sends in between: its greeting before it hears that the peer
        // has another version, and its frames when the peer never stops.
        tokio::task::yield_now().await;
        buf.reserve(READ_BYTES);
        let read = loop {
            let left = timing.deadline.saturating_sub(heard.silence(clock));
            // A timer does not run while the machine sleeps, so none is long.
            let look_at = clock.instant() + left.min(timing.ping_every);
            let read = tokio::select! {
                biased;
                read = read.read_buf(&mut buf) => Some(read),
                () = clock.sleep_until(look_at) => None,
            };
            // Also when something came: it may have waited here since before the
            // machine slept.
            if heard.silence(clock) >= timing.deadline {
                return Ended::Silent;
            }
            if let Some(read) = read {
                break read;
            }
        };
        heard.note(clock);
        match read {
            Ok(0) if buf.is_empty() && greeted => return Ended::PeerClosed,
            Ok(0) => return Ended::Cut(io::ErrorKind::UnexpectedEof.into()),
            Ok(_) => {}
            Err(e) => return Ended::Cut(e),
        }
    }
}

/// The bytes of a frame, and those behind it.
type Split<'a> = (&'a [u8], &'a [u8]);

/// Takes off the first frame, if all of it is there.
fn split_frame(bytes: &[u8]) -> Result<Option<Split<'_>>, String> {
    let Some((len, rest)) = bytes.split_first_chunk() else {
        return Ok(None);
    };
    let len = u32::from_le_bytes(*len) as usize;
    if len > MAX_FRAME_BYTES {
        return Err(format!("a frame of {len} bytes"));
    }
    Ok(rest.split_at_checked(len))
}

fn decode(bytes: &[u8]) -> Result<Frame, String> {
    match postcard::take_from_bytes(bytes) {
        Ok((frame, [])) => Ok(frame),
        Ok((_, more)) => Err(format!("{} bytes behind a frame", more.len())),
        Err(e) => Err(format!("a frame that nobody can read: {e}")),
    }
}

/// Fills `buf` with the frame, or with a ping.
fn encode(frame: Option<&Frame>, mut buf: Vec<u8>) -> io::Result<Vec<u8>> {
    const PREFIX: usize = size_of::<u32>();
    buf.clear();
    buf.extend([0; PREFIX]);
    if let Some(frame) = frame {
        buf = postcard::to_extend(frame, buf).map_err(io::Error::other)?;
    }
    let len = buf.len() - PREFIX;
    match u32::try_from(len) {
        Ok(prefix) if len <= MAX_FRAME_BYTES => {
            buf[..PREFIX].copy_from_slice(&prefix.to_le_bytes());
            Ok(buf)
        }
        _ => Err(io::Error::other(format!(
            "this side has a frame of {len} bytes to send"
        ))),
    }
}

/// Returns whether the stream took everything and is closed. If it did not, the
/// read says why. An error is a frame that this side should not have made.
async fn send<W: AsyncWrite + Unpin, C: Clock>(
    mut write: W,
    clock: &C,
    ping_every: Duration,
    mut outgoing: Outgoing,
) -> Result<bool, Ended> {
    if write.write_all(&PREAMBLE).await.is_err() {
        return Ok(false);
    }
    let mut buf = Vec::new();
    while write.flush().await.is_ok() {
        let ping_at = clock.instant() + ping_every;
        let frame = tokio::select! {
            biased;
            frame = outgoing.next() => match frame {
                Some(frame) => Some(frame),
                None => return Ok(write.shutdown().await.is_ok()),
            },
            () = clock.sleep_until(ping_at) => None,
        };
        buf = encode(frame.as_ref(), buf).map_err(Ended::Cut)?;
        if write.write_all(&buf).await.is_err() {
            break;
        }
    }
    Ok(false)
}

impl Outgoing {
    /// The next frame to send, or `None` once every [`Outbox`] is gone. Loses
    /// nothing when it is dropped.
    async fn next(&mut self) -> Option<Frame> {
        tokio::select! {
            biased;
            Some(frame) = self.frames.recv() => Some(frame),
            Some(piece) = self.pieces.recv() => Some(piece),
            else => None,
        }
    }
}
