//! An in-memory stream between two machines that the simulation can cut after
//! any byte. As over TCP, the writer is told bytes were sent before they
//! arrive: a cut loses the bytes still in flight from a seeded point on, and
//! the receiver gets the rest, then an error. Bytes are never reordered or
//! changed. A link can also go silent: it carries nothing and reports no error,
//! as when a laptop sleeps or a network drops packets.

use std::collections::VecDeque;
use std::io;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};

use attnsync_link::Link;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

use crate::life::Life;
use crate::rng::Rng;

#[derive(Debug)]
pub struct Conn {
    st: Mutex<ConnState>,
}

#[derive(Debug)]
struct ConnState {
    /// `pipes[side]` carries what `side` writes.
    pipes: [Pipe; 2],
    cut: bool,
    /// Nothing arrives, the news of a cut included.
    silent: bool,
    /// The side that changed networks. It hears that the connection broke, and
    /// the other side hears nothing.
    left: Option<usize>,
    /// Where a cut ends what is in flight.
    rng: Rng,
}

impl ConnState {
    fn cut(&mut self) {
        self.cut = true;
        for p in &mut self.pipes {
            let keep = self.rng.index(p.buf.len() + 1);
            p.buf.truncate(keep);
            p.wake();
        }
    }
}

#[derive(Debug, Default)]
struct Pipe {
    buf: VecDeque<u8>,
    cap: usize,
    written: u64,
    cut_at: Option<u64>,
    shut: bool,
    reader_gone: bool,
    reader: Option<Waker>,
    writer: Option<Waker>,
}

impl Pipe {
    fn wake(&mut self) {
        if let Some(w) = self.reader.take() {
            w.wake();
        }
        if let Some(w) = self.writer.take() {
            w.wake();
        }
    }
}

impl Conn {
    /// Breaks the connection now, in both directions.
    pub fn cut(&self) {
        self.st.lock().expect("conn lock").cut();
    }

    /// Breaks the connection once `side` has sent `bytes` more bytes.
    pub fn cut_after(&self, side: usize, bytes: u64) {
        let mut st = self.st.lock().expect("conn lock");
        let pipe = &mut st.pipes[side];
        pipe.cut_at = Some(pipe.written + bytes);
    }

    /// From now on nothing arrives on either side, and neither side is told,
    /// not even when the other one closes or dies.
    pub fn silence(&self) {
        self.st.lock().expect("conn lock").silent = true;
    }

    /// Ends a silence: what was sent meanwhile arrives.
    pub fn resume(&self) {
        let mut st = self.st.lock().expect("conn lock");
        st.silent = false;
        for p in &mut st.pipes {
            p.wake();
        }
    }

    /// `side` changes networks: it hears that the connection broke, and can dial
    /// again. The other side hears nothing until a [`Conn::resume`], and then
    /// what was sent before.
    pub fn leave(&self, side: usize) {
        let mut st = self.st.lock().expect("conn lock");
        st.silent = true;
        st.left = Some(side);
        for p in &mut st.pipes {
            p.wake();
        }
    }

    /// How many bytes both sides have sent.
    pub fn sent(&self) -> u64 {
        let st = self.st.lock().expect("conn lock");
        st.pipes.iter().map(|p| p.written).sum()
    }

    pub fn is_cut(&self) -> bool {
        self.st.lock().expect("conn lock").cut
    }
}

/// One end of a connection. Side 0 is the first life given to [`connect`].
#[derive(Debug)]
pub struct SimLink {
    read: SimRead,
    write: SimWrite,
}

#[derive(Debug)]
pub struct SimRead {
    conn: Arc<Conn>,
    side: usize,
    life: Arc<Life>,
}

#[derive(Debug)]
pub struct SimWrite {
    conn: Arc<Conn>,
    side: usize,
    life: Arc<Life>,
}

/// Connects two machines' current lives. Each direction buffers up to
/// `buffer` bytes before the writer waits; `seed` picks what cuts lose.
pub fn connect(
    buffer: usize,
    seed: u64,
    a: &Arc<Life>,
    b: &Arc<Life>,
) -> (SimLink, SimLink, Arc<Conn>) {
    let pipe = || Pipe {
        cap: buffer,
        ..Pipe::default()
    };
    let conn = Arc::new(Conn {
        st: Mutex::new(ConnState {
            pipes: [pipe(), pipe()],
            cut: false,
            silent: false,
            left: None,
            rng: Rng::new(seed),
        }),
    });
    a.hold(&conn);
    b.hold(&conn);
    let end = |side: usize, life: &Arc<Life>| SimLink {
        read: SimRead {
            conn: conn.clone(),
            side,
            life: life.clone(),
        },
        write: SimWrite {
            conn: conn.clone(),
            side,
            life: life.clone(),
        },
    };
    (end(0, a), end(1, b), conn)
}

impl Link for SimLink {
    type Read = SimRead;
    type Write = SimWrite;

    fn split(self) -> (SimRead, SimWrite) {
        (self.read, self.write)
    }
}

fn broken() -> io::Error {
    io::Error::new(io::ErrorKind::ConnectionReset, "simulated connection cut")
}

impl AsyncRead for SimRead {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        out: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if self.life.is_dead() {
            return Poll::Ready(Err(broken()));
        }
        let mut st = self.conn.st.lock().expect("conn lock");
        if st.left == Some(self.side) {
            return Poll::Ready(Err(broken()));
        }
        let (cut, silent) = (st.cut, st.silent);
        let pipe = &mut st.pipes[1 - self.side];
        if silent {
            pipe.reader = Some(cx.waker().clone());
            return Poll::Pending;
        }
        if !pipe.buf.is_empty() {
            let n = pipe.buf.len().min(out.remaining());
            let (front, back) = pipe.buf.as_slices();
            let from_front = n.min(front.len());
            out.put_slice(&front[..from_front]);
            out.put_slice(&back[..n - from_front]);
            pipe.buf.drain(..n);
            if let Some(w) = pipe.writer.take() {
                w.wake();
            }
            return Poll::Ready(Ok(()));
        }
        if cut {
            return Poll::Ready(Err(broken()));
        }
        if pipe.shut {
            return Poll::Ready(Ok(()));
        }
        pipe.reader = Some(cx.waker().clone());
        Poll::Pending
    }
}

impl AsyncWrite for SimWrite {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        data: &[u8],
    ) -> Poll<io::Result<usize>> {
        if self.life.is_dead() {
            return Poll::Ready(Err(broken()));
        }
        let mut st = self.conn.st.lock().expect("conn lock");
        if st.left == Some(self.side) {
            return Poll::Ready(Err(broken()));
        }
        let silent = st.silent;
        if st.cut {
            // Behind a silence nobody hears of the cut, and nothing more arrives.
            return Poll::Ready(if silent {
                Ok(data.len())
            } else {
                Err(broken())
            });
        }
        let pipe = &mut st.pipes[self.side];
        if (pipe.reader_gone && !silent) || pipe.shut {
            return Poll::Ready(Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "simulated peer closed",
            )));
        }
        if data.is_empty() {
            return Poll::Ready(Ok(0));
        }
        let room = pipe.cap - pipe.buf.len();
        if room == 0 {
            pipe.writer = Some(cx.waker().clone());
            return Poll::Pending;
        }
        let mut n = room.min(data.len());
        if let Some(at) = pipe.cut_at {
            n = n.min(usize::try_from(at - pipe.written).unwrap_or(usize::MAX));
        }
        pipe.buf.extend(&data[..n]);
        pipe.written += n as u64;
        if let Some(w) = pipe.reader.take() {
            w.wake();
        }
        if pipe.cut_at == Some(pipe.written) {
            st.cut();
            if n == 0 {
                return Poll::Ready(if silent {
                    Ok(data.len())
                } else {
                    Err(broken())
                });
            }
        }
        Poll::Ready(Ok(n))
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let mut st = self.conn.st.lock().expect("conn lock");
        let pipe = &mut st.pipes[self.side];
        pipe.shut = true;
        pipe.wake();
        Poll::Ready(Ok(()))
    }
}

impl Drop for SimWrite {
    fn drop(&mut self) {
        let mut st = self.conn.st.lock().expect("conn lock");
        let pipe = &mut st.pipes[self.side];
        pipe.shut = true;
        pipe.wake();
    }
}

impl Drop for SimRead {
    fn drop(&mut self) {
        let mut st = self.conn.st.lock().expect("conn lock");
        let pipe = &mut st.pipes[1 - self.side];
        pipe.reader_gone = true;
        pipe.wake();
    }
}
