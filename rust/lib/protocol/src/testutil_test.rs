//! The parts of Go's `lib/testutil` and `io.Pipe` these tests use.

use std::collections::VecDeque;
use std::io::{self, Read, Write};
use std::sync::Arc;

use go::errors::Error;
use go::sync::Done;
use parking_lot::{Condvar, Mutex};

use crate::protocol::Closer;

/// Go's `testutil.NoopCloser`.
pub(crate) struct NoopCloser;

impl Closer for NoopCloser {
    fn close(&self) -> Result<(), Error> {
        Ok(())
    }
}

/// Go's `testutil.BlockingRW`: reads and writes block until it is closed,
/// then fail.
#[derive(Clone)]
pub(crate) struct BlockingRW {
    c: Arc<Done>,
}

pub(crate) fn new_blocking_rw() -> BlockingRW {
    BlockingRW {
        c: Arc::new(Done::new()),
    }
}

impl Read for BlockingRW {
    fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
        self.c.wait();
        Err(io::Error::other("closed"))
    }
}

impl Write for BlockingRW {
    fn write(&mut self, _: &[u8]) -> io::Result<usize> {
        self.c.wait();
        Err(io::Error::other("closed"))
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl Closer for BlockingRW {
    fn close(&self) -> Result<(), Error> {
        if !self.c.is_closed() {
            self.c.close();
        }
        Ok(())
    }
}

/// Go's `testutil.NoopRW`.
pub(crate) struct NoopRW;

impl Read for NoopRW {
    fn read(&mut self, p: &mut [u8]) -> io::Result<usize> {
        Ok(p.len())
    }
}

impl Write for NoopRW {
    fn write(&mut self, p: &[u8]) -> io::Result<usize> {
        Ok(p.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Go's `io.Pipe`, buffered: a write never waits for the reader. Closing
/// the reader fails later writes and a waiting read; closing the writer
/// ends reads with EOF once the buffer is drained.
pub(crate) fn pipe() -> (PipeReader, PipeWriter) {
    let p = Arc::new(Pipe {
        st: Mutex::new(PipeState::default()),
        cv: Condvar::new(),
    });
    (PipeReader(p.clone()), PipeWriter(p))
}

struct Pipe {
    st: Mutex<PipeState>,
    cv: Condvar,
}

#[derive(Default)]
struct PipeState {
    buf: VecDeque<u8>,
    rclosed: bool,
    wclosed: bool,
}

fn closed_pipe() -> io::Error {
    io::Error::new(io::ErrorKind::BrokenPipe, "io: read/write on closed pipe")
}

#[derive(Clone)]
pub(crate) struct PipeReader(Arc<Pipe>);

#[derive(Clone)]
pub(crate) struct PipeWriter(Arc<Pipe>);

impl Read for PipeReader {
    fn read(&mut self, p: &mut [u8]) -> io::Result<usize> {
        let mut st = self.0.st.lock();
        loop {
            if st.rclosed {
                return Err(closed_pipe());
            }
            if !st.buf.is_empty() {
                let n = p.len().min(st.buf.len());
                for (dst, src) in p.iter_mut().zip(st.buf.drain(..n)) {
                    *dst = src;
                }
                return Ok(n);
            }
            if st.wclosed {
                return Ok(0);
            }
            self.0.cv.wait(&mut st);
        }
    }
}

impl Write for PipeWriter {
    fn write(&mut self, p: &[u8]) -> io::Result<usize> {
        let mut st = self.0.st.lock();
        if st.rclosed || st.wclosed {
            return Err(closed_pipe());
        }
        st.buf.extend(p);
        self.0.cv.notify_all();
        Ok(p.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl Closer for PipeReader {
    fn close(&self) -> Result<(), Error> {
        self.0.st.lock().rclosed = true;
        self.0.cv.notify_all();
        Ok(())
    }
}

impl Closer for PipeWriter {
    fn close(&self) -> Result<(), Error> {
        self.0.st.lock().wclosed = true;
        self.0.cv.notify_all();
        Ok(())
    }
}

/// Go's `t.Cleanup`: the functions run in reverse order when it drops.
#[derive(Default)]
pub(crate) struct Cleanup(Vec<Box<dyn FnOnce()>>);

impl Cleanup {
    pub(crate) fn add(&mut self, f: impl FnOnce() + 'static) {
        self.0.push(Box::new(f));
    }
}

impl Drop for Cleanup {
    fn drop(&mut self) {
        while let Some(f) = self.0.pop() {
            f();
        }
    }
}
