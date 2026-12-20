use std::io::{self, Read, Write};
use std::sync::atomic::{AtomicI64, Ordering};

use go::time::{self, Time};
use parking_lot::Mutex;

/// Go's `countingReader`: the reader is behind a lock taken only by the one
/// thread that reads, so the counters can be read from any thread.
pub(crate) struct CountingReader {
    reader: Mutex<Box<dyn Read + Send>>,

    tot: AtomicI64,  // bytes
    last: AtomicI64, // unix nanos
}

static TOTAL_INCOMING: AtomicI64 = AtomicI64::new(0);
static TOTAL_OUTGOING: AtomicI64 = AtomicI64::new(0);

impl CountingReader {
    pub(crate) fn new(reader: Box<dyn Read + Send>) -> CountingReader {
        CountingReader {
            reader: Mutex::new(reader),
            tot: AtomicI64::new(0),
            last: AtomicI64::new(0),
        }
    }

    pub(crate) fn read(&self, bs: &mut [u8]) -> io::Result<usize> {
        let res = self.reader.lock().read(bs);
        let n = *res.as_ref().unwrap_or(&0) as i64;
        self.tot.fetch_add(n, Ordering::Relaxed);
        TOTAL_INCOMING.fetch_add(n, Ordering::Relaxed);
        self.last.store(time::now().unix_nano(), Ordering::Relaxed);
        res
    }

    pub(crate) fn tot(&self) -> i64 {
        self.tot.load(Ordering::Relaxed)
    }

    pub(crate) fn last(&self) -> Time {
        time::unix(0, self.last.load(Ordering::Relaxed))
    }
}

/// So that `read_full` can read from it.
impl Read for &CountingReader {
    fn read(&mut self, bs: &mut [u8]) -> io::Result<usize> {
        CountingReader::read(self, bs)
    }
}

/// Go's `countingWriter`.
pub(crate) struct CountingWriter {
    writer: Mutex<Box<dyn Write + Send>>,

    tot: AtomicI64,  // bytes
    last: AtomicI64, // unix nanos
}

impl CountingWriter {
    pub(crate) fn new(writer: Box<dyn Write + Send>) -> CountingWriter {
        CountingWriter {
            writer: Mutex::new(writer),
            tot: AtomicI64::new(0),
            last: AtomicI64::new(0),
        }
    }

    /// Go's `Write` on an `io.Writer`: all of `bs`, or an error with the
    /// count written before it.
    pub(crate) fn write(&self, bs: &[u8]) -> (usize, io::Result<()>) {
        let mut w = self.writer.lock();
        let mut n = 0;
        let mut res = Ok(());
        while n < bs.len() {
            match w.write(&bs[n..]) {
                Ok(0) => {
                    res = Err(io::Error::from(io::ErrorKind::WriteZero));
                    break;
                }
                Ok(k) => n += k,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                Err(e) => {
                    res = Err(e);
                    break;
                }
            }
        }
        if res.is_ok() {
            res = w.flush();
        }
        drop(w);
        self.tot.fetch_add(n as i64, Ordering::Relaxed);
        TOTAL_OUTGOING.fetch_add(n as i64, Ordering::Relaxed);
        self.last.store(time::now().unix_nano(), Ordering::Relaxed);
        (n, res)
    }

    pub(crate) fn tot(&self) -> i64 {
        self.tot.load(Ordering::Relaxed)
    }

    pub(crate) fn last(&self) -> Time {
        time::unix(0, self.last.load(Ordering::Relaxed))
    }
}

pub fn total_in_out() -> (i64, i64) {
    (
        TOTAL_INCOMING.load(Ordering::Relaxed),
        TOTAL_OUTGOING.load(Ordering::Relaxed),
    )
}
