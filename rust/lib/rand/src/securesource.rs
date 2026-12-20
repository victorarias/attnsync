use std::io::{self, BufRead as _, BufReader, Read};

use parking_lot::Mutex;

/// The secureSource is a math/rand.Source + io.Reader that reads bytes from
/// crypto/rand.Reader. It means we can use the convenience functions
/// provided by math/rand.Rand on top of a secure source of numbers. It is
/// concurrency safe for ease of use.
pub struct SecureSource {
    mut_: Mutex<Inner>,
}

struct Inner {
    rd: BufReader<CryptoReader>,
    buf: [u8; 8],
}

/// Go's `crypto/rand.Reader`: the operating system's random source.
struct CryptoReader;

impl Read for CryptoReader {
    fn read(&mut self, p: &mut [u8]) -> io::Result<usize> {
        getrandom::fill(p)?;
        Ok(p.len())
    }
}

// Go's bufio.NewReader default size.
const BUFIO_DEFAULT_SIZE: usize = 4096;

impl SecureSource {
    pub(crate) fn new() -> SecureSource {
        SecureSource {
            // Using buffering on top of the rand.Reader increases our
            // performance by about 20%, even though it means we must use
            // locking.
            mut_: Mutex::new(Inner {
                rd: BufReader::with_capacity(BUFIO_DEFAULT_SIZE, CryptoReader),
                buf: [0; 8],
            }),
        }
    }

    pub fn int63(&self) -> i64 {
        (self.uint64() & ((1 << 63) - 1)) as i64
    }

    pub fn uint64(&self) -> u64 {
        // Read eight bytes of entropy from the buffered, secure random number
        // generator. The buffered reader isn't concurrency safe, so we lock
        // around that.
        let mut s = self.mut_.lock();
        let Inner { rd, buf } = &mut *s;
        if let Err(err) = rd.read_exact(buf) {
            panic!("randomness failure: {err}");
        }
        u64::from_le_bytes(*buf)
    }

    // What math/rand.Rand computes on top of the source.

    /// math/rand's `Int31`.
    fn int31(&self) -> i32 {
        (self.int63() >> 32) as i32
    }

    /// math/rand's `Uint32`.
    fn uint32(&self) -> u32 {
        (self.int63() >> 31) as u32
    }

    /// math/rand's `Int63n`.
    pub fn int63n(&self, n: i64) -> i64 {
        if n <= 0 {
            panic!("invalid argument to Int63n");
        }
        if n & (n - 1) == 0 {
            // n is power of two, can mask
            return self.int63() & (n - 1);
        }
        let max = ((1u64 << 63) - 1 - (1u64 << 63) % n as u64) as i64;
        let mut v = self.int63();
        while v > max {
            v = self.int63();
        }
        v % n
    }

    /// math/rand's `Int31n`.
    fn int31n_exported(&self, n: i32) -> i32 {
        if n <= 0 {
            panic!("invalid argument to Int31n");
        }
        if n & (n - 1) == 0 {
            // n is power of two, can mask
            return self.int31() & (n - 1);
        }
        let max = ((1u32 << 31) - 1 - (1u32 << 31) % n as u32) as i32;
        let mut v = self.int31();
        while v > max {
            v = self.int31();
        }
        v % n
    }

    /// math/rand's unexported `int31n` (Lemire's method), used by Shuffle.
    fn int31n(&self, n: i32) -> i32 {
        let mut v = self.uint32();
        let mut prod = v as u64 * n as u64;
        let mut low = prod as u32;
        if low < n as u32 {
            let thresh = (n as u32).wrapping_neg() % n as u32;
            while low < thresh {
                v = self.uint32();
                prod = v as u64 * n as u64;
                low = prod as u32;
            }
        }
        (prod >> 32) as i32
    }

    /// math/rand's `Intn`.
    pub fn intn(&self, n: i64) -> i64 {
        if n <= 0 {
            panic!("invalid argument to Intn");
        }
        if n <= i32::MAX as i64 {
            return self.int31n_exported(n as i32) as i64;
        }
        self.int63n(n)
    }

    /// math/rand's `Shuffle`.
    pub fn shuffle(&self, n: usize, mut swap: impl FnMut(usize, usize)) {
        let mut i = n as i64 - 1;
        while i > (1 << 31) - 1 - 1 {
            let j = self.int63n(i + 1);
            swap(i as usize, j as usize);
            i -= 1;
        }
        while i > 0 {
            let j = self.int31n((i + 1) as i32);
            swap(i as usize, j as usize);
            i -= 1;
        }
    }
}

// Go's `Seed` panics ("SecureSource is not seedable"); there is no Seed here.

/// Go's `Read`: one read from the buffered reader, which may return fewer
/// bytes than asked for.
impl Read for &SecureSource {
    fn read(&mut self, p: &mut [u8]) -> io::Result<usize> {
        let mut s = self.mut_.lock();
        // bufio.Reader.Read: large reads with an empty buffer bypass it.
        if s.rd.buffer().is_empty() && p.len() >= BUFIO_DEFAULT_SIZE {
            return s.rd.get_mut().read(p);
        }
        let n = {
            let available = s.rd.fill_buf()?;
            let n = available.len().min(p.len());
            p[..n].copy_from_slice(&available[..n]);
            n
        };
        s.rd.consume(n);
        Ok(n)
    }
}
