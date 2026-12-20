// Conversion of lib/scanner/blocks.go.

use std::io::{ErrorKind, Read};

use go::context::Context;
use go::errors::Error;
use protocol::BlockInfo;
use sha2::{Digest, Sha256};

pub const SHA256_OF_NOTHING: [u8; 32] = [
    0xe3, 0xb0, 0xc4, 0x42, 0x98, 0xfc, 0x1c, 0x14, 0x9a, 0xfb, 0xf4, 0xc8, 0x99, 0x6f, 0xb9, 0x24,
    0x27, 0xae, 0x41, 0xe4, 0x64, 0x9b, 0x93, 0x4c, 0xa4, 0x95, 0x99, 0x1b, 0x78, 0x52, 0xb8, 0x55,
];

pub trait Counter: Send + Sync {
    fn update(&self, bytes: i64);
}

const BUF_SIZE: usize = 32 << 10; // 32k

const HASH_LENGTH: usize = 32; // sha256.Size

/// Blocks returns the blockwise hash of the reader.
pub fn blocks(
    ctx: &Context,
    r: &mut dyn Read,
    blocksize: i64,
    sizehint: i64,
    counter: Option<&dyn Counter>,
) -> Result<Vec<BlockInfo>, Error> {
    let noop = NoopCounter;
    let counter = counter.unwrap_or(&noop);

    let mut blocks: Vec<BlockInfo> = Vec::new();

    let mut limited;
    let r: &mut dyn Read = if sizehint >= 0 {
        // Allocate the BlockInfo structures once and for all, and stick to
        // the specified size.
        limited = r.take(sizehint as u64);
        let mut num_blocks = sizehint / blocksize;
        let remainder = sizehint % blocksize;
        if remainder != 0 {
            num_blocks += 1;
        }
        blocks.reserve_exact(num_blocks as usize);
        &mut limited
    } else {
        r
    };

    // A 32k buffer is used for copying into the hash function.
    let mut buf = vec![0u8; BUF_SIZE];

    let mut offset: i64 = 0;
    loop {
        if let Some(err) = ctx.err() {
            return Err(err);
        }

        // io.CopyBuffer(hf, io.LimitReader(r, blocksize), buf)
        let mut hf = Sha256::new();
        let mut n: i64 = 0;
        while n < blocksize {
            let want = (blocksize - n).min(BUF_SIZE as i64) as usize;
            match r.read(&mut buf[..want]) {
                Ok(0) => break,
                Ok(k) => {
                    hf.update(&buf[..k]);
                    n += k as i64;
                }
                Err(e) if e.kind() == ErrorKind::Interrupted => continue,
                Err(e) => return Err(Error::from(e)),
            }
        }

        if n == 0 {
            break;
        }

        counter.update(n);

        let hash = hf.finalize();
        debug_assert_eq!(hash.len(), HASH_LENGTH);

        blocks.push(BlockInfo {
            size: n,
            offset,
            hash: hash.to_vec(),
        });

        offset += n;
    }

    if blocks.is_empty() {
        // Empty file
        blocks.push(BlockInfo {
            offset: 0,
            size: 0,
            hash: SHA256_OF_NOTHING.to_vec(),
        });
    }

    Ok(blocks)
}

/// Validate validates the hash.
pub fn validate(buf: &[u8], hash: &[u8]) -> bool {
    let hbuf = Sha256::digest(buf);
    hbuf.as_slice() == hash
}

struct NoopCounter;

impl Counter for NoopCounter {
    fn update(&self, _: i64) {}
}
