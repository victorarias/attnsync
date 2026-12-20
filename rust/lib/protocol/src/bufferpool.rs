use std::sync::LazyLock;
use std::sync::atomic::{AtomicI64, Ordering};

use parking_lot::Mutex;

use crate::bep_fileinfo::BLOCK_SIZES;
use crate::protocol::{MAX_BLOCK_SIZE, MIN_BLOCK_SIZE};

/// Global pool to get buffers from. Initialized after BlockSizes.
pub static BUFFER_POOL: LazyLock<BufferPool> = LazyLock::new(new_buffer_pool);

/// Go's `bufferPool`. Each bucket is a free list standing in for a
/// `sync.Pool` (which the Go garbage collector also empties).
pub struct BufferPool {
    pub(crate) puts: AtomicI64,
    pub(crate) skips: AtomicI64,
    pub(crate) misses: AtomicI64,
    pools: Vec<Mutex<Vec<Vec<u8>>>>,
    pub(crate) hits: Vec<AtomicI64>,
}

pub(crate) fn new_buffer_pool() -> BufferPool {
    BufferPool {
        puts: AtomicI64::new(0),
        skips: AtomicI64::new(0),
        misses: AtomicI64::new(0),
        pools: BLOCK_SIZES.iter().map(|_| Mutex::new(Vec::new())).collect(),
        hits: BLOCK_SIZES.iter().map(|_| AtomicI64::new(0)).collect(),
    }
}

impl BufferPool {
    pub fn get(&self, size: usize) -> Vec<u8> {
        // Too big, isn't pooled
        if size as i64 > MAX_BLOCK_SIZE {
            self.skips.fetch_add(1, Ordering::Relaxed);
            return vec![0; size];
        }

        // Try the fitting and all bigger pools
        let bkt = get_bucket_for_len(size as i64);
        for j in bkt..BLOCK_SIZES.len() {
            if let Some(mut bs) = self.pools[j].lock().pop() {
                self.hits[j].fetch_add(1, Ordering::Relaxed);
                bs.resize(size, 0);
                return bs;
            }
        }

        self.misses.fetch_add(1, Ordering::Relaxed);

        // All pools are empty, must allocate. For very small slices where we
        // didn't have a block to reuse, just allocate a small slice instead of
        // a large one. We won't be able to reuse it, but avoid some overhead.
        if (size as i64) < MIN_BLOCK_SIZE / 64 {
            return vec![0; size];
        }
        let mut bs = Vec::with_capacity(BLOCK_SIZES[bkt] as usize);
        bs.resize(size, 0);
        bs
    }

    /// Put makes the given byte slice available again in the global pool.
    /// You must only Put() slices that were returned by Get().
    pub fn put(&self, bs: Vec<u8>) {
        // Don't buffer slices outside of our pool range
        let cap = bs.capacity() as i64;
        if !(MIN_BLOCK_SIZE..=MAX_BLOCK_SIZE).contains(&cap) {
            self.skips.fetch_add(1, Ordering::Relaxed);
            return;
        }

        self.puts.fetch_add(1, Ordering::Relaxed);
        let bkt = put_bucket_for_cap(cap);
        self.pools[bkt].lock().push(bs);
    }
}

/// getBucketForLen returns the bucket where we should get a slice of a
/// certain length. Each bucket is guaranteed to hold slices that are
/// precisely the block size for that bucket, so if the block size is larger
/// than our size we are good.
pub(crate) fn get_bucket_for_len(len: i64) -> usize {
    for (i, &block_size) in BLOCK_SIZES.iter().enumerate() {
        if len <= block_size {
            return i;
        }
    }

    panic!("bug: tried to get impossible block len {len}");
}

/// putBucketForCap returns the bucket where we should put a slice of a
/// certain capacity. Each bucket is guaranteed to hold slices that are
/// precisely the block size for that bucket, so we just find the matching
/// one.
pub(crate) fn put_bucket_for_cap(cap: i64) -> usize {
    for (i, &block_size) in BLOCK_SIZES.iter().enumerate() {
        if cap == block_size {
            return i;
        }
    }

    panic!("bug: tried to put impossible block cap {cap}");
}
