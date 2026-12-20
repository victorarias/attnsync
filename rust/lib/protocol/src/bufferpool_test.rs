use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use go::time;

use crate::bep_fileinfo::BLOCK_SIZES;
use crate::bufferpool::{get_bucket_for_len, new_buffer_pool, put_bucket_for_cap};
use crate::protocol::{MAX_BLOCK_SIZE, MIN_BLOCK_SIZE};

#[test]
fn test_get_bucket_numbers() {
    let cases: [(i64, usize, bool); 8] = [
        (1024, 0, false),
        (MIN_BLOCK_SIZE, 0, false),
        (MIN_BLOCK_SIZE + 1, 1, false),
        (2 * MIN_BLOCK_SIZE - 1, 1, false),
        (2 * MIN_BLOCK_SIZE, 1, false),
        (2 * MIN_BLOCK_SIZE + 1, 2, false),
        (MAX_BLOCK_SIZE, BLOCK_SIZES.len() - 1, false),
        (MAX_BLOCK_SIZE + 1, 0, true),
    ];

    for (size, bkt, panics) in cases {
        if panics {
            should_panic(|| {
                get_bucket_for_len(size);
            });
        } else {
            let res = get_bucket_for_len(size);
            assert_eq!(
                res, bkt,
                "block of size {size} should get from bucket {bkt}, not {res}"
            );
        }
    }
}

#[test]
fn test_put_bucket_numbers() {
    let cases: [(i64, usize, bool); 6] = [
        (1024, 0, true),
        (MIN_BLOCK_SIZE, 0, false),
        (MIN_BLOCK_SIZE + 1, 0, true),
        (2 * MIN_BLOCK_SIZE, 1, false),
        (MAX_BLOCK_SIZE, BLOCK_SIZES.len() - 1, false),
        (MAX_BLOCK_SIZE + 1, 0, true),
    ];

    for (size, bkt, panics) in cases {
        if panics {
            should_panic(|| {
                put_bucket_for_cap(size);
            });
        } else {
            let res = put_bucket_for_cap(size);
            assert_eq!(
                res, bkt,
                "block of size {size} should put into bucket {bkt}, not {res}"
            );
        }
    }
}

#[test]
fn test_stress_buffer_pool() {
    const ROUTINES: usize = 10;
    const RUNTIME: Duration = Duration::from_secs(2);

    let bp = new_buffer_pool();
    let t0 = time::now();

    let fail = AtomicBool::new(false);
    std::thread::scope(|s| {
        for _ in 0..ROUTINES {
            s.spawn(|| {
                while time::since(t0) < RUNTIME {
                    let mut blocks = Vec::with_capacity(10);
                    for _ in 0..10 {
                        // Request a block of random size with the range
                        // covering smaller-than-min to larger-than-max and
                        // everything in between.
                        let want = rand::intn(MAX_BLOCK_SIZE * 3 / 2) as usize;
                        let b = bp.get(want);
                        if b.len() != want {
                            fail.store(true, Ordering::Relaxed);
                            return;
                        }
                        blocks.push(b);
                    }
                    for b in blocks {
                        bp.put(b);
                    }
                }
            });
        }
    });

    assert!(!fail.load(Ordering::Relaxed), "a block was bad size");

    let hits: i64 = bp.hits.iter().map(|h| h.load(Ordering::Relaxed)).sum();
    println!(
        "{} {} {} {}",
        bp.puts.load(Ordering::Relaxed),
        bp.skips.load(Ordering::Relaxed),
        bp.misses.load(Ordering::Relaxed),
        hits
    );
    assert!(
        bp.puts.load(Ordering::Relaxed) != 0
            && bp.skips.load(Ordering::Relaxed) != 0
            && bp.misses.load(Ordering::Relaxed) != 0,
        "didn't exercise some paths"
    );
    assert!(hits != 0, "didn't exercise some paths");
}

pub(crate) fn should_panic(f: impl FnOnce() + std::panic::UnwindSafe) {
    assert!(std::panic::catch_unwind(f).is_err(), "did not panic");
}
