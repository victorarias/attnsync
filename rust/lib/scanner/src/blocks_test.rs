// Conversion of lib/scanner/blocks_test.go, plus a check against Go's hashes.

use std::sync::Arc;

use fs::Filesystem;
use go::context;

use crate::blocks::blocks;

struct BlocksTest {
    data: &'static [u8],
    blocksize: i64,
    hash: &'static [&'static str],
}

const BLOCKS_TEST_DATA: &[BlocksTest] = &[
    BlocksTest {
        data: b"",
        blocksize: 1024,
        hash: &["e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"],
    },
    BlocksTest {
        data: b"contents",
        blocksize: 1024,
        hash: &["d1b2a59fbea7e20077af9f91b27e95e865061b270be03ff539ab3b73587882e8"],
    },
    BlocksTest {
        data: b"contents",
        blocksize: 9,
        hash: &["d1b2a59fbea7e20077af9f91b27e95e865061b270be03ff539ab3b73587882e8"],
    },
    BlocksTest {
        data: b"contents",
        blocksize: 8,
        hash: &["d1b2a59fbea7e20077af9f91b27e95e865061b270be03ff539ab3b73587882e8"],
    },
    BlocksTest {
        data: b"contents",
        blocksize: 7,
        hash: &[
            "ed7002b439e9ac845f22357d822bac1444730fbdb6016d3ec9432297b9ec9f73",
            "043a718774c572bd8a25adbeb1bfcd5c0256ae11cecf9f9c3f925d0e52beaf89",
        ],
    },
    BlocksTest {
        data: b"contents",
        blocksize: 3,
        hash: &[
            "1143da2bc54c495c4be31d3868785d39ffdfd56df5668f0645d8f14d47647952",
            "e4432baa90819aaef51d2a7f8e148bf7e679610f3173752fabb4dcb2d0f418d3",
            "44ad63f60af0f6db6fdde6d5186ef78176367df261fa06be3079b6c80c8adba4",
        ],
    },
    BlocksTest {
        data: b"conconts",
        blocksize: 3,
        hash: &[
            "1143da2bc54c495c4be31d3868785d39ffdfd56df5668f0645d8f14d47647952",
            "1143da2bc54c495c4be31d3868785d39ffdfd56df5668f0645d8f14d47647952",
            "44ad63f60af0f6db6fdde6d5186ef78176367df261fa06be3079b6c80c8adba4",
        ],
    },
    BlocksTest {
        data: b"contenten",
        blocksize: 3,
        hash: &[
            "1143da2bc54c495c4be31d3868785d39ffdfd56df5668f0645d8f14d47647952",
            "e4432baa90819aaef51d2a7f8e148bf7e679610f3173752fabb4dcb2d0f418d3",
            "e4432baa90819aaef51d2a7f8e148bf7e679610f3173752fabb4dcb2d0f418d3",
        ],
    },
];

pub(crate) fn hex(b: &[u8]) -> String {
    b.iter().map(|b| format!("{b:02x}")).collect()
}

#[test]
fn test_blocks() {
    for (test_no, test) in BLOCKS_TEST_DATA.iter().enumerate() {
        let blocks = blocks(
            &context::todo(),
            &mut &test.data[..],
            test.blocksize,
            -1,
            None,
        )
        .unwrap();

        assert_eq!(
            blocks.len(),
            test.hash.len(),
            "{test_no}: Incorrect number of blocks {} != {}",
            blocks.len(),
            test.hash.len()
        );
        let mut i = 0;
        let mut off: i64 = 0;
        while off < test.data.len() as i64 {
            assert_eq!(
                blocks[i].offset, off,
                "{test_no}/{i}: Incorrect offset {} != {off}",
                blocks[i].offset
            );

            let bs = test.blocksize.min(test.data.len() as i64 - off);
            assert_eq!(
                blocks[i].size, bs,
                "{test_no}/{i}: Incorrect length {} != {bs}",
                blocks[i].size
            );
            let h = hex(&blocks[i].hash);
            assert_eq!(
                h, test.hash[i],
                "{test_no}/{i}: Incorrect block hash {h:?} != {:?}",
                test.hash[i]
            );

            i += 1;
            off += test.blocksize;
        }
    }
}

/// The deterministic byte stream the Go program behind testdata/go_hashes.txt
/// generated: a 64-bit LCG, top byte of each step.
fn lcg(n: usize) -> Vec<u8> {
    let mut x: u64 = 0x9E3779B97F4A7C15;
    (0..n)
        .map(|_| {
            x = x
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            (x >> 56) as u8
        })
        .collect()
}

/// Not a Go test: hashes the same files and streams as a Go program
/// (scanner.HashFile on a basic filesystem, scanner.Blocks with and without a
/// size hint) and compares every block offset, size and hash, and the
/// BlocksHash, with what Go printed into testdata/go_hashes.txt.
#[test]
fn test_hashes_match_go() {
    let expected = include_str!("../testdata/go_hashes.txt");

    let dir = tempfile::tempdir().unwrap();
    let ffs: Arc<dyn Filesystem> = fs::new_filesystem(
        &fs::FILESYSTEM_TYPE_BASIC,
        dir.path().to_str().unwrap(),
        &[],
    );
    let data = lcg(3 * 1048576 + 3);

    let mut got = String::new();
    for size in [
        0usize,
        1,
        4,
        1000,
        131071,
        131072,
        131073,
        3 * 131072 + 17,
        2 * 1048576 + 5,
    ] {
        let name = format!("f{size}");
        std::fs::write(dir.path().join(&name), lcg(size)).unwrap();
        let bs = protocol::block_size(size as i64);
        let blocks = crate::hash_file(&context::background(), &*ffs, &name, bs, None).unwrap();
        got += &format!(
            "file {size} {bs} {}\n",
            hex(&protocol::blocks_hash(&blocks))
        );
        for b in &blocks {
            got += &format!("  {} {} {}\n", b.offset, b.size, hex(&b.hash));
        }
    }
    for bs in [256i64 << 10, 1 << 20] {
        for hint in [data.len() as i64, -1] {
            let blocks = blocks(&context::background(), &mut &data[..], bs, hint, None).unwrap();
            got += &format!(
                "blocks {bs} {hint} {}\n",
                hex(&protocol::blocks_hash(&blocks))
            );
            for b in &blocks {
                got += &format!("  {} {} {}\n", b.offset, b.size, hex(&b.hash));
            }
        }
    }

    assert_eq!(got, expected);
}
