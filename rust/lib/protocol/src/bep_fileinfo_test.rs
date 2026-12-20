use sha2::{Digest, Sha256};

use crate::bep_fileinfo::{
    BlockInfo, FILE_INFO_TYPE_DIRECTORY, FILE_INFO_TYPE_FILE, FILE_INFO_TYPE_SYMLINK,
    FLAG_LOCAL_MUST_RESCAN, FLAG_LOCAL_RECEIVE_ONLY, FLAG_LOCAL_REMOTE_INVALID,
    FLAG_LOCAL_UNSUPPORTED, FileInfo, FileInfoComparison, FlagLocal, PlatformData, UnixData,
    sha256_of_empty_block,
};
use crate::deviceid::ShortID;
use crate::protocol::{MAX_BLOCK_SIZE, MIN_BLOCK_SIZE};
use crate::vector::{Counter, Vector};

#[test]
fn test_local_flag_bits() {
    let mut f = FileInfo::default();
    assert!(
        !(f.is_ignored() || f.must_rescan() || f.is_invalid()),
        "file should have no weird bits set by default"
    );

    f.set_ignored();
    assert!(
        f.is_ignored() && !f.must_rescan() && f.is_invalid(),
        "file should be ignored and invalid"
    );

    f.set_must_rescan();
    assert!(
        !f.is_ignored() && f.must_rescan() && f.is_invalid(),
        "file should be must-rescan and invalid"
    );

    f.set_unsupported();
    assert!(
        !f.is_ignored() && !f.must_rescan() && f.is_invalid(),
        "file should be invalid"
    );
}

struct TestCase {
    a: FileInfo,
    b: FileInfo,
    ign_perms: Option<bool>, // None means should not matter, we'll test both variants
    ign_blocks: Option<bool>,
    ign_flags: FlagLocal,
    eq: bool,
}

fn case(a: FileInfo, b: FileInfo, eq: bool) -> TestCase {
    TestCase {
        a,
        b,
        ign_perms: None,
        ign_blocks: None,
        ign_flags: FlagLocal(0),
        eq,
    }
}

fn fi() -> FileInfo {
    FileInfo::default()
}

fn unix(owner: &str, group: &str, uid: i64, gid: i64) -> FileInfo {
    FileInfo {
        platform: PlatformData {
            unix: Some(UnixData {
                owner_name: owner.into(),
                group_name: group.into(),
                uid,
                gid,
            }),
            ..Default::default()
        },
        ..Default::default()
    }
}

#[test]
fn test_is_equivalent() {
    let mut cases = vec![
        // Empty FileInfos are equivalent
        case(fi(), fi(), true),
        // Various basic attributes, all of which cause inequality when
        // they differ
        case(
            FileInfo {
                name: "foo".into(),
                ..fi()
            },
            FileInfo {
                name: "bar".into(),
                ..fi()
            },
            false,
        ),
        case(
            FileInfo {
                r#type: FILE_INFO_TYPE_FILE,
                ..fi()
            },
            FileInfo {
                r#type: FILE_INFO_TYPE_DIRECTORY,
                ..fi()
            },
            false,
        ),
        case(
            FileInfo { size: 1234, ..fi() },
            FileInfo { size: 2345, ..fi() },
            false,
        ),
        case(
            FileInfo {
                deleted: false,
                ..fi()
            },
            FileInfo {
                deleted: true,
                ..fi()
            },
            false,
        ),
        case(
            FileInfo {
                local_flags: FlagLocal(0),
                ..fi()
            },
            FileInfo {
                local_flags: FLAG_LOCAL_REMOTE_INVALID,
                ..fi()
            },
            false,
        ),
        case(
            FileInfo {
                modified_s: 1234,
                ..fi()
            },
            FileInfo {
                modified_s: 2345,
                ..fi()
            },
            false,
        ),
        case(
            FileInfo {
                modified_ns: 1234,
                ..fi()
            },
            FileInfo {
                modified_ns: 2345,
                ..fi()
            },
            false,
        ),
        // Special handling of local flags and invalidity. "MustRescan"
        // files are never equivalent to each other. Otherwise, equivalence
        // is based just on whether the file becomes IsInvalid() or not, not
        // the specific reason or flag bits.
        case(
            FileInfo {
                local_flags: FLAG_LOCAL_MUST_RESCAN,
                ..fi()
            },
            FileInfo {
                local_flags: FLAG_LOCAL_MUST_RESCAN,
                ..fi()
            },
            false,
        ),
        case(
            FileInfo {
                local_flags: FLAG_LOCAL_REMOTE_INVALID,
                ..fi()
            },
            FileInfo {
                local_flags: FLAG_LOCAL_REMOTE_INVALID,
                ..fi()
            },
            true,
        ),
        case(
            FileInfo {
                local_flags: FLAG_LOCAL_UNSUPPORTED,
                ..fi()
            },
            FileInfo {
                local_flags: FLAG_LOCAL_UNSUPPORTED,
                ..fi()
            },
            true,
        ),
        case(
            FileInfo {
                local_flags: FLAG_LOCAL_REMOTE_INVALID,
                ..fi()
            },
            FileInfo {
                local_flags: FLAG_LOCAL_UNSUPPORTED,
                ..fi()
            },
            true,
        ),
        case(
            FileInfo {
                local_flags: FlagLocal(0),
                ..fi()
            },
            FileInfo {
                local_flags: FLAG_LOCAL_RECEIVE_ONLY,
                ..fi()
            },
            false,
        ),
        TestCase {
            ign_flags: FLAG_LOCAL_RECEIVE_ONLY,
            ..case(
                FileInfo {
                    local_flags: FlagLocal(0),
                    ..fi()
                },
                FileInfo {
                    local_flags: FLAG_LOCAL_RECEIVE_ONLY,
                    ..fi()
                },
                true,
            )
        },
        // Difference in blocks is not OK
        TestCase {
            ign_blocks: Some(false),
            ..case(
                FileInfo {
                    blocks: vec![BlockInfo {
                        hash: vec![1, 2, 3, 4],
                        ..Default::default()
                    }],
                    ..fi()
                },
                FileInfo {
                    blocks: vec![BlockInfo {
                        hash: vec![2, 3, 4, 5],
                        ..Default::default()
                    }],
                    ..fi()
                },
                false,
            )
        },
        // ... unless we say it is
        TestCase {
            ign_blocks: Some(true),
            ..case(
                FileInfo {
                    blocks: vec![BlockInfo {
                        hash: vec![1, 2, 3, 4],
                        ..Default::default()
                    }],
                    ..fi()
                },
                FileInfo {
                    blocks: vec![BlockInfo {
                        hash: vec![2, 3, 4, 5],
                        ..Default::default()
                    }],
                    ..fi()
                },
                true,
            )
        },
        // Difference in permissions is not OK.
        TestCase {
            ign_perms: Some(false),
            ..case(
                FileInfo {
                    permissions: 0o444,
                    ..fi()
                },
                FileInfo {
                    permissions: 0o666,
                    ..fi()
                },
                false,
            )
        },
        // ... unless we say it is
        TestCase {
            ign_perms: Some(true),
            ..case(
                FileInfo {
                    permissions: 0o666,
                    ..fi()
                },
                FileInfo {
                    permissions: 0o444,
                    ..fi()
                },
                true,
            )
        },
        // These attributes are not checked at all
        case(
            FileInfo {
                no_permissions: false,
                ..fi()
            },
            FileInfo {
                no_permissions: true,
                ..fi()
            },
            true,
        ),
        case(
            FileInfo {
                version: Vector {
                    counters: vec![Counter {
                        id: ShortID(1),
                        value: 42,
                    }],
                },
                ..fi()
            },
            FileInfo {
                version: Vector {
                    counters: vec![Counter {
                        id: ShortID(42),
                        value: 1,
                    }],
                },
                ..fi()
            },
            true,
        ),
        case(
            FileInfo {
                sequence: 1,
                ..fi()
            },
            FileInfo {
                sequence: 2,
                ..fi()
            },
            true,
        ),
        // The block size is not checked (but this would fail the blocks
        // check in real world)
        case(
            FileInfo {
                raw_block_size: 1,
                ..fi()
            },
            FileInfo {
                raw_block_size: 2,
                ..fi()
            },
            true,
        ),
        // The symlink target is checked for symlinks
        case(
            FileInfo {
                r#type: FILE_INFO_TYPE_SYMLINK,
                symlink_target: b"a".to_vec(),
                ..fi()
            },
            FileInfo {
                r#type: FILE_INFO_TYPE_SYMLINK,
                symlink_target: b"b".to_vec(),
                ..fi()
            },
            false,
        ),
        // ... but not for non-symlinks
        case(
            FileInfo {
                r#type: FILE_INFO_TYPE_FILE,
                symlink_target: b"a".to_vec(),
                ..fi()
            },
            FileInfo {
                r#type: FILE_INFO_TYPE_FILE,
                symlink_target: b"b".to_vec(),
                ..fi()
            },
            true,
        ),
        // Unix Ownership should be the same
        case(unix("A", "A", 1000, 1000), unix("A", "A", 1000, 1000), true),
        // ... but matching ID is enough
        case(unix("A", "A", 1000, 1000), unix("B", "B", 1000, 1000), true),
        // ... or matching name
        case(unix("A", "A", 1000, 1000), unix("A", "A", 1001, 1001), true),
        // ... or empty name
        case(unix("A", "A", 1000, 1000), unix("", "", 1000, 1000), true),
        // ... but not different ownership
        case(
            unix("A", "A", 1000, 1000),
            unix("B", "B", 1001, 1001),
            false,
        ),
        // or missing ownership
        case(unix("A", "A", 1000, 1000), fi(), false),
    ];

    if cfg!(windows) {
        // On windows we only check the user writable bit of the permission
        // set, so these are equivalent.
        cases.push(TestCase {
            ign_perms: Some(false),
            ..case(
                FileInfo {
                    permissions: 0o777,
                    ..fi()
                },
                FileInfo {
                    permissions: 0o600,
                    ..fi()
                },
                true,
            )
        });
    }

    for (i, tc) in cases.iter().enumerate() {
        // Check the standard attributes with all permutations of the
        // special ignore flags, unless the value of those flags are given
        // in the tests.
        for ign_perms in [true, false] {
            for ign_blocks in [true, false] {
                if tc.ign_perms.is_some_and(|v| v != ign_perms) {
                    continue;
                }
                if tc.ign_blocks.is_some_and(|v| v != ign_blocks) {
                    continue;
                }

                let comp = FileInfoComparison {
                    ignore_perms: ign_perms,
                    ignore_blocks: ign_blocks,
                    ignore_flags: tc.ign_flags,
                    ..Default::default()
                };
                let res = tc.a.is_equivalent_comp(&tc.b, comp);
                assert_eq!(
                    res, tc.eq,
                    "Case {i}:\na: {}\nb: {}\na.IsEquivalent(b, {ign_perms}, {ign_blocks}) => {res}, expected {}",
                    tc.a, tc.b, tc.eq
                );
                let res = tc.b.is_equivalent_comp(&tc.a, comp);
                assert_eq!(
                    res, tc.eq,
                    "Case {i}:\na: {}\nb: {}\nb.IsEquivalent(a, {ign_perms}, {ign_blocks}) => {res}, expected {}",
                    tc.a, tc.b, tc.eq
                );
            }
        }
    }
}

#[test]
fn test_sha256_of_empty_block() {
    // every block size should have a correct entry in sha256OfEmptyBlock
    let mut block_size = MIN_BLOCK_SIZE;
    while block_size <= MAX_BLOCK_SIZE {
        let expected: [u8; 32] = Sha256::digest(vec![0u8; block_size as usize]).into();
        assert_eq!(
            sha256_of_empty_block(block_size),
            Some(&expected),
            "missing or wrong hash for block of size {block_size}"
        );
        block_size *= 2;
    }
}

#[test]
fn test_blocks_equal() {
    let blocks_one = vec![BlockInfo {
        hash: vec![1, 2, 3, 4],
        ..Default::default()
    }];
    let blocks_two = vec![BlockInfo {
        hash: vec![5, 6, 7, 8],
        ..Default::default()
    }];
    let hash_one = vec![42u8, 42, 42, 42];
    let hash_two = vec![29u8, 29, 29, 29];
    let none: Vec<BlockInfo> = Vec::new();
    let nil: Vec<u8> = Vec::new();

    let cases = [
        (&blocks_one, &hash_one, &blocks_one, &hash_one, true), // everything equal
        (&blocks_one, &hash_one, &blocks_two, &hash_two, false), // nothing equal
        (&blocks_one, &hash_one, &blocks_one, &nil, true),      // blocks compared
        (&blocks_one, &nil, &blocks_one, &nil, true),           // blocks compared
        (&blocks_one, &nil, &blocks_two, &nil, false),          // blocks compared
        (&blocks_one, &hash_one, &blocks_two, &hash_one, true), // hashes equal, blocks not looked at
        (&blocks_one, &hash_one, &blocks_one, &hash_two, true), // hashes different, blocks compared
        (&blocks_one, &hash_one, &blocks_two, &hash_two, false), // hashes different, blocks compared
        (&blocks_one, &hash_one, &none, &nil, false), // blocks is different from no blocks
        (&blocks_one, &nil, &none, &nil, false),      // blocks is different from no blocks
        (&none, &hash_one, &none, &nil, true), // nil blocks are equal, even of one side has a hash
    ];

    for (b1, h1, b2, h2, eq) in cases {
        let f1 = FileInfo {
            blocks: b1.clone(),
            blocks_hash: h1.clone(),
            ..fi()
        };
        let f2 = FileInfo {
            blocks: b2.clone(),
            blocks_hash: h2.clone(),
            ..fi()
        };

        assert!(f1.blocks_equal(&f1), "f1 is always equal to itself {f1}");
        assert!(f2.blocks_equal(&f2), "f2 is always equal to itself {f2}");
        assert_eq!(
            f1.blocks_equal(&f2),
            eq,
            "f1.BlocksEqual(f2) should be {eq}: f1 {f1}, f2 {f2}"
        );
        assert_eq!(
            f2.blocks_equal(&f1),
            eq,
            "f2.BlocksEqual(f1) should be {eq}: f1 {f1}, f2 {f2}"
        );
    }
}
