use crate::bep_fileinfo::{FLAG_LOCAL_REMOTE_INVALID, FileInfo};
use crate::deviceid::ShortID;
use crate::vector::{Counter, Vector};

fn v(cs: &[(u64, u64)]) -> Vector {
    Vector {
        counters: cs
            .iter()
            .map(|&(id, value)| Counter {
                id: ShortID(id),
                value,
            })
            .collect(),
    }
}

#[test]
fn test_wins_conflict() {
    let testcases: Vec<[FileInfo; 2]> = vec![
        // The first should always win over the second
        [
            FileInfo {
                modified_s: 42,
                ..Default::default()
            },
            FileInfo {
                modified_s: 41,
                ..Default::default()
            },
        ],
        [
            FileInfo {
                modified_s: 42,
                deleted: true,
                ..Default::default()
            },
            FileInfo {
                modified_s: 41,
                ..Default::default()
            },
        ],
        [
            FileInfo {
                deleted: true,
                ..Default::default()
            },
            FileInfo {
                modified_s: 10,
                local_flags: FLAG_LOCAL_REMOTE_INVALID,
                ..Default::default()
            },
        ],
        [
            FileInfo {
                modified_s: 41,
                version: v(&[(42, 2), (43, 1)]),
                ..Default::default()
            },
            FileInfo {
                modified_s: 41,
                version: v(&[(42, 1), (43, 2)]),
                ..Default::default()
            },
        ],
    ];

    for tc in &testcases {
        assert!(
            tc[0].wins_conflict(&tc[1]),
            "{} should win over {}",
            tc[0],
            tc[1]
        );
        assert!(
            !tc[1].wins_conflict(&tc[0]),
            "{} should not win over {}",
            tc[1],
            tc[0]
        );
    }
}
