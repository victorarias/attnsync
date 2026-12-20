// Conversion of lib/model/devicedownloadstate_test.go.

use protocol::{
    FILE_DOWNLOAD_PROGRESS_UPDATE_TYPE_APPEND, FILE_DOWNLOAD_PROGRESS_UPDATE_TYPE_FORGET,
    FileDownloadProgressUpdate, ShortID, Vector,
};

use crate::new_device_download_state;

#[test]
fn test_device_download_state() {
    let v1 = Vector::default().update(ShortID(0));
    let v2 = Vector::default().update(ShortID(1));

    let upd = |append: bool, name: &str, version: &Vector, block_indexes: &[i64]| {
        FileDownloadProgressUpdate {
            update_type: if append {
                FILE_DOWNLOAD_PROGRESS_UPDATE_TYPE_APPEND
            } else {
                FILE_DOWNLOAD_PROGRESS_UPDATE_TYPE_FORGET
            },
            name: name.to_string(),
            version: version.clone(),
            block_indexes: block_indexes.to_vec(),
            ..Default::default()
        }
    };

    // file 1 version 1 part 1
    let f1v1p1 = upd(true, "f1", &v1, &[0, 1, 2]);
    let f1v1p2 = upd(true, "f1", &v1, &[3, 4, 5]);
    let f1v1del = upd(false, "f1", &v1, &[]);
    let f1v2p1 = upd(true, "f1", &v2, &[10, 11, 12]);
    let f1v2p2 = upd(true, "f1", &v2, &[13, 14, 15]);
    let f1v2del = upd(false, "f1", &v2, &[]);

    let f2v1p1 = upd(true, "f2", &v1, &[20, 21, 22]);
    let f2v1p2 = upd(true, "f2", &v1, &[23, 24, 25]);
    let f2v1del = upd(false, "f2", &v1, &[]);

    // (updates, shouldHaveIndexesFrom, shouldNotHaveIndexesFrom)
    let tests: Vec<(
        Vec<&FileDownloadProgressUpdate>,
        Vec<&FileDownloadProgressUpdate>,
        Vec<&FileDownloadProgressUpdate>,
    )> = vec![
        (
            // 1
            vec![&f1v1p1],
            vec![&f1v1p1],
            vec![&f1v1p2, &f1v2p1, &f1v2p2],
        ),
        (
            // 2
            vec![&f1v1p1, &f1v1p2],
            vec![&f1v1p1, &f1v1p2],
            vec![&f1v2p1, &f1v2p2],
        ),
        (
            // 3
            vec![&f1v1p1, &f1v1p2, &f1v1del],
            vec![],
            vec![&f1v1p1, &f1v1p2, &f1v2p1, &f1v2p2],
        ),
        (
            // 4
            vec![&f1v1p1, &f1v1p2, &f1v2del],
            vec![&f1v1p1, &f1v1p2],
            vec![&f1v2p1, &f1v2p2],
        ),
        (
            // 5
            // v2 replaces old v1 data
            vec![&f1v1p1, &f1v1p2, &f1v2p1],
            vec![&f1v2p1],
            vec![&f1v1p1, &f1v1p2, &f1v2p2],
        ),
        (
            // 6
            // v1 delete on v2 data does nothing
            vec![&f1v1p1, &f1v1p2, &f1v2p1, &f1v1del],
            vec![&f1v2p1],
            vec![&f1v1p1, &f1v1p2, &f1v2p2],
        ),
        (
            // 7
            // v2 replaces v1, v2 gets deleted, and v2 part 2 gets added.
            vec![&f1v1p1, &f1v1p2, &f1v2p1, &f1v2del, &f1v2p2],
            vec![&f1v2p2],
            vec![&f1v1p1, &f1v1p2, &f1v2p1],
        ),
        // Multiple files in one go
        (
            // 8
            vec![&f1v1p1, &f2v1p1],
            vec![&f1v1p1, &f2v1p1],
            vec![&f1v1p2, &f2v1p2],
        ),
        (
            // 9
            vec![&f1v1p1, &f2v1p1, &f2v1del],
            vec![&f1v1p1],
            vec![&f2v1p1, &f2v1p1],
        ),
        (
            // 10
            vec![&f1v1p1, &f2v1del, &f2v1p1],
            vec![&f1v1p1, &f2v1p1],
            vec![&f1v1p2, &f2v1p2],
        ),
    ];

    for (i, (updates, should_have, should_not_have)) in tests.iter().enumerate() {
        let s = new_device_download_state();
        let updates: Vec<FileDownloadProgressUpdate> =
            updates.iter().map(|u| (*u).clone()).collect();
        s.update("folder", &updates);

        for expected in should_have {
            for &n in &expected.block_indexes {
                assert!(
                    s.has("folder", &expected.name, &expected.version, n),
                    "Test {} error: {} {:?} missing {}",
                    i + 1,
                    expected.name,
                    expected.version,
                    n
                );
            }
        }

        for unexpected in should_not_have {
            for &n in &unexpected.block_indexes {
                assert!(
                    !s.has("folder", &unexpected.name, &unexpected.version, n),
                    "Test {} error: {} {:?} has extra {}",
                    i + 1,
                    unexpected.name,
                    unexpected.version,
                    n
                );
            }
        }
    }
}
