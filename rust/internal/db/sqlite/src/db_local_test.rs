// Conversion of internal/db/sqlite/db_local_test.go.

use protocol::{BlockInfo, FileInfo, LOCAL_DEVICE_ID};

use crate::DB;
use crate::db_test::{FOLDER_ID, dev, gen_blocks, gen_file, open_temp};

fn blocks_with_hash(db: &DB, hash: &[u8]) -> Vec<db::BlockMapEntry> {
    let (it, err_fn) = db.all_local_blocks_with_hash(FOLDER_ID, hash);
    itererr::collect(it, err_fn).unwrap()
}

fn block(hash: &[u8], offset: i64, size: i64) -> BlockInfo {
    BlockInfo {
        hash: hash.to_vec(),
        offset,
        size,
    }
}

#[test]
fn test_blocks() {
    let db = open_temp();

    let files = vec![
        FileInfo {
            name: "file1".to_string(),
            blocks: vec![
                block(&[1, 2, 3], 0, 42),
                block(&[2, 3, 4], 42, 42),
                block(&[3, 4, 5], 84, 42),
            ],
            ..Default::default()
        },
        FileInfo {
            name: "file2".to_string(),
            blocks: vec![
                block(&[2, 3, 4], 0, 42),
                block(&[3, 4, 5], 42, 42),
                block(&[4, 5, 6], 84, 42),
            ],
            ..Default::default()
        },
    ];

    db.update("test", LOCAL_DEVICE_ID, &files, &[]).unwrap();

    // Search for blocks

    let vals = blocks_with_hash(&db, &[1, 2, 3]);
    assert_eq!(vals.len(), 1, "expected one hit: {vals:?}");
    assert!(
        vals[0].block_index == 0 && vals[0].offset == 0 && vals[0].size == 42,
        "bad entry: {:?}",
        vals[0]
    );
    assert_eq!(vals[0].file_name, "file1", "should be file1");

    // Get the other blocks

    let vals = blocks_with_hash(&db, &[3, 4, 5]);
    assert_eq!(vals.len(), 2, "expected two hits: {vals:?}");
    // if vals[0].Index != 2 || vals[0].Offset != 84 || vals[0].Size != 42 {
    // 	t.Log(vals[0])
    // 	t.Fatal("bad entry 1")
    // }
    // if vals[1].Index != 1 || vals[1].Offset != 42 || vals[1].Size != 42 {
    // 	t.Log(vals[1])
    // 	t.Fatal("bad entry 2")
    // }
}

#[test]
fn test_blocks_deleted() {
    let sdb = open_temp();

    // Insert a file
    let mut file = gen_file("foo", 1, 0);
    sdb.update(FOLDER_ID, LOCAL_DEVICE_ID, std::slice::from_ref(&file), &[])
        .unwrap();

    // We should find one entry for the block hash
    let search = file.blocks[0].hash.clone();
    let es = blocks_with_hash(&sdb, &search);
    assert_eq!(es.len(), 1, "expected one hit");

    // Update the file with a new block hash
    file.blocks = gen_blocks("foo", 42, 1);
    sdb.update(FOLDER_ID, LOCAL_DEVICE_ID, std::slice::from_ref(&file), &[])
        .unwrap();

    // Searching for the old hash should yield no hits
    let hits = blocks_with_hash(&sdb, &search);
    assert_eq!(hits.len(), 0, "expected no hits: {hits:?}");

    // Searching for the new hash should yield one hits
    let hits = blocks_with_hash(&sdb, &file.blocks[0].hash);
    assert_eq!(hits.len(), 1, "expected one hit: {hits:?}");
}

#[test]
fn test_drop_block_index() {
    let sdb = open_temp();

    // Insert files with blocks
    let files = vec![gen_file("a", 3, 0), gen_file("b", 2, 0)];
    sdb.update(FOLDER_ID, LOCAL_DEVICE_ID, &files, &[]).unwrap();

    // Verify blocks exist
    let hits = blocks_with_hash(&sdb, &files[0].blocks[0].hash);
    assert!(!hits.is_empty(), "expected block hits before drop");

    // Drop the block index
    sdb.drop_block_index(FOLDER_ID).unwrap();

    // Verify blocks are gone
    let hits = blocks_with_hash(&sdb, &files[0].blocks[0].hash);
    assert!(hits.is_empty(), "expected no block hits after drop");

    // Dropping again should be a no-op (already empty)
    sdb.drop_block_index(FOLDER_ID).unwrap();

    // Dropping a nonexistent folder should be fine
    sdb.drop_block_index("nonexistent").unwrap();
}

#[test]
fn test_populate_block_index() {
    let sdb = open_temp();

    // Insert files with blocks
    let files = vec![gen_file("a", 3, 0), gen_file("b", 2, 0)];
    sdb.update(FOLDER_ID, LOCAL_DEVICE_ID, &files, &[]).unwrap();

    // Collect the original block entries for comparison
    let orig_hits_a = blocks_with_hash(&sdb, &files[0].blocks[0].hash);
    assert_eq!(orig_hits_a.len(), 1, "expected one hit for block a[0]");

    // Drop the block index
    sdb.drop_block_index(FOLDER_ID).unwrap();

    // Populate it back from existing blocklists
    sdb.populate_block_index(FOLDER_ID).unwrap();

    // Verify all blocks are back
    for (i, f) in files.iter().enumerate() {
        for (j, b) in f.blocks.iter().enumerate() {
            let hits = blocks_with_hash(&sdb, &b.hash);
            assert!(
                !hits.is_empty(),
                "file {i} block {j}: expected hits after populate"
            );
        }
    }

    // Populating again should be a no-op (not empty)
    sdb.populate_block_index(FOLDER_ID).unwrap();
}

#[test]
fn test_populate_block_index_skips_remote_files() {
    let sdb = open_temp();

    // Insert a local file (blocks indexed) and a remote file (blocks not indexed)
    let local_file = gen_file("local", 2, 0);
    sdb.update(
        FOLDER_ID,
        LOCAL_DEVICE_ID,
        std::slice::from_ref(&local_file),
        &[],
    )
    .unwrap();
    let remote_file = gen_file("remote", 2, 1);
    sdb.update(FOLDER_ID, dev(42), std::slice::from_ref(&remote_file), &[])
        .unwrap();

    // Drop and repopulate
    sdb.drop_block_index(FOLDER_ID).unwrap();
    sdb.populate_block_index(FOLDER_ID).unwrap();

    // Local file blocks should be present
    let hits = blocks_with_hash(&sdb, &local_file.blocks[0].hash);
    assert!(!hits.is_empty(), "expected hits for local file blocks");

    // Remote file blocks should not be present (blocks are only
    // indexed for local files)
    let hits = blocks_with_hash(&sdb, &remote_file.blocks[0].hash);
    assert!(hits.is_empty(), "expected no hits for remote file blocks");
}

#[test]
fn test_skip_block_index_on_update() {
    let sdb = open_temp();

    // Insert a file with SkipBlockIndex
    let file = gen_file("a", 3, 0);
    sdb.update(
        FOLDER_ID,
        LOCAL_DEVICE_ID,
        std::slice::from_ref(&file),
        &[db::with_skip_block_index()],
    )
    .unwrap();

    // Blocks should not be indexed
    let hits = blocks_with_hash(&sdb, &file.blocks[0].hash);
    assert!(
        hits.is_empty(),
        "expected no block hits with SkipBlockIndex"
    );

    // The blocklist should still be stored (file info is retrievable with blocks)
    let fi = sdb
        .get_device_file(FOLDER_ID, LOCAL_DEVICE_ID, "a")
        .unwrap()
        .expect("file not found");
    assert_eq!(fi.blocks.len(), 3, "expected 3 blocks in file info");

    // Populate should fill in the blocks
    sdb.populate_block_index(FOLDER_ID).unwrap();

    let hits = blocks_with_hash(&sdb, &file.blocks[0].hash);
    assert_eq!(hits.len(), 1, "expected one hit after populate");
}

#[test]
fn test_remote_sequence() {
    let sdb = open_temp();

    // Insert a local file
    let file = gen_file("foo", 1, 0);
    sdb.update(FOLDER_ID, LOCAL_DEVICE_ID, &[file], &[])
        .unwrap();

    // Insert several remote files
    let file = gen_file("foo1", 1, 42);
    sdb.update(FOLDER_ID, dev(42), std::slice::from_ref(&file), &[])
        .unwrap();
    sdb.update(FOLDER_ID, dev(43), std::slice::from_ref(&file), &[])
        .unwrap();
    let file = gen_file("foo2", 1, 43);
    sdb.update(FOLDER_ID, dev(43), std::slice::from_ref(&file), &[])
        .unwrap();
    sdb.update(FOLDER_ID, dev(44), std::slice::from_ref(&file), &[])
        .unwrap();
    let file = gen_file("foo3", 1, 44);
    sdb.update(FOLDER_ID, dev(44), &[file], &[]).unwrap();

    // Verify remote sequences
    let seqs = sdb.remote_sequences(FOLDER_ID).unwrap();
    assert!(
        seqs.len() == 3
            && seqs.get(&dev(42)) == Some(&42)
            && seqs.get(&dev(43)) == Some(&43)
            && seqs.get(&dev(44)) == Some(&44),
        "bad seqs: {seqs:?}"
    );
}
