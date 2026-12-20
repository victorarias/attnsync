// Conversion of lib/model/folder_sendrecv_test.go.
//
// BenchmarkDiff is a benchmark and not converted. TestPullSymlinkOverExistingWindows
// only runs on Windows (it skips elsewhere) and is not converted.

use std::any::Any;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use go::chan::{self, Sender, select};
use go::context::Context;
use go::errors::Error;
use go::sync::{Done, WaitGroup};
use go::time::Time;
use protocol::{BlockInfo, FileInfo};

use crate::testos_test::{must, must_v};
use crate::testutils_test::{
    DEVICE1, MY_ID, T, TestModel, new_default_cfg_wrapper, set_folder, setup_model, write_file,
};
use crate::{
    CopyBlocksState, DB_UPDATE_DELETE_FILE, DbUpdateJob, PullBlockState, SendReceiveFolder,
    SharedPullerState, block_diff, existing_conflicts, new_shared_puller_state,
};

static BLOCKS: std::sync::LazyLock<Vec<BlockInfo>> = std::sync::LazyLock::new(|| {
    vec![
        BlockInfo {
            offset: 0,
            size: 0,
            hash: vec![
                0xfa, 0x43, 0x23, 0x9b, 0xce, 0xe7, 0xb9, 0x7c, 0xa6, 0x2f, 0x00, 0x7c, 0xc6, 0x84,
                0x87, 0x56, 0x0a, 0x39, 0xe1, 0x9f, 0x74, 0xf3, 0xdd, 0xe7, 0x48, 0x6d, 0xb3, 0xf9,
                0x8d, 0xf8, 0xe4, 0x71,
            ],
        }, // Zero'ed out block
        BlockInfo {
            offset: 0,
            size: 0x20000,
            hash: vec![
                0x7e, 0xad, 0xbc, 0x36, 0xae, 0xbb, 0xcf, 0x74, 0x43, 0xe2, 0x7a, 0x5a, 0x4b, 0xb8,
                0x5b, 0xce, 0xe6, 0x9e, 0x1e, 0x10, 0xf9, 0x8a, 0xbc, 0x77, 0x95, 0x02, 0x29, 0x60,
                0x9e, 0x96, 0xae, 0x6c,
            ],
        },
        BlockInfo {
            offset: 131072,
            size: 0x20000,
            hash: vec![
                0x3c, 0xc4, 0x20, 0xf4, 0x0b, 0x2e, 0xcb, 0xb9, 0x5d, 0xce, 0x34, 0xa8, 0xc3, 0x92,
                0xea, 0xf3, 0xda, 0x88, 0x33, 0xee, 0x7a, 0xb6, 0x0e, 0xf1, 0x82, 0x5e, 0xb0, 0xa9,
                0x26, 0xa9, 0xc0, 0xef,
            ],
        },
        BlockInfo {
            offset: 262144,
            size: 0x20000,
            hash: vec![
                0x76, 0xa8, 0x0c, 0x69, 0xd7, 0x5c, 0x52, 0xfd, 0xdf, 0x55, 0xef, 0x44, 0xc1, 0xd6,
                0x25, 0x48, 0x4d, 0x98, 0x48, 0x4d, 0xaa, 0x50, 0xf6, 0x6b, 0x32, 0x47, 0x55, 0x81,
                0x6b, 0xed, 0xee, 0xfb,
            ],
        },
        BlockInfo {
            offset: 393216,
            size: 0x20000,
            hash: vec![
                0x44, 0x1e, 0xa4, 0xf2, 0x8d, 0x1f, 0xc3, 0x1b, 0x9d, 0xa5, 0x18, 0x5e, 0x59, 0x1b,
                0xd8, 0x5c, 0xba, 0x7d, 0xb9, 0x8d, 0x70, 0x11, 0x5c, 0xea, 0xa1, 0x57, 0x4d, 0xcb,
                0x3c, 0x5b, 0xf8, 0x6c,
            ],
        },
        BlockInfo {
            offset: 524288,
            size: 0x20000,
            hash: vec![
                0x08, 0x40, 0xd0, 0x5e, 0x80, 0x00, 0x00, 0x7c, 0x8b, 0xb3, 0x8b, 0xf7, 0x7b, 0x23,
                0x26, 0x28, 0xab, 0xda, 0xcf, 0x86, 0x8f, 0xc2, 0x8a, 0x39, 0xc6, 0xe6, 0x69, 0x59,
                0x97, 0xb6, 0x1a, 0x43,
            ],
        },
        BlockInfo {
            offset: 655360,
            size: 0x20000,
            hash: vec![
                0x38, 0x8e, 0x44, 0xcb, 0x30, 0xd8, 0x90, 0x0f, 0xce, 0x07, 0x4b, 0x58, 0x86, 0xde,
                0xce, 0x59, 0xa2, 0x46, 0xd2, 0xf9, 0xba, 0xaf, 0x35, 0x87, 0x38, 0xdf, 0xd2, 0x0d,
                0xf9, 0x45, 0xed, 0x91,
            ],
        },
        BlockInfo {
            offset: 786432,
            size: 0x20000,
            hash: vec![
                0x32, 0x28, 0xcd, 0x0f, 0x37, 0x21, 0xe5, 0xd4, 0x1e, 0x58, 0x87, 0x73, 0x8e, 0x36,
                0xdf, 0xb2, 0x70, 0x78, 0x56, 0xc3, 0x42, 0xff, 0xf7, 0x8f, 0x37, 0x95, 0x00, 0x26,
                0x0a, 0xac, 0x54, 0x72,
            ],
        },
        BlockInfo {
            offset: 917504,
            size: 0x20000,
            hash: vec![
                0x96, 0x6b, 0x15, 0x6b, 0xc4, 0x0f, 0x19, 0x18, 0xca, 0xbb, 0x5f, 0xd6, 0xbb, 0xa2,
                0xc6, 0x2a, 0xac, 0xbb, 0x8a, 0xb9, 0xce, 0xec, 0x4c, 0xdb, 0x78, 0xec, 0x57, 0x5d,
                0x33, 0xf9, 0x8e, 0xaf,
            ],
        },
    ]
});

/// Go's `go f()`.
fn spawn(name: &str, f: impl FnOnce() + Send + 'static) {
    std::thread::Builder::new()
        .name(name.to_string())
        .spawn(f)
        .expect("spawn thread");
}

/// The filesystem of the folder's configuration (Go's promoted `f.Filesystem()`).
fn filesystem(f: &SendReceiveFolder) -> Arc<dyn fs::Filesystem> {
    f.folder.folder_configuration.filesystem(&[])
}

fn prepare_tmp_file(to: &Arc<dyn fs::Filesystem>) -> Result<String, Error> {
    let tmp_name = fs::temp_name("file");
    let input = std::fs::read(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../../lib/model/testdata/tmpfile"
    ))
    .map_err(Error::from)?;
    let out = to.create(&tmp_name)?;
    go::defer!(let _ = out.close());
    out.write(&input)?;
    let future = go::time::now().add(Duration::from_secs(3600));
    to.chtimes(&tmp_name, future, future)?;
    Ok(tmp_name)
}

struct DiffTest {
    a: &'static str,
    b: &'static str,
    s: i64,
    d: Vec<BlockInfo>,
}

fn bi(offset: i64, size: i64) -> BlockInfo {
    BlockInfo {
        offset,
        size,
        ..Default::default()
    }
}

fn diff_test_data() -> Vec<DiffTest> {
    let t = |a, b, s, d| DiffTest { a, b, s, d };
    vec![
        t("contents", "contents", 1024, vec![]),
        t("", "", 1024, vec![]),
        t("contents", "contents", 3, vec![]),
        t("contents", "cantents", 3, vec![bi(0, 3)]),
        t("contents", "contants", 3, vec![bi(3, 3)]),
        t("contents", "cantants", 3, vec![bi(0, 3), bi(3, 3)]),
        t("contents", "", 3, vec![bi(0, 0)]),
        t("", "contents", 3, vec![bi(0, 3), bi(3, 3), bi(6, 2)]),
        t("con", "contents", 3, vec![bi(3, 3), bi(6, 2)]),
        t("contents", "con", 3, vec![]),
        t("contents", "cont", 3, vec![bi(3, 1)]),
        t("cont", "contents", 3, vec![bi(3, 3), bi(6, 2)]),
    ]
}

fn setup_file(filename: &str, block_numbers: &[usize]) -> FileInfo {
    // Create existing file
    let mut existing_blocks = Vec::with_capacity(block_numbers.len());
    for &n in block_numbers {
        existing_blocks.push(BLOCKS[n].clone());
    }

    FileInfo {
        name: filename.to_string(),
        blocks: existing_blocks,
        ..Default::default()
    }
}

fn create_empty_file_info(_t: &T, name: &str, fs: &Arc<dyn fs::Filesystem>) -> FileInfo {
    write_file(fs, name, &[]);
    let fi = must_v(fs.stat(name));
    must_v(scanner::create_file_info(
        &*fi,
        name,
        &**fs,
        false,
        false,
        Some(&config::XattrFilter::default()),
    ))
}

/// Sets up a folder and model, but makes sure the services aren't actually running.
fn setup_send_receive_folder(
    t: &T,
    files: &[FileInfo],
) -> (Arc<TestModel>, Arc<SendReceiveFolder>) {
    setup_send_receive_folder_with(t, None, files)
}

/// Go's tests change `f.FolderConfiguration` after setup; the folder's
/// configuration is immutable here, so `modify` changes it in the config
/// before the model creates the folder.
fn setup_send_receive_folder_with(
    t: &T,
    modify: Option<&dyn Fn(&mut config::FolderConfiguration)>,
    files: &[FileInfo],
) -> (Arc<TestModel>, Arc<SendReceiveFolder>) {
    let (w, mut fcfg) = new_default_cfg_wrapper(t);
    if let Some(modify) = modify {
        modify(&mut fcfg);
        set_folder(&*w, fcfg.clone());
    }
    // Initialise model and stop immediately.
    let model = setup_model(t, w);
    if let Some(cancel) = model.cancel.lock().as_ref() {
        cancel.cancel();
    }
    model.stopped.wait();
    let r = model
        .folder_runners
        .get(&fcfg.id)
        .expect("folder runner exists");
    let f = (&*r as &dyn Any)
        .downcast_ref::<SendReceiveFolder>()
        .expect("folder is a sendReceiveFolder")
        .me();
    f.folder.errors_mut.lock().temp_pull_errors = HashMap::new();

    // Update index
    if !files.is_empty() {
        let _ = f.folder.update_locals_from_scanning(files);
    }

    (model, f)
}

/// The "item" of an ItemFinished event's data.
fn event_item(ev: &events::Event) -> Option<String> {
    ev.data_as::<serde_json::Value>()
        .and_then(|v| v.get("item"))
        .and_then(|v| v.as_str())
        .map(str::to_string)
}

// Layout of the files: (indexes from the above array)
// 12345678 - Required file
// 02005008 - Existing file (currently in the index)
// 02340070 - Temp file on the disk

#[test]
fn test_handle_file() {
    let t = T::new();
    // After the diff between required and existing we should:
    // Copy: 2, 5, 8
    // Pull: 1, 3, 4, 6, 7

    let existing_blocks = [0, 2, 0, 0, 5, 0, 0, 8];
    let existing_file = setup_file("filex", &existing_blocks);
    let mut required_file = existing_file.clone();
    required_file.blocks = BLOCKS[1..].to_vec();

    let (_m, f) = setup_send_receive_folder(&t, &[existing_file]);

    let (copy_tx, copy_rx) = chan::bounded::<CopyBlocksState>(1);

    let _ = f.handle_file(&t.context(), required_file, &copy_tx);

    // Receive the results
    let to_copy = copy_rx.recv().expect("copy state");

    assert_eq!(
        to_copy.blocks.len(),
        8,
        "Unexpected count of copy blocks: {} != 8",
        to_copy.blocks.len()
    );

    for block in &BLOCKS[1..] {
        let found = to_copy.blocks.iter().any(|b| b.hash == block.hash);
        assert!(found, "Did not find block {}", block);
    }
}

#[test]
fn test_handle_file_with_temp() {
    let t = T::new();
    // After diff between required and existing we should:
    // Copy: 2, 5, 8
    // Pull: 1, 3, 4, 6, 7

    // After dropping out blocks already on the temp file we should:
    // Copy: 5, 8
    // Pull: 1, 6

    let existing_blocks = [0, 2, 0, 0, 5, 0, 0, 8];
    let existing_file = setup_file("file", &existing_blocks);
    let mut required_file = existing_file.clone();
    required_file.blocks = BLOCKS[1..].to_vec();

    let (_m, f) = setup_send_receive_folder(&t, &[existing_file]);

    must_v(prepare_tmp_file(&filesystem(&f)));

    let (copy_tx, copy_rx) = chan::bounded::<CopyBlocksState>(1);

    let _ = f.handle_file(&t.context(), required_file, &copy_tx);

    // Receive the results
    let to_copy = copy_rx.recv().expect("copy state");

    assert_eq!(
        to_copy.blocks.len(),
        4,
        "Unexpected count of copy blocks: {} != 4",
        to_copy.blocks.len()
    );

    for idx in [1, 5, 6, 8] {
        let block = &BLOCKS[idx];
        let found = to_copy.blocks.iter().any(|b| b.hash == block.hash);
        assert!(found, "Did not find block {}", block);
    }
}

#[test]
fn test_copier_finder() {
    let t = T::new();
    // After diff between required and existing we should:
    // Copy: 1, 2, 3, 4, 6, 7, 8
    // Since there is no existing file, nor a temp file

    // After dropping out blocks found locally:
    // Pull: 1, 5, 6, 8

    let temp_file = fs::temp_name("file2");

    let existing_blocks = [0, 2, 3, 4, 0, 0, 7, 0];
    let mut existing_file = setup_file(&fs::temp_name("file"), &existing_blocks);
    existing_file.size = 1;
    let mut required_file = existing_file.clone();
    required_file.blocks = BLOCKS[1..].to_vec();
    required_file.name = "file2".to_string();

    let (_m, f) = setup_send_receive_folder(&t, &[existing_file]);

    must_v(prepare_tmp_file(&filesystem(&f)));

    let (copy_tx, copy_rx) = chan::bounded::<CopyBlocksState>(0);
    let (pull_tx, pull_rx) = chan::bounded::<PullBlockState>(4);
    let (finisher_tx, finisher_rx) = chan::bounded::<Arc<SharedPullerState>>(1);

    // Run a single fetcher routine
    {
        let f = f.clone();
        let ctx = t.context();
        spawn("copier", move || {
            f.copier_routine(&ctx, copy_rx, pull_tx, finisher_tx)
        });
    }
    // Go's defer close(copyChan): copy_tx drops when the test ends.

    let _ = f.handle_file(&t.context(), required_file, &copy_tx);

    let timeout = chan::after(Duration::from_secs(10));
    let mut pulls = Vec::with_capacity(4);
    for i in 0..4 {
        select! {
            recv(pull_rx) -> v => pulls.push(v.expect("pull state")),
            recv(timeout) -> _ => panic!(
                "Timed out before receiving all 4 states on pullChan (already got {})",
                i
            ),
        }
    }
    let finish = select! {
        recv(finisher_rx) -> v => v.expect("finisher state"),
        recv(timeout) -> _ => panic!("Timed out before receiving 4 states on pullChan"),
    };

    go::defer!(cleanup_shared_puller_state(&finish));

    select! {
        recv(pull_rx) -> v => {
            eprintln!("{:?}", v.map(|s| s.block));
            panic!("Pull channel had data to be read");
        }
        recv(finisher_rx) -> _ => panic!("Finisher channel has data to be read"),
        default => {}
    }

    // Verify that the right blocks went into the pull list.
    // They are pulled in random order.
    for idx in [1, 5, 6, 8] {
        let block = &BLOCKS[idx];
        let found = pulls.iter().any(|p| p.block.hash == block.hash);
        assert!(found, "Did not find block {}", block);
        let st = finish.mut_.read();
        assert_eq!(
            st.file.blocks[idx - 1].hash,
            BLOCKS[idx].hash,
            "Block {} mismatch: {} != {}",
            idx,
            st.file.blocks[idx - 1],
            BLOCKS[idx]
        );
    }

    // Verify that the fetched blocks have actually been written to the temp file
    let blks = match scanner::hash_file(
        &t.context(),
        &*filesystem(&f),
        &temp_file,
        protocol::MIN_BLOCK_SIZE,
        None,
    ) {
        Ok(blks) => blks,
        Err(err) => {
            eprintln!("{}", err);
            Vec::new()
        }
    };

    for eq in [2, 3, 4, 7] {
        assert_eq!(
            blks[eq - 1].hash,
            BLOCKS[eq].hash,
            "Block {} mismatch: {} != {}",
            eq,
            blks[eq - 1],
            BLOCKS[eq]
        );
    }
}

/// Test that updating a file removes its old blocks from the blockmap
#[test]
fn test_copier_cleanup() {
    let t = T::new();
    // Create a file
    let mut file = setup_file("test", &[0]);
    file.size = 1;
    let (m, f) = setup_send_receive_folder(&t, std::slice::from_ref(&file));
    let id = f.folder.folder_configuration.id.clone();
    let blocks_with_hash = |hash: &[u8]| {
        let (it, err_fn) = m.sdb.all_local_blocks_with_hash(&id, hash);
        itererr::collect(it, err_fn)
    };

    file.blocks = vec![BLOCKS[1].clone()];
    file.version = file.version.clone().update(MY_ID.short());
    // Update index (removing old blocks)
    let _ = f
        .folder
        .update_locals_from_scanning(std::slice::from_ref(&file));

    if !matches!(blocks_with_hash(&BLOCKS[0].hash), Ok(vals) if vals.is_empty()) {
        panic!("Unexpected block found");
    }

    if !matches!(blocks_with_hash(&BLOCKS[1].hash), Ok(vals) if !vals.is_empty()) {
        panic!("Expected block not found");
    }

    file.blocks = vec![BLOCKS[0].clone()];
    file.version = file.version.clone().update(MY_ID.short());
    // Update index (removing old blocks)
    let _ = f
        .folder
        .update_locals_from_scanning(std::slice::from_ref(&file));

    if !matches!(blocks_with_hash(&BLOCKS[0].hash), Ok(vals) if !vals.is_empty()) {
        panic!("Unexpected block found");
    }

    if !matches!(blocks_with_hash(&BLOCKS[1].hash), Ok(vals) if vals.is_empty()) {
        panic!("Expected block not found");
    }
}

/// The registrations Go checks through the progress emitter and job queue.
fn registered(f: &SendReceiveFolder) -> (usize, usize, usize) {
    (
        f.folder.model().progress_emitter.len_registry(),
        f.queue.len_progress(),
        f.queue.len_queued(),
    )
}

#[test]
fn test_deregister_on_fail_in_copy() {
    let t = T::new();
    let file = setup_file("filex", &[0, 2, 0, 0, 5, 0, 0, 8]);

    let (m, f) = setup_send_receive_folder(&t, &[]);

    // Set up our evet subscription early
    let s = m.ev_logger.subscribe(events::ITEM_FINISHED);

    // queue.Done should be called by the finisher routine
    f.queue.push("filex", 0, Time::default());
    f.queue.pop();

    assert_eq!(f.queue.len_progress(), 1, "Expected file in progress");

    let (pull_tx, pull_rx) = chan::bounded::<PullBlockState>(0);
    let (finisher_buffer_tx, finisher_buffer_rx) = chan::bounded::<Arc<SharedPullerState>>(1);
    let (finisher_tx, finisher_rx) = chan::bounded::<Arc<SharedPullerState>>(0);
    let (db_update_tx, _db_update_rx) = chan::bounded::<DbUpdateJob>(1);
    // Go's make(chan string): nobody reads it.
    let (scan_tx, _scan_rx) = chan::bounded::<String>(0);

    let (copy_tx, copy_wg) = start_copier(
        &t.context(),
        &f,
        pull_tx.clone(),
        finisher_buffer_tx.clone(),
    );
    {
        let f = f.clone();
        let ctx = t.context();
        spawn("finisher", move || {
            f.finisher_routine(&ctx, finisher_rx, db_update_tx, scan_tx)
        });
    }

    let _ = f.handle_file(&t.context(), file, &copy_tx);

    // Receive a block at puller, to indicate that at least a single copier
    // loop has been performed.
    let to_pull = select! {
        recv(pull_rx) -> v => v.expect("pull state"),
        recv(chan::after(Duration::from_secs(10))) -> _ => panic!("timed out"),
    };

    // Unblock copier
    spawn("drain pullChan", move || for _ in pull_rx.iter() {});

    // Close the file, causing errors on further access
    to_pull
        .shared_puller_state
        .fail(Some(go::errors::ERR_NOT_EXIST.clone()));

    select! {
        recv(finisher_buffer_rx) -> state => {
            let state = state.expect("finisher state");
            // At this point the file should still be registered with both the job
            // queue, and the progress emitter. Verify this.
            assert_eq!(registered(&f), (1, 1, 0), "Could not find file");

            // Pass the file down the real finisher, and give it time to consume
            finisher_tx.send(state.clone()).expect("finisher running");

            let t0 = Instant::now();
            match s.poll(Duration::from_secs(60)) {
                Err(err) => panic!("Got error waiting for ItemFinished event: {}", err),
                Ok(ev) => {
                    let n = event_item(&ev);
                    let name = state.mut_.read().file.name.clone();
                    assert_eq!(n.as_deref(), Some(name.as_str()), "Got ItemFinished event for wrong file: {:?}", n);
                }
            }
            eprintln!("event took {:?}", t0.elapsed());

            let state_writer = state.mut_.read().writer.is_some();
            assert!(!state_writer, "File not closed?");

            assert_eq!(registered(&f), (0, 0, 0), "Still registered");

            // Doing it again should have no effect
            finisher_tx.send(state).expect("finisher running");

            match s.poll(Duration::from_secs(1)) {
                Err(err) if err == *events::ERR_TIMEOUT => {}
                other => panic!("Expected timeout, not another event {:?}", other),
            }

            assert_eq!(registered(&f), (0, 0, 0), "Still registered");
        }
        recv(chan::after(Duration::from_secs(5))) -> _ => panic!("Didn't get anything to the finisher"),
    }

    drop(copy_tx);
    copy_wg.wait();
    drop(pull_tx);
    drop(finisher_buffer_tx);
    drop(finisher_tx);
}

#[test]
fn test_deregister_on_fail_in_pull() {
    let t = T::new();
    let file = setup_file("filex", &[0, 2, 0, 0, 5, 0, 0, 8]);

    let (m, f) = setup_send_receive_folder(&t, &[]);

    // Set up our evet subscription early
    let s = m.ev_logger.subscribe(events::ITEM_FINISHED);

    // queue.Done should be called by the finisher routine
    f.queue.push("filex", 0, Time::default());
    f.queue.pop();

    assert_eq!(f.queue.len_progress(), 1, "Expected file in progress");

    let (pull_tx, pull_rx) = chan::bounded::<PullBlockState>(0);
    let (finisher_buffer_tx, finisher_buffer_rx) = chan::bounded::<Arc<SharedPullerState>>(0);
    let (finisher_tx, finisher_rx) = chan::bounded::<Arc<SharedPullerState>>(0);
    let (db_update_tx, _db_update_rx) = chan::bounded::<DbUpdateJob>(1);
    // Go's make(chan string): nobody reads it.
    let (scan_tx, _scan_rx) = chan::bounded::<String>(0);

    let (copy_tx, copy_wg) = start_copier(
        &t.context(),
        &f,
        pull_tx.clone(),
        finisher_buffer_tx.clone(),
    );
    let pull_wg = WaitGroup::new();
    {
        let f = f.clone();
        let ctx = t.context();
        let out = finisher_buffer_tx.clone();
        pull_wg.go("puller", move || f.puller_routine(&ctx, pull_rx, out));
    }
    {
        let f = f.clone();
        let ctx = t.context();
        spawn("finisher", move || {
            f.finisher_routine(&ctx, finisher_rx, db_update_tx, scan_tx)
        });
    }

    let _ = f.handle_file(&t.context(), file, &copy_tx);

    // Receive at finisher, we should error out as puller has nowhere to pull
    // from.
    // (Go sets progressemitter_test's timeout here; nothing below reads it.)

    // Both the puller and copier may send to the finisherBufferChan.
    let after = chan::after(Duration::from_secs(5));
    let state = loop {
        let state = select! {
            recv(finisher_buffer_rx) -> state => state.expect("finisher state"),
            recv(after) -> _ => panic!("Didn't get failed state to the finisher"),
        };
        if state.failed().is_some() {
            break state;
        }
    };

    // At this point the file should still be registered with both the job
    // queue, and the progress emitter. Verify this.
    assert_eq!(registered(&f), (1, 1, 0), "Could not find file");

    // Pass the file down the real finisher, and give it time to consume
    finisher_tx.send(state.clone()).expect("finisher running");

    let t0 = Instant::now();
    match s.poll(Duration::from_secs(60)) {
        Err(err) => panic!("Got error waiting for ItemFinished event: {}", err),
        Ok(ev) => {
            let n = event_item(&ev);
            let name = state.mut_.read().file.name.clone();
            assert_eq!(
                n.as_deref(),
                Some(name.as_str()),
                "Got ItemFinished event for wrong file: {:?}",
                n
            );
        }
    }
    eprintln!("event took {:?}", t0.elapsed());

    let state_writer = state.mut_.read().writer.is_some();
    assert!(!state_writer, "File not closed?");

    assert_eq!(registered(&f), (0, 0, 0), "Still registered");

    // Doing it again should have no effect
    finisher_tx.send(state).expect("finisher running");

    match s.poll(Duration::from_secs(1)) {
        Err(err) if err == *events::ERR_TIMEOUT => {}
        other => panic!("Expected timeout, not another event {:?}", other),
    }

    assert_eq!(registered(&f), (0, 0, 0), "Still registered");

    // Unblock copier and puller
    spawn("drain finisherBufferChan", move || {
        for _ in finisher_buffer_rx.iter() {}
    });
    drop(copy_tx);
    copy_wg.wait();
    drop(pull_tx);
    pull_wg.wait();
    drop(finisher_buffer_tx);
    drop(finisher_tx);
}

#[test]
fn test_issue3164() {
    let t = T::new();
    let (_m, f) = setup_send_receive_folder(&t, &[]);
    let ffs = filesystem(&f);

    let ign_dir = go::filepath::join(&["issue3164", "oktodelete"]);
    let sub_dir = go::filepath::join(&[ign_dir.as_str(), "foobar"]);
    must(ffs.mkdir_all(&sub_dir, fs::FileMode(0o777)));
    must(fs::write_file(
        &*ffs,
        &go::filepath::join(&[sub_dir.as_str(), "file"]),
        b"Hello",
        fs::FileMode(0o644),
    ));
    must(fs::write_file(
        &*ffs,
        &go::filepath::join(&[ign_dir.as_str(), "file"]),
        b"Hello",
        fs::FileMode(0o644),
    ));
    let file = FileInfo {
        name: "issue3164".to_string(),
        ..Default::default()
    };

    must(f.folder.scan_subdirs(&t.context(), Vec::new()));

    // Go assigns a new matcher on the same filesystem; the folder's matcher
    // is shared here, so it parses the patterns in place.
    must(f.folder.ignores.parse(&mut "(?d)oktodelete".as_bytes(), ""));

    let (db_update_tx, _db_update_rx) = chan::bounded::<DbUpdateJob>(1);
    let (scan_tx, _scan_rx) = chan::bounded::<String>(0);

    f.delete_dir(file, &db_update_tx, &scan_tx);

    match ffs.stat("issue3164") {
        Err(err) if fs::is_not_exist(&err) => {}
        Err(err) => panic!("{}", err),
        Ok(_) => panic!("issue3164 still exists"),
    }
}

#[test]
fn test_diff() {
    let t = T::new();
    for (i, test) in diff_test_data().iter().enumerate() {
        let a = scanner::blocks(&t.context(), &mut test.a.as_bytes(), test.s, -1, None)
            .unwrap_or_default();
        let b = scanner::blocks(&t.context(), &mut test.b.as_bytes(), test.s, -1, None)
            .unwrap_or_default();
        let (_, d) = block_diff(&a, &b);
        assert_eq!(
            d.len(),
            test.d.len(),
            "Incorrect length for diff {}; {} != {}",
            i,
            d.len(),
            test.d.len()
        );
        for (j, (got, want)) in d.iter().zip(&test.d).enumerate() {
            assert_eq!(
                got.offset, want.offset,
                "Incorrect offset for diff {} block {}; {} != {}",
                i, j, got.offset, want.offset
            );
            assert_eq!(
                got.size, want.size,
                "Incorrect length for diff {} block {}; {} != {}",
                i, j, got.size, want.size
            );
        }
    }
}

#[test]
fn test_diff_empty() {
    let block = || {
        vec![BlockInfo {
            offset: 3,
            size: 1,
            ..Default::default()
        }]
    };
    let empty_cases: Vec<(Vec<BlockInfo>, Vec<BlockInfo>, usize, usize)> = vec![
        (vec![], vec![], 0, 0),
        (block(), vec![], 0, 0),
        (vec![], block(), 1, 0),
    ];
    for (a, b, need, have) in empty_cases {
        let (h, n) = block_diff(&a, &b);
        assert_eq!(h.len(), have, "incorrect have: {} != {}", h.len(), have);
        assert_eq!(n.len(), need, "incorrect have: {} != {}", h.len(), have);
    }
}

/// TestDeleteIgnorePerms checks, that a file gets deleted when the IgnorePerms
/// option is true and the permissions do not match between the file on disk and
/// in the db.
#[test]
fn test_delete_ignore_perms() {
    let t = T::new();
    let (_m, f) = setup_send_receive_folder_with(&t, Some(&|c| c.ignore_perms = true), &[]);
    let ffs = filesystem(&f);

    let name = "deleteIgnorePerms";
    let file = must_v(ffs.create(name));
    go::defer!(let _ = file.close());

    let stat = must_v(file.stat());
    let fi = must_v(scanner::create_file_info(
        &*stat,
        name,
        &*ffs,
        false,
        false,
        Some(&config::XattrFilter::default()),
    ));
    let _ = ffs.chmod(name, fs::FileMode(0o600));
    let (scan_tx, _scan_rx) = chan::bounded::<String>(1);
    must(f.check_to_be_deleted(&fi, Some(&fi), &scan_tx));
}

#[test]
fn test_copy_owner() {
    let t = T::new();
    // Verifies that owner and group are copied from the parent, for both
    // files and directories.

    const EXP_OWNER: i64 = 1234;
    const EXP_GROUP: i64 = 5678;

    // Set up a folder with the CopyParentOwner bit and backed by a fake
    // filesystem.

    let (_m, f) =
        setup_send_receive_folder_with(&t, Some(&|c| c.copy_ownership_from_parent = true), &[]);

    // This test hung on a regression, taking a long time to fail - speed that up.
    // (Go starts the clock before the setup; the Rust setup alone takes about a
    // second, mostly opening the debug-built sqlite database, so the clock
    // starts after it and still covers every step that hung.)
    let (ctx, cancel) = go::context::with_timeout(&t.context(), Duration::from_secs(2));
    go::defer!(cancel.cancel());
    {
        let ctx = ctx.clone();
        spawn("timeout watchdog", move || {
            let _ = ctx.done().recv();
            if ctx
                .err()
                .is_some_and(|err| go::errors::is(&err, &go::context::DEADLINE_EXCEEDED))
            {
                // Go dumps the goroutines and panics, which ends the process.
                eprintln!("timed out before test finished");
                std::process::abort();
            }
        });
    }

    // Create a parent dir with a certain owner/group.

    let _ = f.folder.mtimefs.mkdir("foo", fs::FileMode(0o755));
    let _ = f
        .folder
        .mtimefs
        .lchown("foo", &EXP_OWNER.to_string(), &EXP_GROUP.to_string());

    let dir = FileInfo {
        name: "foo/bar".to_string(),
        r#type: protocol::FILE_INFO_TYPE_DIRECTORY,
        permissions: 0o755,
        ..Default::default()
    };

    // Have the folder create a subdirectory, verify that it's the correct
    // owner/group.

    let (db_update_tx, db_update_rx) = chan::bounded::<DbUpdateJob>(1);
    let (scan_tx, scan_rx) = chan::bounded::<String>(0);
    f.handle_dir(dir, &db_update_tx, &scan_tx);
    select! {
        recv(db_update_rx) -> _ => {} // empty the channel for later
        recv(scan_rx) -> to_scan => panic!("Unexpected receive on scanChan: {:?}", to_scan),
    }

    let info = match f.folder.mtimefs.lstat("foo/bar") {
        Ok(info) => info,
        Err(err) => panic!("Unexpected error (dir): {}", err),
    };
    assert!(
        info.owner() == EXP_OWNER && info.group() == EXP_GROUP,
        "Expected dir owner/group to be {}/{}, not {}/{}",
        EXP_OWNER,
        EXP_GROUP,
        info.owner(),
        info.group()
    );

    // Have the folder create a file, verify it's the correct owner/group.
    // File is zero sized to avoid having to handle copies/pulls.

    let file = FileInfo {
        name: "foo/bar/baz".to_string(),
        r#type: protocol::FILE_INFO_TYPE_FILE,
        permissions: 0o644,
        ..Default::default()
    };

    // Wire some stuff. The flow here is handleFile() -[copierChan]->
    // copierRoutine() -[finisherChan]-> finisherRoutine() -[dbUpdateChan]->
    // back to us and we're done. The copier routine doesn't do anything,
    // but it's the way data is passed around. When the database update
    // comes the finisher is done.

    let (finisher_tx, finisher_rx) = chan::bounded::<Arc<SharedPullerState>>(0);
    // Go passes nil channels for the copier's pullChan and the finisher's
    // scanChan; these are never read either.
    let (nil_pull_tx, _nil_pull_rx) = chan::bounded::<PullBlockState>(0);
    let (nil_scan_tx, _nil_scan_rx) = chan::bounded::<String>(0);
    let (copier_tx, copy_wg) = start_copier(&t.context(), &f, nil_pull_tx, finisher_tx.clone());
    {
        let f = f.clone();
        let ctx = t.context();
        let db_update_tx = db_update_tx.clone();
        spawn("finisher", move || {
            f.finisher_routine(&ctx, finisher_rx, db_update_tx, nil_scan_tx)
        });
    }

    let _ = f.handle_file(&t.context(), file, &copier_tx);
    let _ = db_update_rx.recv();

    let info = match f.folder.mtimefs.lstat("foo/bar/baz") {
        Ok(info) => info,
        Err(err) => panic!("Unexpected error (file): {}", err),
    };
    assert!(
        info.owner() == EXP_OWNER && info.group() == EXP_GROUP,
        "Expected file owner/group to be {}/{}, not {}/{}",
        EXP_OWNER,
        EXP_GROUP,
        info.owner(),
        info.group()
    );

    // Have the folder create a symlink. Verify it accordingly.
    let symlink = FileInfo {
        name: "foo/bar/sym".to_string(),
        r#type: protocol::FILE_INFO_TYPE_SYMLINK,
        permissions: 0o644,
        symlink_target: b"over the rainbow".to_vec(),
        ..Default::default()
    };

    f.handle_symlink(symlink, &db_update_tx, &scan_tx);
    select! {
        recv(db_update_rx) -> _ => {}
        recv(scan_rx) -> to_scan => panic!("Unexpected receive on scanChan: {:?}", to_scan),
    }

    let info = match f.folder.mtimefs.lstat("foo/bar/sym") {
        Ok(info) => info,
        Err(err) => panic!("Unexpected error (file): {}", err),
    };
    assert!(
        info.owner() == EXP_OWNER && info.group() == EXP_GROUP,
        "Expected symlink owner/group to be {}/{}, not {}/{}",
        EXP_OWNER,
        EXP_GROUP,
        info.owner(),
        info.group()
    );

    drop(copier_tx);
    copy_wg.wait();
    drop(finisher_tx);
}

/// TestSRConflictReplaceFileByDir checks that a conflict is created when an existing file
/// is replaced with a directory and versions are conflicting
#[test]
fn test_sr_conflict_replace_file_by_dir() {
    let t = T::new();
    let (_m, f) = setup_send_receive_folder(&t, &[]);
    let ffs = filesystem(&f);

    let name = "foo";

    // create local file
    let mut file = create_empty_file_info(&t, name, &ffs);
    file.version = protocol::Vector::default().update(MY_ID.short());
    let _ = f
        .folder
        .update_locals_from_scanning(std::slice::from_ref(&file));

    // Simulate remote creating a dir with the same name
    file.r#type = protocol::FILE_INFO_TYPE_DIRECTORY;
    let rem = DEVICE1.short();
    file.version = protocol::Vector::default().update(rem);
    file.modified_by = rem;

    let (db_update_tx, _db_update_rx) = chan::bounded::<DbUpdateJob>(1);
    let (scan_tx, scan_rx) = chan::bounded::<String>(1);

    f.handle_dir(file, &db_update_tx, &scan_tx);

    let confls = existing_conflicts(name, &ffs);
    assert_eq!(
        confls.len(),
        1,
        "Expected one conflict, got {}",
        confls.len()
    );
    let scan = scan_rx.recv().expect("scan request");
    assert_eq!(
        confls[0], scan,
        "Expected request to scan {} got {}",
        confls[0], scan
    );
}

/// TestSRConflictReplaceFileByLink checks that a conflict is created when an existing file
/// is replaced with a link and versions are conflicting
#[test]
fn test_sr_conflict_replace_file_by_link() {
    let t = T::new();
    let (_m, f) = setup_send_receive_folder(&t, &[]);
    let ffs = filesystem(&f);

    let name = "foo";

    // create local file
    let mut file = create_empty_file_info(&t, name, &ffs);
    file.version = protocol::Vector::default().update(MY_ID.short());
    let _ = f
        .folder
        .update_locals_from_scanning(std::slice::from_ref(&file));

    // Simulate remote creating a symlink with the same name
    file.r#type = protocol::FILE_INFO_TYPE_SYMLINK;
    file.symlink_target = b"bar".to_vec();
    let rem = DEVICE1.short();
    file.version = protocol::Vector::default().update(rem);
    file.modified_by = rem;

    let (db_update_tx, _db_update_rx) = chan::bounded::<DbUpdateJob>(1);
    let (scan_tx, scan_rx) = chan::bounded::<String>(1);

    f.handle_symlink(file, &db_update_tx, &scan_tx);

    let confls = existing_conflicts(name, &ffs);
    assert_eq!(
        confls.len(),
        1,
        "Expected one conflict, got {}",
        confls.len()
    );
    let scan = scan_rx.recv().expect("scan request");
    assert_eq!(
        confls[0], scan,
        "Expected request to scan {} got {}",
        confls[0], scan
    );
}

/// TestDeleteBehindSymlink checks that we don't delete or schedule a scan
/// when trying to delete a file behind a symlink.
#[test]
fn test_delete_behind_symlink() {
    let t = T::new();
    let (_m, f) = setup_send_receive_folder(&t, &[]);
    let ffs = filesystem(&f);

    let link = "link";
    let link_file = go::filepath::join(&[link, "file"]);

    must(ffs.mkdir_all(link, fs::FileMode(0o755)));
    let mut fi = create_empty_file_info(&t, &link_file, &ffs);
    let _ = f
        .folder
        .update_locals_from_scanning(std::slice::from_ref(&fi));
    must(ffs.rename(&link_file, "file"));
    must(ffs.remove_all(link));
    must(ffs.create_symlink("/", link));

    fi.deleted = true;
    fi.version = fi.version.clone().update(DEVICE1.short());
    let (scan_tx, scan_rx) = chan::bounded::<String>(1);
    let (db_update_tx, db_update_rx) = chan::bounded::<DbUpdateJob>(1);
    f.delete_file(fi.clone(), &db_update_tx, &scan_tx);
    select! {
        recv(scan_rx) -> f => panic!("Received {:?} on scanChan", f),
        recv(db_update_rx) -> u => {
            let u = u.expect("db update");
            assert_eq!(u.job_type, DB_UPDATE_DELETE_FILE, "Expected jobType {}, got {}", DB_UPDATE_DELETE_FILE, u.job_type);
            assert_eq!(u.file.name, fi.name, "Expected update for {}, got {}", fi.name, u.file.name);
        }
        default => panic!("No db update received"),
    }
    if let Err(err) = ffs.stat("file") {
        panic!(
            "Expected no error when stating file behind symlink, got {}",
            err
        );
    }
}

/// Reproduces https://github.com/syncthing/syncthing/issues/6559
#[test]
fn test_pull_ctx_cancel() {
    let t = T::new();
    let (_m, f) = setup_send_receive_folder(&t, &[]);

    let (pull_tx, pull_rx) = chan::bounded::<PullBlockState>(0);
    let (finisher_tx, finisher_rx) = chan::bounded::<Arc<SharedPullerState>>(0);

    let (ctx, cancel) = go::context::with_cancel(&t.context());

    {
        let f = f.clone();
        let ctx = ctx.clone();
        spawn("puller", move || {
            f.puller_routine(&ctx, pull_rx, finisher_tx)
        });
    }
    // Go's defer close(pullChan): pull_tx drops when the test ends.

    // Go passes a nil filesystem, which the puller never reaches; the
    // signature needs one, so it gets the folder's.
    let ffs = f.folder.mtimefs.clone();
    let folder_id = f.folder.folder_id().to_string();
    let empty_state = move || PullBlockState {
        shared_puller_state: new_shared_puller_state(
            FileInfo::default(),
            ffs.clone(),
            &folder_id,
            "",
            &[],
            Vec::new(),
            false,
            false,
            FileInfo::default(),
            false,
            false,
            None,
        ),
        block: BlockInfo {
            size: 42,
            ..Default::default()
        },
    };

    cancel.cancel();

    let done = Arc::new(Done::new());
    go::defer!(done.close());
    for i in 0..2 {
        {
            let pull_tx = pull_tx.clone();
            let done = done.clone();
            let state = empty_state();
            spawn("send state", move || {
                select! {
                    send(pull_tx, state) -> _ => {}
                    recv(done.chan()) -> _ => {}
                }
            });
        }
        select! {
            recv(finisher_rx) -> s => {
                let s = s.expect("finisher state");
                assert!(s.failed().is_some(), "state {} not failed", i);
            }
            recv(chan::after(Duration::from_secs(5))) -> _ => panic!("timed out before receiving state {} on finisherChan", i),
        }
    }
}

/// TestPullEmptyBlock exercises pullBlock for blocks of all zeroes.
/// pullBlock distinguishes three cases:
///
///   - Sparse files enabled, reused == 0: nothing to write, the offset
///     reads as zero anyway because the temp file is sparse-allocated.
///   - reused != 0: the temp file is being reused and may already hold
///     non-zero data at this offset, so zeroes must be written explicitly.
///   - DisableSparseFiles: cannot rely on a sparse hole reading as zero,
///     so zeroes must be written explicitly.
#[test]
fn test_pull_empty_block() {
    const BLOCK_SIZE: i64 = protocol::MIN_BLOCK_SIZE;
    let empty_block = BlockInfo {
        offset: 0,
        size: BLOCK_SIZE,
        hash: BLOCKS[0].hash.clone(), // sha256 of a 128 KiB all-zeroes block
    };
    assert!(
        empty_block.is_empty(),
        "test setup: block not recognised as empty"
    );

    struct Case {
        name: &'static str,
        reused: Vec<i64>,
        disable_sparse: bool,
        pre_fill_temp_file: bool,
    }
    let cases = vec![
        Case {
            name: "sparse-clean",
            reused: vec![],
            disable_sparse: false,
            pre_fill_temp_file: false,
        },
        Case {
            name: "reused-temp-file",
            reused: vec![1],
            disable_sparse: false,
            pre_fill_temp_file: true,
        },
        Case {
            name: "disable-sparse-files",
            reused: vec![],
            disable_sparse: true,
            pre_fill_temp_file: false,
        },
    ];

    for tc in cases {
        let t = T::new();
        let disable_sparse = tc.disable_sparse;
        let (_m, f) = setup_send_receive_folder_with(
            &t,
            Some(&move |c| c.disable_sparse_files = disable_sparse),
            &[],
        );
        let ffs = filesystem(&f);

        let file = FileInfo {
            name: "file".to_string(),
            size: BLOCK_SIZE,
            permissions: 0o644,
            blocks: vec![empty_block.clone()],
            ..Default::default()
        };
        let temp_name = fs::temp_name(&file.name);

        // Pre-fill the temp file with non-zero data so that a missing
        // overwrite would be detectable.
        if tc.pre_fill_temp_file {
            write_file(&ffs, &temp_name, &vec![0xff; BLOCK_SIZE as usize]);
        }

        let state = PullBlockState {
            shared_puller_state: new_shared_puller_state(
                file.clone(),
                ffs.clone(),
                f.folder.folder_id(),
                &temp_name,
                &file.blocks,
                tc.reused.clone(),
                false,
                false,
                FileInfo::default(),
                !tc.disable_sparse,
                false,
                None,
            ),
            block: empty_block.clone(),
        };

        let (out_tx, out_rx) = chan::bounded::<Arc<SharedPullerState>>(1);
        f.pull_block(&t.context(), state, &out_tx);

        let s = out_rx.recv().expect("puller state");
        if let Some(err) = s.failed() {
            panic!("{}: pullBlock failed: {}", tc.name, err);
        }
        cleanup_shared_puller_state(&s);

        let fd = must_v(ffs.open(&temp_name));
        go::defer!(let _ = fd.close());
        let mut data = Vec::new();
        std::io::Read::read_to_end(&mut &*fd, &mut data).expect("read temp file");

        assert_eq!(
            data.len() as i64,
            BLOCK_SIZE,
            "{}: temp file too short: got {} bytes, want at least {}",
            tc.name,
            data.len(),
            empty_block.offset + BLOCK_SIZE
        );
        for (i, b) in data.iter().enumerate() {
            assert_eq!(*b, 0, "{}: byte {}: got {:#x}, want 0", tc.name, i, b);
        }
    }
}

#[test]
fn test_pull_delete_unscanned_dir() {
    let t = T::new();
    let (_m, f) = setup_send_receive_folder(&t, &[]);
    let ffs = filesystem(&f);

    let dir = "foobar";
    must(ffs.mkdir_all(dir, fs::FileMode(0o777)));
    let fi = FileInfo {
        name: dir.to_string(),
        ..Default::default()
    };

    let (scan_tx, scan_rx) = chan::bounded::<String>(1);
    let (db_update_tx, _db_update_rx) = chan::bounded::<DbUpdateJob>(1);

    f.delete_dir(fi, &db_update_tx, &scan_tx);

    if let Err(err) = ffs.stat(dir)
        && fs::is_not_exist(&err)
    {
        panic!("directory has been deleted");
    }
    select! {
        recv(scan_rx) -> to_scan => {
            let to_scan = to_scan.expect("scan request");
            assert_eq!(to_scan, dir, "expected {} to be scanned, got {}", dir, to_scan);
        }
        default => panic!("nothing was scheduled for scanning"),
    }
}

/// The one local file of the folder (Go's loop over `m.LocalFiles`).
fn only_local_file(m: &TestModel, folder: &str) -> FileInfo {
    let mut cur = FileInfo::default();
    let mut has_cur = false;
    let (it, err_fn) = crate::Model::local_files(&*m.model, folder, protocol::LOCAL_DEVICE_ID);
    it(&mut |i| {
        if has_cur {
            panic!("got more than one file");
        }
        cur = i;
        has_cur = true;
        true
    });
    must(err_fn());
    if !has_cur {
        panic!("file is missing");
    }
    cur
}

#[test]
fn test_pull_case_only_perform_finish() {
    let t = T::new();
    let (m, f) = setup_send_receive_folder(&t, &[]);
    let ffs = filesystem(&f);

    let name = "foo";
    let contents = b"contents";
    write_file(&ffs, name, contents);
    must(f.folder.scan_subdirs(&t.context(), Vec::new()));

    let cur = only_local_file(&m, &f.folder.folder_configuration.id);

    let mut remote = cur.clone();
    remote.version = protocol::Vector::default().update(DEVICE1.short());
    remote.name = go::strings::to_upper(&cur.name);

    let temp = fs::temp_name(&remote.name);
    write_file(&ffs, &temp, contents);
    let (scan_tx, scan_rx) = chan::bounded::<String>(1);
    let (db_update_tx, db_update_rx) = chan::bounded::<DbUpdateJob>(1);

    let err = f.perform_finish(remote, Some(cur), &temp, &db_update_tx, &scan_tx);

    select! {
        recv(db_update_rx) -> _ => return, // boring case sensitive filesystem
        recv(scan_rx) -> _ => panic!("no need to scan anything here"),
        default => {}
    }

    match &err {
        Err(err) if go::errors::as_ref::<fs::CaseConflictError>(err).is_some() => {}
        other => panic!("Expected case conflict error, got {:?}", other),
    }
}

#[test]
fn test_pull_case_only_dir() {
    test_pull_case_only_dir_or_symlink(true);
}

#[test]
fn test_pull_case_only_symlink() {
    // Go skips this on Windows, which is not a target here.
    test_pull_case_only_dir_or_symlink(false);
}

fn test_pull_case_only_dir_or_symlink(dir: bool) {
    let t = T::new();
    let (m, f) = setup_send_receive_folder(&t, &[]);
    let ffs = filesystem(&f);

    let name = "foo";
    if dir {
        must(ffs.mkdir(name, fs::FileMode(0o777)));
    } else {
        must(ffs.create_symlink("target", name));
    }

    must(f.folder.scan_subdirs(&t.context(), Vec::new()));
    let cur = only_local_file(&m, &f.folder.folder_configuration.id);

    let (scan_tx, scan_rx) = chan::bounded::<String>(1);
    let (db_update_tx, db_update_rx) = chan::bounded::<DbUpdateJob>(1);

    let mut remote = cur.clone();
    remote.version = protocol::Vector::default().update(DEVICE1.short());
    remote.name = go::strings::to_upper(&cur.name);
    let remote_name = remote.name.clone();

    if dir {
        f.handle_dir(remote, &db_update_tx, &scan_tx);
    } else {
        f.handle_symlink(remote, &db_update_tx, &scan_tx);
    }

    select! {
        recv(db_update_rx) -> _ => return, // boring case sensitive filesystem
        recv(scan_rx) -> _ => panic!("no need to scan anything here"),
        default => {}
    }
    let err_str = f
        .folder
        .errors_mut
        .lock()
        .temp_pull_errors
        .get(&remote_name)
        .cloned();
    match err_str {
        None => panic!("missing error for {}", remote_name),
        Some(err_str) => assert!(
            err_str.contains("uses different upper or lowercase"),
            "unexpected error {} for {}",
            err_str,
            remote_name
        ),
    }
}

#[test]
fn test_pull_temp_file_case_conflict() {
    let t = T::new();
    let (_m, f) = setup_send_receive_folder(&t, &[]);

    let (copy_tx, copy_rx) = chan::bounded::<CopyBlocksState>(1);

    let file = FileInfo {
        name: "foo".to_string(),
        ..Default::default()
    };
    let confl = "Foo";
    let temp_name_confl = fs::temp_name(confl);
    let fd = must_v(f.folder.mtimefs.create(&temp_name_confl));
    must_v(fd.write(b"data"));
    let _ = fd.close();

    let _ = f.handle_file(&t.context(), file, &copy_tx);

    let cs = copy_rx.recv().expect("copy state");
    match cs.shared_puller_state.temp_file() {
        Err(err) => panic!("{}", err),
        Ok(_) => {
            let _ = cs.shared_puller_state.final_close();
        }
    }
}

#[test]
fn test_pull_case_only_rename() {
    let t = T::new();
    let (m, f) = setup_send_receive_folder(&t, &[]);

    // tempNameConfl := fs.TempName(confl)

    let name = "foo";
    let fd = must_v(f.folder.mtimefs.create(name));
    must_v(fd.write(b"data"));
    let _ = fd.close();

    must(f.folder.scan_subdirs(&t.context(), Vec::new()));

    let cur = m
        .test_current_folder_file(&f.folder.folder_configuration.id, name)
        .expect("file missing");

    let mut deleted = cur.clone();
    deleted.set_deleted(MY_ID.short());

    let mut confl = cur.clone();
    confl.name = "Foo".to_string();
    confl.version = confl.version.clone().update(DEVICE1.short());

    let (db_update_tx, _db_update_rx) = chan::bounded::<DbUpdateJob>(2);
    let (scan_tx, _scan_rx) = chan::bounded::<String>(2);
    must(f.rename_file(cur, deleted, confl, &db_update_tx, &scan_tx));
}

#[test]
fn test_pull_delete_case_conflict() {
    let t = T::new();
    let (_m, f) = setup_send_receive_folder(&t, &[]);

    let name = "foo";
    let fi = FileInfo {
        name: "Foo".to_string(),
        ..Default::default()
    };
    let (db_update_tx, db_update_rx) = chan::bounded::<DbUpdateJob>(1);
    let (scan_tx, _scan_rx) = chan::bounded::<String>(0);

    let fd = must_v(f.folder.mtimefs.create(name));
    must_v(fd.write(b"data"));
    let _ = fd.close();
    f.delete_file_with_current(fi.clone(), None, &db_update_tx, &scan_tx);
    select! {
        recv(db_update_rx) -> _ => {}
        default => panic!("Missing db update for file"),
    }

    f.delete_dir(fi, &db_update_tx, &scan_tx);
    select! {
        recv(db_update_rx) -> _ => {}
        default => panic!("Missing db update for dir"),
    }
}

#[test]
fn test_pull_delete_ignore_child_dir() {
    let t = T::new();
    let (_m, f) = setup_send_receive_folder(&t, &[]);

    let parent = "parent";
    let del = "ignored";
    let child = "keep";
    // Go assigns a new matcher; the folder's matcher is shared here, so it
    // parses the patterns in place.
    must(
        f.folder
            .ignores
            .parse(&mut format!("\n!{}\n(?d){}\n", child, del).as_bytes(), ""),
    );

    must(f.folder.mtimefs.mkdir(parent, fs::FileMode(0o777)));
    must(
        f.folder
            .mtimefs
            .mkdir(&go::filepath::join(&[parent, del]), fs::FileMode(0o777)),
    );
    must(f.folder.mtimefs.mkdir(
        &go::filepath::join(&[parent, del, child]),
        fs::FileMode(0o777),
    ));

    let (scan_tx, _scan_rx) = chan::bounded::<String>(2);

    let err = f.delete_dir_on_disk(parent, &scan_tx);
    assert!(err.is_err(), "no error");
}

fn cleanup_shared_puller_state(s: &SharedPullerState) {
    let st = s.mut_.write();
    let Some(writer) = &st.writer else {
        return;
    };
    let fd = writer.fd.write();
    let _ = fd.close();
}

fn start_copier(
    ctx: &Context,
    f: &Arc<SendReceiveFolder>,
    pull_chan: Sender<PullBlockState>,
    finisher_chan: Sender<Arc<SharedPullerState>>,
) -> (Sender<CopyBlocksState>, WaitGroup) {
    let (copy_tx, copy_rx) = chan::bounded::<CopyBlocksState>(0);
    let wg = WaitGroup::new();
    let f = f.clone();
    let ctx = ctx.clone();
    wg.go("copier", move || {
        f.copier_routine(&ctx, copy_rx, pull_chan, finisher_chan)
    });
    (copy_tx, wg)
}
