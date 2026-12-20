// Conversion of lib/model/progressemitter_test.go.
//
// Go's `caller(skip)` helper, which names the failing line, is
// `#[track_caller]` on the helpers here: the panic reports the caller's line.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use go::time::Time;
use parking_lot::RwLock;
use protocol::{
    BlockInfo, DeviceID, FILE_DOWNLOAD_PROGRESS_UPDATE_TYPE_APPEND,
    FILE_DOWNLOAD_PROGRESS_UPDATE_TYPE_FORGET, FILE_INFO_TYPE_DIRECTORY, FILE_INFO_TYPE_SYMLINK,
    FileDownloadProgressUpdateType, FileInfo, ShortID, Vector,
};

use crate::fakeconns_test::{FakeConnection, new_fake_connection};
use crate::testutils_test::new_config_wrapper;
use crate::{
    ProgressEmitter, PullerProgress, SharedPullerState, SharedPullerStateMut, new_progress_emitter,
};

const TIMEOUT: Duration = Duration::from_millis(100);

#[track_caller]
fn expect_event(w: &Arc<dyn events::Subscription>, size: usize) {
    let event = match w.poll(TIMEOUT) {
        Ok(event) => event,
        Err(err) => panic!("Unexpected error: {err}"),
    };
    assert_eq!(
        event.r#type,
        events::DOWNLOAD_PROGRESS,
        "Unexpected event: {event:?}"
    );
    let data = event
        .data_as::<HashMap<String, HashMap<String, PullerProgress>>>()
        .expect("DownloadProgress event data");
    assert_eq!(data.len(), size, "Unexpected event data size: {data:?}");
}

#[track_caller]
fn expect_timeout(w: &Arc<dyn events::Subscription>) {
    match w.poll(TIMEOUT) {
        Err(err) if err == *events::ERR_TIMEOUT => {}
        res => panic!("Unexpected non-Timeout error: {:?}", res.err()),
    }
}

/// Go's `sharedPullerState{...}` literal: every field not given is the zero
/// value (the filesystem, which Go leaves nil, is an unused fake).
fn puller_state(
    folder: &str,
    file: FileInfo,
    available: Vec<i64>,
    available_updated: Time,
    updated: Time,
) -> SharedPullerState {
    SharedPullerState {
        sl: slogutil::logger(None),
        fs: fs::new_filesystem(&fs::FILESYSTEM_TYPE_FAKE, "progressemitter_test", &[]),
        folder: folder.to_string(),
        temp_name: String::new(),
        real_name: String::new(),
        reused: 0,
        ignore_perms: false,
        has_cur_file: false,
        cur_file: FileInfo::default(),
        cur_file_blocks: HashMap::new(),
        sparse: false,
        created: Time::default(),
        fsync: false,
        mut_: RwLock::new(SharedPullerStateMut {
            file,
            err: None,
            writer: None,
            copy_total: 0,
            pull_total: 0,
            copy_origin: 0,
            copy_needed: 0,
            pull_needed: 0,
            updated,
            closed: false,
            available,
            available_updated,
        }),
    }
}

fn serve_in_background(svc: Arc<dyn suture::Service>, ctx: go::context::Context) {
    std::thread::Builder::new()
        .name("test service".to_string())
        .spawn(move || {
            let _ = svc.serve(ctx);
        })
        .expect("spawn service");
}

#[test]
fn test_progress_emitter() {
    let (ctx, cancel) = go::context::with_cancel(&go::context::background());
    let ev_logger = events::new_logger(None);
    serve_in_background(ev_logger.clone(), ctx.clone());
    go::defer!(cancel.cancel());

    let w = ev_logger.subscribe(events::DOWNLOAD_PROGRESS);

    let (c, cfg_cancel) = new_config_wrapper(config::Configuration {
        version: config::CURRENT_VERSION,
        ..Default::default()
    });
    let config_path = c.config_path();
    go::defer!(let _ = std::fs::remove_file(&config_path));
    go::defer!(cfg_cancel.cancel());
    let waiter = match c.modify(Box::new(|cfg: &mut config::Configuration| {
        cfg.options.progress_update_interval_s = 60; // irrelevant, but must be positive
    })) {
        Ok(waiter) => waiter,
        Err(err) => panic!("{err}"),
    };
    waiter.wait();

    let p = new_progress_emitter(c.clone(), ev_logger.clone(), None);
    serve_in_background(p.clone(), ctx.clone());
    p.mut_.lock().interval = Duration::ZERO;

    expect_timeout(&w);

    let s = Arc::new(puller_state(
        "",
        FileInfo::default(),
        Vec::new(),
        Time::default(),
        go::time::now(),
    ));
    p.register(&s);

    expect_event(&w, 1);
    expect_timeout(&w);

    s.copy_done(&BlockInfo::default());

    expect_event(&w, 1);
    expect_timeout(&w);

    s.copied_from_origin();

    expect_event(&w, 1);
    expect_timeout(&w);

    s.pull_started();

    expect_event(&w, 1);
    expect_timeout(&w);

    s.pull_done(&BlockInfo::default());

    expect_event(&w, 1);
    expect_timeout(&w);

    p.deregister(&s);

    expect_event(&w, 0);
    expect_timeout(&w);
}

/// The `expect` closure of TestSendDownloadProgressMessages.
#[track_caller]
fn expect(
    fc: &FakeConnection,
    mut update_idx: i64,
    state: &SharedPullerState,
    update_type: FileDownloadProgressUpdateType,
    version: &Vector,
    blocks: &[i64],
    remove: bool,
) {
    let mut st = fc.mut_.lock();
    let name = state.mut_.read().file.name.clone();
    let message_idx = st
        .download_progress_messages
        .iter()
        .position(|msg| msg.folder == state.folder);
    let Some(message_idx) = message_idx else {
        panic!("Message for folder {} does not exist", state.folder);
    };

    let msg = &st.download_progress_messages[message_idx];

    // Don't know the index (it's random due to iterating maps)
    if update_idx == -1
        && let Some(i) = msg.updates.iter().position(|upd| upd.name == name)
    {
        update_idx = i as i64;
    }

    assert!(update_idx != -1, "Could not find update for {name}");

    assert!(
        update_idx < msg.updates.len() as i64,
        "Update at index {update_idx} does not exist"
    );

    let update = &msg.updates[update_idx as usize];

    assert_eq!(update.update_type, update_type, "Wrong update type");

    assert!(update.version.equal(version), "Wrong version");

    assert_eq!(
        update.block_indexes.len(),
        blocks.len(),
        "Wrong indexes. Have {} expect {}",
        update.block_indexes.len(),
        blocks.len()
    );
    for (i, (have, want)) in update.block_indexes.iter().zip(blocks).enumerate() {
        assert_eq!(have, want, "Index {i} incorrect");
    }

    if remove {
        st.download_progress_messages.remove(message_idx);
    }
}

#[track_caller]
fn expect_empty(fc: &FakeConnection) {
    let st = fc.mut_.lock();
    assert!(
        st.download_progress_messages.is_empty(),
        "Still have something: {:?}",
        st.download_progress_messages
    );
}

fn set_available(s: &SharedPullerState, available: &[i64]) {
    s.mut_.write().available = available.to_vec();
}

fn set_available_updated(s: &SharedPullerState, t: Time) {
    s.mut_.write().available_updated = t;
}

fn set_version(s: &SharedPullerState, v: &Vector) {
    s.mut_.write().file.version = v.clone();
}

fn registry_insert(p: &ProgressEmitter, folder: &str, key: &str, s: &Arc<SharedPullerState>) {
    p.mut_
        .lock()
        .registry
        .get_mut(folder)
        .expect("folder in registry")
        .insert(key.to_string(), s.clone());
}

fn registry_delete(p: &ProgressEmitter, folder: &str, key: &str) {
    if let Some(pullers) = p.mut_.lock().registry.get_mut(folder) {
        pullers.remove(key);
    }
}

#[test]
fn test_send_download_progress_messages() {
    let (c, cfg_cancel) = new_config_wrapper(config::Configuration {
        version: config::CURRENT_VERSION,
        ..Default::default()
    });
    let config_path = c.config_path();
    go::defer!(let _ = std::fs::remove_file(&config_path));
    go::defer!(cfg_cancel.cancel());
    let waiter = match c.modify(Box::new(|cfg: &mut config::Configuration| {
        cfg.options.progress_update_interval_s = 60; // irrelevant, but must be positive
        cfg.options.temp_index_min_blocks = 10;
    })) {
        Ok(waiter) => waiter,
        Err(err) => panic!("{err}"),
    };
    waiter.wait();

    // Go passes a nil model; the fake connection only uses it on Close.
    let fc = new_fake_connection(
        DeviceID::default(),
        Arc::new(crate::mocks::Model::default()),
    );
    let conn: Arc<dyn protocol::Connection> = fc.clone();

    let (ctx, cancel) = go::context::with_cancel(&go::context::background());
    let ev_logger = events::new_logger(None);
    serve_in_background(ev_logger.clone(), ctx);
    go::defer!(cancel.cancel());

    let p = new_progress_emitter(c.clone(), ev_logger, None);
    p.temporary_index_subscribe(&conn, vec!["folder".to_string(), "folder2".to_string()]);
    {
        let mut st = p.mut_.lock();
        st.registry.insert("folder".to_string(), HashMap::new());
        st.registry.insert("folder2".to_string(), HashMap::new());
        st.registry.insert("folderXXX".to_string(), HashMap::new());
    }

    let mut now = go::time::now();
    let mut tick = move || {
        now = now.add(Duration::from_secs(1));
        now
    };

    assert!(
        fc.mut_.lock().download_progress_messages.is_empty(),
        "Expected no requests"
    );

    let v1 = Vector::default().update(ShortID(0));
    let v2 = Vector::default().update(ShortID(1));

    // Requires more than 10 blocks to work.
    let blocks = vec![BlockInfo::default(); 11];

    let file = |name: &str, version: &Vector, blocks: &[BlockInfo]| FileInfo {
        name: name.to_string(),
        version: version.clone(),
        blocks: blocks.to_vec(),
        ..Default::default()
    };

    let mut state1 = Arc::new(puller_state(
        "folder",
        file("state1", &v1, &blocks),
        Vec::new(),
        go::time::now(),
        Time::default(),
    ));
    registry_insert(&p, "folder", "1", &state1);

    // Has no blocks, hence no message is sent
    send_msgs(&p);
    expect_empty(&fc);

    // Returns update for puller with new extra blocks
    set_available(&state1, &[1]);
    send_msgs(&p);

    expect(
        &fc,
        0,
        &state1,
        FILE_DOWNLOAD_PROGRESS_UPDATE_TYPE_APPEND,
        &v1,
        &[1],
        true,
    );
    expect_empty(&fc);

    // Does nothing if nothing changes
    send_msgs(&p);
    expect_empty(&fc);

    // Does nothing if timestamp updated, but no new blocks (should never happen)
    set_available_updated(&state1, tick());

    send_msgs(&p);
    expect_empty(&fc);

    // Does not return an update if date blocks change but date does not (should never happen)
    set_available(&state1, &[1, 2]);

    send_msgs(&p);
    expect_empty(&fc);

    // If the date and blocks changes, returns only the diff
    set_available_updated(&state1, tick());

    send_msgs(&p);

    expect(
        &fc,
        0,
        &state1,
        FILE_DOWNLOAD_PROGRESS_UPDATE_TYPE_APPEND,
        &v1,
        &[2],
        true,
    );
    expect_empty(&fc);

    // Returns forget and update if puller version has changed
    set_version(&state1, &v2);

    send_msgs(&p);

    expect(
        &fc,
        0,
        &state1,
        FILE_DOWNLOAD_PROGRESS_UPDATE_TYPE_FORGET,
        &v1,
        &[],
        false,
    );
    expect(
        &fc,
        1,
        &state1,
        FILE_DOWNLOAD_PROGRESS_UPDATE_TYPE_APPEND,
        &v2,
        &[1, 2],
        true,
    );
    expect_empty(&fc);

    // Returns forget and append if sharedPullerState creation timer changes.

    set_available(&state1, &[1]);
    set_available_updated(&state1, tick());
    // `created` is immutable in the Rust struct: take the puller out of the
    // registry so this handle is the only one, change it, and put it back.
    registry_delete(&p, "folder", "1");
    Arc::get_mut(&mut state1)
        .expect("only handle to state1")
        .created = tick();
    registry_insert(&p, "folder", "1", &state1);

    send_msgs(&p);

    expect(
        &fc,
        0,
        &state1,
        FILE_DOWNLOAD_PROGRESS_UPDATE_TYPE_FORGET,
        &v2,
        &[],
        false,
    );
    expect(
        &fc,
        1,
        &state1,
        FILE_DOWNLOAD_PROGRESS_UPDATE_TYPE_APPEND,
        &v2,
        &[1],
        true,
    );
    expect_empty(&fc);

    // Sends an empty update if new file exists, but does not have any blocks yet. (To indicate that the old blocks are no longer available)
    set_version(&state1, &v1);
    set_available(&state1, &[]);
    set_available_updated(&state1, tick());

    send_msgs(&p);

    expect(
        &fc,
        0,
        &state1,
        FILE_DOWNLOAD_PROGRESS_UPDATE_TYPE_FORGET,
        &v2,
        &[],
        false,
    );
    expect(
        &fc,
        1,
        &state1,
        FILE_DOWNLOAD_PROGRESS_UPDATE_TYPE_APPEND,
        &v1,
        &[],
        true,
    );
    expect_empty(&fc);

    // Updates for multiple files and folders can be combined
    set_available(&state1, &[1, 2, 3]);
    set_available_updated(&state1, tick());

    let state2 = Arc::new(puller_state(
        "folder2",
        file("state2", &v1, &blocks),
        vec![1, 2, 3],
        go::time::now(),
        Time::default(),
    ));
    let state3 = Arc::new(puller_state(
        "folder",
        file("state3", &v1, &blocks),
        vec![1, 2, 3],
        go::time::now(),
        Time::default(),
    ));
    let state4 = Arc::new(puller_state(
        "folder2",
        file("state4", &v1, &blocks),
        vec![1, 2, 3],
        go::time::now(),
        Time::default(),
    ));
    registry_insert(&p, "folder2", "2", &state2);
    registry_insert(&p, "folder", "3", &state3);
    registry_insert(&p, "folder2", "4", &state4);

    send_msgs(&p);

    expect(
        &fc,
        -1,
        &state1,
        FILE_DOWNLOAD_PROGRESS_UPDATE_TYPE_APPEND,
        &v1,
        &[1, 2, 3],
        false,
    );
    expect(
        &fc,
        -1,
        &state3,
        FILE_DOWNLOAD_PROGRESS_UPDATE_TYPE_APPEND,
        &v1,
        &[1, 2, 3],
        true,
    );
    expect(
        &fc,
        -1,
        &state2,
        FILE_DOWNLOAD_PROGRESS_UPDATE_TYPE_APPEND,
        &v1,
        &[1, 2, 3],
        false,
    );
    expect(
        &fc,
        -1,
        &state4,
        FILE_DOWNLOAD_PROGRESS_UPDATE_TYPE_APPEND,
        &v1,
        &[1, 2, 3],
        true,
    );
    expect_empty(&fc);

    // Returns forget if puller no longer exists, as well as updates if it has been updated.
    set_available(&state1, &[1, 2, 3, 4, 5]);
    set_available_updated(&state1, tick());
    set_available(&state2, &[1, 2, 3, 4, 5]);
    set_available_updated(&state2, tick());

    registry_delete(&p, "folder", "3");
    registry_delete(&p, "folder2", "4");

    send_msgs(&p);

    expect(
        &fc,
        -1,
        &state1,
        FILE_DOWNLOAD_PROGRESS_UPDATE_TYPE_APPEND,
        &v1,
        &[4, 5],
        false,
    );
    expect(
        &fc,
        -1,
        &state3,
        FILE_DOWNLOAD_PROGRESS_UPDATE_TYPE_FORGET,
        &v1,
        &[],
        true,
    );
    expect(
        &fc,
        -1,
        &state2,
        FILE_DOWNLOAD_PROGRESS_UPDATE_TYPE_APPEND,
        &v1,
        &[4, 5],
        false,
    );
    expect(
        &fc,
        -1,
        &state4,
        FILE_DOWNLOAD_PROGRESS_UPDATE_TYPE_FORGET,
        &v1,
        &[],
        true,
    );
    expect_empty(&fc);

    // Deletions are sent only once (actual bug I found writing the tests)
    send_msgs(&p);
    send_msgs(&p);
    expect_empty(&fc);

    // Not sent for "inactive" (symlinks, dirs, or wrong folder) pullers
    // Directory
    let state5 = Arc::new(puller_state(
        "folder",
        FileInfo {
            r#type: FILE_INFO_TYPE_DIRECTORY,
            ..file("state5", &v1, &blocks)
        },
        vec![1, 2, 3],
        go::time::now(),
        Time::default(),
    ));
    // Symlink
    let state6 = Arc::new(puller_state(
        "folder",
        FileInfo {
            r#type: FILE_INFO_TYPE_SYMLINK,
            ..file("state6", &v1, &[])
        },
        vec![1, 2, 3],
        go::time::now(),
        Time::default(),
    ));
    // Some other directory
    let state7 = Arc::new(puller_state(
        "folderXXX",
        file("state7", &v1, &blocks),
        vec![1, 2, 3],
        go::time::now(),
        Time::default(),
    ));
    // Less than 10 blocks
    let state8 = Arc::new(puller_state(
        "folder",
        file("state8", &v1, &blocks[..3]),
        vec![1, 2, 3],
        go::time::now(),
        Time::default(),
    ));
    registry_insert(&p, "folder", "5", &state5);
    registry_insert(&p, "folder", "6", &state6);
    registry_insert(&p, "folderXXX", "7", &state7);
    registry_insert(&p, "folder", "8", &state8);

    send_msgs(&p);

    expect_empty(&fc);

    // Device is no longer subscribed to a particular folder
    registry_delete(&p, "folder", "1"); // Clean up first
    registry_delete(&p, "folder2", "2"); // Clean up first

    send_msgs(&p);
    expect(
        &fc,
        -1,
        &state1,
        FILE_DOWNLOAD_PROGRESS_UPDATE_TYPE_FORGET,
        &v1,
        &[],
        true,
    );
    expect(
        &fc,
        -1,
        &state2,
        FILE_DOWNLOAD_PROGRESS_UPDATE_TYPE_FORGET,
        &v1,
        &[],
        true,
    );

    expect_empty(&fc);

    registry_insert(&p, "folder", "1", &state1);
    registry_insert(&p, "folder2", "2", &state2);
    registry_insert(&p, "folder", "3", &state3);
    registry_insert(&p, "folder2", "4", &state4);

    send_msgs(&p);

    expect(
        &fc,
        -1,
        &state1,
        FILE_DOWNLOAD_PROGRESS_UPDATE_TYPE_APPEND,
        &v1,
        &[1, 2, 3, 4, 5],
        false,
    );
    expect(
        &fc,
        -1,
        &state3,
        FILE_DOWNLOAD_PROGRESS_UPDATE_TYPE_APPEND,
        &v1,
        &[1, 2, 3],
        true,
    );
    expect(
        &fc,
        -1,
        &state2,
        FILE_DOWNLOAD_PROGRESS_UPDATE_TYPE_APPEND,
        &v1,
        &[1, 2, 3, 4, 5],
        false,
    );
    expect(
        &fc,
        -1,
        &state4,
        FILE_DOWNLOAD_PROGRESS_UPDATE_TYPE_APPEND,
        &v1,
        &[1, 2, 3],
        true,
    );
    expect_empty(&fc);

    p.temporary_index_unsubscribe(&conn);
    p.temporary_index_subscribe(&conn, vec!["folder".to_string()]);

    send_msgs(&p);

    // See progressemitter.go for explanation why this is commented out.
    // Search for state.cleanup
    // expect(-1, state2, protocol.FileDownloadProgressUpdateTypeForget, v1, nil, false)
    // expect(-1, state4, protocol.FileDownloadProgressUpdateTypeForget, v1, nil, true)

    expect_empty(&fc);

    // Cleanup when device no longer exists
    p.temporary_index_unsubscribe(&conn);

    send_msgs(&p);
    let ok = p
        .mut_
        .lock()
        .sent_download_states
        .contains_key(&protocol::Connection::device_id(&*fc));
    assert!(!ok, "Should not be there");
}

fn send_msgs(p: &ProgressEmitter) {
    let updates = {
        let mut st = p.mut_.lock();
        p.compute_progress_updates(&mut st)
    };
    let ctx = go::context::background();
    for update in &updates {
        update.send(&ctx);
    }
}
