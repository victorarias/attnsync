// Conversion of lib/model/requests_test.go.
//
// TestRequestSymlinkWindows only runs on Windows (it skips elsewhere) and is
// not converted. Go's t.Skip("flaky") tests are #[ignore = "flaky"].
// Go's t.Error from goroutines (the fake connection's callbacks) goes to a
// TErrors collector that fails the test when it ends.

use std::collections::{HashMap, HashSet};
use std::io::Read;
use std::sync::Arc;
use std::time::Duration;

use go::chan::{after, bounded, select};
use go::context::Context;
use go::errors::Error;
use go::sync::Done;
use parking_lot::Mutex;
use protocol::{
    Connection, FILE_INFO_TYPE_DIRECTORY, FILE_INFO_TYPE_FILE, FILE_INFO_TYPE_SYMLINK, FileInfo,
    LOCAL_DEVICE_ID, Model as _, Vector,
};

use crate::Model as _;
use crate::fakeconns_test::{add_fake_conn, new_fake_connection};
use crate::testos_test::{must, must_v};
use crate::testutils_test::{
    DEFAULTS, DEVICE1, DEVICE1_CONN, DEVICE2, MY_ID, T, TestModel, basic_cluster_config,
    cleanup_model, cleanup_model_and_remove_dir, folder_ignores_always_reload, local_index_update,
    new_config_wrapper, new_default_cfg_wrapper, new_device_configuration, new_test_model,
    pause_folder, set_folder, setup_model, setup_model_with_connection, write_file,
};
use crate::{ModelImpl, SendReceiveFolder, prepare_file_info_for_index, write_encryption_token};

/// Go's `t.Error` as called from goroutines: the messages are kept and fail
/// the test when `check` runs at its end (a panic on another thread would
/// not fail it).
#[derive(Clone, Default)]
pub(crate) struct TErrors(Arc<Mutex<Vec<String>>>);

impl TErrors {
    pub(crate) fn error(&self, msg: impl Into<String>) {
        self.0.lock().push(msg.into());
    }

    /// Fails the test with every recorded error; skipped while the test is
    /// already panicking.
    pub(crate) fn check(&self) {
        if std::thread::panicking() {
            return;
        }
        let errs = self.0.lock().clone();
        if !errs.is_empty() {
            panic!("{}", errs.join("\n"));
        }
    }
}

fn as_conn<C: Connection + 'static>(c: &Arc<C>) -> Arc<dyn Connection> {
    c.clone()
}

/// Go's `r.(*sendReceiveFolder)` on a folder runner.
pub(crate) fn runner_as<F: Send + Sync + 'static>(r: Arc<dyn crate::Service>) -> Arc<F> {
    let r: Arc<dyn std::any::Any + Send + Sync> = r;
    r.downcast::<F>()
        .expect("folder runner of the expected type")
}

#[test]
fn test_request_simple() {
    // Verify that the model performs a request and creates a file based on
    // an incoming index update.

    let t = T::new();
    let errs = TErrors::default();
    go::defer!(errs.check());
    let (m, fc, fcfg) = setup_model_with_connection(&t);
    let tfs = fcfg.filesystem(&[]);
    go::defer!(cleanup_model_and_remove_dir(&m, &tfs.uri()));

    // We listen for incoming index updates and trigger when we see one for
    // the expected test file.
    let done = Arc::new(Done::new());
    {
        let done = done.clone();
        let errs = errs.clone();
        fc.set_index_fn(move |_: &Context, _folder: &str, fs: &[FileInfo]| {
            if done.is_closed() {
                errs.error("More than one index update sent");
            }
            for f in fs {
                if f.name == "testfile" {
                    done.close();
                    return Ok(());
                }
            }
            Ok(())
        });
    }

    // Send an update for the test file, wait for it to sync and be reported back.
    let contents = b"test file contents\n";
    fc.add_file("testfile", 0o644, FILE_INFO_TYPE_FILE, contents);
    fc.add_file("testfile", 0o644, FILE_INFO_TYPE_FILE, contents);
    fc.send_index_update();
    select! {
        recv(done.chan()) -> _ => {}
        recv(after(Duration::from_secs(10))) -> _ => panic!("timed out"),
    }

    // Verify the contents
    if let Err(err) = equal_contents(&tfs, "testfile", contents) {
        errs.error(format!("File did not sync correctly: {}", err));
    }
}

#[test]
fn test_symlink_traversal_read() {
    // Verify that a symlink can not be traversed for reading.

    if build::IS_WINDOWS {
        // no symlink support on CI
        return;
    }

    let t = T::new();
    let errs = TErrors::default();
    go::defer!(errs.check());
    let (m, fc, fcfg) = setup_model_with_connection(&t);
    go::defer!(cleanup_model_and_remove_dir(
        &m,
        &fcfg.filesystem(&[]).uri()
    ));

    // We listen for incoming index updates and trigger when we see one for
    // the expected test file.
    let done = Arc::new(Done::new());
    {
        let done = done.clone();
        let errs = errs.clone();
        fc.set_index_fn(move |_: &Context, _folder: &str, fs: &[FileInfo]| {
            if done.is_closed() {
                errs.error("More than one index update sent");
            }
            for f in fs {
                if f.name == "symlink" {
                    done.close();
                    return Ok(());
                }
            }
            Ok(())
        });
    }

    // Send an update for the symlink, wait for it to sync and be reported back.
    let contents = b"..";
    fc.add_file("symlink", 0o644, FILE_INFO_TYPE_SYMLINK, contents);
    fc.send_index_update();
    done.wait();

    // Request a file by traversing the symlink
    let res = m.request(
        &as_conn(&DEVICE1_CONN),
        protocol::Request {
            folder: "default".to_string(),
            name: "symlink/requests_test.go".to_string(),
            size: 10,
            ..Default::default()
        },
    );
    if res.is_ok() {
        errs.error("Managed to traverse symlink");
    }
}

#[test]
fn test_symlink_traversal_write() {
    // Verify that a symlink can not be traversed for writing.

    if build::IS_WINDOWS {
        // no symlink support on CI
        return;
    }

    let t = T::new();
    let (m, fc, fcfg) = setup_model_with_connection(&t);
    go::defer!(cleanup_model_and_remove_dir(
        &m,
        &fcfg.filesystem(&[]).uri()
    ));

    // We listen for incoming index updates and trigger when we see one for
    // the expected names.
    let (done_tx, done) = bounded::<()>(1);
    let (bad_req_tx, bad_req) = bounded::<String>(1);
    let (bad_idx_tx, bad_idx) = bounded::<String>(1);
    fc.set_index_fn(move |_: &Context, _folder: &str, fs: &[FileInfo]| {
        for f in fs {
            if f.name == "symlink" {
                let _ = done_tx.send(());
                return Ok(());
            }
            if f.name.starts_with("symlink") {
                let _ = bad_idx_tx.send(f.name.clone());
                return Ok(());
            }
        }
        Ok(())
    });
    let fcw = Arc::downgrade(&fc);
    fc.connection
        .request_calls(move |(_ctx, req): (Context, protocol::Request)| {
            if req.name != "symlink" && req.name.starts_with("symlink") {
                let _ = bad_req_tx.send(req.name.clone());
            }
            let fc = fcw.upgrade().expect("fake connection alive");
            let data = fc.mut_.lock().file_data.get(&req.name).cloned();
            Ok(data.unwrap_or_default())
        });

    // Send an update for the symlink, wait for it to sync and be reported back.
    let contents = b"..";
    fc.add_file("symlink", 0o644, FILE_INFO_TYPE_SYMLINK, contents);
    fc.send_index_update();
    let _ = done.recv();

    // Send an update for things behind the symlink, wait for requests for
    // blocks for any of them to come back, or index entries. Hopefully none
    // of that should happen.
    let contents = b"testdata testdata\n";
    fc.add_file("symlink/testfile", 0o644, FILE_INFO_TYPE_FILE, contents);
    fc.add_file("symlink/testdir", 0o644, FILE_INFO_TYPE_DIRECTORY, contents);
    fc.add_file("symlink/testsyml", 0o644, FILE_INFO_TYPE_SYMLINK, contents);
    fc.send_index_update();

    select! {
        recv(bad_req) -> name => panic!("Should not have requested the data for {:?}", name),
        recv(bad_idx) -> name => panic!("Should not have sent the index entry for {:?}", name),
        recv(after(Duration::from_secs(3))) -> _ => {
            // Unfortunately not much else to trigger on here. The puller sleep
            // interval is 1s so if we didn't get any requests within two
            // iterations we should be fine.
        }
    }
}

#[test]
fn test_request_create_tmp_symlink() {
    // Test that an update for a temporary file is invalidated

    let t = T::new();
    let errs = TErrors::default();
    go::defer!(errs.check());
    let (m, fc, fcfg) = setup_model_with_connection(&t);
    go::defer!(cleanup_model_and_remove_dir(
        &m,
        &fcfg.filesystem(&[]).uri()
    ));

    // We listen for incoming index updates and trigger when we see one for
    // the expected test file. (Go sends on, or closes, an unbuffered
    // channel; either releases the wait below.)
    let good_idx = Arc::new(Done::new());
    let name = fs::temp_name("testlink");
    {
        let good_idx = good_idx.clone();
        let errs = errs.clone();
        let name = name.clone();
        fc.set_index_fn(move |_: &Context, _folder: &str, fs: &[FileInfo]| {
            for f in fs {
                if f.name == name {
                    if !f.is_invalid() {
                        errs.error("Received index with non-invalid temporary file");
                    }
                    good_idx.close();
                    return Ok(());
                }
            }
            Ok(())
        });
    }

    // Send an update for the test file, wait for it to sync and be reported back.
    fc.add_file(&name, 0o644, FILE_INFO_TYPE_SYMLINK, b"..");
    fc.send_index_update();

    select! {
        recv(good_idx.chan()) -> _ => {}
        recv(after(Duration::from_secs(3))) -> _ => panic!("Timed out without index entry being sent"),
    }
}

#[test]
#[ignore = "flaky"]
fn test_pull_invalid_ignored_so() {
    pull_invalid_ignored(config::FOLDER_TYPE_SEND_ONLY);
}

#[test]
#[ignore = "flaky"]
fn test_pull_invalid_ignored_sr() {
    pull_invalid_ignored(config::FOLDER_TYPE_SEND_RECEIVE);
}

// This test checks that (un-)ignored/invalid/deleted files are treated as expected.
fn pull_invalid_ignored(ft: config::FolderType) {
    let t = T::new();
    let errs = TErrors::default();
    go::defer!(errs.check());
    let (w, w_cancel) = new_config_wrapper(DEFAULTS.default_cfg_wrapper.raw_copy());
    go::defer!(w_cancel.cancel());
    let mut fcfg = w.folder_list()[0].clone();
    let fss = fcfg.filesystem(&[]);
    fcfg.r#type = ft;
    set_folder(&*w, fcfg.clone());
    let m = setup_model(&t, w.clone());
    go::defer!(cleanup_model_and_remove_dir(&m, &fss.uri()));

    folder_ignores_always_reload(&t, &m, &fcfg);

    let fc = add_fake_conn(&m, *DEVICE1, &fcfg.id);
    fc.mut_.lock().folder = "default".to_string();

    if let Err(err) = m.set_ignores("default", &["*ignored*".to_string()]) {
        panic!("{}", err);
    }

    let contents = b"test file contents\n";
    let other_contents = b"other test file contents\n";

    let inv_ign = "invalid:ignored";
    let inv_del = "invalid:deleted";
    let ign = "ignoredNonExisting";
    let ign_existing = "ignoredExisting";

    fc.add_file(inv_ign, 0o644, FILE_INFO_TYPE_FILE, contents);
    fc.add_file(inv_del, 0o644, FILE_INFO_TYPE_FILE, contents);
    fc.delete_file(inv_del);
    fc.add_file(ign, 0o644, FILE_INFO_TYPE_FILE, contents);
    fc.add_file(ign_existing, 0o644, FILE_INFO_TYPE_FILE, contents);
    write_file(&fss, ign_existing, other_contents);

    let done = Arc::new(Done::new());
    {
        let done = done.clone();
        let errs = errs.clone();
        fc.set_index_fn(move |_: &Context, _folder: &str, fs: &[FileInfo]| {
            let mut expected: HashSet<&str> = [inv_ign, ign, ign_existing].into_iter().collect();
            for f in fs {
                if !expected.contains(f.name.as_str()) {
                    errs.error(format!("Unexpected file {} was added to index", f.name));
                }
                if !f.is_invalid() {
                    errs.error(format!("File {} wasn't marked as invalid", f.name));
                }
                expected.remove(f.name.as_str());
            }
            for name in expected {
                errs.error(format!("File {} wasn't added to index", name));
            }
            done.close();
            Ok(())
        });
    }

    let sub = m.ev_logger.subscribe(events::FOLDER_ERRORS);
    go::defer!(sub.unsubscribe());

    fc.send_index_update();

    select! {
        recv(sub.c()) -> ev => panic!("Errors while scanning/pulling: {:?}", ev),
        recv(after(Duration::from_secs(5))) -> _ => panic!("timed out before index was received"),
        recv(done.chan()) -> _ => {}
    }

    let done = Arc::new(Done::new());
    let expected: Arc<Mutex<HashSet<String>>> = Arc::new(Mutex::new(
        [ign.to_string(), ign_existing.to_string()]
            .into_iter()
            .collect(),
    ));
    // The indexes will normally arrive in one update, but it is possible
    // that they arrive in separate ones.
    {
        let done = done.clone();
        let errs = errs.clone();
        let expected = expected.clone();
        fc.set_index_fn(move |_: &Context, _folder: &str, fs: &[FileInfo]| {
            let mut expected = expected.lock();
            for f in fs {
                if !expected.contains(&f.name) {
                    errs.error(format!("Unexpected file {} was updated in index", f.name));
                    continue;
                }
                if f.is_invalid() {
                    errs.error(format!("File {} is still marked as invalid", f.name));
                }
                if f.name == ign {
                    // The unignored deleted file should have an
                    // empty version, to make it not override
                    // existing global files.
                    if !f.deleted {
                        errs.error(format!("File {} was not marked as deleted", f.name));
                    }
                    if !f.version.counters.is_empty() {
                        errs.error(format!(
                            "File {} has version {:?}, expected empty",
                            f.name, f.version
                        ));
                    }
                } else {
                    // The unignored existing file should have a
                    // version with only a local counter, to make
                    // it conflict changed global files.
                    if f.deleted {
                        errs.error(format!("File {} is marked as deleted", f.name));
                    }
                    if f.version.counters.len() != 1 || f.version.counter(MY_ID.short()) == 0 {
                        errs.error(format!(
                            "File {} has version {:?}, expected one entry for ourselves",
                            f.name, f.version
                        ));
                    }
                }
                expected.remove(&f.name);
            }
            if expected.is_empty() {
                done.close();
            }
            Ok(())
        });
    }
    // Make sure pulling doesn't interfere, as index updates are racy and
    // thus we cannot distinguish between scan and pull results.
    fc.connection
        .request_calls(|_: (Context, protocol::Request)| Ok(Vec::new()));

    if let Err(err) = m.set_ignores("default", &["*:ignored*".to_string()]) {
        panic!("{}", err);
    }

    select! {
        recv(after(Duration::from_secs(5))) -> _ => {
            let expected = expected.lock();
            panic!(
                "timed out before receiving index updates for all existing files, missing {:?}",
                *expected
            );
        }
        recv(done.chan()) -> _ => {}
    }
}

#[test]
fn test_issue4841() {
    let t = T::new();
    let (m, fc, fcfg) = setup_model_with_connection(&t);
    go::defer!(cleanup_model_and_remove_dir(
        &m,
        &fcfg.filesystem(&[]).uri()
    ));

    let (received_tx, received) = bounded::<Vec<FileInfo>>(0);
    fc.set_index_fn(move |_: &Context, _: &str, fs: &[FileInfo]| {
        let _ = received_tx.send(fs.to_vec());
        Ok(())
    });
    let check_received = |fs: Vec<FileInfo>| -> FileInfo {
        if fs.len() != 1 {
            panic!("Sent index with {} files, should be 1", fs.len());
        }
        if fs[0].name != "foo" {
            panic!(r#"Sent index with file {}, should be "foo""#, fs[0].name);
        }
        fs.into_iter().next().expect("one file")
    };

    // Setup file from remote that was ignored locally
    let runner = m
        .folder_runners
        .get(&DEFAULTS.default_folder_config.id)
        .expect("default folder runner");
    let folder = runner_as::<SendReceiveFolder>(runner);
    let _ = folder.folder.update_locals(&[FileInfo {
        name: "foo".to_string(),
        r#type: FILE_INFO_TYPE_FILE,
        local_flags: protocol::FLAG_LOCAL_IGNORED,
        version: Vector::default().update(DEVICE1.short()),
        ..Default::default()
    }]);

    check_received(received.recv().expect("index received"));

    // Scan without ignore patterns with "foo" not existing locally
    if let Err(err) = m.scan_folder("default") {
        panic!("Failed scanning: {}", err);
    }

    select! {
        recv(after(Duration::from_secs(10))) -> _ => panic!("timed out"),
        recv(received) -> r => {
            let f = check_received(r.expect("index received"));
            if !f.version.equal(&Vector::default()) {
                panic!("Got Version == {:?}, expected empty version", f.version);
            }
        }
    }
}

#[test]
fn test_rescan_if_have_invalid_content() {
    let t = T::new();
    let (m, fc, fcfg) = setup_model_with_connection(&t);
    let tfs = fcfg.filesystem(&[]);
    go::defer!(cleanup_model_and_remove_dir(&m, &tfs.uri()));

    let payload = b"hello";

    write_file(&tfs, "foo", payload);

    let (received_tx, received) = bounded::<Vec<FileInfo>>(0);
    fc.set_index_fn(move |_: &Context, _: &str, fs: &[FileInfo]| {
        let _ = received_tx.send(fs.to_vec());
        Ok(())
    });
    let check_received = |fs: Vec<FileInfo>| -> FileInfo {
        if fs.len() != 1 {
            panic!("Sent index with {} files, should be 1", fs.len());
        }
        if fs[0].name != "foo" {
            panic!(r#"Sent index with file {}, should be "foo""#, fs[0].name);
        }
        fs.into_iter().next().expect("one file")
    };

    // Scan without ignore patterns with "foo" not existing locally
    if let Err(err) = m.scan_folder("default") {
        panic!("Failed scanning: {}", err);
    }

    let f = check_received(received.recv().expect("index received"));

    let res = match m.request(
        &as_conn(&DEVICE1_CONN),
        protocol::Request {
            folder: "default".to_string(),
            name: "foo".to_string(),
            size: payload.len() as i64,
            hash: f.blocks[0].hash.clone(),
            ..Default::default()
        },
    ) {
        Ok(res) => res,
        Err(err) => panic!("{}", err),
    };
    let buf = res.data();
    assert_eq!(
        buf,
        payload,
        "{} != {}",
        String::from_utf8_lossy(buf),
        String::from_utf8_lossy(payload)
    );

    let payload = b"bye";

    write_file(&tfs, "foo", payload);

    let res = m.request(
        &as_conn(&DEVICE1_CONN),
        protocol::Request {
            folder: "default".to_string(),
            name: "foo".to_string(),
            size: payload.len() as i64,
            hash: f.blocks[0].hash.clone(),
            ..Default::default()
        },
    );
    if res.is_ok() {
        panic!("expected failure");
    }

    select! {
        recv(received) -> fs => { check_received(fs.expect("index received")); }
        recv(after(Duration::from_secs(1))) -> _ => panic!("timed out"),
    }
}

#[test]
#[ignore = "flaky"]
fn test_parent_deletion() {
    let t = T::new();
    let (m, fc, fcfg) = setup_model_with_connection(&t);
    let test_fs = fcfg.filesystem(&[]);
    go::defer!(cleanup_model_and_remove_dir(&m, &test_fs.uri()));

    let parent = "foo";
    let child = go::filepath::join(&[parent, "bar"]);

    let (received_tx, received) = bounded::<Vec<FileInfo>>(0);
    fc.add_file(parent, 0o777, FILE_INFO_TYPE_DIRECTORY, &[]);
    fc.add_file(&child, 0o777, FILE_INFO_TYPE_DIRECTORY, &[]);
    fc.set_index_fn(move |_: &Context, _folder: &str, fs: &[FileInfo]| {
        let _ = received_tx.send(fs.to_vec());
        Ok(())
    });
    fc.send_index_update();

    // Get back index from initial setup
    select! {
        recv(received) -> fs => {
            let fs = fs.expect("index received");
            if fs.len() != 2 {
                panic!("Sent index with {} files, should be 2", fs.len());
            }
        }
        recv(after(Duration::from_secs(1))) -> _ => panic!("timed out"),
    }

    // Delete parent dir
    must(test_fs.remove_all(parent));

    // Scan only the child dir (not the parent)
    if let Err(err) = m.scan_folder_subdirs("default", std::slice::from_ref(&child)) {
        panic!("Failed scanning: {}", err);
    }

    select! {
        recv(received) -> fs => {
            let fs = fs.expect("index received");
            if fs.len() != 1 {
                panic!("Sent index with {} files, should be 1", fs.len());
            }
            if fs[0].name != child {
                panic!(r#"Sent index with file "{}", should be "{}""#, fs[0].name, child);
            }
        }
        recv(after(Duration::from_secs(1))) -> _ => panic!("timed out"),
    }

    // Recreate the child dir on the remote
    fc.update_file(&child, 0o777, FILE_INFO_TYPE_DIRECTORY, &[]);
    fc.send_index_update();

    // Wait for the child dir to be recreated and sent to the remote
    select! {
        recv(received) -> fs => {
            let fs = fs.expect("index received");
            crate::debug::L.debugln(&[&"sent:", &format!("{:?}", fs)]);
            let mut found = false;
            for f in &fs {
                if f.name == child {
                    if f.deleted {
                        panic!(r#"File "{}" is still deleted"#, child);
                    }
                    found = true;
                }
            }
            if !found {
                panic!(r#"File "{}" is missing in index"#, child);
            }
        }
        recv(after(Duration::from_secs(5))) -> _ => panic!("timed out"),
    }
}

pub(crate) fn equal_contents(
    fs: &Arc<dyn fs::Filesystem>,
    path: &str,
    contents: &[u8],
) -> Result<(), Error> {
    let fd = fs.open(path)?;
    go::defer!(let _ = fd.close());
    let mut bs = Vec::new();
    let mut r: &dyn fs::File = &*fd;
    r.read_to_end(&mut bs).map_err(Error::from)?;
    if bs != contents {
        return Err(go::errors::new("incorrect data"));
    }
    Ok(())
}

#[test]
#[ignore = "flaky"]
fn test_request_remote_rename_changed() {
    let t = T::new();
    let errs = TErrors::default();
    go::defer!(errs.check());
    let (m, fc, fcfg) = setup_model_with_connection(&t);
    let tfs = fcfg.filesystem(&[]);
    go::defer!(cleanup_model(&m));

    let (received_tx, received) = bounded::<Vec<FileInfo>>(0);
    let received_closed = Arc::new(Done::new());
    {
        let errs = errs.clone();
        let received_closed = received_closed.clone();
        fc.set_index_fn(move |_: &Context, _folder: &str, fs: &[FileInfo]| {
            if received_closed.is_closed() {
                errs.error("More than one index update sent");
                return Ok(());
            }
            let _ = received_tx.send(fs.to_vec());
            Ok(())
        });
    }

    // setup
    let a = "a";
    let b = "b";
    let data: HashMap<&str, &[u8]> = [(a, &b"aData"[..]), (b, &b"bData"[..])]
        .into_iter()
        .collect();
    for n in [a, b] {
        fc.add_file(n, 0o644, FILE_INFO_TYPE_FILE, data[n]);
    }
    fc.send_index_update();
    select! {
        recv(received) -> fs => {
            received_closed.close();
            let fs = fs.expect("index received");
            if fs.len() != 2 {
                panic!("Received index with {} indexes instead of 2", fs.len());
            }
        }
        recv(after(Duration::from_secs(10))) -> _ => panic!("timed out"),
    }

    for n in [a, b] {
        must(equal_contents(&tfs, n, data[n]));
    }

    let got = Arc::new(Mutex::new((false, false, false)));
    let done = Arc::new(Done::new());
    {
        let errs = errs.clone();
        let done = done.clone();
        let got = got.clone();
        let fc_id = fc.id;
        fc.set_index_fn(move |_: &Context, _folder: &str, fs: &[FileInfo]| {
            if done.is_closed() {
                errs.error("Received more index updates than expected");
                return Ok(());
            }
            let mut got = got.lock();
            let (got_a, got_b, got_confl) = &mut *got;
            for f in fs {
                if f.name == a {
                    if *got_a {
                        errs.error(format!("Got more than one index update for {}", f.name));
                    }
                    *got_a = true;
                } else if f.name == b {
                    if *got_b {
                        errs.error(format!("Got more than one index update for {}", f.name));
                    }
                    if f.version.counter(fc_id.short()) == 0 {
                        // This index entry might be superseded
                        // by the final one or sent before it separately.
                        continue;
                    }
                    *got_b = true;
                } else if f.name.starts_with("b.sync-conflict-") {
                    if *got_confl {
                        errs.error(format!(
                            "Got more than one index update for conflicts of {}",
                            f.name
                        ));
                    }
                    *got_confl = true;
                } else {
                    errs.error(format!("Got unexpected file in index update {}", f.name));
                }
            }
            if *got_a && *got_b && *got_confl {
                done.close();
            }
            Ok(())
        });
    }

    let fd = match tfs.open_file(b, fs::OPT_READ_WRITE, fs::FileMode(0o644)) {
        Ok(fd) => fd,
        Err(err) => panic!("{}", err),
    };
    let other_data = b"otherData";
    if let Err(err) = fd.write(other_data) {
        panic!("{}", err);
    }
    let _ = fd.close();

    // rename
    fc.delete_file(a);
    fc.update_file(b, 0o644, FILE_INFO_TYPE_FILE, data[a]);
    // Make sure the remote file for b is newer and thus stays global -> local conflict
    {
        let mut st = fc.mut_.lock();
        for f in st.files.iter_mut() {
            if f.name == b {
                f.modified_s += 100;
                break;
            }
        }
    }
    fc.send_index_update();
    select! {
        recv(done.chan()) -> _ => {}
        recv(after(Duration::from_secs(10))) -> _ => {
            errs.error("timed out without receiving all expected index updates");
        }
    }

    // Check outcome
    let _ = tfs.walk(".", &mut |path: &str, _info, _err| {
        if path == a {
            errs.error(r#"File "a" was not removed"#);
        } else if path == b {
            if equal_contents(&tfs, b, data[a]).is_err() {
                errs.error(r#"File "b" has unexpected content (renamed from a on remote)"#);
            }
        } else if path.starts_with(&format!("{}.sync-conflict-", b)) {
            if equal_contents(&tfs, path, other_data).is_err() {
                errs.error(r#"Sync conflict of "b" has unexpected content"#);
            }
        } else if path == "." || path.starts_with(".stfolder") {
        } else {
            errs.error(format!("Found unexpected file {}", path));
        }
        Ok(())
    });
}

#[test]
fn test_request_remote_rename_conflict() {
    let t = T::new();
    let errs = TErrors::default();
    go::defer!(errs.check());
    let (m, fc, fcfg) = setup_model_with_connection(&t);
    let tfs = fcfg.filesystem(&[]);
    go::defer!(cleanup_model(&m));

    let (recv_tx, recv) = bounded::<usize>(0);
    fc.set_index_fn(move |_: &Context, _folder: &str, fs: &[FileInfo]| {
        let _ = recv_tx.send(fs.len());
        Ok(())
    });

    // setup
    let a = "a";
    let b = "b";
    let data: HashMap<&str, &[u8]> = [(a, &b"aData"[..]), (b, &b"bData"[..])]
        .into_iter()
        .collect();
    for n in [a, b] {
        fc.add_file(n, 0o644, FILE_INFO_TYPE_FILE, data[n]);
    }
    fc.send_index_update();
    select! {
        recv(recv) -> i => {
            let i = i.expect("index received");
            if i != 2 {
                panic!("received {} items in index, expected 1", i);
            }
        }
        recv(after(Duration::from_secs(10))) -> _ => panic!("timed out"),
    }

    for n in [a, b] {
        must(equal_contents(&tfs, n, data[n]));
    }

    let fd = match tfs.open_file(b, fs::OPT_READ_WRITE, fs::FileMode(0o644)) {
        Ok(fd) => fd,
        Err(err) => panic!("{}", err),
    };
    let other_data = b"otherData";
    if let Err(err) = fd.write(other_data) {
        panic!("{}", err);
    }
    let _ = fd.close();
    m.scan_folders();
    select! {
        recv(recv) -> i => {
            let i = i.expect("index received");
            if i != 1 {
                panic!("received {} items in index, expected 1", i);
            }
        }
        recv(after(Duration::from_secs(10))) -> _ => panic!("timed out"),
    }

    // make sure the following rename is more recent (not concurrent)
    std::thread::sleep(Duration::from_secs(2));

    // rename
    fc.delete_file(a);
    fc.update_file(b, 0o644, FILE_INFO_TYPE_FILE, data[a]);
    fc.send_index_update();
    select! {
        recv(recv) -> _ => {}
        recv(after(Duration::from_secs(10))) -> _ => panic!("timed out"),
    }

    // Check outcome
    let mut found_b = false;
    let mut found_b_confl = false;
    let _ = tfs.walk(".", &mut |path: &str, _info, _err| {
        if path == a {
            errs.error(r#"File "a" was not removed"#);
        } else if path == b {
            found_b = true;
        } else if path.starts_with(b) && path.contains(".sync-conflict-") {
            found_b_confl = true;
        }
        Ok(())
    });
    if !found_b {
        errs.error(r#"File "b" was removed"#);
    }
    if !found_b_confl {
        errs.error(r#"No conflict file for "b" was created"#);
    }
}

#[test]
fn test_request_delete_changed() {
    let t = T::new();
    let errs = TErrors::default();
    go::defer!(errs.check());
    let (m, fc, fcfg) = setup_model_with_connection(&t);
    let tfs = fcfg.filesystem(&[]);
    go::defer!(cleanup_model_and_remove_dir(&m, &tfs.uri()));

    let done = Arc::new(Done::new());
    {
        let done = done.clone();
        let errs = errs.clone();
        fc.set_index_fn(move |_: &Context, _folder: &str, _fs: &[FileInfo]| {
            if done.is_closed() {
                errs.error("More than one index update sent");
            }
            done.close();
            Ok(())
        });
    }

    // setup
    let a = "a";
    let data = b"aData";
    fc.add_file(a, 0o644, FILE_INFO_TYPE_FILE, data);
    fc.send_index_update();
    select! {
        recv(done.chan()) -> _ => {}
        recv(after(Duration::from_secs(10))) -> _ => panic!("timed out"),
    }
    let done = Arc::new(Done::new());

    {
        let done = done.clone();
        let errs = errs.clone();
        fc.set_index_fn(move |_: &Context, _folder: &str, _fs: &[FileInfo]| {
            if done.is_closed() {
                errs.error("More than one index update sent");
            }
            done.close();
            Ok(())
        });
    }

    let fd = match tfs.open_file(a, fs::OPT_READ_WRITE, fs::FileMode(0o644)) {
        Ok(fd) => fd,
        Err(err) => panic!("{}", err),
    };
    let other_data = b"otherData";
    if let Err(err) = fd.write(other_data) {
        panic!("{}", err);
    }
    let _ = fd.close();

    // rename
    fc.delete_file(a);
    fc.send_index_update();
    select! {
        recv(done.chan()) -> _ => {}
        recv(after(Duration::from_secs(10))) -> _ => panic!("timed out"),
    }

    // Check outcome. The file may have been moved to a conflict copy.
    let mut remains = false;
    let files = match tfs.glob("a*") {
        Ok(files) => files,
        Err(err) => panic!("{}", err),
    };
    for file in &files {
        if file == "a" {
            remains = true;
            break;
        }
        if file.starts_with("a.sync-conflict-") {
            remains = true;
            break;
        }
    }
    if !remains {
        errs.error(r#"Modified file "a" was removed"#);
    }
}

#[test]
fn test_need_folder_files() {
    let t = T::new();
    let errs = TErrors::default();
    go::defer!(errs.check());
    let (m, fc, fcfg) = setup_model_with_connection(&t);
    go::defer!(cleanup_model(&m));

    let sub = m.ev_logger.subscribe(events::REMOTE_INDEX_UPDATED);
    go::defer!(sub.unsubscribe());

    let err_prevent_sync = go::errors::new("you aren't getting any of this");
    fc.connection
        .request_calls(move |_: (Context, protocol::Request)| Err(err_prevent_sync.clone()));

    let data = b"foo";
    let num = 20;
    for i in 0..num {
        fc.add_file(&i.to_string(), 0o644, FILE_INFO_TYPE_FILE, data);
    }
    fc.send_index_update();

    select! {
        recv(sub.c()) -> _ => {}
        recv(after(Duration::from_secs(5))) -> _ => panic!("Timed out before receiving index"),
    }

    let (progress, queued, rest) = must_v(m.need_folder_files(&fcfg.id, 1, 100));
    let got = progress.len() + queued.len() + rest.len();
    if got != num {
        errs.error(format!("Got {} needed items, expected {}", got, num));
    }

    let exp = 10;
    for page in 1..3 {
        let (progress, queued, rest) = must_v(m.need_folder_files(&fcfg.id, page, exp as i64));
        let got = progress.len() + queued.len() + rest.len();
        if got != exp {
            errs.error(format!(
                "Got {} needed items on page {}, expected {}",
                got, page, exp
            ));
        }
    }
}

// TestIgnoreDeleteUnignore checks that the deletion of an ignored file is not
// propagated upon un-ignoring.
// https://github.com/syncthing/syncthing/issues/6038
#[test]
fn test_ignore_delete_unignore() {
    let t = T::new();
    let errs = TErrors::default();
    go::defer!(errs.check());
    let (w, fcfg) = new_default_cfg_wrapper(&t);
    let m = setup_model(&t, w);
    let fss = fcfg.filesystem(&[]);
    go::defer!(cleanup_model(&m));

    folder_ignores_always_reload(&t, &m, &fcfg);
    m.scan_folders();

    let fc = add_fake_conn(&m, *DEVICE1, &fcfg.id);
    fc.mut_.lock().folder = "default".to_string();
    drop(fc.mut_.lock());

    let file = "foobar";
    let contents = b"test file contents\n";

    // Go's t.Fatal in the callback: recorded, and the callback returns.
    let basic_check = move |errs: &TErrors, fs: &[FileInfo]| -> bool {
        if fs.len() != 1 {
            errs.error(format!("expected a single index entry, got {}", fs.len()));
            return false;
        } else if fs[0].name != file {
            errs.error(format!(
                "expected a index entry for {}, got one for {}",
                file, fs[0].name
            ));
            return false;
        }
        true
    };

    let done = Arc::new(Done::new());
    {
        let done = done.clone();
        let errs = errs.clone();
        fc.set_index_fn(move |_: &Context, _folder: &str, fs: &[FileInfo]| {
            if !basic_check(&errs, fs) {
                return Ok(());
            }
            done.close();
            Ok(())
        });
    }

    write_file(&fss, file, contents);
    m.scan_folders();

    select! {
        recv(after(Duration::from_secs(5))) -> _ => panic!("timed out before index was received"),
        recv(done.chan()) -> _ => {}
    }

    let done = Arc::new(Done::new());
    {
        let done = done.clone();
        let errs = errs.clone();
        fc.set_index_fn(move |_: &Context, _folder: &str, fs: &[FileInfo]| {
            if !basic_check(&errs, fs) {
                return Ok(());
            }
            let f = &fs[0];
            if !f.is_invalid() {
                errs.error("Received non-invalid index update");
            }
            done.close();
            Ok(())
        });
    }

    if let Err(err) = m.set_ignores("default", &["foobar".to_string()]) {
        panic!("{}", err);
    }

    select! {
        recv(after(Duration::from_secs(5))) -> _ => panic!("timed out before receiving index update"),
        recv(done.chan()) -> _ => {}
    }

    let done = Arc::new(Done::new());
    {
        let done = done.clone();
        let errs = errs.clone();
        fc.set_index_fn(move |_: &Context, _folder: &str, fs: &[FileInfo]| {
            if !basic_check(&errs, fs) {
                return Ok(());
            }
            let f = &fs[0];
            if f.is_invalid() {
                errs.error("Received invalid index update");
            }
            if !f.version.equal(&Vector::default()) && f.deleted {
                errs.error("Received deleted index entry with non-empty version");
            }
            println!("{:?}", f);
            done.close();
            Ok(())
        });
    }

    if let Err(err) = fss.remove(file) {
        panic!("{}", err);
    }
    if let Err(err) = m.set_ignores("default", &[]) {
        panic!("{}", err);
    }

    select! {
        recv(after(Duration::from_secs(5))) -> _ => panic!("timed out before index was received"),
        recv(done.chan()) -> _ => {}
    }
}

// TestRequestLastFileProgress checks that the last pulled file (here only) is registered
// as in progress.
#[test]
fn test_request_last_file_progress() {
    let t = T::new();
    let errs = TErrors::default();
    go::defer!(errs.check());
    let (m, fc, fcfg) = setup_model_with_connection(&t);
    let tfs = fcfg.filesystem(&[]);
    go::defer!(cleanup_model_and_remove_dir(&m, &tfs.uri()));

    let done = Arc::new(Done::new());

    {
        let done = done.clone();
        let errs = errs.clone();
        let model = Arc::downgrade(&m.model);
        let fcw = Arc::downgrade(&fc);
        fc.connection
            .request_calls(move |(_ctx, req): (Context, protocol::Request)| {
                go::defer!(done.close());
                let model = model.upgrade().expect("model alive");
                match crate::Model::need_folder_files(&*model, &req.folder, 1, 10) {
                    Ok((progress, queued, rest)) => {
                        if queued.len() + rest.len() != 0 {
                            errs.error(r#"There should not be any queued or "rest" items"#);
                        }
                        if progress.len() != 1 {
                            errs.error("Expected exactly one item in progress.");
                        }
                    }
                    Err(err) => errs.error(err.to_string()),
                }
                let fc = fcw.upgrade().expect("fake connection alive");
                let data = fc.mut_.lock().file_data.get(&req.name).cloned();
                Ok(data.unwrap_or_default())
            });
    }

    let contents = b"test file contents\n";
    fc.add_file("testfile", 0o644, FILE_INFO_TYPE_FILE, contents);
    fc.send_index_update();

    select! {
        recv(done.chan()) -> _ => {}
        recv(after(Duration::from_secs(5))) -> _ => panic!("Timed out before file was requested"),
    }
}

#[test]
fn test_request_index_sender_pause() {
    let done = Arc::new(Done::new());
    go::defer!(done.close());

    let t = T::new();
    let errs = TErrors::default();
    go::defer!(errs.check());
    let (m, fc, fcfg) = setup_model_with_connection(&t);
    let tfs = fcfg.filesystem(&[]);
    go::defer!(cleanup_model_and_remove_dir(&m, &tfs.uri()));

    let (index_tx, index_chan) = bounded::<Vec<FileInfo>>(0);
    {
        let done = done.clone();
        fc.set_index_fn(move |ctx: &Context, _folder: &str, fs: &[FileInfo]| {
            select! {
                send(index_tx, fs.to_vec()) -> _ => {}
                recv(done.chan()) -> _ => {}
                recv(ctx.done()) -> _ => {}
            }
            Ok(())
        });
    }
    let conn = as_conn(&fc);

    let mut seq: i64 = 1;
    let mut files = vec![FileInfo {
        name: "foo".to_string(),
        size: 10,
        version: Vector::default().update(MY_ID.short()),
        sequence: seq,
        ..Default::default()
    }];

    // Both devices connected, none paused
    local_index_update(&m, &fcfg.id, files.clone());
    select! {
        recv(after(Duration::from_secs(5))) -> _ => panic!("timed out before receiving index"),
        recv(index_chan) -> _ => {}
    }

    // Remote paused

    let mut cc = basic_cluster_config(*DEVICE1, *MY_ID, &[&fcfg.id]);
    cc.folders[0].stop_reason = protocol::FOLDER_STOP_REASON_PAUSED;
    let _ = m.cluster_config(&conn, cc.clone());

    seq += 1;
    files[0].sequence = seq;
    files[0].version = files[0].version.clone().update(MY_ID.short());
    local_index_update(&m, &fcfg.id, files.clone());

    // I don't see what to hook into to ensure an index update is not sent.
    // (Go waits 50ms under -short; cargo test has no short mode.)
    let dur = Duration::from_secs(2);
    select! {
        recv(after(dur)) -> _ => {}
        recv(index_chan) -> _ => errs.error("Received index despite remote being paused"),
    }

    // Remote unpaused

    cc.folders[0].stop_reason = protocol::FOLDER_STOP_REASON_RUNNING;
    let _ = m.cluster_config(&conn, cc.clone());
    select! {
        recv(after(Duration::from_secs(5))) -> _ => panic!("timed out before receiving index"),
        recv(index_chan) -> _ => {}
    }

    // Local paused and resume

    pause_folder(&*m.cfg, &fcfg.id, true);
    pause_folder(&*m.cfg, &fcfg.id, false);

    seq += 1;
    files[0].sequence = seq;
    files[0].version = files[0].version.clone().update(MY_ID.short());
    local_index_update(&m, &fcfg.id, files.clone());
    select! {
        recv(after(Duration::from_secs(5))) -> _ => panic!("timed out before receiving index"),
        recv(index_chan) -> _ => {}
    }

    // Local and remote paused, then first resume remote, then local

    cc.folders[0].stop_reason = protocol::FOLDER_STOP_REASON_PAUSED;
    let _ = m.cluster_config(&conn, cc.clone());

    pause_folder(&*m.cfg, &fcfg.id, true);

    cc.folders[0].stop_reason = protocol::FOLDER_STOP_REASON_RUNNING;
    let _ = m.cluster_config(&conn, cc.clone());

    pause_folder(&*m.cfg, &fcfg.id, false);

    seq += 1;
    files[0].sequence = seq;
    files[0].version = files[0].version.clone().update(MY_ID.short());
    local_index_update(&m, &fcfg.id, files.clone());
    select! {
        recv(after(Duration::from_secs(5))) -> _ => panic!("timed out before receiving index"),
        recv(index_chan) -> _ => {}
    }

    // Folder removed on remote

    let cc = protocol::ClusterConfig::default();
    let _ = m.cluster_config(&conn, cc);

    seq += 1;
    files[0].sequence = seq;
    files[0].version = files[0].version.clone().update(MY_ID.short());
    local_index_update(&m, &fcfg.id, files.clone());

    select! {
        recv(after(dur)) -> _ => {}
        recv(index_chan) -> _ => errs.error("Received index despite remote not having the folder"),
    }
}

#[test]
fn test_request_index_sender_cluster_config_before_start() {
    let t = T::new();
    let (w, fcfg) = new_default_cfg_wrapper(&t);
    let tfs = fcfg.filesystem(&[]);
    let dir1 = "foo";
    let dir2 = "bar";

    // Initialise db with an entry and then stop everything again
    must(tfs.mkdir(dir1, fs::FileMode(0o777)));
    let m = new_test_model(&t, w, *MY_ID, Vec::new());
    go::defer!(cleanup_model_and_remove_dir(&m, &tfs.uri()));
    m.serve_background();
    m.scan_folders();
    m.cancel.lock().as_ref().expect("model was served").cancel();
    m.stopped.wait();

    // Add connection (sends incoming cluster config) before starting the new model
    let model: Arc<dyn std::any::Any + Send + Sync> = crate::new_model(
        m.cfg.clone(),
        m.id,
        m.sdb.clone(),
        m.protected_files.clone(),
        m.ev_logger.clone(),
        protocol::new_key_generator(),
        None,
    );
    let m = TestModel {
        model: model
            .downcast::<ModelImpl>()
            .expect("NewModel returns *model"),
        cancel: Mutex::new(None),
        ev_cancel: m.ev_cancel.clone(),
        stopped: Arc::new(Done::new()),
    };
    go::defer!(cleanup_model(&m));
    let fc = add_fake_conn(&m, *DEVICE1, &fcfg.id);
    let done = Arc::new(Done::new());
    go::defer!(done.close()); // Must be the last thing to be deferred, thus first to run.
    let (index_tx, index_chan) = bounded::<Vec<FileInfo>>(1);
    let (cc_tx, cc_chan) = bounded::<protocol::ClusterConfig>(1);
    {
        let done = done.clone();
        fc.set_index_fn(move |_: &Context, _folder: &str, fs: &[FileInfo]| {
            select! {
                send(index_tx, fs.to_vec()) -> _ => {}
                recv(done.chan()) -> _ => {}
            }
            Ok(())
        });
    }
    {
        let done = done.clone();
        fc.connection.cluster_config_calls(
            move |(cc, _): (protocol::ClusterConfig, HashMap<String, String>)| {
                select! {
                    send(cc_tx, cc) -> _ => {}
                    recv(done.chan()) -> _ => {}
                }
            },
        );
    }

    m.serve_background();

    let timeout = after(Duration::from_secs(5));

    // Check that cluster-config is resent after adding folders when starting model
    select! {
        recv(timeout) -> _ => panic!("timed out before receiving cluster-config"),
        recv(cc_chan) -> _ => {}
    }

    // Check that an index is sent for the newly added item
    must(tfs.mkdir(dir2, fs::FileMode(0o777)));
    m.scan_folders();
    select! {
        recv(timeout) -> _ => panic!("timed out before receiving index"),
        recv(index_chan) -> _ => {}
    }
}

#[test]
fn test_request_receive_encrypted() {
    // Go skips this under -short (scrypt is too slow); cargo test has no
    // short mode.

    let t = T::new();
    let errs = TErrors::default();
    go::defer!(errs.check());
    let (w, mut fcfg) = new_default_cfg_wrapper(&t);
    let tfs = fcfg.filesystem(&[]);
    fcfg.r#type = config::FOLDER_TYPE_RECEIVE_ENCRYPTED;
    set_folder(&*w, fcfg.clone());

    let enc_token = protocol::password_token(&protocol::new_key_generator(), &fcfg.id, "pw");
    must(write_encryption_token(&enc_token, &fcfg));

    let m = setup_model(&t, w);
    go::defer!(cleanup_model_and_remove_dir(&m, &tfs.uri()));

    let mut files = crate::model_test::gen_files(2);
    files[1].local_flags = protocol::FLAG_LOCAL_RECEIVE_ONLY;
    let _ = m.sdb.update(&fcfg.id, LOCAL_DEVICE_ID, &files, &[]);

    let (index_tx, index_chan) = bounded::<Vec<FileInfo>>(10);
    let done = Arc::new(Done::new());
    go::defer!(done.close());
    let fc = new_fake_connection(*DEVICE1, m.model.clone());
    fc.mut_.lock().folder = fcfg.id.clone();
    {
        let done = done.clone();
        fc.set_index_fn(move |_: &Context, _: &str, fs: &[FileInfo]| {
            select! {
                send(index_tx, fs.to_vec()) -> _ => {}
                recv(done.chan()) -> _ => {}
            }
            Ok(())
        });
    }
    let conn = as_conn(&fc);
    m.add_connection(conn.clone(), protocol::Hello::default());
    let _ = m.cluster_config(
        &conn,
        protocol::ClusterConfig {
            folders: vec![protocol::Folder {
                id: "default".to_string(),
                devices: vec![
                    protocol::Device {
                        id: *MY_ID,
                        encryption_password_token: enc_token.clone(),
                        ..Default::default()
                    },
                    protocol::Device {
                        id: *DEVICE1,
                        ..Default::default()
                    },
                ],
                ..Default::default()
            }],
            ..Default::default()
        },
    );

    select! {
        recv(index_chan) -> fs => {
            let fs = fs.expect("index received");
            if fs.len() != 1 {
                errs.error(format!("Expected index with one file, got {:?}", fs));
            }
            let got = &fs[0].name;
            if *got != files[0].name {
                errs.error(format!("Expected file {}, got {}", got, files[0].name));
            }
        }
        recv(after(Duration::from_secs(5))) -> _ => panic!("timed out before receiving index"),
    }

    // Detects deletion, as we never really created the file on disk
    // Shouldn't send anything because receive-encrypted
    must(m.scan_folder(&fcfg.id));
    // One real file to be sent
    let name = "foo";
    let mut data = vec![0u8; 2000];
    let _ = rand::read(&mut data);
    fc.add_file(name, 0o664, FILE_INFO_TYPE_FILE, &data);
    fc.send_index_update();

    select! {
        recv(index_chan) -> fs => {
            let fs = fs.expect("index received");
            if fs.len() != 1 {
                errs.error(format!("Expected index with one file, got {:?}", fs));
            }
            let got = &fs[0].name;
            if got != name {
                errs.error(format!("Expected file {}, got {}", got, files[0].name));
            }
        }
        recv(after(Duration::from_secs(5))) -> _ => panic!("timed out before receiving index"),
    }

    // Simulate request from device that is untrusted too, i.e. with non-empty, but garbage hash
    must_v(m.request(
        &conn,
        protocol::Request {
            folder: fcfg.id.clone(),
            name: name.to_string(),
            size: 1064,
            hash: b"garbage".to_vec(),
            ..Default::default()
        },
    ));

    let changed = must_v(m.local_changed_folder_files(&fcfg.id, 1, 10));
    if changed.len() != 1 {
        errs.error(format!(
            "Expected one locally changed file, got {}",
            changed.len()
        ));
    } else if changed[0].name != files[0].name {
        errs.error(format!(
            "Expected {}, got {}",
            files[0].name, changed[0].name
        ));
    }
}

#[test]
fn test_request_global_invalid_to_valid() {
    let done = Arc::new(Done::new());
    go::defer!(done.close());

    let t = T::new();
    let (m, fc, mut fcfg) = setup_model_with_connection(&t);
    fcfg.devices.push(config::FolderDeviceConfiguration {
        device_id: *DEVICE2,
        ..Default::default()
    });
    {
        let mut fcfg = fcfg.clone();
        let waiter = must_v(
            m.cfg
                .modify(Box::new(move |cfg: &mut config::Configuration| {
                    let dev = new_device_configuration(&cfg.defaults.device, *DEVICE2, "device2");
                    cfg.set_device(dev);
                    fcfg.devices.push(config::FolderDeviceConfiguration {
                        device_id: *DEVICE2,
                        ..Default::default()
                    });
                    cfg.set_folder(fcfg);
                })),
        );
        waiter.wait();
    }
    let conn = add_fake_conn(&m, *DEVICE2, &fcfg.id);
    let tfs = fcfg.filesystem(&[]);
    go::defer!(cleanup_model_and_remove_dir(&m, &tfs.uri()));

    let (index_tx, index_chan) = bounded::<Vec<FileInfo>>(1);
    {
        let done = done.clone();
        fc.set_index_fn(move |ctx: &Context, _folder: &str, fs: &[FileInfo]| {
            select! {
                send(index_tx, fs.to_vec()) -> _ => {}
                recv(done.chan()) -> _ => {}
                recv(ctx.done()) -> _ => {}
            }
            Ok(())
        });
    }

    let name = "foo";

    // Setup device with valid file, do not send index yet
    let contents = b"test file contents\n";
    fc.add_file(name, 0o644, FILE_INFO_TYPE_FILE, contents);

    // Third device ignoring the same file
    let mut file = fc.mut_.lock().files[0].clone();
    file.set_ignored();
    let _ = m.index_update(
        &as_conn(&conn),
        protocol::IndexUpdate {
            folder: fcfg.id.clone(),
            files: vec![prepare_file_info_for_index(file)],
            ..Default::default()
        },
    );

    // Wait for the ignored file to be received and possibly pulled
    let timeout = after(Duration::from_secs(10));
    let mut global_updated = false;
    loop {
        select! {
            recv(timeout) -> _ => panic!("timed out (globalUpdated == {})", global_updated),
            default => std::thread::sleep(Duration::from_millis(10)),
        }
        if !global_updated {
            match m.current_global_file(&fcfg.id, name) {
                Err(err) => panic!("{}", err),
                Ok(None) => continue,
                Ok(Some(_)) => {}
            }
            global_updated = true;
        }
        match m.need_size(&fcfg.id, LOCAL_DEVICE_ID) {
            Err(err) => panic!("{}", err),
            Ok(s) if s.files == 0 => break,
            Ok(_) => {}
        }
    }

    // Send the valid file
    fc.send_index_update();

    let mut got_invalid = false;
    loop {
        select! {
            recv(timeout) -> _ => panic!("timed out before receiving index"),
            recv(index_chan) -> fs => {
                let fs = fs.expect("index received");
                if fs.len() != 1 {
                    panic!("Expected one file in index, got {}", fs.len());
                }
                if !fs[0].is_invalid() {
                    return;
                }
                if got_invalid {
                    panic!("Received two invalid index updates");
                }
                println!("got index with invalid file");
                got_invalid = true;
            }
        }
    }
}
