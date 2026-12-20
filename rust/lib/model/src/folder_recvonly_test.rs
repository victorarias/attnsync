// Conversion of lib/model/folder_recvonly_test.go.

use std::sync::Arc;
use std::time::Duration;

use go::chan::{after, select};
use go::context::{CancelFunc, Context};
use protocol::{
    Counter, FILE_INFO_TYPE_DIRECTORY, FILE_INFO_TYPE_FILE, FileInfo, LOCAL_DEVICE_ID, Model as _,
    ShortID, Vector,
};

use crate::Model as _;
use crate::fakeconns_test::add_fake_conn;
use crate::requests_test::{TErrors, runner_as};
use crate::testos_test::{must, must_v};
use crate::testutils_test::{
    DEFAULTS, DEVICE1, MY_ID, T, TestModel, cleanup_model, new_config_wrapper, new_folder_config,
    new_test_model, replace, write_file_perm,
};
use crate::{Puller, ReceiveOnlyFolder, Service};

fn conn_of(c: &Arc<crate::fakeconns_test::FakeConnection>) -> Arc<dyn protocol::Connection> {
    c.clone()
}

/// Go's `f.Filesystem()` (promoted from the embedded FolderConfiguration).
fn ro_filesystem(f: &ReceiveOnlyFolder) -> Arc<dyn fs::Filesystem> {
    f.folder().folder_configuration.filesystem(&[])
}

fn ro_id(f: &ReceiveOnlyFolder) -> String {
    f.folder().folder_configuration.id.clone()
}

#[test]
fn test_recv_only_revert_deletes() {
    // Make sure that we delete extraneous files and directories when we hit
    // Revert.

    // Get us a model up and running

    let t = T::new();
    let (m, f, wcfg_cancel) = setup_ro_folder(&t);
    go::defer!(wcfg_cancel.cancel());
    let ffs = ro_filesystem(&f);
    go::defer!(cleanup_model(&m));
    let conn = conn_of(&add_fake_conn(&m, *DEVICE1, &ro_id(&f)));

    // Create some test data

    for dir in [".stfolder", "ignDir", "unknownDir"] {
        must(ffs.mkdir_all(dir, fs::FileMode(0o755)));
    }
    write_file_perm(&ffs, "ignDir/ignFile", b"hello\n", fs::FileMode(0o644));
    write_file_perm(
        &ffs,
        "unknownDir/unknownFile",
        b"hello\n",
        fs::FileMode(0o644),
    );
    must(f.folder().ignores.parse_memory(&["ignDir".to_string()]));

    let known_files = setup_known_files(&t, &ffs, b"hello\n");

    // Send and index update for the known stuff

    must(m.index(
        &conn,
        protocol::Index {
            folder: "ro".to_string(),
            files: known_files.clone(),
            ..Default::default()
        },
    ));
    if let Err(err) = f.folder().update_locals_from_scanning(&known_files) {
        panic!("{}", err);
    }

    let size = must_v(m.global_size("ro"));
    if size.files != 1 || size.directories != 1 {
        panic!("Global: expected 1 file and 1 directory: {:?}", size);
    }

    // Scan, should discover the other stuff in the folder

    must(m.scan_folder("ro"));

    // We should now have two files and two directories, with global state unchanged.

    let size = must_v(m.global_size("ro"));
    if size.files != 1 || size.directories != 1 {
        panic!("Global: expected 1 file and 1 directory: {:?}", size);
    }
    let size = must_v(m.local_size("ro", LOCAL_DEVICE_ID));
    if size.files != 2 || size.directories != 2 {
        panic!("Local: expected 2 files and 2 directories: {:?}", size);
    }
    let size = must_v(m.receive_only_size("ro"));
    if size.files + size.directories == 0 {
        panic!("ROChanged: expected something: {:?}", size);
    }

    // Revert should delete the unknown stuff

    m.revert("ro");

    let mut errs = Vec::new();
    // These should still exist
    for p in ["knownDir/knownFile", "ignDir/ignFile"] {
        if let Err(err) = ffs.stat(p) {
            errs.push(format!("Unexpected error: {}", err));
        }
    }

    // These should have been removed
    for p in ["unknownDir", "unknownDir/unknownFile"] {
        match ffs.stat(p) {
            Err(err) if fs::is_not_exist(&err) => {}
            _ => errs.push(format!("Unexpected existing thing: {}", p)),
        }
    }
    assert!(errs.is_empty(), "{}", errs.join("\n"));

    // We should now have one file and directory again.

    let size = must_v(m.global_size("ro"));
    if size.files != 1 || size.directories != 1 {
        panic!("Global: expected 1 files and 1 directories: {:?}", size);
    }
    let size = must_v(m.local_size("ro", LOCAL_DEVICE_ID));
    if size.files != 1 || size.directories != 1 {
        panic!("Local: expected 1 files and 1 directories: {:?}", size);
    }
}

#[test]
fn test_recv_only_revert_needs() {
    // Make sure that a new file gets picked up and considered latest, then
    // gets considered old when we hit Revert.

    // Get us a model up and running

    let t = T::new();
    let (m, f, wcfg_cancel) = setup_ro_folder(&t);
    go::defer!(wcfg_cancel.cancel());
    let ffs = ro_filesystem(&f);
    go::defer!(cleanup_model(&m));
    let conn = conn_of(&add_fake_conn(&m, *DEVICE1, &ro_id(&f)));

    // Create some test data

    must(ffs.mkdir_all(".stfolder", fs::FileMode(0o755)));
    let old_data = b"hello\n";
    let known_files = setup_known_files(&t, &ffs, old_data);

    // Send an index update for the known stuff. Update the local index
    // prior to getting index data from the remote device, so we avoid a
    // pull starting and causing race flakiness for the rest of the test.

    let _ = f.folder().update_locals_from_scanning(&known_files);
    must(m.index(
        &conn,
        protocol::Index {
            folder: "ro".to_string(),
            files: known_files.clone(),
            ..Default::default()
        },
    ));

    // Scan the folder.

    must(m.scan_folder("ro"));

    // Everything should be in sync.

    let size = must_v(m.global_size("ro"));
    if size.files != 1 || size.directories != 1 {
        panic!("Global: expected 1 file and 1 directory: {:?}", size);
    }
    let size = must_v(m.local_size("ro", LOCAL_DEVICE_ID));
    if size.files != 1 || size.directories != 1 {
        panic!("Local: expected 1 file and 1 directory: {:?}", size);
    }
    let size = must_v(m.need_size("ro", LOCAL_DEVICE_ID));
    if size.files + size.directories > 0 {
        panic!("Need: expected nothing: {:?}", size);
    }
    let size = must_v(m.receive_only_size("ro"));
    if size.files + size.directories > 0 {
        panic!("ROChanged: expected nothing: {:?}", size);
    }

    // Update the file.

    let new_data = b"totally different data\n";
    write_file_perm(&ffs, "knownDir/knownFile", new_data, fs::FileMode(0o644));

    // Rescan.

    must(m.scan_folder("ro"));

    // We now have a newer file than the rest of the cluster. Global state should reflect this.

    let size = must_v(m.global_size("ro"));
    if size.files != 1 || size.bytes != old_data.len() as i64 {
        panic!("Global: expected no change due to the new file: {:?}", size);
    }
    let size = must_v(m.local_size("ro", LOCAL_DEVICE_ID));
    if size.files != 1 || size.bytes != new_data.len() as i64 {
        panic!("Local: expected the new file to be reflected: {:?}", size);
    }
    let size = must_v(m.need_size("ro", LOCAL_DEVICE_ID));
    if size.files + size.directories > 0 {
        panic!("Need: expected nothing: {:?}", size);
    }
    let size = must_v(m.receive_only_size("ro"));
    if size.files + size.directories == 0 {
        panic!("ROChanged: expected something: {:?}", size);
    }

    // We hit the Revert button. The file that was new should become old.

    m.revert("ro");

    let size = must_v(m.global_size("ro"));
    if size.files != 1 || size.bytes != old_data.len() as i64 {
        panic!("Global: expected the global size to revert: {:?}", size);
    }
    let size = must_v(m.local_size("ro", LOCAL_DEVICE_ID));
    if size.files != 1 || size.bytes != new_data.len() as i64 {
        panic!("Local: expected the local size to remain: {:?}", size);
    }
    let size = must_v(m.need_size("ro", LOCAL_DEVICE_ID));
    if size.files != 1 || size.bytes != old_data.len() as i64 {
        panic!("Local: expected to need the old file data: {:?}", size);
    }
}

#[test]
fn test_recv_only_undo_changes() {
    // Get us a model up and running

    let t = T::new();
    let (m, f, wcfg_cancel) = setup_ro_folder(&t);
    go::defer!(wcfg_cancel.cancel());
    let ffs = ro_filesystem(&f);
    go::defer!(cleanup_model(&m));
    let conn = conn_of(&add_fake_conn(&m, *DEVICE1, &ro_id(&f)));

    // Create some test data

    must(ffs.mkdir_all(".stfolder", fs::FileMode(0o755)));
    let old_data = b"hello\n";
    let known_files = setup_known_files(&t, &ffs, old_data);

    // Send an index update for the known stuff

    must(m.index(
        &conn,
        protocol::Index {
            folder: "ro".to_string(),
            files: known_files.clone(),
            ..Default::default()
        },
    ));
    let _ = f.folder().update_locals_from_scanning(&known_files);

    // Scan the folder.

    must(m.scan_folder("ro"));

    // Everything should be in sync.

    assert_in_sync(&m);

    // Create a file and modify another

    let file = "foo";
    write_file_perm(&ffs, file, b"hello\n", fs::FileMode(0o644));
    write_file_perm(&ffs, "knownDir/knownFile", b"bye\n", fs::FileMode(0o644));

    must(m.scan_folder("ro"));

    let size = must_v(m.receive_only_size("ro"));
    if size.files != 2 {
        panic!("Receive only: expected 2 files: {:?}", size);
    }

    // Remove the file again and undo the modification

    must(ffs.remove(file));
    write_file_perm(&ffs, "knownDir/knownFile", old_data, fs::FileMode(0o644));
    must(ffs.chtimes(
        "knownDir/knownFile",
        known_files[1].mod_time(),
        known_files[1].mod_time(),
    ));

    must(m.scan_folder("ro"));

    let size = must_v(m.receive_only_size("ro"));
    if size.files + size.directories + size.deleted != 0 {
        panic!("Receive only: expected all zero: {:?}", size);
    }
}

#[test]
fn test_recv_only_deleted_remote_drop() {
    // Get us a model up and running

    let t = T::new();
    let (m, f, wcfg_cancel) = setup_ro_folder(&t);
    go::defer!(wcfg_cancel.cancel());
    let ffs = ro_filesystem(&f);
    go::defer!(cleanup_model(&m));
    let conn = conn_of(&add_fake_conn(&m, *DEVICE1, &ro_id(&f)));

    // Create some test data

    must(ffs.mkdir_all(".stfolder", fs::FileMode(0o755)));
    let old_data = b"hello\n";
    let known_files = setup_known_files(&t, &ffs, old_data);

    // Send an index update for the known stuff

    must(m.index(
        &conn,
        protocol::Index {
            folder: "ro".to_string(),
            files: known_files.clone(),
            ..Default::default()
        },
    ));
    let _ = f.folder().update_locals_from_scanning(&known_files);

    // Scan the folder.

    must(m.scan_folder("ro"));

    // Everything should be in sync.

    assert_in_sync(&m);

    // Delete our file

    must(ffs.remove(&known_files[1].name));

    must(m.scan_folder("ro"));

    let size = must_v(m.receive_only_size("ro"));
    if size.deleted != 1 {
        panic!("Receive only: expected 1 deleted: {:?}", size);
    }

    // Drop the remote

    let _ = f.folder().db.drop_all_files("ro", *DEVICE1);
    must(m.scan_folder("ro"));

    let size = must_v(m.receive_only_size("ro"));
    if size.deleted != 0 {
        panic!("Receive only: expected no deleted: {:?}", size);
    }
}

#[test]
fn test_recv_only_remote_undo_changes() {
    // Get us a model up and running

    let t = T::new();
    let (m, f, wcfg_cancel) = setup_ro_folder(&t);
    go::defer!(wcfg_cancel.cancel());
    let ffs = ro_filesystem(&f);
    go::defer!(cleanup_model(&m));
    let conn = conn_of(&add_fake_conn(&m, *DEVICE1, &ro_id(&f)));

    // Create some test data

    must(ffs.mkdir_all(".stfolder", fs::FileMode(0o755)));
    let old_data = b"hello\n";
    let known_files = setup_known_files(&t, &ffs, old_data);

    // Send an index update for the known stuff

    must(m.index(
        &conn,
        protocol::Index {
            folder: "ro".to_string(),
            files: known_files.clone(),
            ..Default::default()
        },
    ));
    let _ = f.folder().update_locals_from_scanning(&known_files);

    // Scan the folder.

    must(m.scan_folder("ro"));

    // Everything should be in sync.

    assert_in_sync(&m);

    // Create a file and modify another

    let file = "foo";
    let known_file = go::filepath::join(&["knownDir", "knownFile"]);
    write_file_perm(&ffs, file, b"hello\n", fs::FileMode(0o644));
    write_file_perm(&ffs, &known_file, b"bye\n", fs::FileMode(0o644));

    must(m.scan_folder("ro"));

    let size = must_v(m.receive_only_size("ro"));
    if size.files != 2 {
        panic!("Receive only: expected 2 files: {:?}", size);
    }

    // Do the same changes on the remote

    let mut files = Vec::with_capacity(2);
    {
        let (it, err_fn) = f.folder().db.all_local_files("ro", LOCAL_DEVICE_ID);
        let mut failed = None;
        itererr::zip(it, err_fn)(&mut |r| {
            let mut fi = match r {
                Ok(fi) => fi,
                Err(err) => {
                    failed = Some(err);
                    return false;
                }
            };
            if fi.name != file && fi.name != known_file {
                return true;
            }
            fi.local_flags = protocol::FlagLocal(0);
            fi.version = Vector::default().update(DEVICE1.short());
            files.push(fi);
            true
        });
        if let Some(err) = failed {
            panic!("{}", err);
        }
    }
    must(m.index_update(
        &conn,
        protocol::IndexUpdate {
            folder: "ro".to_string(),
            files,
            ..Default::default()
        },
    ));

    // Ensure the pull to resolve conflicts (content identical) happened
    let sr = f.send_receive_folder.clone();
    must(f.folder().do_in_sync(Box::new(move |ctx: &Context| {
        let _ = Puller::pull(&*sr, ctx);
        Ok(())
    })));

    let size = match m.receive_only_size("ro") {
        Ok(size) => size,
        Err(err) => panic!("{}", err),
    };
    if size.files + size.directories + size.deleted != 0 {
        panic!("Receive only: expected all zero: {:?}", size);
    }
}

#[test]
fn test_recv_only_revert_own_id() {
    // If the folder was receive-only in the past, the global item might have
    // only our id in the version vector and be valid. There was a bug based on
    // the incorrect assumption that this can never happen.

    // Get us a model up and running

    let t = T::new();
    let errs = TErrors::default();
    go::defer!(errs.check());
    let (m, f, wcfg_cancel) = setup_ro_folder(&t);
    go::defer!(wcfg_cancel.cancel());
    let ffs = ro_filesystem(&f);
    go::defer!(cleanup_model(&m));
    let conn = conn_of(&add_fake_conn(&m, *DEVICE1, &ro_id(&f)));

    // Create some test data

    must(ffs.mkdir_all(".stfolder", fs::FileMode(0o755)));
    let data = b"hello\n";
    let name = "foo";
    write_file_perm(&ffs, name, data, fs::FileMode(0o644));

    // Make sure the file is scanned and locally changed
    must(m.scan_folder("ro"));
    let mut fi = match m.test_current_folder_file(&ro_id(&f), name) {
        None => panic!("File missing"),
        Some(fi) => {
            if !fi.is_receive_only_changed() {
                panic!("File should be receiveonly changed");
            }
            fi
        }
    };
    fi.local_flags = protocol::FlagLocal(0);
    let v = fi.version.counters[0].value;
    fi.version.counters[0].value = go::time::unix(v as i64, 0)
        .add_nanos(-(Duration::from_secs(10).as_nanos() as i64))
        .unix() as u64;

    // Monitor the outcome
    let sub = f
        .folder()
        .state_tracker
        .ev_logger
        .subscribe(events::LOCAL_INDEX_UPDATED);
    go::defer!(sub.unsubscribe());
    let (ctx, cancel) = go::context::with_cancel(&t.context());
    go::defer!(cancel.cancel());
    {
        let ctx = ctx.clone();
        let cancel = cancel.clone();
        let m = m.clone();
        let f = f.clone();
        let fi = fi.clone();
        let sub = sub.clone();
        let errs = errs.clone();
        std::thread::Builder::new()
            .name("TestRecvOnlyRevertOwnID monitor".to_string())
            .spawn(move || {
                go::defer!(cancel.cancel());
                loop {
                    select! {
                        recv(ctx.done()) -> _ => return,
                        recv(sub.c()) -> _ => {
                            let file = m
                                .test_current_folder_file(&ro_id(&f), name)
                                .unwrap_or_default();
                            if file.deleted {
                                errs.error("local file was deleted");
                                return;
                            } else if file.is_equivalent(&fi, f.folder().mod_time_window) {
                                return; // That's what we are waiting for
                            }
                        }
                    }
                }
            })
            .expect("spawn monitor");
    }

    // Receive an index update with an older version, but valid and then revert
    must(m.index(
        &conn,
        protocol::Index {
            folder: ro_id(&f),
            files: vec![fi],
            ..Default::default()
        },
    ));
    Service::revert(&*f);

    select! {
        recv(ctx.done()) -> _ => {}
        recv(after(Duration::from_secs(10))) -> _ => panic!("timed out"),
    }
}

#[test]
fn test_recv_only_local_change_does_not_cause_conflict() {
    // Get us a model up and running

    let t = T::new();
    let (m, f, wcfg_cancel) = setup_ro_folder(&t);
    go::defer!(wcfg_cancel.cancel());
    let ffs = ro_filesystem(&f);
    go::defer!(cleanup_model(&m));
    let conn = conn_of(&add_fake_conn(&m, *DEVICE1, &ro_id(&f)));

    // Create some test data

    must(ffs.mkdir_all(".stfolder", fs::FileMode(0o755)));
    let old_data = b"hello\n";
    let known_files = setup_known_files(&t, &ffs, old_data);

    // Send an index update for the known stuff

    must(m.index(
        &conn,
        protocol::Index {
            folder: "ro".to_string(),
            files: known_files.clone(),
            ..Default::default()
        },
    ));
    let _ = f.folder().update_locals_from_scanning(&known_files);

    // Scan the folder.

    must(m.scan_folder("ro"));

    // Everything should be in sync.

    assert_in_sync(&m);

    // Modify the file

    write_file_perm(
        &ffs,
        "knownDir/knownFile",
        b"change1\n",
        fs::FileMode(0o644),
    );

    must(m.scan_folder("ro"));

    let size = must_v(m.receive_only_size("ro"));
    if size.files != 1 {
        panic!("Receive only: expected 1 file: {:?}", size);
    }

    // Perform another modification. This should not cause the file to be needed.
    // This is a regression test: Previously on scan the file version was changed to conflict with the global
    // version, thus being needed and creating a conflict copy on next pull.

    write_file_perm(
        &ffs,
        "knownDir/knownFile",
        b"change2\n",
        fs::FileMode(0o644),
    );

    must(m.scan_folder("ro"));

    let size = must_v(m.need_size("ro", LOCAL_DEVICE_ID));
    if size.files != 0 {
        panic!("Need: expected nothing: {:?}", size);
    }
}

/// The "Everything should be in sync." checks the Go tests repeat inline.
fn assert_in_sync(m: &TestModel) {
    let size = must_v(m.global_size("ro"));
    if size.files != 1 || size.directories != 1 {
        panic!("Global: expected 1 file and 1 directory: {:?}", size);
    }
    let size = must_v(m.local_size("ro", LOCAL_DEVICE_ID));
    if size.files != 1 || size.directories != 1 {
        panic!("Local: expected 1 file and 1 directory: {:?}", size);
    }
    let size = must_v(m.need_size("ro", LOCAL_DEVICE_ID));
    if size.files + size.directories > 0 {
        panic!("Need: expected nothing: {:?}", size);
    }
    let size = must_v(m.receive_only_size("ro"));
    if size.files + size.directories > 0 {
        panic!("ROChanged: expected nothing: {:?}", size);
    }
}

fn setup_known_files(t: &T, ffs: &Arc<dyn fs::Filesystem>, data: &[u8]) -> Vec<FileInfo> {
    must(ffs.mkdir_all("knownDir", fs::FileMode(0o755)));
    write_file_perm(ffs, "knownDir/knownFile", data, fs::FileMode(0o644));

    let t0 = go::time::now().add_nanos(-(Duration::from_secs(60).as_nanos() as i64));
    must(ffs.chtimes("knownDir/knownFile", t0, t0));

    let fi = match ffs.stat("knownDir/knownFile") {
        Ok(fi) => fi,
        Err(err) => panic!("{}", err),
    };
    let blocks = scanner::blocks(
        &t.context(),
        &mut std::io::Cursor::new(data),
        protocol::block_size(data.len() as i64),
        data.len() as i64,
        None,
    )
    .unwrap_or_default();
    vec![
        FileInfo {
            name: "knownDir".to_string(),
            r#type: FILE_INFO_TYPE_DIRECTORY,
            permissions: 0o755,
            version: Vector {
                counters: vec![Counter {
                    id: ShortID(42),
                    value: 42,
                }],
            },
            sequence: 42,
            ..Default::default()
        },
        FileInfo {
            name: "knownDir/knownFile".to_string(),
            r#type: FILE_INFO_TYPE_FILE,
            permissions: 0o644,
            size: fi.size(),
            modified_s: fi.mod_time().unix(),
            modified_ns: fi.mod_time().nanosecond() as i32,
            version: Vector {
                counters: vec![Counter {
                    id: ShortID(42),
                    value: 42,
                }],
            },
            sequence: 43,
            blocks,
            ..Default::default()
        },
    ]
}

fn setup_ro_folder(t: &T) -> (Arc<TestModel>, Arc<ReceiveOnlyFolder>, CancelFunc) {
    let (w, cancel) = new_config_wrapper(DEFAULTS.default_cfg.clone());
    let mut cfg = w.raw_copy();
    let mut fcfg = new_folder_config();
    fcfg.id = "ro".to_string();
    fcfg.label = "ro".to_string();
    fcfg.r#type = config::FOLDER_TYPE_RECEIVE_ONLY;
    cfg.folders = vec![fcfg];
    replace(&*w, cfg);

    let m = new_test_model(t, w, *MY_ID, Vec::new());
    m.serve_background();
    m.started.wait();
    must(m.scan_folder("ro"));

    let _st = m.mut_.read();
    let r = m
        .folder_runners
        .get(&"ro".to_string())
        .expect("ro folder runner");
    let f = runner_as::<ReceiveOnlyFolder>(r);

    (m.clone(), f, cancel)
}
