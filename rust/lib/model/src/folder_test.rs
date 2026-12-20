// Conversion of lib/model/folder_test.go.
//
// BenchmarkUnifySubs is not converted (benchmarks are not).

use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, AtomicU32};
use std::sync::{Arc, OnceLock, Weak};
use std::time::Duration;

use go::chan::{after, bounded, select};
use go::sync::Done;
use go::time::Timer;
use parking_lot::Mutex;
use protocol::{FileInfo, PlatformData, ShortID, Xattr, XattrData};

use crate::requests_test::runner_as;
use crate::testos_test::must_v;
use crate::testutils_test::{
    T, cleanup_model, new_default_cfg_wrapper, set_folder, setup_model, write_file,
};
use crate::{
    Folder, FolderErrors, FolderWatch, SendReceiveFolder, new_block_pull_reorderer, new_job_queue,
    new_state_tracker, unify_subs,
};

struct UnifySubsCase {
    in_: Vec<String>,    // input to unifySubs
    exists: Vec<String>, // paths that exist in the database
    out: Vec<String>,    // expected output
}

fn strs(v: &[&str]) -> Vec<String> {
    v.iter().map(|s| s.to_string()).collect()
}

fn unify_subs_cases() -> Vec<UnifySubsCase> {
    let mut cases = vec![
        UnifySubsCase {
            // 0. trailing slashes are cleaned, known paths are just passed on
            in_: strs(&["foo/", "bar//"]),
            exists: strs(&["foo", "bar"]),
            out: strs(&["bar", "foo"]), // the output is sorted
        },
        UnifySubsCase {
            // 1. "foo/bar" gets trimmed as it's covered by foo
            in_: strs(&["foo", "bar/", "foo/bar/"]),
            exists: strs(&["foo", "bar"]),
            out: strs(&["bar", "foo"]),
        },
        UnifySubsCase {
            // 2. "" gets simplified to the empty list; ie scan all
            in_: strs(&["foo", ""]),
            exists: strs(&["foo"]),
            out: Vec::new(),
        },
        UnifySubsCase {
            // 3. "foo/bar" is unknown, but it's kept
            // because its parent is known
            in_: strs(&["foo/bar"]),
            exists: strs(&["foo"]),
            out: strs(&["foo/bar"]),
        },
        UnifySubsCase {
            // 4. two independent known paths, both are kept
            // "usr/lib" is not a prefix of "usr/libexec"
            in_: strs(&["usr/lib", "usr/libexec"]),
            exists: strs(&["usr", "usr/lib", "usr/libexec"]),
            out: strs(&["usr/lib", "usr/libexec"]),
        },
        UnifySubsCase {
            // 5. "usr/lib" is a prefix of "usr/lib/exec"
            in_: strs(&["usr/lib", "usr/lib/exec"]),
            exists: strs(&["usr", "usr/lib", "usr/libexec"]),
            out: strs(&["usr/lib"]),
        },
        UnifySubsCase {
            // 6. .stignore and .stfolder are special and are passed on
            // verbatim even though they are unknown
            in_: strs(&[config::DEFAULT_MARKER_NAME, ".stignore"]),
            exists: Vec::new(),
            out: strs(&[config::DEFAULT_MARKER_NAME, ".stignore"]),
        },
        UnifySubsCase {
            // 7. but the presence of something else unknown forces an actual
            // scan
            in_: strs(&[config::DEFAULT_MARKER_NAME, ".stignore", "foo/bar"]),
            exists: Vec::new(),
            out: strs(&[config::DEFAULT_MARKER_NAME, ".stignore", "foo"]),
        },
        UnifySubsCase {
            // 8. explicit request to scan all
            in_: Vec::new(),
            exists: strs(&["foo"]),
            out: Vec::new(),
        },
        UnifySubsCase {
            // 9. empty list of subs
            in_: Vec::new(),
            exists: strs(&["foo"]),
            out: Vec::new(),
        },
        UnifySubsCase {
            // 10. absolute path
            in_: strs(&["/foo"]),
            exists: strs(&["foo"]),
            out: strs(&["foo"]),
        },
    ];

    if build::IS_WINDOWS {
        // Fixup path separators
        for c in cases.iter_mut() {
            for p in c.in_.iter_mut() {
                *p = go::filepath::from_slash(p).to_string();
            }
            for p in c.exists.iter_mut() {
                *p = go::filepath::from_slash(p).to_string();
            }
            for p in c.out.iter_mut() {
                *p = go::filepath::from_slash(p).to_string();
            }
        }
    }

    cases
}

#[test]
fn test_unify_subs() {
    let cases = unify_subs_cases();
    let mut failures = Vec::new();
    for (i, tc) in cases.iter().enumerate() {
        let exists = |f: &str| tc.exists.iter().any(|e| e == f);
        let out = unify_subs(tc.in_.clone(), &exists);
        if out != tc.out {
            failures.push(format!(
                "Case {} failed; got {:?}, expected {:?}",
                i, out, tc.out
            ));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// Go's struct literal `&sendReceiveFolder{folder: &folder{FolderConfiguration: cfg, mtimefs: fs}}`:
/// every other field holds an inert value (the database is a fresh one in
/// a temporary directory, the timers are stopped).
fn bare_send_receive_folder(
    t: &T,
    cfg: config::FolderConfiguration,
    mtimefs: Arc<dyn fs::Filesystem>,
) -> Arc<SendReceiveFolder> {
    fn stopped_timer() -> Timer {
        let tm = Timer::new(Duration::ZERO);
        tm.stop();
        tm
    }
    let sdb = must_v(sqlite::open(&t.temp_dir(), &[]));
    let folder = Arc::new_cyclic(|me| Folder {
        me: me.clone(),
        state_tracker: new_state_tracker(&cfg.id, events::NOOP_LOGGER.clone(), None),
        folder_statistics_reference: Arc::new(stats::new_folder_statistics_reference(
            db::new_typed(sdb.clone(), "folderstats/"),
        )),
        io_limiter: semaphore::new(0),
        local_flags: AtomicU32::new(0),
        model: Weak::new(),
        short_id: ShortID::default(),
        db: sdb,
        ignores: ignore::new(mtimefs.clone(), Vec::new()),
        mtimefs,
        mod_time_window: Duration::ZERO,
        done: Done::new(),
        sl: slogutil::logger(None),
        scan_interval: Duration::ZERO,
        scan_timer: stopped_timer(),
        scan_delay: bounded(1),
        initial_scan_finished: Done::new(),
        full_scan_complete: AtomicBool::new(false),
        scan_scheduled: bounded(1),
        version_cleanup_interval: Duration::ZERO,
        version_cleanup_timer: stopped_timer(),
        pull_scheduled: bounded(1),
        pull_pause: Mutex::new(Duration::ZERO),
        pull_fail_timer: stopped_timer(),
        errors_mut: Mutex::new(FolderErrors::default()),
        do_in_sync_chan: bounded(0),
        forced_rescan_requested: bounded(1),
        forced_rescan_paths_mut: Mutex::new(HashSet::new()),
        restart_watch_chan: bounded(1),
        watch_mut: Mutex::new(FolderWatch {
            watch_cancel: None,
            watch_chan: None,
            watch_err: None,
        }),
        puller: OnceLock::new(),
        versioner: None,
        warned_kqueue: AtomicBool::new(false),
        folder_configuration: cfg,
    });
    Arc::new_cyclic(|me| SendReceiveFolder {
        me: me.clone(),
        folder,
        queue: new_job_queue(),
        block_pull_reorderer: new_block_pull_reorderer(
            config::BlockPullOrder::default(),
            protocol::DeviceID::default(),
            &[],
        ),
        write_limiter: semaphore::new(0),
    })
}

#[test]
fn test_set_platform_data() {
    // Checks that setPlatformData runs without error when applied to a temp
    // file, named differently than the given FileInfo.

    let t = T::new();
    let fs = fs::new_filesystem(&fs::FILESYSTEM_TYPE_FAKE, &rand::string(32), &[]);
    match fs.create("file.tmp") {
        Ok(fd) => {
            let _ = fd.close();
        }
        Err(err) => panic!("{}", err),
    }

    let xattr = vec![Xattr {
        name: "user.foo".to_string(),
        value: b"bar".to_vec(),
    }];
    let mut fi = FileInfo {
        name: "should be ignored".to_string(),
        permissions: 0o400,
        modified_s: 1234567890,
        platform: PlatformData {
            linux: Some(XattrData {
                xattrs: xattr.clone(),
            }),
            darwin: Some(XattrData {
                xattrs: xattr.clone(),
            }),
            free_bsd: Some(XattrData {
                xattrs: xattr.clone(),
            }),
            net_bsd: Some(XattrData { xattrs: xattr }),
            ..Default::default()
        },
        ..Default::default()
    };

    // Minimum required to support setPlatformData
    let sr = bare_send_receive_folder(
        &t,
        config::FolderConfiguration {
            sync_xattrs: true,
            ..Default::default()
        },
        fs,
    );

    if let Err(err) = sr.set_platform_data(&mut fi, "file.tmp") {
        panic!("{}", err);
    }
}

#[test]
fn test_changes_made_before_the_watch_starts_are_scanned_once_it_does() {
    let t = T::new();
    let (w, mut fcfg) = new_default_cfg_wrapper(&t);
    fcfg.path = rand::string(32) + "?content=true&watch=held";
    fcfg.fs_watcher_enabled = true;
    fcfg.rescan_interval_s = 0;
    set_folder(&*w, fcfg.clone());
    let m = setup_model(&t, w);
    go::defer!(cleanup_model(&m));
    let r = {
        let _st = m.mut_.read();
        m.folder_runners.get(&fcfg.id).expect("folder runner")
    };
    runner_as::<SendReceiveFolder>(r)
        .folder
        .initial_scan_finished
        .wait();

    let sub = m.ev_logger.subscribe(events::LOCAL_INDEX_UPDATED);
    go::defer!(sub.unsubscribe());
    write_file(
        &fcfg.filesystem(&[]),
        "before-watch.md",
        b"written after the initial scan, before the watch",
    );
    fs::release_fake_watch(&fcfg.path);
    loop {
        if m.test_current_folder_file(&fcfg.id, "before-watch.md")
            .is_some()
        {
            return;
        }
        select! {
            recv(sub.c()) -> _ => {}
            recv(after(Duration::from_secs(10))) -> _ => panic!(
                "a file written before the watch started was not scanned within 10s of the watch starting"
            ),
        }
    }
}
