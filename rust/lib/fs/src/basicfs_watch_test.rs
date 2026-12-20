// Conversion of lib/fs/basicfs_watch_test.go.
//
// Go shares one test directory (TestMain); here each test makes its own
// `TestEnv` and TestMain's `backendBuffer = 10` is set when one is made.
// The Windows-only tests (TestWatchWinRoot, TestWatchIssue4877) are not
// converted. The sleeps are Go's own, carried over.

use std::any::Any;
use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use go::chan::{self, Receiver, select};
use go::context::{self, CancelFunc, Context};
use go::filepath;
use ignoreresult::R;
use notify::EventInfo;

use crate::basicfs::{BasicFilesystem, FILESYSTEM_TYPE_BASIC, new_basic_filesystem};
use crate::basicfs_watch::{BACKEND_BUFFER, NotifyChan};
use crate::filesystem::{Event, FileMode, Filesystem, Matcher, NON_REMOVE, REMOVE, new_filesystem};

const TEST_DIR: &str = "testdata";

struct TestEnv {
    _dir: tempfile::TempDir,
    test_dir_abs: String,
    test_fs: Arc<dyn Filesystem>,
}

fn test_env() -> TestEnv {
    let dir = tempfile::tempdir().unwrap();

    let real = crate::basicfs_unix::eval_symlinks(dir.path().to_str().unwrap())
        .expect("Cannot get real path to working dir");

    let test_dir_abs = filepath::join(&[real.as_str(), TEST_DIR]);

    let test_fs = new_filesystem(&FILESYSTEM_TYPE_BASIC, &test_dir_abs, &[]);

    BACKEND_BUFFER.store(10, Ordering::Relaxed);

    TestEnv {
        _dir: dir,
        test_dir_abs,
        test_fs,
    }
}

fn backend_buffer() -> usize {
    BACKEND_BUFFER.load(Ordering::Relaxed)
}

fn ev(name: &str, type_: crate::EventType) -> Event {
    Event {
        name: name.to_string(),
        type_,
    }
}

#[test]
fn test_watch_ignore() {
    let env = test_env();
    let name = "ignore";

    let file = "file";
    let ignored = "ignored";

    let test_case = || {
        create_test_file(&env, name, file);
        create_test_file(&env, name, ignored);
    };

    let expected_events = vec![ev(file, NON_REMOVE)];
    let allowed_events = vec![ev(name, NON_REMOVE)];

    test_scenario(
        &env,
        name,
        test_case,
        expected_events,
        allowed_events,
        FakeMatcher {
            ignore: filepath::join(&[name, ignored]),
            include: String::new(),
        },
        false,
    );
}

#[test]
fn test_watch_include() {
    let env = test_env();
    let name = "include";

    let file = "file";
    let ignored = "ignored";
    env.test_fs
        .mkdir_all(&filepath::join(&[name, ignored]), FileMode(0o777))
        .unwrap();
    let included = filepath::join(&[ignored, "included"]);

    let test_case = || {
        create_test_file(&env, name, file);
        create_test_file(&env, name, &included);
    };

    let expected_events = vec![ev(file, NON_REMOVE), ev(&included, NON_REMOVE)];
    let allowed_events = vec![ev(name, NON_REMOVE)];

    test_scenario(
        &env,
        name,
        test_case,
        expected_events,
        allowed_events,
        FakeMatcher {
            ignore: filepath::join(&[name, ignored]),
            include: filepath::join(&[name, included.as_str()]),
        },
        false,
    );
}

#[test]
fn test_watch_rename() {
    let env = test_env();
    let name = "rename";

    let old = create_test_file(&env, name, "oldfile");
    let new = "newfile";

    let test_case = || {
        rename_test_file(&env, name, &old, new);
    };

    // Only on these platforms the removed file can be differentiated from
    // the created file during renaming
    let dest_event = if build::IS_LINUX {
        ev(new, NON_REMOVE)
    } else {
        ev(new, REMOVE)
    };
    let expected_events = vec![ev(&old, REMOVE), dest_event];
    let allowed_events = vec![ev(name, NON_REMOVE)];

    // set the "allow others" flag because we might get the create of
    // "oldfile" initially
    test_scenario(
        &env,
        name,
        test_case,
        expected_events,
        allowed_events,
        FakeMatcher::default(),
        false,
    );
}

/// TestWatchOutside checks that no changes from outside the folder make it in
#[test]
fn test_watch_outside() {
    let env = test_env();
    expect_error_for_path(
        &env,
        &filepath::join(&[filepath::dir(&env.test_dir_abs).as_str(), "outside"]),
    );

    let root_without_slash = filepath::to_slash(&env.test_dir_abs)
        .trim_end_matches('/')
        .to_string();
    expect_error_for_path(&env, &format!("{root_without_slash}outside"));
    expect_error_for_path(&env, &format!("{root_without_slash}outside/thing"));
}

/// Runs `watch_loop` on its own thread, as Go's goroutine does, and stops it
/// when dropped (Go's deferred cancel and wait).
struct WatchLoop {
    backend: chan::Sender<Arc<dyn EventInfo>>,
    out: Receiver<Event>,
    errs: Receiver<go::errors::Error>,
    ctx: Context,
    cancel: CancelFunc,
    done: Option<std::thread::JoinHandle<()>>,
}

impl WatchLoop {
    fn start(fs: Arc<BasicFilesystem>, name: &str, roots: Vec<String>) -> WatchLoop {
        let (out_tx, out) = chan::bounded::<Event>(0);
        let backend_chan: NotifyChan = chan::bounded(backend_buffer());
        let backend = backend_chan.0.clone();
        let (err_tx, errs) = chan::bounded(0);

        let (ctx, cancel) = context::with_cancel(&context::background());

        let (loop_ctx, name) = (ctx.clone(), name.to_string());
        let done = std::thread::spawn(move || {
            fs.watch_loop(
                &loop_ctx,
                &name,
                &roots,
                backend_chan,
                backend_buffer(),
                out_tx,
                err_tx,
                Arc::new(FakeMatcher::default()),
            );
        });
        WatchLoop {
            backend,
            out,
            errs,
            ctx,
            cancel,
            done: Some(done),
        }
    }
}

impl Drop for WatchLoop {
    fn drop(&mut self) {
        self.cancel.cancel();
        if let Some(done) = self.done.take() {
            done.join().unwrap();
        }
    }
}

fn expect_error_for_path(env: &TestEnv, path: &str) {
    // testFs is Filesystem, but we need BasicFilesystem here
    let fs = new_basic_filesystem(&env.test_dir_abs, &[]);

    let w = WatchLoop::start(fs, ".", vec![env.test_dir_abs.clone()]);

    w.backend.send(fake_event_info(path)).unwrap();

    select! {
        recv(chan::after(Duration::from_secs(10))) -> _ => panic!("Timed out before receiving error"),
        recv(w.out) -> e => panic!("Unexpected passed through event {e:?}"),
        recv(w.errs) -> _ => {}
        recv(w.ctx.done()) -> _ => {}
    }
}

#[test]
fn test_watch_subpath() {
    let env = test_env();

    // testFs is Filesystem, but we need BasicFilesystem here
    let fs = new_basic_filesystem(&env.test_dir_abs, &[]);

    let abs = fs.rooted("sub").unwrap();
    let w = WatchLoop::start(fs, "sub", vec![env.test_dir_abs.clone()]);

    w.backend
        .send(fake_event_info(&filepath::join(&[abs.as_str(), "file"])))
        .unwrap();

    select! {
        recv(chan::after(Duration::from_secs(2))) -> _ => panic!("Timed out before receiving an event"),
        recv(w.out) -> ev => {
            let ev = ev.unwrap();
            assert_eq!(
                ev.name,
                filepath::join(&["sub", "file"]),
                "While watching a subfolder, received an event with unexpected path"
            );
        }
        recv(w.errs) -> err => panic!("Received fatal watch error: {err:?}"),
    }
}

/// TestWatchOverflow checks that an event at the root is sent when maxFiles is reached
#[test]
fn test_watch_overflow() {
    let env = test_env();
    let name = "overflow";

    let expected_events = vec![ev(".", NON_REMOVE)];

    let allowed_events = vec![ev(name, NON_REMOVE)];

    let test_case = || {
        for i in 0..5 * backend_buffer() {
            let file = format!("file{i}");
            create_test_file(&env, name, &file);
        }
    };

    test_scenario(
        &env,
        name,
        test_case,
        expected_events,
        allowed_events,
        FakeMatcher::default(),
        false,
    );
}

#[cfg(target_os = "linux")]
#[test]
fn test_watch_error_linux_interpretation() {
    use crate::basicfs_watch_errors::reached_max_user_watches;
    use go::errors::{Errno, Error, PathError};

    let err_too_many_files = Error::from_value(PathError {
        op: "error while traversing".to_string(),
        path: "foo".to_string(),
        err: Error::from_value(Errno(24)),
    });
    let err_no_space = Error::from_value(PathError {
        op: "error while traversing".to_string(),
        path: "bar".to_string(),
        err: Error::from_value(Errno(28)),
    });

    assert!(
        reached_max_user_watches(&err_too_many_files),
        "Underlying error syscall.Errno(24) should be recognised to be about inotify limits."
    );
    assert!(
        reached_max_user_watches(&err_no_space),
        "Underlying error syscall.Errno(28) should be recognised to be about inotify limits."
    );
    let err = go::errors::new("Another error");
    assert!(
        !reached_max_user_watches(&err),
        "This error does not concern inotify limits: {err:?}"
    );
}

#[test]
fn test_watch_symlinked_root() {
    let env = test_env();
    let name = "symlinkedRoot";
    if let Err(err) = env.test_fs.mkdir_all(name, FileMode(0o755)) {
        panic!("Failed to create directory {name}: {err}");
    }

    let root = filepath::join(&[name, "root"]);
    env.test_fs.mkdir_all(&root, FileMode(0o777)).unwrap();
    let link = filepath::join(&[name, "link"]);

    env.test_fs
        .create_symlink(
            &filepath::join(&[env.test_fs.uri().as_str(), root.as_str()]),
            &link,
        )
        .unwrap();

    let linked_fs = new_filesystem(
        &FILESYSTEM_TYPE_BASIC,
        &filepath::join(&[env.test_fs.uri().as_str(), link.as_str()]),
        &[],
    );

    let (ctx, cancel) = context::with_cancel(&context::background());
    linked_fs
        .watch(".", Arc::new(FakeMatcher::default()), &ctx, false)
        .unwrap();

    linked_fs.mkdir_all("foo", FileMode(0o777)).unwrap();

    // Give the panic some time to happen
    sleep_ms(100);
    cancel.cancel();
    let _ = env.test_fs.remove_all(name);
}

#[test]
fn test_unrooted_checked() {
    let env = test_env();
    let fs = new_basic_filesystem(&env.test_dir_abs, &[]);
    if let Ok(unrooted) = fs.unrooted_checked(
        "/random/other/path",
        std::slice::from_ref(&env.test_dir_abs),
    ) {
        panic!("unrootedChecked did not return an error on outside path, but returned {unrooted}");
    }
}

#[test]
fn test_watch_mod_time() {
    let env = test_env();
    let name = "modtime";

    let file = create_test_file(&env, name, "foo");
    let path = filepath::join(&[name, file.as_str()]);
    let now = go::time::now();
    let before = now.add_nanos(-10 * 1_000_000_000);
    env.test_fs.chtimes(&path, before, before).unwrap();

    let test_case = || {
        env.test_fs.chtimes(&path, now, now).unwrap();
    };

    let expected_events = vec![ev(&file, NON_REMOVE)];

    // Apparently an event for the parent is also sent on mac
    let allowed_events = if build::IS_DARWIN {
        vec![ev(name, NON_REMOVE)]
    } else {
        Vec::new()
    };

    test_scenario(
        &env,
        name,
        test_case,
        expected_events,
        allowed_events,
        FakeMatcher::default(),
        false,
    );
}

#[test]
fn test_modify_file() {
    let env = test_env();
    let name = "modify";

    let old = create_test_file(&env, name, "file");
    modify_test_file(&env, name, &old, "syncthing");

    let test_case = || {
        modify_test_file(&env, name, &old, "modified");
    };

    let expected_events = vec![ev(&old, NON_REMOVE)];
    let allowed_events = vec![ev(name, NON_REMOVE)];

    sleep_ms(1000);
    test_scenario(
        &env,
        name,
        test_case,
        expected_events,
        allowed_events,
        FakeMatcher::default(),
        false,
    );
}

#[test]
fn test_truncate_file_only() {
    let env = test_env();
    let name = "truncate";

    let file = create_test_file(&env, name, "file");
    modify_test_file(&env, name, &file, "syncthing");

    // modified the content to empty use os.WriteFile will first truncate the file
    // (/os/file.go:696) then write nothing. This logic is also used in many editors,
    // such as when emptying a file in VSCode or JetBrain
    //
    // darwin will only modified the inode's metadata, such us mtime, file size, etc.
    // but would not modified the file directly, so FSEvent 'FSEventsModified' will not
    // be received
    //
    // we should watch the FSEvent 'FSEventsInodeMetaMod' to watch the Inode metadata,
    // and that should be considered as an NonRemove Event
    //
    // notify also considered FSEventsInodeMetaMod as Write Event
    // /watcher_fsevents.go:89
    let test_case = || {
        modify_test_file(&env, name, &file, "");
    };

    let expected_events = vec![ev(&file, NON_REMOVE)];
    let allowed_events = vec![ev(&file, NON_REMOVE)];

    sleep_ms(1000);
    test_scenario(
        &env,
        name,
        test_case,
        expected_events,
        allowed_events,
        FakeMatcher::default(),
        true,
    );
}

/// path relative to folder root, also creates parent dirs if necessary
fn create_test_file(env: &TestEnv, name: &str, file: &str) -> String {
    let joined = filepath::join(&[name, file]);
    if let Err(err) = env
        .test_fs
        .mkdir_all(&filepath::dir(&joined), FileMode(0o755))
    {
        panic!("Failed to create parent directory for {joined}: {err}");
    }
    match env.test_fs.create(&joined) {
        Err(err) => panic!("Failed to create test file {joined}: {err}"),
        Ok(handle) => {
            let _ = handle.close();
        }
    }
    file.to_string()
}

fn rename_test_file(env: &TestEnv, name: &str, old: &str, new: &str) {
    let old = filepath::join(&[name, old]);
    let new = filepath::join(&[name, new]);
    if let Err(err) = env.test_fs.rename(&old, &new) {
        panic!("Failed to rename {old} to {new}: {err}");
    }
}

fn modify_test_file(env: &TestEnv, name: &str, file: &str, content: &str) {
    let joined = filepath::join(&[env.test_dir_abs.as_str(), name, file]);

    if let Err(err) = std::fs::write(&joined, content) {
        panic!("Failed to modify test file {joined}: {err}");
    }
}

fn sleep_ms(ms: u64) {
    std::thread::sleep(Duration::from_millis(ms));
}

fn test_scenario(
    env: &TestEnv,
    name: &str,
    test_case: impl FnOnce(),
    expected_events: Vec<Event>,
    allowed_events: Vec<Event>,
    fm: FakeMatcher,
    ignore_perms: bool,
) {
    if let Err(err) = env.test_fs.mkdir_all(name, FileMode(0o755)) {
        panic!("Failed to create directory {name}: {err}");
    }

    let (ctx, cancel) = context::with_cancel(&context::background());

    let (event_chan, err_chan) = env
        .test_fs
        .watch(name, Arc::new(fm), &ctx, ignore_perms)
        .unwrap();

    let output = {
        let (name, ctx, cancel) = (name.to_string(), ctx.clone(), cancel.clone());
        std::thread::spawn(move || {
            test_watch_output(
                &name,
                event_chan,
                expected_events,
                allowed_events,
                &ctx,
                &cancel,
            )
        })
    };

    test_case();

    let mut failure = None;
    select! {
        recv(chan::after(Duration::from_secs(10))) -> _ => {
            failure = Some("Timed out before receiving all expected events".to_string());
        }
        recv(err_chan) -> err => {
            // A disconnected channel means the watch ended, which without an
            // error happens only once ctx is done.
            if let Ok(err) = err {
                failure = Some(format!("Received fatal watch error: {err}"));
            }
        }
        recv(ctx.done()) -> _ => {}
    }

    cancel.cancel();
    let output = output.join().unwrap();
    let _ = env.test_fs.remove_all(name);
    if let Err(msg) = output {
        panic!("{msg}");
    }
    if let Some(msg) = failure {
        panic!("{msg}");
    }
}

fn test_watch_output(
    name: &str,
    input: Receiver<Event>,
    expected_events: Vec<Event>,
    allowed_events: Vec<Event>,
    ctx: &Context,
    cancel: &CancelFunc,
) -> Result<(), String> {
    let mut expected: HashSet<Event> = expected_events
        .into_iter()
        .map(|ev| Event {
            name: filepath::join(&[name, ev.name.as_str()]),
            type_: ev.type_,
        })
        .collect();

    let mut last = Event::default();
    loop {
        if expected.is_empty() {
            cancel.cancel();
            return Ok(());
        }

        let received = select! {
            recv(ctx.done()) -> _ => return Ok(()),
            recv(input) -> received => match received {
                Ok(received) => received,
                Err(_) => return Ok(()),
            },
        };

        // apparently the backend sometimes sends repeat events
        if last == received {
            continue;
        }

        if !expected.contains(&received) {
            if !allowed_events.is_empty() {
                sleep_ms(100); // To facilitate overflow
                continue;
            }
            cancel.cancel();
            return Err(format!(
                "Received unexpected event {received:?} expected one of {expected:?}"
            ));
        }
        expected.remove(&received);
        last = received;
    }
}

/// Matches are done via direct comparison against both ignore and include
/// (Go's `skipIgnoredDirs` field is not read by `Match` and is left out).
#[derive(Default)]
struct FakeMatcher {
    ignore: String,
    include: String,
}

impl Matcher for FakeMatcher {
    fn match_(&self, name: &str) -> R {
        if name != self.include && name == self.ignore {
            return ignoreresult::IGNORED;
        }
        ignoreresult::NOT_IGNORED
    }
}

struct FakeEventInfo(String);

fn fake_event_info(path: &str) -> Arc<dyn EventInfo> {
    Arc::new(FakeEventInfo(path.to_string()))
}

impl EventInfo for FakeEventInfo {
    fn path(&self) -> &str {
        &self.0
    }

    fn event(&self) -> notify::Event {
        notify::WRITE
    }

    fn sys(&self) -> Option<&dyn Any> {
        None
    }
}
