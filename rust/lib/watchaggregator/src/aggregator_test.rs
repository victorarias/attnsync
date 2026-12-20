// Conversion of lib/watchaggregator/aggregator_test.go.
//
// Go's TestMain sets maxFiles to 32 and maxFilesPerDir to 8; here they are
// those values under cfg(test) (see aggregator.rs).

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use go::chan::{Receiver, Sender, bounded, select};
use go::context;
use go::filepath;
use go::time::Timer;

use crate::aggregator::{Aggregator, EventDir, MAX_FILES, MAX_FILES_PER_DIR, new_aggregator};

const TEST_NOTIFY_DELAY_S: f64 = 1.0;
const TEST_NOTIFY_TIMEOUT: Duration = Duration::from_secs(2);
const TIMEOUT_WITHIN_BATCH: Duration = Duration::from_secs(1);

fn folder_root() -> String {
    filepath::clean("/home/someuser/syncthing")
}

fn default_folder_cfg() -> config::FolderConfiguration {
    config::FolderConfiguration {
        filesystem_type: config::FILESYSTEM_TYPE_BASIC,
        path: folder_root(),
        fs_watcher_delay_s: TEST_NOTIFY_DELAY_S,
        ..Default::default()
    }
}

fn default_cfg() -> Arc<dyn config::Wrapper> {
    config::wrap(
        "",
        config::Configuration {
            folders: vec![default_folder_cfg()],
            ..Default::default()
        },
        protocol::LOCAL_DEVICE_ID,
        events::NOOP_LOGGER.clone(),
        None,
    )
}

/// Represents possibly multiple (different event types) expected paths from
/// aggregation, that should be received back to back.
struct ExpectedBatch {
    paths: Vec<Vec<String>>,
    after_ms: u64,
    before_ms: u64,
}

fn batch(paths: &[&[&str]], after_ms: u64, before_ms: u64) -> ExpectedBatch {
    ExpectedBatch {
        paths: paths
            .iter()
            .map(|p| p.iter().map(|s| s.to_string()).collect())
            .collect(),
        after_ms,
        before_ms,
    }
}

fn ev(name: &str, type_: fs::EventType) -> fs::Event {
    fs::Event {
        name: name.to_string(),
        type_,
    }
}

/// TestAggregate checks whether maxFilesPerDir+1 events in one dir are
/// aggregated to parent dir
#[test]
fn test_aggregate() {
    let in_progress = HashSet::new();

    let mut folder_cfg = default_folder_cfg().copy();
    folder_cfg.id = "Aggregate".into();
    let (ctx, _cancel) = context::with_cancel(&context::background());
    let mut a = new_aggregator(ctx.clone(), folder_cfg.clone());

    // checks whether maxFilesPerDir events in one dir are kept as is
    for i in 0..MAX_FILES_PER_DIR {
        a.new_event(
            ev(&filepath::join(&["parent", &i.to_string()]), fs::NON_REMOVE),
            &in_progress,
        );
    }
    let l = get_event_paths(&a.root, ".", &a).len();
    assert_eq!(
        l, MAX_FILES_PER_DIR,
        "Unexpected number of events stored, got {l}, expected {MAX_FILES_PER_DIR}"
    );

    // checks whether maxFilesPerDir+1 events in one dir are aggregated to parent dir
    a.new_event(
        ev(&filepath::join(&["parent", "new"]), fs::NON_REMOVE),
        &in_progress,
    );
    compare_batch_to_expected_direct(get_event_paths(&a.root, ".", &a), &["parent"]);

    // checks that adding an event below "parent" does not change anything
    a.new_event(
        ev(&filepath::join(&["parent", "extra"]), fs::NON_REMOVE),
        &in_progress,
    );
    compare_batch_to_expected_direct(get_event_paths(&a.root, ".", &a), &["parent"]);

    // again test aggregation in "parent" but with event in subdirs
    a = new_aggregator(ctx.clone(), folder_cfg.clone());
    for i in 0..MAX_FILES_PER_DIR {
        a.new_event(
            ev(&filepath::join(&["parent", &i.to_string()]), fs::NON_REMOVE),
            &in_progress,
        );
    }
    a.new_event(
        ev(&filepath::join(&["parent", "sub", "new"]), fs::NON_REMOVE),
        &in_progress,
    );
    compare_batch_to_expected_direct(get_event_paths(&a.root, ".", &a), &["parent"]);

    // test aggregation in root
    a = new_aggregator(ctx.clone(), folder_cfg.clone());
    for i in 0..MAX_FILES {
        a.new_event(ev(&i.to_string(), fs::NON_REMOVE), &in_progress);
    }
    assert_eq!(
        get_event_paths(&a.root, ".", &a).len(),
        MAX_FILES,
        "Unexpected number of events stored in root"
    );
    a.new_event(
        ev(&filepath::join(&["parent", "sub", "new"]), fs::NON_REMOVE),
        &in_progress,
    );
    compare_batch_to_expected_direct(get_event_paths(&a.root, ".", &a), &["."]);

    // checks that adding an event when "." is already stored is a noop
    a.new_event(ev("anythingelse", fs::NON_REMOVE), &in_progress);
    compare_batch_to_expected_direct(get_event_paths(&a.root, ".", &a), &["."]);

    a = new_aggregator(ctx.clone(), folder_cfg.clone());
    let files_per_dir = MAX_FILES_PER_DIR / 2;
    let dirs: Vec<String> = (0..MAX_FILES / files_per_dir + 1)
        .map(|i| format!("dir{i}"))
        .collect();
    for dir in &dirs {
        for i in 0..files_per_dir {
            a.new_event(
                ev(
                    &filepath::join(&[dir.as_str(), &i.to_string()]),
                    fs::NON_REMOVE,
                ),
                &in_progress,
            );
        }
    }
    compare_batch_to_expected_direct(get_event_paths(&a.root, ".", &a), &["."]);
}

/// TestInProgress checks that ignoring files currently edited by Syncthing works
#[test]
fn test_in_progress() {
    let ev_logger = events::new_logger(None);
    let (ctx, cancel) = context::with_cancel(&context::background());
    {
        let ev_logger = ev_logger.clone();
        let ctx = ctx.clone();
        std::thread::spawn(move || {
            let _ = ev_logger.serve(ctx);
        });
    }
    let logger = ev_logger.clone();
    let test_case = move |c: Sender<fs::Event>| {
        logger.log(
            events::ITEM_STARTED,
            events::data(HashMap::from([(
                "item".to_string(),
                "inprogress".to_string(),
            )])),
        );
        sleep_ms(100);
        let _ = c.send(ev("inprogress", fs::NON_REMOVE));
        sleep_ms(1000);
        logger.log(
            events::ITEM_FINISHED,
            events::data(serde_json::json!({ "item": "inprogress" })),
        );
        sleep_ms(100);
        let _ = c.send(ev("notinprogress", fs::NON_REMOVE));
        sleep_ms(800);
    };

    let expected_batches = vec![batch(&[&["notinprogress"]], 2000, 3500)];

    test_scenario("InProgress", test_case, expected_batches, Some(ev_logger));
    cancel.cancel();
}

/// TestDelay checks that recurring changes to the same path are delayed
/// and different types separated and ordered correctly
#[test]
fn test_delay() {
    let file = filepath::join(&["parent", "file"]);
    let delayed = "delayed";
    let del = "deleted";
    let del_after = "deletedAfter";
    let both = filepath::join(&["parent", "sub", "both"]);
    let (file2, both2) = (file.clone(), both.clone());
    let test_case = move |c: Sender<fs::Event>| {
        sleep_ms(200);
        let _ = c.send(ev(&file2, fs::NON_REMOVE));
        let delay = Duration::from_millis(300);
        let timer = Timer::new(delay);
        let _ = timer.c().recv();
        timer.reset(delay);
        let _ = c.send(ev(delayed, fs::NON_REMOVE));
        let _ = c.send(ev(&both2, fs::NON_REMOVE));
        let _ = c.send(ev(&both2, fs::REMOVE));
        let _ = c.send(ev(del, fs::REMOVE));
        for _ in 0..9 {
            let _ = timer.c().recv();
            timer.reset(delay);
            let _ = c.send(ev(delayed, fs::NON_REMOVE));
        }
        let _ = c.send(ev(del_after, fs::REMOVE));
        let _ = timer.c().recv();
    };

    // batches that we expect to receive with time interval in milliseconds
    let expected_batches = vec![
        batch(&[&[file.as_str()]], 500, 2500),
        batch(&[&[delayed], &[both.as_str()], &[del]], 2500, 4500),
        batch(&[&[delayed], &[del_after]], 3600, 7000),
    ];

    test_scenario("Delay", test_case, expected_batches, None);
}

/// TestNoDelay checks that no delay occurs if there are no non-remove events
#[test]
fn test_no_delay() {
    let mixed = "foo";
    let del = "bar";
    let test_case = move |c: Sender<fs::Event>| {
        let _ = c.send(ev(mixed, fs::NON_REMOVE));
        let _ = c.send(ev(mixed, fs::REMOVE));
        let _ = c.send(ev(del, fs::REMOVE));
    };

    let expected_batches = vec![batch(&[&[mixed], &[del]], 500, 2000)];

    test_scenario("NoDelay", test_case, expected_batches, None);
}

/// Go's helper takes the aggregator too and does not use it.
fn get_event_paths(dir: &EventDir, dir_path: &str, _a: &Aggregator) -> Vec<String> {
    let mut paths = Vec::new();
    for (child_name, child_dir) in &dir.dirs {
        paths.extend(get_event_paths(
            child_dir,
            &filepath::join(&[dir_path, child_name.as_str()]),
            _a,
        ));
    }
    for name in dir.events.keys() {
        paths.push(filepath::join(&[dir_path, name.as_str()]));
    }
    paths
}

fn sleep_ms(ms: u64) {
    std::thread::sleep(Duration::from_millis(ms));
}

fn compare_batch_to_expected(
    mut batch: Vec<String>,
    expected_paths: &[String],
) -> (Vec<String>, Vec<String>) {
    let mut missing = Vec::new();
    for expected in expected_paths {
        let expected = filepath::clean(expected);
        match batch.iter().position(|received| *received == expected) {
            Some(i) => {
                batch.remove(i);
            }
            None => missing.push(expected),
        }
    }
    (missing, batch)
}

fn compare_batch_to_expected_direct(batch: Vec<String>, expected_paths: &[&str]) {
    let expected: Vec<String> = expected_paths.iter().map(|s| s.to_string()).collect();
    let (missing, unexpected) = compare_batch_to_expected(batch, &expected);
    let mut errs = Vec::new();
    for p in missing {
        errs.push(format!("Did not receive event {p}"));
    }
    for p in unexpected {
        errs.push(format!("Received unexpected event {p}"));
    }
    assert!(errs.is_empty(), "{}", errs.join("\n"));
}

fn test_scenario(
    name: &str,
    test_case: impl FnOnce(Sender<fs::Event>) + Send + 'static,
    expected_batches: Vec<ExpectedBatch>,
    ev_logger: Option<Arc<dyn events::Logger>>,
) {
    let ev_logger = ev_logger.unwrap_or_else(|| events::NOOP_LOGGER.clone());

    let (ctx, cancel) = context::with_cancel(&context::background());
    let (event_tx, event_rx) = bounded::<fs::Event>(0);
    let (watch_tx, watch_rx) = bounded::<Vec<String>>(0);

    let mut folder_cfg = default_folder_cfg().copy();
    folder_cfg.id = name.to_string();
    let mut a = new_aggregator(ctx, folder_cfg);
    a.notify_timeout = TEST_NOTIFY_TIMEOUT;

    let start_time = Instant::now();
    let cfg = default_cfg();
    std::thread::spawn(move || a.main_loop(event_rx, watch_tx, cfg, ev_logger));

    sleep_ms(20);

    std::thread::spawn(move || test_case(event_tx));

    let errs = test_aggregator_output(&watch_rx, &expected_batches, start_time);

    cancel.cancel();
    assert!(errs.is_empty(), "{name}:\n{}", errs.join("\n"));
}

/// Go's `t.Errorf` calls become the returned list of failures.
fn test_aggregator_output(
    fs_watch_chan: &Receiver<Vec<String>>,
    expected_batches: &[ExpectedBatch],
    start_time: Instant,
) -> Vec<String> {
    let mut errs = Vec::new();
    let mut elapsed_time = Duration::ZERO;
    let (mut batch_index, mut inner_index) = (0usize, 0usize);
    let timeout = Timer::new(Duration::from_secs(10));
    loop {
        let received = select! {
            recv(timeout.c()) -> _ => {
                errs.push(format!(
                    "Timeout: Received only {} batches ({} expected)",
                    batch_index,
                    expected_batches.len()
                ));
                return errs;
            }
            recv(fs_watch_chan) -> received => received.expect("the aggregator keeps the channel open"),
        };

        if batch_index >= expected_batches.len() {
            errs.push(format!(
                "Received batch {}, expected only {}",
                batch_index + 1,
                expected_batches.len()
            ));
            continue;
        }

        if !build::IS_DARWIN {
            let now = start_time.elapsed();
            if inner_index == 0 {
                if now < Duration::from_millis(expected_batches[batch_index].after_ms) {
                    errs.push(format!(
                        "Received batch {} after {:?} (too soon)",
                        batch_index + 1,
                        now
                    ));
                } else if now > Duration::from_millis(expected_batches[batch_index].before_ms) {
                    errs.push(format!(
                        "Received batch {} after {:?} (too late)",
                        batch_index + 1,
                        now
                    ));
                }
            } else {
                let inner_time = now.saturating_sub(elapsed_time);
                if inner_time > TIMEOUT_WITHIN_BATCH {
                    errs.push(format!(
                        "Receive part {} of batch {} after {:?} (too late)",
                        inner_index + 1,
                        batch_index + 1,
                        inner_time
                    ));
                }
            }
            elapsed_time = now;
        }

        let expected = &expected_batches[batch_index].paths[inner_index];

        if received.len() != expected.len() {
            errs.push(format!(
                "Received {} events instead of {} for batch {}",
                received.len(),
                expected.len(),
                batch_index + 1
            ));
        }
        let (missing, unexpected) = compare_batch_to_expected(received, expected);
        for p in missing {
            errs.push(format!(
                "Did not receive event {} in batch {} ({})",
                p,
                batch_index + 1,
                inner_index + 1
            ));
        }
        for p in unexpected {
            errs.push(format!(
                "Received unexpected event {} in batch {} ({})",
                p,
                batch_index + 1,
                inner_index + 1
            ));
        }

        if inner_index == expected_batches[batch_index].paths.len() - 1 {
            if batch_index == expected_batches.len() - 1 {
                // received everything we expected to
                return errs;
            }
            inner_index = 0;
            batch_index += 1;
        } else {
            inner_index += 1;
        }
    }
}
