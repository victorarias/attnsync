//! The Go engine and this one beside each other on a copy of a real folder: the same files in
//! the end, and what each of them costs. By hand only: `scripts/shadow` makes the copies and
//! starts it.
//!
//! It prints counts and numbers. Paths and contents come out only if it fails.
#![expect(
    clippy::disallowed_methods,
    clippy::disallowed_types,
    reason = "the test is the people around real programs"
)]

#[allow(dead_code, reason = "differential.rs uses the rest")]
mod pair;
#[allow(dead_code, reason = "differential.rs uses the rest")]
mod people;

use std::path::{Path, PathBuf};
use std::time::{Duration, Instant, SystemTime};

use attnsync_sim::seeds;
use pair::{Engine, HOME, OUTPOST, Pair, SIDES};
use people::{GoLost, Node, Run, Tree, When, is_under, read_both, read_tree};
use serde_json::json;

/// Like `pair::TRIPWIRE`. The first sync of 14 GB took up to 556 s.
const TRIPWIRE: Duration = Duration::from_secs(3_600);

/// As long as in the measurements of the engine before it was built.
const IDLE: Duration = Duration::from_secs(120);

const GROUPS: usize = 30;

/// The machines are apart in every other one.
const ROUNDS: usize = 4;

fn setting(name: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| panic!("no {name}: start this with scripts/shadow"))
}

/// Few enough files for people to meet at them.
fn is_small(tree: &Tree) -> bool {
    let files = tree.values().filter(|node| **node != Node::Folder).count();
    (1..=40).contains(&files)
}

/// Whether the index of the Go engine can say of all of it that both machines had it. It says
/// so of files, and with them of the folders that they are in.
fn is_in_index(tree: &Tree) -> bool {
    tree.iter().all(|(path, node)| match node {
        Node::File { .. } => true,
        Node::Link(_) => false,
        Node::Folder => tree
            .iter()
            .any(|(file, node)| matches!(node, Node::File { .. }) && is_under(file, path)),
    })
}

fn report(engine: Engine, what: &str, took: Duration, pair: &Pair, before: Option<&[pair::Cost]>) {
    for side in [HOME, OUTPOST] {
        let now = pair.cost(side);
        let (cpu, waits) = before.map_or((now.cpu, now.waits), |before| {
            let before = before[side];
            // A thread that has ended takes its count with it.
            (now.cpu - before.cpu, now.waits.saturating_sub(before.waits))
        });
        println!(
            "| {engine:?} | {what} | {} | {:.1} | {:.2} | {} | {} | {} | {:.1} |",
            SIDES[side],
            took.as_secs_f64(),
            cpu.as_secs_f64(),
            now.memory_kib / 1024,
            now.peak_memory_kib / 1024,
            now.threads,
            waits as f64 / took.as_secs_f64(),
        );
    }
}

/// The first sync of an empty outpost, and then nothing to do.
fn first_sync(engine: Engine, dir: PathBuf) -> Pair {
    let mut pair = Pair::prepare(engine, dir, TRIPWIRE, None);
    let started = Instant::now();
    pair.start();
    pair.rest_unasked();
    report(engine, "first sync", started.elapsed(), &pair, None);
    let before = [HOME, OUTPOST].map(|side| pair.cost(side));
    let started = Instant::now();
    // Nothing waits for this: it is the time that is measured.
    std::thread::sleep(IDLE);
    report(engine, "idle", started.elapsed(), &pair, Some(&before));
    pair
}

fn stop(run: &mut Run) {
    for pair in &mut run.pairs {
        pair.stop();
    }
}

/// The folders on both machines are as Go left them, and the home worked there after it ended.
/// `rust/sim/tests/changeover.rs` tests what the outpost did meanwhile.
fn after_go(seed: u64, dir: &Path, index: &Path, now: Tree) {
    let index = json!({
        "dir": index,
        "folder": setting("ATTNSYNC_SHADOW_FOLDER_ID"),
        "home_device": setting("ATTNSYNC_SHADOW_DEVICE"),
    });
    let pair = Pair::prepare(
        Engine::Attnsync,
        dir.join("after-go"),
        TRIPWIRE,
        Some(index),
    );
    let root = pair.root(HOME);
    let mut run = Run::new(seed, vec![pair], now);
    // Go may not have got to what somebody changed just before the copy.
    let a_day_ago = SystemTime::now() - Duration::from_secs(24 * 60 * 60);
    let is_old = |path: &String| {
        let file = std::fs::symlink_metadata(root.join(path)).unwrap();
        file.modified().unwrap() < a_day_ago
    };
    let groups = run.draw_groups(GROUPS, |tree| {
        is_small(tree) && is_in_index(tree) && tree.keys().all(is_old)
    });
    assert_eq!(
        groups.len(),
        GROUPS,
        "too few folders that nobody changed today"
    );
    let started = Instant::now();
    run.round(
        &groups,
        When::AfterGo,
        SystemTime::now() - Duration::from_secs(10_000),
    )
    .expect("only this engine runs");
    run.check_all();
    println!(
        "changeover: {} acts, {} conflicts, equal after {:.0} s",
        run.acts,
        run.had_conflicts,
        started.elapsed().as_secs_f64()
    );
    stop(&mut run);
}

#[test]
#[ignore = "by hand on a copy of a real folder: scripts/shadow"]
fn shadow() {
    let dir = PathBuf::from(setting("ATTNSYNC_SHADOW_DIR"));
    let seed = seeds(1)[0];
    println!("ATTNSYNC_SIM_SEED={seed:#x}");
    let original = read_tree(&dir.join("go/home/notes"));
    println!("{} files, folders and links", original.len());

    println!(
        "| engine | what | machine | seconds | CPU s | MiB | peak MiB since start | threads | voluntary switches/s |\n\
         |---|---|---|---|---|---|---|---|---|"
    );
    let mut engines = [(Engine::Go, "go"), (Engine::Attnsync, "attnsync")];
    // The second one may find more in the cache of the disk.
    if seed % 2 == 1 {
        engines.reverse();
    }
    let pairs = engines.map(|(engine, name)| first_sync(engine, dir.join(name)));
    println!(
        "The programs of {:?} were idle while {:?} was measured. attnsync says itself when both \
         machines are in sync. For Go this test compares the counters of both, twice.",
        engines[0].0, engines[1].0
    );
    for pair in &pairs {
        let is_same = read_both(pair, "") == original;
        assert!(
            is_same,
            "{:?} changed files in the first sync",
            pair.engine()
        );
    }

    let mut run = Run::new(seed, pairs.into(), original.clone());
    let groups = run.draw_groups(GROUPS, is_small);
    assert_eq!(groups.len(), GROUPS, "too few folders to work in");
    let start = SystemTime::now() - Duration::from_secs(100_000);
    for round in 0..ROUNDS {
        let time = start + Duration::from_secs(1_000 * round as u64);
        let when = if round % 2 == 1 {
            When::Apart
        } else {
            When::Connected
        };
        if let Err(GoLost(story)) = run.round(&groups, when, time) {
            panic!("Go has other files, {story}");
        }
    }
    run.check_all();
    println!(
        "edits: {} acts, {} conflicts, equal",
        run.acts, run.had_conflicts
    );

    let (folder, files) = run.largest_folder();
    let root = run.pairs[0].root(HOME);
    let sizes = run.now.keys().filter(|path| is_under(path, &folder));
    let sizes = sizes.map(|path| std::fs::symlink_metadata(root.join(path)).unwrap());
    let size: u64 = sizes
        .filter(|meta| meta.is_file())
        .map(|meta| meta.len())
        .sum();
    for (engine, bytes) in run.move_while_apart(&folder, "moved by the shadow run") {
        println!(
            "{engine:?}: {files} files of {size} bytes moved while apart, {bytes} bytes sent, both ways together"
        );
    }
    run.check_all();
    stop(&mut run);

    after_go(seed, &dir, &dir.join("index"), original);
}
