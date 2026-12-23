//! The simulation proves itself on a trivial copier: the correct copier passes
//! every seed, and each planted bug is caught, printed with its seed, and
//! caught again when that seed replays (C401).

mod copier;

use attnsync_sim::{
    Fnv, Kind, Outcome, Plan, Rng, StorageConfig, block_on, check, check_corpus, corpus_seeds, run,
};
use copier::{
    CORRECT, Copier, IN_SYNC_IGNORES_WATCHER, LEAKS_A_TASK, RECORDS_BEFORE_PLACING, SPINS,
};
use tokio_util::task::TaskTracker;

/// The corpus folder of the copier's seeds.
const CORPUS: &str = "copier";

/// Seeds the gate runs. CI adds fresh ones.
const FIXED_SEEDS: u64 = 64;

/// Seeds searched for each planted bug. Every bug below is found within the
/// first few; this is a tripwire for a harness that stopped catching it.
const SEARCH: u64 = 200;

fn plan() -> Plan {
    // The trivial copier fixture checks `watch.pending()` synchronously without
    // calling `watch.barrier()`, so it opts out of simulated kernel watch lag.
    // Real engines use `StorageConfig::default()` which has non-zero watch lag.
    Plan {
        outposts: 2,
        storage: StorageConfig {
            watch_lag_us: 0,
            ..StorageConfig::default()
        },
        ..Plan::default()
    }
}

#[test]
fn correct_copier_passes() {
    check::<Copier<CORRECT>>(CORPUS, &plan(), FIXED_SEEDS);
}

#[test]
fn corpus_replays() {
    check_corpus::<Copier<CORRECT>>(CORPUS, &plan());
}

#[test]
fn a_seed_replays_the_same_run() {
    for seed in [1, 2, 3] {
        assert_eq!(
            run::<Copier<CORRECT>>(seed, &plan()),
            run::<Copier<CORRECT>>(seed, &plan())
        );
    }
}

/// Seeds for the planted bugs, drawn apart from the fixed seeds so a seed the
/// corpus keeps for a bug is not one the gate runs anyway.
fn search_seeds() -> impl Iterator<Item = u64> {
    let mut rng = Rng::new(Fnv::of(b"planted bugs"));
    (0..SEARCH).map(move |_| rng.next_u64())
}

/// Searches seeds until the bug shows as `kind`, prints the failing seed, and
/// checks that replaying it fails the same way.
fn caught<const BUG: u8>(kind: Kind) -> Outcome {
    let plan = plan();
    for seed in search_seeds() {
        let out = run::<Copier<BUG>>(seed, &plan);
        if out.has(kind) {
            println!("{out}");
            assert_eq!(
                run::<Copier<BUG>>(seed, &plan),
                out,
                "replaying seed {seed:#x} must fail the same way"
            );
            return out;
        }
    }
    panic!("no seed of {SEARCH} caught the planted bug as {kind}");
}

#[test]
fn catches_a_file_dropped_by_a_crash_between_two_writes() {
    let out = caught::<RECORDS_BEFORE_PLACING>(Kind::Lost);
    assert!(
        out.has(Kind::Diverged),
        "the dropped file never comes back: {out}"
    );
}

#[test]
fn catches_in_sync_while_a_file_differs() {
    caught::<IN_SYNC_IGNORES_WATCHER>(Kind::FalseInSync);
}

#[test]
fn catches_a_task_left_running() {
    caught::<LEAKS_A_TASK>(Kind::TaskLeak);
}

/// Paused time moves only when every task waits, so an engine that loops
/// without waiting would hang the run; the simulation fails it instead.
#[test]
#[should_panic(expected = "a task loops without waiting")]
fn catches_an_engine_that_spins() {
    run::<Copier<SPINS>>(0, &plan());
}

/// Each seed the corpus keeps for a planted bug still fails on every run with
/// that bug, and passes without it (`corpus_replays`).
#[test]
fn corpus_seeds_still_catch_their_bugs() {
    let plan = plan();
    let kept: Vec<(u64, String)> = corpus_seeds(CORPUS)
        .into_iter()
        .map(|s| (s, corpus_note(s)))
        .collect();
    for (bug, label) in [
        (RECORDS_BEFORE_PLACING, "records-before-placing"),
        (IN_SYNC_IGNORES_WATCHER, "in-sync-ignores-watcher"),
        (LEAKS_A_TASK, "leaks-a-task"),
    ] {
        let seeds: Vec<u64> = kept
            .iter()
            .filter(|(_, note)| note.contains(&format!("caught: {label}")))
            .map(|(s, _)| *s)
            .collect();
        assert!(!seeds.is_empty(), "the corpus keeps no seed for {label}");
        for seed in seeds {
            let out = match bug {
                RECORDS_BEFORE_PLACING => run::<Copier<RECORDS_BEFORE_PLACING>>(seed, &plan),
                IN_SYNC_IGNORES_WATCHER => run::<Copier<IN_SYNC_IGNORES_WATCHER>>(seed, &plan),
                _ => run::<Copier<LEAKS_A_TASK>>(seed, &plan),
            };
            assert!(
                out.failed(),
                "corpus seed {seed:016x} no longer catches {label}"
            );
        }
    }
}

#[expect(
    clippy::disallowed_methods,
    reason = "reads the corpus committed in the repository"
)]
fn corpus_note(seed: u64) -> String {
    let path = format!(
        "{}/../corpus/sim/{CORPUS}/{seed:016x}",
        env!("CARGO_MANIFEST_DIR")
    );
    std::fs::read_to_string(path).unwrap_or_default()
}

/// A task that panics just ends, and nobody waits for its result. An engine has
/// broken one of its own rules then, whatever the folders look like.
#[test]
#[should_panic(expected = "a spawned task panicked")]
fn catches_a_task_that_panics() {
    block_on(0, async {
        let tracker = TaskTracker::new();
        tracker.spawn(async { panic!("a rule of the engine is broken") });
        tracker.close();
        tracker.wait().await;
    });
}
