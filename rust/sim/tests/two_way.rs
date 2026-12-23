//! The simulation proves itself on a small two-way engine: people write on every
//! machine, the correct engine passes every seed, and each planted defect is
//! caught, printed with its seed, and caught again when that seed replays.

mod small;

use attnsync_sim::{Fnv, Kind, Outcome, Plan, Rng, Stats, check, check_corpus, run, seeds};
use small::*;

const CORPUS: &str = "small";
const CORPUS_QUIET: &str = "small-quiet";
const CORPUS_CASES: &str = "small-cases";

/// Seeds the gate runs. CI adds fresh ones.
const FIXED_SEEDS: u64 = 64;

/// Seeds searched for each planted defect: a tripwire for a simulation that
/// stopped catching it.
const SEARCH: u64 = 1_000;

fn plan() -> Plan {
    Plan {
        outposts: 2,
        names: ["a", "b.md", "d", "d/x", "d/é y.md", "d/e/z"]
            .map(String::from)
            .to_vec(),
        everyone: true,
        // The small engine keeps what it knows in memory.
        crashes: false,
        silence: Some(SILENCE_LIMIT),
        sleeps: true,
        // Whoever cannot hear of a cut takes the silence limit to notice it, and
        // nothing else takes long: 63 s at most in 12,000 runs.
        converge_within: 2 * SILENCE_LIMIT,
        // No engine may need the clocks to agree.
        max_skew_ms: 5_000,
        ..Plan::default()
    }
}

/// Little happens and most names see one file only, so whatever an engine does to
/// it has no excuse.
fn quiet_plan() -> Plan {
    Plan {
        steps: 15,
        names: [
            "a",
            "b.md",
            "c",
            "d",
            "d/x",
            "d/é y.md",
            "d/e/z",
            "f",
            "g/h",
        ]
        .map(String::from)
        .to_vec(),
        ..plan()
    }
}

/// People also change the case of names. It has a plan of its own because the
/// ledger can say less then.
fn plan_with_case_renames() -> Plan {
    Plan {
        case_renames: true,
        // Its corpus is older than sleeps, and a seed draws something else with them.
        sleeps: false,
        ..plan()
    }
}

#[test]
fn the_correct_engine_passes() {
    check::<Small<CORRECT>>(CORPUS, &plan(), FIXED_SEEDS);
    check::<Small<CORRECT>>(CORPUS_QUIET, &quiet_plan(), FIXED_SEEDS);
}

#[test]
fn the_correct_engine_passes_with_case_renames() {
    check::<Small<CORRECT>>(CORPUS_CASES, &plan_with_case_renames(), FIXED_SEEDS);
}

#[test]
fn corpus_replays() {
    check_corpus::<Small<CORRECT>>(CORPUS, &plan());
    check_corpus::<Small<CORRECT>>(CORPUS_QUIET, &quiet_plan());
    check_corpus::<Small<CORRECT>>(CORPUS_CASES, &plan_with_case_renames());
}

/// A passing run proves nothing if nobody worked or no two people collided.
#[test]
fn the_runs_do_all_that_people_and_networks_do() {
    let mut all = Stats::default();
    for seed in seeds(FIXED_SEEDS) {
        all += run::<Small<CORRECT>>(seed, &plan_with_case_renames()).stats;
    }
    println!("{all:?}");
    for n in [
        all.writes,
        all.deletes,
        all.moves,
        all.case_renames,
        all.others,
        all.cuts,
        all.silences,
        all.conflict_copies,
    ] {
        assert!(n > 0, "{all:?}");
    }
}

/// Searches seeds until the defect shows as `kind`, and checks that the seed
/// fails the same way when it replays.
fn caught<const BUG: u8>(kind: Kind) -> Outcome {
    caught_in::<BUG>(&plan(), kind)
}

fn caught_in<const BUG: u8>(plan: &Plan, kind: Kind) -> Outcome {
    let mut rng = Rng::new(Fnv::of(b"planted defects"));
    for n in 1..=SEARCH {
        let seed = rng.next_u64();
        let out = run::<Small<BUG>>(seed, plan);
        if out.has(kind) {
            println!("caught by seed {n} of the search\n{out}");
            assert_eq!(run::<Small<BUG>>(seed, plan), out);
            return out;
        }
    }
    panic!("no seed of {SEARCH} caught the planted defect as {kind}");
}

/// The claim lasts only until the home's watcher reports the write, so it is
/// true again before anybody could look twice.
#[test]
fn catches_a_claim_that_the_homes_own_write_makes_false() {
    let out = caught::<CLAIMS_WHILE_IT_WRITES>(Kind::FalseInSync);
    let claim = out.failures.iter().find(|f| f.kind == Kind::FalseInSync);
    let detail = &claim.expect("just found").detail;
    assert!(detail.contains("an engine's own write"), "{out}");
}

#[test]
fn catches_a_claim_over_an_edit_that_the_outpost_hides() {
    caught::<HIDES_AN_EDIT>(Kind::FalseInSync);
}

#[test]
fn catches_a_claim_over_a_silent_link() {
    caught::<TRUSTS_SILENCE>(Kind::FalseInSync);
}

#[test]
fn catches_a_conflict_copy_that_a_lost_answer_makes() {
    caught::<FORGETS_ITS_OFFERS>(Kind::Returned);
}

#[test]
fn catches_a_version_that_gives_way_without_a_copy() {
    caught::<DROPS_THE_LOSER>(Kind::Lost);
}

#[test]
fn catches_a_deleted_file_that_comes_back() {
    caught::<FORGETS_WHAT_IT_GOT>(Kind::Returned);
}

#[test]
fn catches_a_delete_of_a_file_that_the_outpost_never_saw() {
    caught::<DELETES_UNSEEN>(Kind::GaveWay);
}

/// The connection was silent already when the home fell asleep, and nobody but
/// the wall clock knows for how long.
#[test]
fn catches_a_claim_of_a_home_that_has_just_woken() {
    caught::<FORGETS_ITS_SLEEP>(Kind::FalseInSync);
}

/// Two folders that nobody edits stay equal, so only the connection tells.
#[test]
fn catches_a_claim_about_an_outpost_that_is_gone() {
    let out = caught::<REMEMBERS_A_LOST_LINK>(Kind::FalseInSync);
    assert!(out.to_string().contains("serves no connection"), "{out}");
}

#[test]
fn catches_an_empty_folder_that_vanishes_everywhere() {
    caught_in::<TIDIES_UP>(&quiet_plan(), Kind::Lost);
}

#[test]
fn catches_a_conflict_copy_without_a_conflict() {
    caught_in::<COPIES_FOR_NOTHING>(&quiet_plan(), Kind::Renamed);
}

#[test]
fn catches_a_file_that_vanishes_for_a_moment() {
    caught::<REFETCHES_ALL>(Kind::TakenAway);
}

#[test]
fn catches_a_home_that_gives_up_the_name_in_a_conflict() {
    caught::<HOME_GIVES_WAY>(Kind::GaveWay);
}

#[test]
fn catches_a_wait_that_nothing_ends() {
    caught::<STALLS>(Kind::NotConverged);
}

#[test]
fn catches_a_file_that_is_cut_short() {
    caught::<READS_64_BYTES>(Kind::Unknown);
}

#[test]
fn catches_an_empty_file_that_is_skipped() {
    caught::<SKIPS_EMPTY_FILES>(Kind::Lost);
}

#[test]
fn catches_an_executable_bit_that_stays() {
    caught::<MISSES_A_LOST_BIT>(Kind::Lost);
}

/// As when people share a folder that each of them already has.
#[test]
fn catches_a_conflict_between_equal_files() {
    caught::<EQUAL_IS_A_CONFLICT>(Kind::GaveWay);
}
