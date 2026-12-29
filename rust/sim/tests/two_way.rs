//! The simulation proves itself on a small two-way engine: people write on every
//! machine, the correct engine passes every seed, and each planted defect is
//! caught, printed with its seed, and caught again when that seed replays.

mod small;

use attnsync_sim::{
    Act, Fnv, HOME, Item, Kind, MachineId, Outcome, Plan, Rng, Stats, Step, StorageConfig, Table,
    Turn, check, check_corpus, play, run, seeds,
};
use small::*;

const CORPUS: &str = "small";
const CORPUS_QUIET: &str = "small-quiet";
const CORPUS_CASES: &str = "small-cases";
const CORPUS_MOVES: &str = "small-moves";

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

/// The home moves, and some moves are rolled back. Tables are lost, and old ones come
/// back, with the old folder or without it.
fn plan_with_home_moves() -> Plan {
    Plan {
        home_moves: true,
        table_losses: true,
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
fn the_correct_engine_passes_with_home_moves() {
    check::<Small<CORRECT>>(CORPUS_MOVES, &plan_with_home_moves(), FIXED_SEEDS);
}

#[test]
fn corpus_replays() {
    check_corpus::<Small<CORRECT>>(CORPUS, &plan());
    check_corpus::<Small<CORRECT>>(CORPUS_QUIET, &quiet_plan());
    check_corpus::<Small<CORRECT>>(CORPUS_CASES, &plan_with_case_renames());
    check_corpus::<Small<CORRECT>>(CORPUS_MOVES, &plan_with_home_moves());
}

/// Nor if the home never moved, or no move was undone or refused.
#[test]
fn the_runs_do_all_that_can_become_of_a_move() {
    let mut all = Stats::default();
    for seed in seeds(FIXED_SEEDS) {
        all += run::<Small<CORRECT>>(seed, &plan_with_home_moves()).stats;
    }
    println!("{all:?}");
    for n in [
        all.takeovers,
        all.refused_takeovers,
        all.rollbacks,
        all.alone,
        all.homes_restored,
    ] {
        assert!(n > 0, "{all:?}");
    }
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

#[test]
fn catches_a_home_that_writes_its_agreed_list() {
    caught_in::<WRITES_ITS_LIST_AS_HOME>(&plan_with_home_moves(), Kind::FalseTable);
}

#[test]
fn catches_a_freeze_that_does_not_look_again() {
    caught_in::<FREEZES_LATE>(&plan_with_home_moves(), Kind::Lost);
}

#[test]
fn catches_an_outpost_that_says_it_has_what_is_to_come() {
    caught_in::<SAYS_IT_HAS_WHAT_IS_TO_COME>(&plan_with_home_moves(), Kind::NotConverged);
}

#[test]
fn catches_an_outpost_that_says_it_has_what_it_only_offered() {
    caught_in::<SAYS_IT_HAS_WHAT_IT_OFFERED>(&plan_with_home_moves(), Kind::NotConverged);
}

fn write(m: MachineId, path: &str, content: &str) -> Step {
    let act = Act::Write {
        path: path.into(),
        content: content.into(),
        by_rename: false,
    };
    Step::Person(m, act)
}

/// The correct engine passes the script, and the one with the defect fails it as `kind`.
fn caught_by<const BUG: u8>(script: &[Step], kind: Kind) -> Outcome {
    let out = play::<Small<CORRECT>>(1, &plan_with_home_moves(), script);
    assert!(!out.failed(), "the correct engine: {out}");
    let wrong = play::<Small<BUG>>(1, &plan_with_home_moves(), script);
    assert!(wrong.has(kind), "the planted defect did not show: {wrong}");
    out
}

/// How many files of the home hold `content`.
fn times_there(out: &Outcome, content: &str) -> usize {
    let holds =
        |item: &&Item| matches!(item, Item::File { content: c, .. } if c == content.as_bytes());
    out.home.values().filter(holds).count()
}

/// A person deletes one of two equal copies. The other one must stay.
#[test]
fn catches_the_loss_of_the_other_one_of_two_equal_copies() {
    let edit = "there twice";
    let copy = "a.sync-conflict-m1-deadbeef";
    let script = [
        Step::Silence(1),
        write(1, "a", edit),
        write(1, copy, edit),
        delete(1, copy),
        write(HOME, "a", "the home's"),
        Step::Silence(1),
        Step::Wait(4_000),
    ];
    let out = caught_by::<DROPS_THE_LOSER>(&script, Kind::Lost);
    assert_eq!(times_there(&out, edit), 1);
}

/// A silent link speaks for a moment and is silent again. Outpost 2 hears a ping that was on
/// its way, or it has given up the link and dials again. Either way its deadline begins again,
/// and until then it cannot know.
#[test]
fn a_silent_link_that_speaks_for_a_moment_gets_another_deadline() {
    let limit = u64::try_from(SILENCE_LIMIT.as_millis()).expect("milliseconds");
    let half: &[Step] = &[Step::Wait(limit / 2), Step::Silence(2)];
    for until_it_speaks in [half, &[Step::Wait(limit)]] {
        let script = [
            &[Step::Silence(2)],
            until_it_speaks,
            &[
                Step::Wait(1),
                Step::Silence(2),
                write(HOME, "a", "news"),
                Step::Wait(limit * 2 / 3),
            ],
        ]
        .concat();
        let out = play::<Small<CORRECT>>(1, &plan_with_home_moves(), &script);
        assert!(!out.failed(), "after {until_it_speaks:?}: {out}");
        assert_eq!(out.stats.silences, 2);
    }
}

const MOVED: [Step; 3] = [
    Step::Move(Turn::Begin(1)),
    Step::Move(Turn::TakeOver),
    Step::Wait(1_000),
];

/// The third outpost past the counter. Outpost 2 agrees with the home on an edit, and then
/// the home gets a backup from before it. The home moves. The new one must not take what
/// outpost 2 says for something it knows: the edit would give way to the older version.
#[test]
fn catches_trust_in_a_term_past_its_end() {
    let edit = "agreed after the backup";
    let script = [
        Step::Table(HOME, Table::Saved),
        Step::Silence(1),
        write(2, "a", edit),
        Step::Wait(1_000),
        Step::Silence(2),
        Step::Table(HOME, Table::AllRestored),
        Step::Silence(1),
        Step::Wait(1_000),
    ];
    let back = [Step::Silence(2), Step::Wait(1_000)];
    let script = [&script[..], &MOVED, &back].concat();
    let out = caught_by::<TRUSTS_A_WHOLE_TERM>(&script, Kind::Lost);
    assert_eq!(out.stats.past_the_end, 1);
    assert_eq!(times_there(&out, edit), 1);
}

/// The same without the move, and the home goes on in the term of the backup. It counts to
/// where outpost 2 was, with something else there.
#[test]
fn catches_a_term_that_goes_on_after_a_backup() {
    let edit = "agreed after the backup";
    let script = [
        Step::Table(HOME, Table::Saved),
        Step::Silence(1),
        write(2, "a", edit),
        Step::Wait(1_000),
        Step::Silence(2),
        Step::Table(HOME, Table::AllRestored),
        write(HOME, "b.md", "one"),
        Step::Wait(1_000),
        write(HOME, "b.md", "two"),
        Step::Wait(1_000),
        Step::Silence(2),
        Step::Silence(1),
        Step::Wait(1_000),
    ];
    let out = caught_by::<KEEPS_ITS_TERM>(&script, Kind::Lost);
    assert_eq!(times_there(&out, edit), 1);
}

/// The backup is made after one edit and just before another, and the home's next scan sees
/// both. So does the first scan after the backup is put back, but only one is there then.
/// If the old term ended after that scan, both states would have one counter.
#[test]
fn catches_a_term_that_ends_after_the_first_scan() {
    let edit = "just after the backup";
    let there_and_back = [&MOVED[..], &[Step::Move(Turn::RollBack), Step::Wait(1_000)]].concat();
    let script = [
        Step::Silence(1),
        write(HOME, "b.md", "just before the backup"),
        Step::Table(HOME, Table::Saved),
        write(HOME, "a", edit),
        Step::Wait(1_000),
        Step::Silence(2),
        Step::Table(HOME, Table::AllRestored),
        Step::Silence(1),
        Step::Wait(1_000),
        Step::Silence(2),
        Step::Wait(1_000),
    ];
    let script = [there_and_back, script.to_vec()].concat();
    let out = caught_by::<ENDS_ITS_TERM_LATE>(&script, Kind::Lost);
    assert_eq!(times_there(&out, edit), 1);
}

#[test]
fn catches_a_target_that_does_not_take_over() {
    caught_by::<REFUSES_TO_TAKE_OVER>(&MOVED, Kind::NotConverged);
}

fn delete(m: MachineId, path: &str) -> Step {
    let entries = vec![(path.into(), false)];
    Step::Person(m, Act::Delete { entries })
}

const ROLLED_BACK: [Step; 2] = [Step::Move(Turn::RollBack), Step::Wait(1_000)];

/// The target's list from before the move still counts after a rollback: a file that a person
/// deleted there meanwhile stays deleted.
#[test]
fn catches_a_target_that_gives_the_home_back_without_its_list() {
    let deleted = [delete(1, "a"), Step::Wait(1_000)];
    let script = [&MOVED[..], &deleted, &ROLLED_BACK].concat();
    caught_by::<GIVES_BACK_WITHOUT_ITS_LIST>(&script, Kind::Returned);
}

/// Outpost 2 brings the old home a file that the target made. Then a person replaces it at one
/// of the two, which the other cannot know when the target comes back. So the file is still
/// there, or a conflict copy of it, also when no other machine has it.
#[test]
fn what_a_target_made_can_come_back_with_it() {
    let version = "by the target";
    let script = |act: &Step, is_restored: bool| {
        let begins = [Step::Table(2, Table::Saved)];
        let mut script = [&begins, &MOVED[..]].concat();
        script.extend([
            write(1, "b.md", version),
            Step::Wait(1_000),
            Step::Move(Turn::ResumeAlone),
            Step::Wait(1_000),
        ]);
        if is_restored {
            script.push(Step::Table(2, Table::AllRestored));
        }
        script.extend([
            act.clone(),
            Step::Wait(1_000),
            Step::Move(Turn::GiveBack),
            Step::Wait(1_000),
        ]);
        script
    };
    let on_top = write(HOME, "b.md", "on top of it");
    for act in [&on_top, &delete(1, "b.md")] {
        for is_restored in [false, true] {
            let script = script(act, is_restored);
            let out = play::<Small<CORRECT>>(1, &plan_with_home_moves(), &script);
            assert!(!out.failed(), "{act:?}, {is_restored}: {out}");
            assert_eq!(times_there(&out, version), 1);
        }
    }
    // Only the older one may become the copy.
    caught_by::<TAKES_THE_NAME>(&script(&on_top, true), Kind::GaveWay);
}

/// The target sends a file, and a person replaces it there just before the rollback. The old
/// version can still arrive at outpost 2, which then has no list that says what became of it.
#[test]
fn what_a_target_sent_can_arrive_after_the_rollback() {
    let mut arrived = 0;
    for ms in 0..40 {
        let script = [
            Step::Silence(2),
            write(1, "b.md", "sent"),
            Step::Wait(1_000),
            Step::Silence(2),
            Step::Wait(ms),
            write(1, "b.md", "on top of it"),
            Step::Move(Turn::ResumeAlone),
            Step::Wait(1_000),
            Step::Move(Turn::GiveBack),
            Step::Wait(1_000),
        ];
        let script = [&MOVED[..], &script].concat();
        let out = play::<Small<CORRECT>>(1, &plan_with_home_moves(), &script);
        assert!(!out.failed(), "replaced after {ms} ms: {out}");
        arrived += times_there(&out, "sent");
    }
    println!("it arrived in {arrived} of 40 moments");
    assert!(arrived > 0);
}

/// The home sends a file to outpost 2, which has a slow disk, and then goes back to a backup from
/// before it. A person replaces the file on outpost 1, just before that or just after. The old
/// version arrives at outpost 2 all the same, when no other machine has it any more, and nobody
/// can tell outpost 2 what became of it.
#[test]
fn what_a_home_sent_can_arrive_after_its_loss() {
    let slow = StorageConfig {
        max_latency_us: 100_000,
        ..StorageConfig::default()
    };
    let plan = Plan {
        disks: vec![StorageConfig::default(), StorageConfig::default(), slow],
        ..plan_with_home_moves()
    };
    let replace = write(1, "b.md", "on top of it");
    let restored = Step::Table(HOME, Table::AllRestored);
    // The home hears of the new version first, or never.
    let before = [replace.clone(), Step::Wait(100), restored.clone()];
    let after = [restored, replace, Step::Wait(0)];
    for (then, ms) in [before, after]
        .iter()
        .flat_map(|then| (0..200).step_by(20).map(move |ms| (then, ms)))
    {
        let begins = [
            Step::Table(HOME, Table::Saved),
            Step::Silence(2),
            write(1, "b.md", "sent"),
            Step::Wait(1_000),
            Step::Silence(2),
            Step::Wait(ms),
        ];
        let script = [&begins[..], then, &[Step::Wait(5_000)]].concat();
        let out = play::<Small<CORRECT>>(1, &plan, &script);
        assert!(!out.failed(), "{then:?} after {ms} ms: {out}");
        if ms > 0 {
            assert_eq!(times_there(&out, "sent"), 1, "{then:?} after {ms} ms");
        }
    }
}

/// The home never had the file, so it cannot be on its way from it, whether a person deleted it
/// before the home lost its table or after.
#[test]
fn catches_an_old_version_that_a_home_without_a_table_never_had() {
    let lost = Step::Table(HOME, Table::Lost);
    for then in [
        [delete(1, "b.md"), Step::Wait(1_000), lost.clone()],
        [lost, delete(1, "b.md"), Step::Wait(0)],
    ] {
        let begins = [
            Step::Silence(1),
            write(1, "b.md", "only here"),
            Step::Wait(1_000),
        ];
        let ends = [Step::Silence(1), Step::Wait(3_000)];
        let script = [&begins[..], &then, &ends].concat();
        caught_by::<PUTS_BACK_WHAT_IS_GONE>(&script, Kind::Returned);
    }
}

/// All agreed that the file is gone before the home lost its table, so nothing can still be on
/// its way.
#[test]
fn catches_an_old_version_from_before_all_last_agreed() {
    let script = [
        write(1, "b.md", "deleted"),
        Step::Wait(1_000),
        delete(1, "b.md"),
        Step::Wait(3_000),
        Step::Table(HOME, Table::Lost),
        Step::Wait(3_000),
    ];
    caught_by::<PUTS_BACK_WHAT_IS_GONE>(&script, Kind::Returned);
}

/// Outpost 2 was in sync after the delete, so the file cannot be on its way to it. Outpost 1 is
/// silent and never had the file, so they have not all agreed that it is gone.
#[test]
fn catches_an_old_version_from_before_the_outpost_was_last_in_sync() {
    let script = [
        Step::Silence(1),
        write(2, "b.md", "deleted"),
        Step::Wait(1_000),
        delete(2, "b.md"),
        Step::Wait(1_000),
        Step::Table(HOME, Table::Lost),
        Step::Wait(3_000),
        Step::Silence(1),
        Step::Wait(1_000),
    ];
    caught_by::<PUTS_BACK_WHAT_IS_GONE>(&script, Kind::Returned);
}

/// An outpost that is in sync with the home after the loss gets nothing from before it any
/// more. Outpost 2 is silent, so the loss is not over yet.
#[test]
fn catches_an_old_version_that_arrives_once_the_outpost_is_in_sync() {
    let script = [
        Step::Silence(2),
        write(1, "b.md", "deleted"),
        Step::Wait(1_000),
        delete(1, "b.md"),
        Step::Wait(1_000),
        Step::Table(HOME, Table::Lost),
        Step::Wait(1_000),
        Step::Wait(3_000),
        Step::Silence(2),
        Step::Wait(1_000),
    ];
    caught_by::<PUTS_BACK_WHAT_IS_GONE_LATE>(&script, Kind::Returned);
}

/// Nothing is on its way to an outpost that has just lost its list. So what it gets then comes
/// from the home, and may not be what a person has deleted there. Outpost 1 is silent, so the
/// loss is not over yet.
#[test]
fn catches_a_home_that_sends_an_outpost_without_a_list_what_is_gone() {
    let script = [
        Step::Silence(1),
        write(HOME, "b.md", "deleted long ago"),
        Step::Wait(1_000),
        delete(HOME, "b.md"),
        Step::Wait(1_000),
        Step::Table(2, Table::Lost),
        Step::Wait(1_000),
        Step::Silence(1),
        Step::Wait(1_000),
    ];
    caught_by::<SENDS_WHAT_IS_GONE>(&script, Kind::Returned);
}

/// Outpost 2 is put back from a backup and loses a file that both homes have. The target sends
/// it again just before the rollback, and people replace it on both homes. When it arrives,
/// nobody else has it any more, and outpost 2 has no list that says what became of it.
#[test]
fn what_an_outpost_gets_back_can_arrive_after_the_rollback() {
    let mut arrived = 0;
    for ms in 0..12 {
        let script = [
            Step::Table(2, Table::Saved),
            write(HOME, "b.md", "sent"),
            Step::Wait(1_000),
            Step::Move(Turn::Begin(1)),
            Step::Move(Turn::TakeOver),
            Step::Wait(1_000),
            Step::Table(2, Table::AllRestored),
            Step::Silence(2),
            Step::Wait(1_000),
            Step::Silence(2),
            Step::Wait(ms),
            write(1, "b.md", "by the target"),
            write(HOME, "b.md", "by the old home"),
            Step::Move(Turn::ResumeAlone),
            Step::Wait(1_000),
            Step::Move(Turn::GiveBack),
            Step::Wait(2_000),
        ];
        let out = play::<Small<CORRECT>>(1, &plan_with_home_moves(), &script);
        assert!(!out.failed(), "replaced after {ms} ms: {out}");
        arrived += times_there(&out, "sent");
    }
    println!("it arrived in {arrived} of 12 moments");
    assert!(arrived > 0);
}

/// The same, but the bytes on the old home are still those. So outpost 2 and the old home agree
/// on them, and what the target or a person at the old home did to the file replaces it.
#[test]
fn catches_an_old_version_that_the_old_home_still_had() {
    let made_executable = Act::SetExecutable {
        path: "b.md".into(),
        exec: true,
    };
    let acts = [
        (write(1, "b.md", "by the target"), true),
        (Step::Person(HOME, made_executable), false),
    ];
    for ((act, by_target), ms) in acts.iter().flat_map(|act| (0..9).map(move |ms| (act, ms))) {
        let script = [
            Step::Table(2, Table::Saved),
            write(HOME, "b.md", "sent"),
            Step::Wait(1_000),
            Step::Move(Turn::Begin(1)),
            Step::Move(Turn::TakeOver),
            Step::Wait(1_000),
            Step::Table(2, Table::AllRestored),
            Step::Silence(2),
            Step::Wait(1_000),
            Step::Silence(2),
            Step::Wait(ms),
            act.clone(),
            Step::Move(Turn::ResumeAlone),
            Step::Wait(1_000),
            Step::Move(Turn::GiveBack),
            Step::Wait(2_000),
        ];
        caught_by::<KEEPS_THE_OLD_VERSION>(&script, Kind::Returned);
        if *by_target {
            caught_by::<GIVES_BACK_WITHOUT_ITS_LIST>(&script, Kind::Returned);
        }
    }
}

/// People delete the file on both homes before the target takes over, so the target cannot have
/// sent it.
#[test]
fn catches_a_home_that_sends_what_the_target_never_had_as_the_home() {
    let script = [
        Step::Silence(2),
        write(HOME, "b.md", "gone"),
        Step::Wait(1_000),
        Step::Move(Turn::Begin(1)),
        Step::Wait(500),
        delete(HOME, "b.md"),
        delete(1, "b.md"),
        Step::Move(Turn::TakeOver),
        Step::Silence(2),
        Step::Wait(1_000),
        Step::Wait(1_000),
        Step::Move(Turn::RollBack),
        Step::Wait(3_000),
    ];
    caught_by::<SENDS_WHAT_IS_GONE>(&script, Kind::Returned);
}

/// Once the target is in sync after the rollback, it knows all that it holds: what it hears of
/// then, and what it made as the home. Outpost 2 is silent, so that the rollback is not over.
#[test]
fn catches_a_target_that_keeps_what_was_replaced_after_a_rollback() {
    let then = [
        Step::Wait(1_000),
        write(HOME, "b.md", "new"),
        Step::Wait(1_000),
        Step::Silence(2),
        Step::Wait(1_000),
    ];
    let hears_of_it = [&ROLLED_BACK[..], &[write(HOME, "b.md", "old")]].concat();
    let made_it = [
        &[write(1, "b.md", "old"), Step::Wait(1_000)],
        &ROLLED_BACK[..],
    ]
    .concat();
    for old in [hears_of_it, made_it] {
        let script = [&[Step::Silence(2)], &MOVED[..], &old, &then].concat();
        caught_by::<KEEPS_THE_OLD_VERSION>(&script, Kind::Returned);
    }
}

/// Outpost 2 never meets the target. What it did meanwhile counts after the rollback.
#[test]
fn catches_a_home_that_resumes_without_the_terms_before() {
    let script = [
        Step::Move(Turn::Begin(1)),
        Step::Silence(2),
        Step::Move(Turn::TakeOver),
        delete(2, "a"),
    ];
    let script = [&script[..], &ROLLED_BACK].concat();
    caught_by::<RESUMES_WITHOUT_THE_TERMS>(&script, Kind::Returned);
}

/// A person at the target gives a new file another executable bit, and the closed old home
/// gets another file there. After the rollback the bit can give way, but not the bytes.
#[test]
fn catches_the_loss_of_bytes_with_a_new_executable_bit() {
    let bit = Act::SetExecutable {
        path: "b.md".into(),
        exec: true,
    };
    let made = [
        write(1, "b.md", "only at the target"),
        Step::Wait(1_000),
        Step::Person(1, bit),
        Step::Wait(1_000),
        write(HOME, "b.md", "at the closed old home"),
    ];
    let script = [&MOVED[..], &made, &ROLLED_BACK].concat();
    caught_by::<DROPS_THE_LOSER>(&script, Kind::Lost);
}

fn make_executable(m: MachineId, path: &str) -> Step {
    let path = path.into();
    Step::Person(m, Act::SetExecutable { path, exec: true })
}

/// A person makes a file executable just before the home loses its table, and the bit gives
/// way. Then every machine goes back to a backup from before the file, and its bytes go too.
/// Outpost 2 is silent, so that they do not all agree in between.
#[test]
fn bytes_can_go_with_a_backup_after_their_bit_gave_way() {
    let script = [
        Step::Table(HOME, Table::Saved),
        Step::Table(1, Table::Saved),
        Step::Table(2, Table::Saved),
        write(1, "b.md", "newer than the backups"),
        Step::Wait(1_000),
        Step::Silence(2),
        make_executable(1, "b.md"),
        Step::Table(HOME, Table::Lost),
        Step::Wait(3_000),
        // Nobody sends it to one that has gone back already.
        Step::Silence(1),
        Step::Table(HOME, Table::AllRestored),
        Step::Table(1, Table::AllRestored),
        Step::Table(2, Table::AllRestored),
        Step::Silence(1),
        Step::Silence(2),
        Step::Wait(3_000),
    ];
    let out = play::<Small<CORRECT>>(1, &plan_with_home_moves(), &script);
    assert!(!out.failed(), "{out}");
    assert_eq!(times_there(&out, "newer than the backups"), 0);
}

/// Two machines go back to a backup and lose a file, but the third still has it, and made it
/// executable. So its bytes have to stay.
#[test]
fn catches_the_loss_of_bytes_that_a_backup_left_with_another_bit() {
    let script = [
        write(HOME, "b.md", "old"),
        Step::Wait(1_000),
        Step::Table(HOME, Table::Saved),
        Step::Table(1, Table::Saved),
        write(HOME, "b.md", "new"),
        Step::Wait(1_000),
        Step::Silence(2),
        make_executable(2, "b.md"),
        Step::Table(1, Table::AllRestored),
        Step::Table(HOME, Table::AllRestored),
        Step::Silence(2),
        Step::Wait(3_000),
    ];
    let out = caught_by::<DROPS_THE_LOSER>(&script, Kind::Lost);
    assert_eq!(times_there(&out, "new"), 1);
}

/// What a rollback excuses is over once all are in sync again.
#[test]
fn catches_an_old_version_that_comes_back_after_a_rollback() {
    let after = [
        Step::Move(Turn::RollBack),
        Step::Wait(2_000),
        write(1, "a", "after the rollback"),
        Step::Wait(3_000),
    ];
    let script = [&MOVED[..], &after].concat();
    caught_by::<KEEPS_THE_OLD_VERSION>(&script, Kind::Returned);
}

/// The target goes back to a backup after the home froze. It lacks an edit then that outpost
/// 2 has, so it must not become the home.
#[test]
fn catches_a_target_that_does_not_hold_what_the_home_froze_at() {
    let edit = "after the target's backup";
    let script = [
        Step::Table(1, Table::Saved),
        write(2, "a", edit),
        Step::Wait(1_000),
        Step::Move(Turn::Begin(1)),
        Step::Wait(1_000),
        Step::Table(1, Table::AllRestored),
        Step::Move(Turn::TakeOver),
        Step::Wait(1_000),
    ];
    let out = caught_by::<TAKES_OVER_BLINDLY>(&script, Kind::Lost);
    assert_eq!(out.stats.refused_takeovers, 1);
    assert_eq!(times_there(&out, edit), 1);
}

/// Outpost 2 loses the answer to an offer that the old home accepted, and asks the new home.
/// If that does not know, outpost 2 makes a conflict copy of what it had offered.
#[test]
fn catches_a_move_that_forgets_what_was_accepted() {
    let mut caught = 0;
    for ms in 0..200 {
        let script = [
            write(2, "a", "offered"),
            Step::Wait(ms),
            Step::Silence(2),
            Step::Wait(1_000),
        ];
        let after = [
            write(1, "a", "on top of it"),
            Step::Wait(1_000),
            Step::Silence(2),
            Step::Wait(1_000),
        ];
        let script = [&script[..], &MOVED, &after].concat();
        let out = play::<Small<CORRECT>>(1, &plan_with_home_moves(), &script);
        assert!(!out.failed(), "silent after {ms} ms: {out}");
        let wrong = play::<Small<FORGETS_WHAT_WAS_TAKEN>>(1, &plan_with_home_moves(), &script);
        caught += usize::from(wrong.has(Kind::Returned));
    }
    println!("caught in {caught} of 200 moments");
    assert!(caught > 0);
}
