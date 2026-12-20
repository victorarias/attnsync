//! Which seeds a test runs, and the corpus of seeds that once failed (D4).

use std::path::PathBuf;

use crate::driver::{Outcome, Plan, System, run};
use crate::rng::{Fnv, Rng};

/// Replay one seed: `ATTNSYNC_SIM_SEED=0x…`.
const SEED: &str = "ATTNSYNC_SIM_SEED";
/// Fresh seeds, drawn from this text (CI gives the commit).
const SEED_BASE: &str = "ATTNSYNC_SIM_SEED_BASE";
/// How many fresh seeds to draw.
const SEED_COUNT: &str = "ATTNSYNC_SIM_SEEDS";

fn parse_seed(s: &str) -> u64 {
    let s = s.trim();
    let hex = s.strip_prefix("0x").unwrap_or(s);
    u64::from_str_radix(hex, 16).unwrap_or_else(|_| panic!("{s:?} is not a seed in hex"))
}

/// The seeds a test runs: only `ATTNSYNC_SIM_SEED` when it is set; otherwise
/// the fixed seeds `0..fixed`, and when `ATTNSYNC_SIM_SEED_BASE` is set,
/// `ATTNSYNC_SIM_SEEDS` more drawn from it.
pub fn seeds(fixed: u64) -> Vec<u64> {
    if let Ok(s) = std::env::var(SEED) {
        return vec![parse_seed(&s)];
    }
    let mut seeds: Vec<u64> = (0..fixed).collect();
    if let Ok(base) = std::env::var(SEED_BASE) {
        let count: u64 = std::env::var(SEED_COUNT)
            .ok()
            .map(|n| {
                n.parse()
                    .unwrap_or_else(|_| panic!("{SEED_COUNT}={n:?} is not a count"))
            })
            .unwrap_or(fixed);
        let mut rng = Rng::new(Fnv::of(base.as_bytes()));
        seeds.extend((0..count).map(|_| rng.next_u64()));
    }
    seeds
}

fn corpus_dir(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../corpus/sim")
        .join(name)
}

/// The seeds committed under `rust/corpus/sim/<name>/`, one file per seed,
/// named by the seed in 16 hex digits. Other files are skipped.
#[expect(
    clippy::disallowed_methods,
    reason = "reads the corpus committed in the repository"
)]
pub fn corpus_seeds(name: &str) -> Vec<u64> {
    let Ok(entries) = std::fs::read_dir(corpus_dir(name)) else {
        return Vec::new();
    };
    let mut seeds: Vec<u64> = entries
        .filter_map(|e| e.ok()?.file_name().into_string().ok())
        .filter(|n| n.len() == 16)
        .filter_map(|n| u64::from_str_radix(&n, 16).ok())
        .collect();
    seeds.sort_unstable();
    seeds
}

/// The command that replays `seed` in the test running now.
pub(crate) fn replay(seed: u64) -> String {
    let pkg = std::env::var("CARGO_PKG_NAME").unwrap_or_else(|_| "<package>".into());
    let test = std::thread::current().name().unwrap_or("<test>").to_owned();
    format!("{SEED}={seed:#018x} cargo test -p {pkg} -- {test} --exact")
}

fn report(out: &Outcome, corpus: &str) -> String {
    format!(
        "{out}\nreplay: {}\nkeep it: commit an empty file rust/corpus/sim/{corpus}/{:016x}, or one that says what it caught",
        replay(out.seed),
        out.seed
    )
}

/// Runs the seeds of [`seeds`] and panics at the first that fails, with the
/// line that replays it.
pub fn check<S: System>(corpus: &str, plan: &Plan, fixed: u64) {
    for seed in seeds(fixed) {
        let out = run::<S>(seed, plan);
        assert!(!out.failed(), "{}", report(&out, corpus));
    }
}

/// Runs every seed in the corpus. A seed stays there for good.
pub fn check_corpus<S: System>(corpus: &str, plan: &Plan) {
    for seed in corpus_seeds(corpus) {
        let out = run::<S>(seed, plan);
        assert!(
            !out.failed(),
            "a corpus seed fails again\n{}",
            report(&out, corpus)
        );
    }
}
