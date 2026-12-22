//! The simulation: the real engine code on in-memory disks, links and clocks
//! with faults, driven by one seed (D2, D4, D8).
//!
//! A run starts a home and its outposts, each with its own [`Storage`] and
//! [`SimClock`], connects each outpost to the home with a [`SimLink`], and
//! takes `Plan::steps` steps drawn from the seed: the workload writes and
//! deletes files (recorded in the [`Ledger`]), a machine crashes or loses
//! every write it did not sync, a write tears or fails, a connection breaks
//! after some byte, or time passes. After every step, each "in sync" the home
//! states is checked against the simulated disks themselves. Then faults stop,
//! the engines must converge, the folders must be equal, every last content in
//! the ledger must be in place, and every task must end when its engine is
//! told to stop.
//!
//! A run repeats exactly from its seed: one thread, tokio's paused time, and
//! tokio's random choices seeded (`rust/.cargo/config.toml`). Engine code
//! keeps that true by reaching the disk, the peer and the clock only through
//! the traits, and by never iterating a `HashMap` (`rust/clippy.toml`). Work
//! sent to a real thread would make runs differ: anything that runs off the
//! runtime goes behind a trait the simulation replaces.
//!
//! An engine implements [`System`]. Its tests call [`check`] with fixed seeds,
//! which the land gate runs and CI extends with fresh seeds taken from the
//! commit, and [`check_corpus`], which replays every seed that ever failed.
//! A failure prints its seed and the command that replays it; the fix lands
//! with that seed in `rust/corpus/sim/<system>/`.

mod clock;
mod driver;
mod ledger;
mod life;
mod link;
mod memdisk;
mod rng;
mod seeds;

pub use clock::SimClock;
pub use driver::{
    ENGINE_DIR, FOLDER, Failure, HOME, Kind, Machine, MachineId, Outcome, Plan, Stats, System,
    block_on, run,
};
pub use ledger::{Ledger, Written};
pub use life::Life;
pub use link::{Conn, SimLink, SimRead, SimWrite, connect};
pub use memdisk::{
    Death, Fault, FaultKind, Fired, Item, MemDisk, MemFile, MemWatch, Storage, StorageConfig, Tree,
};
pub use rng::{Fnv, Rng};
pub use seeds::{check, check_corpus, corpus_seeds, for_each_seed, seeds};
