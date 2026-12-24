//! The simulation: the real engine code on in-memory disks, links and clocks
//! with faults, driven by one seed (D2, D4, D8).
//!
//! A run starts a home and its outposts, each with its own [`Storage`] and
//! [`SimClock`], connects each outpost to the home with a [`SimLink`], and
//! takes `Plan::steps` steps drawn from the seed: a person changes files (on
//! the home, or on every machine with `Plan::everyone`), a machine crashes or
//! loses every write it did not sync, a write tears or fails, a connection
//! breaks after some byte or goes silent, or time passes.
//!
//! Each "in sync" that the home states is checked against the simulated disks
//! themselves, after every step and after every change of a disk. A difference
//! under a claim is allowed only if a person's write made it, and only until
//! the news can have arrived (`claims`).
//!
//! What an engine takes away on the way, nobody having replaced it, is back at once,
//! and in a conflict the home's version keeps the name (`handling`).
//!
//! With `Plan::home_moves` the driver also plays attn's part in moving the home: it asks the
//! home to freeze, lets the target take over, and ends the move or rolls it back, while
//! people work on, also where the folder is closed ([`Turn`]). Machines get old backups back
//! meanwhile. A home must not change its agreed list, and one term and counter must mean one
//! content for ever, whatever backup came back (`tables`).
//!
//! Then faults stop, the engines must converge, the folders must be equal, and
//! what people wrote must be there: each content that nobody saw and replaced,
//! and none that somebody did (`ledger`). Every task must end when its engine
//! is told to stop.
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
//! with that seed in `rust/corpus/sim/<system>/`. A seed there is a replay and no lasting
//! proof: any change to what the engine does on its disk can send it another way. So a
//! fault that a seed found also gets a test of its own, where one can be written.

mod claims;
mod clock;
mod driver;
mod handling;
mod ledger;
mod life;
mod link;
mod memdisk;
mod rng;
mod seeds;
mod tables;
mod workload;

pub use clock::SimClock;
pub use driver::{
    ENGINE_DIR, FOLDER, Failure, HOME, Kind, Machine, MachineId, NewRole, Outcome, Plan, Stats,
    Step, System, TRASH, Table, Turn, block_on, play, run,
};
pub use life::Life;
pub use link::{Conn, SimLink, SimRead, SimWrite, connect};
pub use memdisk::{
    Death, Fault, FaultKind, Fired, Item, MemDisk, MemFile, MemWatch, Storage, StorageConfig, Tree,
};
pub use rng::{Fnv, Rng};
pub use seeds::{check, check_all, check_corpus, corpus_seeds, for_each_seed, is_thorough, seeds};
pub use tables::Tables;
pub use workload::Act;
