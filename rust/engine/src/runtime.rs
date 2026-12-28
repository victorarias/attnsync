use std::io;

use tokio::runtime::{Builder, Runtime};

/// The threads that run the engine's tasks. Its files and tables have threads of their own,
/// so a slow disk holds up none of these. The first copy of 20,000 files took 174 s with 2
/// and 258 s with one for each of 22 processors, one run each on a busy machine, and 20
/// threads fewer were at rest (Linux, 2026-12-27). With 1, nobody would answer the other
/// machine during a comparison, which took 40 ms there and takes longer in a larger folder.
const WORKERS: usize = 2;

/// What a program runs an engine on, so that it costs the same in each of them.
pub fn runtime() -> io::Result<Runtime> {
    Builder::new_multi_thread()
        .worker_threads(WORKERS)
        .enable_all()
        .build()
}
