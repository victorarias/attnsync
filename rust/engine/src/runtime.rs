use std::io;

use tokio::runtime::{Builder, Runtime};

/// The threads that run the engine's tasks. Its files and tables have threads of their own,
/// so a slow disk holds up none of these. The first copy of 20,000 files took 174 s with 2
/// and 258 s with one for each of 22 processors, one run each on a busy machine, and 20
/// threads fewer were at rest (Linux, 2026-12-27). With 1, nobody would answer the other
/// machine during a comparison, which took 40 ms there and takes longer in a larger folder.
const WORKERS: usize = 2;

/// What a program runs an engine on, so that it costs the same in each of them. Comes
/// before the program starts a thread.
pub fn runtime() -> io::Result<Runtime> {
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    share_freed_memory();
    Builder::new_multi_thread()
        .worker_threads(WORKERS)
        .enable_all()
        .build()
}

/// Lets every thread take what another has freed. glibc gives threads arenas of their own,
/// and each keeps what a comparison or a transfer needed there once. After the first copy of
/// 20,000 files an outpost held 138 MiB. With two threads and one arena it held 38 to 42,
/// and with two arenas 44 to 60 (Linux, 2026-12-28).
#[cfg(all(target_os = "linux", target_env = "gnu"))]
fn share_freed_memory() {
    // If glibc refuses, the engine only takes more memory.
    #[expect(unsafe_code, reason = "it only sets a number in glibc")]
    unsafe {
        libc::mallopt(libc::M_ARENA_MAX, 1);
    }
}
