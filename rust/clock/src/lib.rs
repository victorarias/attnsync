//! The engine's only way to read time or wait for it, and to draw random numbers
//! (D8). `rust/clippy.toml` forbids every other, so the simulation can move time
//! and replay a seed.

use std::future::Future;
use std::time::SystemTime;

pub use tokio::time::Instant;

mod random;
pub use random::Random;

pub trait Clock: Clone + Send + Sync + 'static {
    /// Wall time, for modification times and the trash's age. It can jump,
    /// and two machines can disagree on it.
    fn now(&self) -> SystemTime;

    /// Monotonic time, for deadlines.
    fn instant(&self) -> Instant;

    /// Waits until `deadline` on the monotonic clock.
    fn sleep_until(&self, deadline: Instant) -> impl Future<Output = ()> + Send;
}

/// The system's clock.
#[derive(Clone, Copy, Debug, Default)]
pub struct RealClock;

impl Clock for RealClock {
    #[expect(clippy::disallowed_methods, reason = "the real clock")]
    fn now(&self) -> SystemTime {
        SystemTime::now()
    }

    #[expect(clippy::disallowed_methods, reason = "the real clock")]
    fn instant(&self) -> Instant {
        Instant::now()
    }

    #[expect(clippy::disallowed_methods, reason = "the real clock")]
    fn sleep_until(&self, deadline: Instant) -> impl Future<Output = ()> + Send {
        tokio::time::sleep_until(deadline)
    }
}
