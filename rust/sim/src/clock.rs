use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use attnsync_clock::{Clock, Instant};

/// A machine's clock in the simulation. Monotonic time is tokio's paused time,
/// which moves only when every task waits, so a run takes no wall time and
/// repeats. Wall time starts at a fixed date, shifted by the machine's skew.
#[derive(Clone, Debug)]
pub struct SimClock {
    start: Instant,
    /// Milliseconds this machine's wall clock runs ahead (or behind). All clones
    /// are one machine's clock.
    skew_ms: Arc<AtomicI64>,
}

/// 2027-01-15, so times look real in failure output.
const EPOCH_SECS: u64 = 1_800_000_000;

impl SimClock {
    pub fn new(skew_ms: i64) -> Self {
        Self {
            start: now(),
            skew_ms: Arc::new(skew_ms.into()),
        }
    }

    /// Only the wall clock moves. That is all a machine can tell of its own sleep,
    /// where the monotonic clock stands still meanwhile. It also happens when
    /// somebody sets the clock, ahead or back.
    pub fn jump(&self, ms: i64) {
        self.skew_ms.fetch_add(ms, Ordering::SeqCst);
    }
}

#[expect(
    clippy::disallowed_methods,
    reason = "the simulation's clock is tokio's paused time"
)]
pub(crate) fn now() -> Instant {
    Instant::now()
}

#[expect(
    clippy::disallowed_methods,
    reason = "the simulation's clock is tokio's paused time"
)]
pub(crate) async fn sleep(d: Duration) {
    tokio::time::sleep(d).await
}

impl Clock for SimClock {
    fn now(&self) -> SystemTime {
        let base = UNIX_EPOCH + Duration::from_secs(EPOCH_SECS) + (now() - self.start);
        let skew_ms = self.skew_ms.load(Ordering::SeqCst);
        let skew = Duration::from_millis(skew_ms.unsigned_abs());
        if skew_ms >= 0 {
            base + skew
        } else {
            base - skew
        }
    }

    fn instant(&self) -> Instant {
        now()
    }

    #[expect(
        clippy::disallowed_methods,
        reason = "the simulation's clock is tokio's paused time"
    )]
    fn sleep_until(&self, deadline: Instant) -> impl Future<Output = ()> + Send {
        tokio::time::sleep_until(deadline)
    }
}
