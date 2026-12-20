use std::future::Future;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use attnsync_clock::{Clock, Instant};

/// A machine's clock in the simulation. Monotonic time is tokio's paused time,
/// which moves only when every task waits, so a run takes no wall time and
/// repeats. Wall time starts at a fixed date, shifted by the machine's skew.
#[derive(Clone, Debug)]
pub struct SimClock {
    start: Instant,
    /// Milliseconds this machine's wall clock runs ahead (or behind).
    skew_ms: i64,
}

/// 2027-01-15, so times look real in failure output.
const EPOCH_SECS: u64 = 1_800_000_000;

impl SimClock {
    pub(crate) fn new(skew_ms: i64) -> Self {
        Self {
            start: now(),
            skew_ms,
        }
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
        let skew = Duration::from_millis(self.skew_ms.unsigned_abs());
        if self.skew_ms >= 0 {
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
