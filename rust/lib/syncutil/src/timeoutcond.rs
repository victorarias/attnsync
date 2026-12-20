// Conversion of lib/syncutil/timeoutcond.go.

use std::sync::{Mutex, MutexGuard};
use std::time::Duration;

use go::chan::select;
use go::sync::Done;
use go::time::Timer;

/// TimeoutCond is a variant on Cond. It has roughly the same semantics regarding 'L' - it must be held
/// both when broadcasting and when calling TimeoutCondWaiter.Wait()
/// Call Broadcast() to broadcast to all waiters on the TimeoutCond. Call SetupWait to create a
/// TimeoutCondWaiter configured with the given timeout, which can then be used to listen for
/// broadcasts.
///
/// Go's `L sync.Locker` is the mutex `l` the cond owns, holding the data it
/// guards.
pub struct TimeoutCond<T> {
    pub l: Mutex<T>,
    /// Go guards `ch` with `L`; it has its own lock here because `L`'s
    /// guard belongs to the caller.
    ch: Mutex<Option<Done>>,
}

/// TimeoutCondWaiter is a type allowing a consumer to wait on a TimeoutCond with a timeout. Wait() may be called multiple times,
/// and will return true every time that the TimeoutCond is broadcast to. Once the configured timeout
/// expires, Wait() will return false.
/// Call Stop() to release resources once this TimeoutCondWaiter is no longer needed.
pub struct TimeoutCondWaiter<'c, T> {
    c: &'c TimeoutCond<T>,
    timer: Timer,
}

impl<T> TimeoutCond<T> {
    pub fn new(l: T) -> TimeoutCond<T> {
        TimeoutCond {
            l: Mutex::new(l),
            ch: Mutex::new(None),
        }
    }

    pub fn broadcast(&self) {
        // ch.L must be locked when calling this function

        if let Some(ch) = self.ch.lock().unwrap().take() {
            ch.close();
        }
    }

    pub fn setup_wait(&self, timeout: Duration) -> TimeoutCondWaiter<'_, T> {
        let timer = Timer::new(timeout);

        TimeoutCondWaiter { c: self, timer }
    }
}

impl<'c, T> TimeoutCondWaiter<'c, T> {
    /// Go's `Wait()`: takes the caller's guard of `L`, unlocks it while
    /// waiting and returns it locked again.
    pub fn wait(&self, guard: MutexGuard<'c, T>) -> (MutexGuard<'c, T>, bool) {
        // ch.L must be locked when calling this function

        // Ensure that the channel exists, since we're going to be waiting on it
        let ch = self
            .c
            .ch
            .lock()
            .unwrap()
            .get_or_insert_with(Done::new)
            .chan()
            .clone();

        drop(guard);
        let res = select! {
            recv(self.timer.c()) -> _ => false,
            recv(ch) -> _ => true,
        };
        (self.c.l.lock().unwrap(), res)
    }

    pub fn stop(&self) {
        self.timer.stop();
    }
}
