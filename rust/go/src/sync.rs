//! Go's `sync` constructs that std lacks: a `chan struct{}` closed as a broadcast
//! ([Done]) and `sync.WaitGroup` ([WaitGroup]). `sync.Mutex` and friends map to
//! std (see CONVERSION.md).

use std::convert::Infallible;
use std::sync::{Arc, Condvar, Mutex};

use crossbeam_channel::{Receiver, Sender};

/// A `chan struct{}` that is only ever closed, to tell every receiver at once.
///
/// `close(ch)` is [Done::close]; `<-ch` in a `select` is `recv(done.chan())`,
/// which is ready once closed; `<-ch` alone is [Done::wait].
pub struct Done {
    tx: Mutex<Option<Sender<Infallible>>>,
    rx: Receiver<Infallible>,
}

impl Done {
    pub fn new() -> Done {
        let (tx, rx) = crossbeam_channel::bounded(0);
        Done {
            tx: Mutex::new(Some(tx)),
            rx,
        }
    }

    /// Closes the channel. Closing again does nothing (Go would panic; the
    /// callers that close twice guard it themselves).
    pub fn close(&self) {
        self.tx.lock().unwrap_or_else(|e| e.into_inner()).take();
    }

    /// The channel, for `select!`: `recv(done.chan()) -> _ => …`.
    pub fn chan(&self) -> &Receiver<Infallible> {
        &self.rx
    }

    /// Whether the channel is closed (a `select` with a `default`).
    pub fn is_closed(&self) -> bool {
        self.tx.lock().unwrap_or_else(|e| e.into_inner()).is_none()
    }

    /// Blocks until the channel is closed.
    pub fn wait(&self) {
        let _ = self.rx.recv();
    }
}

impl Default for Done {
    fn default() -> Done {
        Done::new()
    }
}

impl std::fmt::Debug for Done {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Done")
            .field("closed", &self.is_closed())
            .finish()
    }
}

/// Go's `sync.WaitGroup`. Clones share the same counter, as Go code shares a
/// `*sync.WaitGroup`.
#[derive(Clone, Default)]
pub struct WaitGroup {
    inner: Arc<(Mutex<i64>, Condvar)>,
}

impl WaitGroup {
    pub fn new() -> WaitGroup {
        WaitGroup::default()
    }

    /// Go's `Add(delta)`. Panics if the counter goes negative, as Go does.
    pub fn add(&self, delta: i64) {
        let (lock, cv) = &*self.inner;
        let mut n = lock.lock().unwrap_or_else(|e| e.into_inner());
        *n += delta;
        if *n < 0 {
            panic!("sync: negative WaitGroup counter");
        }
        if *n == 0 {
            cv.notify_all();
        }
    }

    /// Go's `Done()`.
    pub fn done(&self) {
        self.add(-1);
    }

    /// Go's `Wait()`.
    pub fn wait(&self) {
        let (lock, cv) = &*self.inner;
        let mut n = lock.lock().unwrap_or_else(|e| e.into_inner());
        while *n > 0 {
            n = cv.wait(n).unwrap_or_else(|e| e.into_inner());
        }
    }

    /// Go's `wg.Go(f)`: `Add(1)`, then runs `f` on a new thread named `name`
    /// and calls `Done` when it returns (or panics).
    pub fn go(&self, name: &str, f: impl FnOnce() + Send + 'static) {
        self.add(1);
        let wg = self.clone();
        std::thread::Builder::new()
            .name(name.to_string())
            .spawn(move || {
                let _done = crate::macros::DeferGuard::new(move || wg.done());
                f();
            })
            .expect("spawning a thread");
    }
}

impl std::fmt::Debug for WaitGroup {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let n = *self.inner.0.lock().unwrap_or_else(|e| e.into_inner());
        f.debug_struct("WaitGroup").field("count", &n).finish()
    }
}
