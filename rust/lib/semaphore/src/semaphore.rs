// Conversion of lib/semaphore/semaphore.go.

use std::sync::{Arc, Condvar, Mutex};

use go::chan::{self, select};
use go::context::{self, Context};
use go::errors::Error;

pub struct Semaphore {
    pub(crate) mut_: Mutex<Inner>,
    cond: Condvar,
}

pub(crate) struct Inner {
    pub(crate) max: i64,
    pub(crate) available: i64,
}

pub fn new(mut max: i64) -> Arc<Semaphore> {
    if max < 0 {
        max = 0;
    }
    Arc::new(Semaphore {
        mut_: Mutex::new(Inner {
            max,
            available: max,
        }),
        cond: Condvar::new(),
    })
}

impl Semaphore {
    pub fn take_with_context(&self, ctx: &Context, size: i64) -> Result<(), Error> {
        let (done_tx, done) = chan::bounded::<Result<(), Error>>(1);
        std::thread::scope(|s| {
            std::thread::Builder::new()
                .name("semaphore.take".to_string())
                .spawn_scoped(s, || {
                    let _ = done_tx.send(self.take_inner(ctx, size));
                })
                .expect("spawning a thread");
            select! {
                recv(done) -> err => err.expect("take_inner reports"),
                recv(ctx.done()) -> _ => {
                    self.cond.notify_all();
                    done.recv().expect("take_inner reports")
                }
            }
        })
    }

    pub fn take(&self, size: i64) {
        let _ = self.take_inner(&context::background(), size);
    }

    fn take_inner(&self, ctx: &Context, mut size: i64) -> Result<(), Error> {
        // Checking context for size <= s.available is required for testing and doesn't do any harm.
        if let Some(err) = ctx.err() {
            return Err(err);
        }
        let mut s = self.mut_.lock().unwrap();
        if size > s.max {
            size = s.max;
        }
        while size > s.available {
            s = self.cond.wait(s).unwrap();
            if let Some(err) = ctx.err() {
                return Err(err);
            }
            if size > s.max {
                size = s.max;
            }
        }
        s.available -= size;
        Ok(())
    }

    pub fn give(&self, mut size: i64) {
        let mut s = self.mut_.lock().unwrap();
        if size > s.max {
            size = s.max;
        }
        if s.available + size > s.max {
            s.available = s.max;
        } else {
            s.available += size;
        }
        self.cond.notify_all();
    }

    pub fn set_capacity(&self, mut capacity: i64) {
        if capacity < 0 {
            capacity = 0;
        }
        let mut s = self.mut_.lock().unwrap();
        let diff = capacity - s.max;
        s.max = capacity;
        s.available += diff;
        if s.available < 0 {
            s.available = 0;
        } else if s.available > s.max {
            s.available = s.max;
        }
        self.cond.notify_all();
    }

    pub fn available(&self) -> i64 {
        self.mut_.lock().unwrap().available
    }
}

/// MultiSemaphore combines semaphores, making sure to always take and give in
/// the same order (reversed for give). A semaphore may be nil, in which case it
/// is skipped.
#[derive(Clone, Default)]
pub struct MultiSemaphore(pub Vec<Option<Arc<Semaphore>>>);

impl MultiSemaphore {
    pub fn take_with_context(&self, ctx: &Context, size: i64) -> Result<(), Error> {
        for limiter in self.0.iter().flatten() {
            limiter.take_with_context(ctx, size)?;
        }
        Ok(())
    }

    pub fn take(&self, size: i64) {
        for limiter in self.0.iter().flatten() {
            limiter.take(size);
        }
    }

    pub fn give(&self, size: i64) {
        for limiter in self.0.iter().rev().flatten() {
            limiter.give(size);
        }
    }
}
