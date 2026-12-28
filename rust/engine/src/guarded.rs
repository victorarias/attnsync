//! A task that panics takes the whole engine with it, and somebody hears of it. On its own it
//! would end in silence, and the folder would look as it did before for ever.

use std::any::Any;
use std::panic::AssertUnwindSafe;
use std::sync::{Arc, Mutex, PoisonError};

use futures_util::FutureExt;
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

#[derive(Clone)]
pub struct Guard {
    ctx: CancellationToken,
    /// The first panic. The others may come from it.
    failure: Arc<Mutex<Option<String>>>,
    events: watch::Sender<u64>,
}

impl Guard {
    pub fn new(ctx: CancellationToken, events: watch::Sender<u64>) -> Self {
        Self {
            ctx,
            failure: Arc::default(),
            events,
        }
    }

    /// Ends with the engine, or once a task has panicked.
    pub fn ctx(&self) -> &CancellationToken {
        &self.ctx
    }

    pub fn failure(&self) -> Option<String> {
        let failure = self.failure.lock();
        failure.unwrap_or_else(PoisonError::into_inner).clone()
    }

    /// None if `work` panicked. Nobody uses what it held after that.
    pub async fn watch<T>(self, work: impl Future<Output = T>) -> Option<T> {
        match AssertUnwindSafe(work).catch_unwind().await {
            Ok(done) => Some(done),
            Err(panic) => {
                self.failed(&*panic);
                None
            }
        }
    }

    fn failed(&self, panic: &(dyn Any + Send)) {
        let said = panic.downcast_ref::<String>().map(String::as_str);
        let said = said.or_else(|| panic.downcast_ref::<&str>().copied());
        let why = format!("it panicked: {}", said.unwrap_or("without a message"));
        let mut failure = self.failure.lock().unwrap_or_else(PoisonError::into_inner);
        failure.get_or_insert(why);
        drop(failure);
        self.ctx.cancel();
        self.events.send_modify(|n| *n += 1);
    }
}
