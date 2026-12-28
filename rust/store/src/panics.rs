//! Catches the panics of the engine. Whoever has a panic hook that ends the process can ask it
//! which panics to leave to the engine.

use std::any::Any;
use std::cell::Cell;
use std::future::poll_fn;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::pin;
use std::task::Poll;

thread_local! {
    static CATCHING: Cell<usize> = const { Cell::new(0) };
    static CAUGHT: Cell<usize> = const { Cell::new(0) };
}

/// Whether the engine catches a panic of this thread. True in a panic hook that runs for one.
pub fn is_catching() -> bool {
    CATCHING.with(Cell::get) > 0
}

/// Nobody may use what `work` held once it has panicked.
pub fn catch<T>(work: impl FnOnce() -> T) -> Result<T, Box<dyn Any + Send>> {
    CATCHING.with(|n| n.set(n.get() + 1));
    let done = catch_unwind(AssertUnwindSafe(work));
    CATCHING.with(|n| n.set(n.get() - 1));
    if done.is_err() {
        CAUGHT.with(|n| n.set(n.get() + 1));
    }
    done
}

/// How many panics of this thread `catch` has caught. The simulation takes each for a failure.
pub fn caught() -> usize {
    CAUGHT.with(Cell::get)
}

/// `catch` for work that waits.
pub async fn catch_in<T>(work: impl Future<Output = T>) -> Result<T, Box<dyn Any + Send>> {
    let mut work = pin!(work);
    poll_fn(|cx| match catch(|| work.as_mut().poll(cx)) {
        Ok(polled) => polled.map(Ok),
        Err(panic) => Poll::Ready(Err(panic)),
    })
    .await
}

/// What a caught panic said.
pub fn panic_message(panic: &(dyn Any + Send)) -> &str {
    let said = panic.downcast_ref::<String>().map(String::as_str);
    said.or_else(|| panic.downcast_ref::<&str>().copied())
        .unwrap_or("without a message")
}
