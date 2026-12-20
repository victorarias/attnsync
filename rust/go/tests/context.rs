//! `context` cancellation semantics, waited on through `Done` channels.

use std::time::{Duration, Instant};

use attnsync_go as go;
use go::chan::{bounded, select};
use go::context;

#[test]
fn cancel_propagates_to_children_not_parents() {
    let (parent, cancel_parent) = context::with_cancel(&context::background());
    let (child, cancel_child) = context::with_cancel(&parent);
    let (grandchild, _keep) = context::with_cancel(&child);

    cancel_child.cancel();
    assert!(
        child.done().recv().is_err(),
        "a closed Done reports disconnected"
    );
    grandchild.done().recv().unwrap_err();
    assert!(grandchild.err().unwrap().ptr_eq(&context::CANCELED));
    assert!(parent.err().is_none());
    assert!(parent.done().try_recv().is_err() && parent.err().is_none());

    cancel_parent.cancel();
    cancel_parent.cancel();
    parent.done().recv().unwrap_err();
    assert!(parent.err().unwrap().ptr_eq(&context::CANCELED));
}

#[test]
fn child_of_canceled_parent_starts_canceled() {
    let (parent, cancel) = context::with_cancel(&context::background());
    cancel.cancel();
    let (child, _c) = context::with_cancel(&parent);
    assert!(child.err().unwrap().ptr_eq(&context::CANCELED));
}

#[test]
fn background_and_without_cancel_never_finish() {
    let bg = context::background();
    assert!(bg.err().is_none() && bg.deadline().is_none());
    let (parent, cancel) = context::with_cancel(&bg);
    let detached = context::without_cancel(&parent);
    cancel.cancel();
    assert!(detached.err().is_none());
    select! {
        recv(detached.done()) -> _ => panic!("WithoutCancel's Done fired"),
        default => {}
    }
}

#[test]
fn deadline_expires_with_deadline_exceeded() {
    let (ctx, _cancel) = context::with_timeout(&context::background(), Duration::from_millis(1));
    ctx.done().recv().unwrap_err();
    assert!(ctx.err().unwrap().ptr_eq(&context::DEADLINE_EXCEEDED));

    // A past deadline is already exceeded; a later child deadline keeps the parent's.
    let past = Instant::now();
    let (ctx, _cancel) = context::with_deadline(&context::background(), past);
    assert!(ctx.err().unwrap().ptr_eq(&context::DEADLINE_EXCEEDED));
    let (outer, _c1) = context::with_timeout(&context::background(), Duration::from_secs(3600));
    let (inner, _c2) = context::with_timeout(&outer, Duration::from_secs(7200));
    assert_eq!(inner.deadline(), outer.deadline());
}

#[test]
fn cancel_before_deadline_reports_canceled() {
    let (ctx, cancel) = context::with_timeout(&context::background(), Duration::from_secs(3600));
    cancel.cancel();
    assert!(ctx.err().unwrap().ptr_eq(&context::CANCELED));
}

#[test]
fn after_func_runs_on_cancel_unless_stopped() {
    let (ctx, cancel) = context::with_cancel(&context::background());
    let (tx, rx) = bounded(2);
    let tx2 = tx.clone();
    let _run = context::after_func(&ctx, move || tx.send("ran").unwrap());
    let stopped = context::after_func(&ctx, move || tx2.send("stopped one ran").unwrap());
    assert!(stopped.stop());
    assert!(!stopped.stop());
    cancel.cancel();
    assert_eq!(rx.recv().unwrap(), "ran");
    // Both senders are gone once the function ran and the stopped one was dropped.
    assert!(rx.recv().is_err());

    // On a context that is already done it runs at once.
    let (tx, rx) = bounded(1);
    let late = context::after_func(&ctx, move || tx.send(()).unwrap());
    rx.recv().unwrap();
    assert!(!late.stop());
}
