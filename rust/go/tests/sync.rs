//! `sync` stand-ins: the broadcast `Done` and `WaitGroup`.

use attnsync_go as go;
use go::chan::bounded;
use go::sync::{Done, WaitGroup};

#[test]
fn done_wakes_every_waiter() {
    let done = Done::new();
    let wg = WaitGroup::new();
    let (ready_tx, ready_rx) = bounded(3);
    for i in 0..3 {
        let rx = done.chan().clone();
        let ready = ready_tx.clone();
        wg.go(&format!("waiter-{i}"), move || {
            ready.send(()).unwrap();
            assert!(rx.recv().is_err());
        });
    }
    for _ in 0..3 {
        ready_rx.recv().unwrap();
    }
    assert!(!done.is_closed());
    done.close();
    done.close();
    wg.wait();
    assert!(done.is_closed());
    done.wait();
}

#[test]
fn wait_group_waits_for_add_and_done() {
    let wg = WaitGroup::new();
    wg.add(2);
    let (tx, rx) = bounded(2);
    for _ in 0..2 {
        let wg = wg.clone();
        let tx = tx.clone();
        std::thread::spawn(move || {
            tx.send(()).unwrap();
            wg.done();
        });
    }
    wg.wait();
    assert_eq!(rx.try_iter().count(), 2);
}

#[test]
#[should_panic(expected = "sync: negative WaitGroup counter")]
fn wait_group_panics_below_zero() {
    WaitGroup::new().done();
}
