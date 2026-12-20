// Conversion of lib/events/events_test.go.

use std::sync::Arc;
use std::time::{Duration, Instant};

use go::chan::{self, select};
use go::context::{self, CancelFunc};
use go::defer;
use go::sync::WaitGroup;

use crate::events::EVENT_LOG_TIMEOUT;
use crate::*;

const TIMEOUT: Duration = Duration::from_secs(1);

#[test]
fn test_new_logger() {
    let _l = new_logger(None);
}

fn setup_logger() -> (Arc<dyn Logger>, CancelFunc) {
    let (ctx, cancel) = context::with_cancel(&context::background());
    let l = new_logger(None);
    let serving = l.clone();
    std::thread::spawn(move || serving.serve(ctx));
    (l, cancel)
}

#[test]
fn test_subscriber() {
    let (l, cancel) = setup_logger();
    defer!(cancel.cancel());

    let s = l.subscribe(EventType(0));
    defer!(s.unsubscribe());
}

#[test]
fn test_timeout() {
    let (l, cancel) = setup_logger();
    defer!(cancel.cancel());

    let s = l.subscribe(EventType(0));
    defer!(s.unsubscribe());
    let err = s.poll(TIMEOUT).expect_err("Unexpected event");
    assert_eq!(err, *ERR_TIMEOUT, "Unexpected non-Timeout error: {err}");
}

#[test]
fn test_event_before_subscribe() {
    let (l, cancel) = setup_logger();
    defer!(cancel.cancel());

    l.log(DEVICE_CONNECTED, data("foo"));
    let s = l.subscribe(EventType(0));
    defer!(s.unsubscribe());

    let err = s.poll(TIMEOUT).expect_err("Unexpected event");
    assert_eq!(err, *ERR_TIMEOUT, "Unexpected non-Timeout error: {err}");
}

#[test]
fn test_event_after_subscribe() {
    let (l, cancel) = setup_logger();
    defer!(cancel.cancel());

    let s = l.subscribe(ALL_EVENTS);
    defer!(s.unsubscribe());
    l.log(DEVICE_CONNECTED, data("foo"));

    let ev = s
        .poll(TIMEOUT)
        .unwrap_or_else(|err| panic!("Unexpected error: {err}"));
    assert_eq!(
        ev.r#type, DEVICE_CONNECTED,
        "Incorrect event type {}",
        ev.r#type
    );
    match ev.data_as::<&str>() {
        Some(v) => assert_eq!(*v, "foo", "Incorrect Data string {v}"),
        None => panic!("Incorrect Data type {:?}", ev.data),
    }
}

#[test]
fn test_event_after_subscribe_ignore_mask() {
    let (l, cancel) = setup_logger();
    defer!(cancel.cancel());

    let s = l.subscribe(DEVICE_DISCONNECTED);
    defer!(s.unsubscribe());
    l.log(DEVICE_CONNECTED, data("foo"));

    let err = s.poll(TIMEOUT).expect_err("Unexpected event");
    assert_eq!(err, *ERR_TIMEOUT, "Unexpected non-Timeout error: {err}");
}

#[test]
fn test_buffer_overflow() {
    let (l, cancel) = setup_logger();
    defer!(cancel.cancel());

    let s = l.subscribe(ALL_EVENTS);
    defer!(s.unsubscribe());

    // The first BufferSize events will be logged pretty much
    // instantaneously. The next BufferSize events will each block for up to
    // 15ms, plus overhead from race detector and thread scheduling latency
    // etc. This latency can sometimes be significant and is incurred for
    // each call. We just verify that the whole test completes in a
    // reasonable time, taking no more than 15 seconds in total.

    let t0 = Instant::now();
    const N_EVENTS: u32 = BUFFER_SIZE as u32 * 2;
    for _ in 0..N_EVENTS {
        l.log(DEVICE_CONNECTED, data("foo"));
    }
    let d = t0.elapsed();
    assert!(
        d <= Duration::from_secs(15),
        "Logging took too long, {d:?} avg {:?} expected < {EVENT_LOG_TIMEOUT:?}",
        d / N_EVENTS
    );
}

#[test]
fn test_unsubscribe() {
    let (l, cancel) = setup_logger();
    defer!(cancel.cancel());

    let s = l.subscribe(ALL_EVENTS);
    l.log(DEVICE_CONNECTED, data("foo"));

    s.poll(TIMEOUT)
        .unwrap_or_else(|err| panic!("Unexpected error: {err}"));

    s.unsubscribe();
    l.log(DEVICE_CONNECTED, data("foo"));

    let err = s.poll(TIMEOUT).expect_err("Unexpected event");
    assert_eq!(err, *ERR_CLOSED, "Unexpected non-Closed error: {err}");
}

#[test]
fn test_global_ids() {
    let (l, cancel) = setup_logger();
    defer!(cancel.cancel());

    let s = l.subscribe(ALL_EVENTS);
    defer!(s.unsubscribe());
    l.log(DEVICE_CONNECTED, data("foo"));
    l.subscribe(ALL_EVENTS);
    l.log(DEVICE_CONNECTED, data("bar"));

    let ev = s
        .poll(TIMEOUT)
        .unwrap_or_else(|err| panic!("Unexpected error: {err}"));
    assert_eq!(
        ev.data_as::<&str>(),
        Some(&"foo"),
        "Incorrect event: {ev:?}"
    );
    let id = ev.global_id;

    let ev = s
        .poll(TIMEOUT)
        .unwrap_or_else(|err| panic!("Unexpected error: {err}"));
    assert_eq!(
        ev.data_as::<&str>(),
        Some(&"bar"),
        "Incorrect event: {ev:?}"
    );
    assert_eq!(
        ev.global_id,
        id + 1,
        "ID not incremented ({} != {})",
        ev.global_id,
        id + 1
    );
}

#[test]
fn test_subscription_ids() {
    let (l, cancel) = setup_logger();
    defer!(cancel.cancel());

    let s = l.subscribe(DEVICE_CONNECTED);
    defer!(s.unsubscribe());

    l.log(DEVICE_DISCONNECTED, data("a"));
    l.log(DEVICE_CONNECTED, data("b"));
    l.log(DEVICE_CONNECTED, data("c"));
    l.log(DEVICE_DISCONNECTED, data("d"));

    let ev = s
        .poll(TIMEOUT)
        .unwrap_or_else(|err| panic!("Unexpected error: {err}"));

    assert_eq!(ev.global_id, 2, "Incorrect GlobalID: {}", ev.global_id);
    assert_eq!(
        ev.subscription_id, 1,
        "Incorrect SubscriptionID: {}",
        ev.subscription_id
    );

    let ev = s
        .poll(TIMEOUT)
        .unwrap_or_else(|err| panic!("Unexpected error: {err}"));
    assert_eq!(ev.global_id, 3, "Incorrect GlobalID: {}", ev.global_id);
    assert_eq!(
        ev.subscription_id, 2,
        "Incorrect SubscriptionID: {}",
        ev.subscription_id
    );

    let err = s.poll(TIMEOUT).expect_err("Unexpected event");
    assert_eq!(err, *ERR_TIMEOUT, "Unexpected error: {err}");
}

#[test]
fn test_buffered_sub() {
    let (l, cancel) = setup_logger();
    defer!(cancel.cancel());

    let s = l.subscribe(ALL_EVENTS);
    defer!(s.unsubscribe());
    let bs = new_buffered_subscription(s.clone(), 10 * BUFFER_SIZE);

    {
        let l = l.clone();
        std::thread::spawn(move || {
            for i in 0..10 * BUFFER_SIZE {
                l.log(DEVICE_CONNECTED, data(format!("event-{i}")));
                if i % 30 == 0 {
                    // Give the buffer routine time to pick up the events
                    std::thread::sleep(Duration::from_millis(20));
                }
            }
        });
    }

    let mut recv = 0;
    while recv < 10 * BUFFER_SIZE as i64 {
        let evs = bs.since(recv, Vec::new(), Duration::from_secs(60));
        for ev in evs {
            assert_eq!(
                ev.global_id,
                recv + 1,
                "Incorrect ID; {} != {}",
                ev.global_id,
                recv + 1
            );
            recv = ev.global_id;
        }
    }
}

#[test]
fn test_since_uses_subscription_id() {
    let (l, cancel) = setup_logger();
    defer!(cancel.cancel());

    let s = l.subscribe(DEVICE_CONNECTED);
    defer!(s.unsubscribe());
    let bs = new_buffered_subscription(s.clone(), 10 * BUFFER_SIZE);

    l.log(DEVICE_CONNECTED, data("a")); // SubscriptionID = 1
    l.log(DEVICE_DISCONNECTED, data("b"));
    l.log(DEVICE_DISCONNECTED, data("c"));
    l.log(DEVICE_CONNECTED, data("d")); // SubscriptionID = 2

    // We need to loop for the events, as they may not all have been
    // delivered to the buffered subscription when we get here.
    let t0 = Instant::now();
    while t0.elapsed() < Duration::from_secs(1) {
        let events = bs.since(0, Vec::new(), Duration::from_secs(60));
        if events.len() == 2 {
            break;
        }
        assert!(
            events.len() <= 2,
            "Incorrect number of events: {}",
            events.len()
        );
    }

    let events = bs.since(1, Vec::new(), Duration::from_secs(60));
    assert_eq!(
        events.len(),
        1,
        "Incorrect number of events: {}",
        events.len()
    );
}

#[test]
fn test_unmarshal_event() {
    let s = r#"
	{
		"id": 1,
		"globalID": 1,
		"time": "2006-01-02T15:04:05.999999999Z",
		"type": "Starting",
		"data": {}
	}"#;

    if let Err(err) = serde_json::from_str::<Event>(s) {
        panic!("Failed to unmarshal event: {err}");
    }
}

#[test]
fn test_unsubscribe_contention() {
    // Check that we can unsubscribe without blocking the whole system.

    const LISTENERS: usize = 50;
    const SENDERS: usize = 1000;

    let (l, cancel) = setup_logger();
    defer!(cancel.cancel());

    // Start listeners. These will poll until the stop channel is closed,
    // then exit and unsubscribe.

    let stop_listeners = Arc::new(go::sync::Done::new());
    let listener_wg = WaitGroup::new();
    for _ in 0..LISTENERS {
        let l = l.clone();
        let stop_listeners = stop_listeners.clone();
        listener_wg.go("listener", move || {
            let s = l.subscribe(ALL_EVENTS);
            defer!(s.unsubscribe());

            loop {
                select! {
                    recv(s.c()) -> _ => {}

                    recv(stop_listeners.chan()) -> _ => return,
                }
            }
        });
    }

    // Start senders. These send pointless events until the stop channel is
    // closed.

    let stop_senders = Arc::new(go::sync::Done::new());
    let closer = stop_senders.clone();
    defer!(closer.close());
    let sender_wg = WaitGroup::new();
    for _ in 0..SENDERS {
        let l = l.clone();
        let stop_senders = stop_senders.clone();
        sender_wg.go("sender", move || {
            let t = chan::tick(Duration::from_millis(1));

            loop {
                select! {
                    recv(t) -> _ => l.log(STATE_CHANGED, None),

                    recv(stop_senders.chan()) -> _ => return,
                }
            }
        });
    }

    // Give everything time to start up.

    std::thread::sleep(Duration::from_secs(1));

    // Stop the listeners and wait for them to exit. This should happen in a
    // reasonable time frame.

    let t0 = Instant::now();
    stop_listeners.close();
    listener_wg.wait();
    let d = t0.elapsed();
    assert!(
        d <= Duration::from_secs(60),
        "It should not take {d:?} to unsubscribe from an event stream"
    );
}

#[test]
fn test_overflow_signals_the_final_dropped_event() {
    let (ctx, cancel) = context::with_cancel(&context::background());
    defer!(cancel.cancel());
    let logger = new_logger(None);
    {
        let logger = logger.clone();
        let ctx = ctx.clone();
        std::thread::spawn(move || logger.serve(ctx));
    }
    let sub = logger
        .subscribe_context(&ctx, DEVICE_CONNECTED)
        .unwrap_or_else(|err| panic!("{err}"));
    defer!(sub.unsubscribe());
    for i in 0..BUFFER_SIZE + 1 {
        logger.log(DEVICE_CONNECTED, data(i));
    }
    sub.overflow().recv().unwrap();
    for _ in 0..BUFFER_SIZE {
        sub.c().recv().unwrap();
    }
    logger.log(DEVICE_CONNECTED, data("resumed"));
    let event = sub.c().recv().unwrap();
    assert_eq!(
        event.data_as::<&str>(),
        Some(&"resumed"),
        "delivery after overflow: {event:?}"
    );
}
