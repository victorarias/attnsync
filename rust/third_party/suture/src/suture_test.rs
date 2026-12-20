use std::collections::VecDeque;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use go::chan::{Receiver, Sender, after, bounded, select};
use go::context::{self, Context};
use go::errors::Error;
use go::time::Time;

use crate::supervisor::State;
use crate::{
    ERR_DO_NOT_RESTART, ERR_SUPERVISOR_NOT_RUNNING, ERR_TERMINATE_SUPERVISOR_TREE, ERR_TIMEOUT,
    ERR_WRONG_SUPERVISOR, Event, EventServicePanic, EventStopTimeout, EventType, Jitter, NoJitter,
    Service, ServiceToken, Spec, Supervisor, new, new_simple,
};

const HAPPY: i64 = 0;
const FAIL: i64 = 1;
const PANIC: i64 = 2;
const HANG: i64 = 3;
const USE_STOP_CHAN: i64 = 4;
const TERMINATE_TREE: i64 = 5;
const DO_NOT_RESTART: i64 = 6;
const FAKE_CONTEXT_CANCEL: i64 = 7;

/// Go's `go s.Serve(ctx)`.
fn go_serve(s: &Supervisor, ctx: Context) -> std::thread::JoinHandle<Result<(), Error>> {
    let s = s.clone();
    std::thread::spawn(move || s.serve(ctx))
}

fn hook(f: impl Fn(&Event) + Send + Sync + 'static) -> crate::EventHook {
    Arc::new(f)
}

fn set_hook(s: &Supervisor, f: impl Fn(&Event) + Send + Sync + 'static) {
    s.spec().event_hook = hook(f);
}

/// Go's `s.getAfterChan = func(time.Duration) <-chan time.Time { return c }`.
fn set_after_chan(s: &Supervisor, c: Receiver<Instant>) {
    s.0.clock.lock().unwrap().after = Arc::new(move |_| c.clone());
}

fn failures(s: &Supervisor) -> f64 {
    s.0.run.lock().unwrap().failures
}

fn last_fail(s: &Supervisor) -> Time {
    s.0.run.lock().unwrap().last_fail
}

fn state(s: &Supervisor) -> State {
    s.0.m.lock().unwrap().state
}

fn same_service(a: &Arc<dyn Service>, b: &Arc<FailableService>) -> bool {
    std::ptr::addr_eq(Arc::as_ptr(a), Arc::as_ptr(b))
}

// Test that supervisors work perfectly when everything is hunky dory.
#[test]
fn test_the_happy_case() {
    let s = new_simple("A");
    assert_eq!(s.to_string(), "A", "Can't get name from a supervisor");
    let service = new_service("B");

    s.add(service.clone());

    let (ctx, cancel) = context::with_cancel(&context::background());
    go_serve(&s, ctx);

    service.started.1.recv().unwrap();

    // If we stop the service, it just gets restarted
    service.take.0.send(FAIL).unwrap();
    service.started.1.recv().unwrap();

    // And it is shut down when we stop the supervisor
    service.take.0.send(USE_STOP_CHAN).unwrap();
    cancel.cancel();
    service.stop.1.recv().unwrap();
}

// Test that adding to a running supervisor does indeed start the service.
#[test]
fn test_adding_to_running_supervisor() {
    let s = new_simple("A1");

    let (ctx, cancel) = context::with_cancel(&context::background());
    s.serve_background(ctx);
    go::defer!(cancel.cancel());

    let service = new_service("B1");
    s.add(service.clone());

    service.started.1.recv().unwrap();

    let services = s.services();
    assert!(
        services.len() == 1 && same_service(&services[0], &service),
        "Can't get list of services as expected."
    );
}

// Test what happens when services fail.
#[test]
fn test_failures() {
    let s = new_simple("A2");
    s.spec().failure_threshold = 3.5;

    let (ctx, cancel) = context::with_cancel(&context::background());
    go_serve(&s, ctx);
    go::defer!({
        // to avoid deadlocks during shutdown, we have to not try to send
        // things out on channels while we're shutting down (this undoes the
        // hook override about 25 lines down)
        set_hook(&s, |_| {});
        cancel.cancel();
    });
    s.sync();

    let service1 = new_service("B2");
    let service2 = new_service("C2");

    s.add(service1.clone());
    service1.started.1.recv().unwrap();
    s.add(service2.clone());
    service2.started.1.recv().unwrap();

    let now_feeder = NowFeeder::new();
    let past_val = go::time::unix(1000000, 0);
    now_feeder.append_times(past_val);
    {
        let nf = now_feeder.clone();
        s.0.clock.lock().unwrap().now = Arc::new(move || nf.get());
    }

    let (resume_tx, resume_rx) = bounded::<Instant>(0);
    set_after_chan(&s, resume_rx);

    let (fail_tx, fail_notify) = bounded::<bool>(0);
    // use this to synchronize on here
    {
        let fail_tx = fail_tx.clone();
        set_hook(&s, move |e| match e {
            Event::ServiceTerminate(e) => fail_tx.send(e.restarting).unwrap(),
            Event::ServicePanic(e) => fail_tx.send(e.restarting).unwrap(),
            _ => {}
        });
    }

    // All that setup was for this: Service1, please return now.
    service1.take.0.send(FAIL).unwrap();
    let restarted = fail_notify.recv().unwrap();
    service1.started.1.recv().unwrap();

    assert!(
        restarted && failures(&s) == 1.0 && last_fail(&s) == past_val,
        "Did not fail in the expected manner"
    );
    // Getting past this means the service was restarted.
    service1.take.0.send(HAPPY).unwrap();

    // Service2, your turn.
    service2.take.0.send(FAIL).unwrap();
    now_feeder.append_times(past_val);
    let restarted = fail_notify.recv().unwrap();
    service2.started.1.recv().unwrap();
    assert!(
        restarted && failures(&s) == 2.0 && last_fail(&s) == past_val,
        "Did not fail in the expected manner"
    );
    // And you're back. (That is, the correct service was restarted.)
    service2.take.0.send(HAPPY).unwrap();

    // Now, one failureDecay later, is everything working correctly?
    let one_decay_later = go::time::unix(1000030, 0);
    now_feeder.append_times(one_decay_later);
    service2.take.0.send(FAIL).unwrap();
    let restarted = fail_notify.recv().unwrap();
    service2.started.1.recv().unwrap();
    // playing a bit fast and loose here with floating point, but...
    // we get 2 by taking the current failure value of 2, decaying it
    // by one interval, which cuts it in half to 1, then adding 1 again,
    // all of which "should" be precise
    assert!(
        restarted && failures(&s) == 2.0 && last_fail(&s) == one_decay_later,
        "Did not decay properly {} {}",
        last_fail(&s),
        one_decay_later
    );

    // For a change of pace, service1 would you be so kind as to panic?
    now_feeder.append_times(one_decay_later);
    service1.take.0.send(PANIC).unwrap();
    let restarted = fail_notify.recv().unwrap();
    service1.started.1.recv().unwrap();
    assert!(
        restarted && failures(&s) == 3.0 && last_fail(&s) == one_decay_later,
        "Did not correctly recover from a panic"
    );

    now_feeder.append_times(one_decay_later);
    let (backing_tx, backingoff) = bounded::<bool>(0);
    set_hook(&s, move |e| match e.event_type() {
        EventType::ServiceTerminate => {
            let Event::ServiceTerminate(e) = e else {
                unreachable!()
            };
            fail_tx.send(e.restarting).unwrap();
        }
        EventType::Backoff => backing_tx.send(true).unwrap(),
        EventType::Resume => backing_tx.send(false).unwrap(),
        _ => {}
    });

    // And with this failure, we trigger the backoff code.
    service1.take.0.send(FAIL).unwrap();
    let backoff = backingoff.recv().unwrap();
    let restarted = fail_notify.recv().unwrap();

    assert!(
        backoff && !restarted && failures(&s) == 4.0,
        "Broke past the threshold but did not log correctly {} {backoff} {restarted}",
        failures(&s)
    );
    assert_eq!(
        service1.m.lock().unwrap().existing,
        0,
        "service1 still exists according to itself?"
    );

    // service2 is still running, because we don't shut anything down in a
    // backoff, we just stop restarting.
    service2.take.0.send(HAPPY).unwrap();

    // verify the service has not been restarted
    // hard to get around race conditions here without simply using a timer...
    let correct = select! {
        send(service1.take.0, HAPPY) -> _ => false,
        recv(after(Duration::from_millis(10))) -> _ => true,
    };
    assert!(correct, "Restarted the service during the backoff interval");

    // tell the supervisor the restart interval has passed
    resume_tx.send(Instant::now()).unwrap();
    let backoff = backingoff.recv().unwrap();
    service1.started.1.recv().unwrap();
    s.sync();
    assert_eq!(
        failures(&s),
        0.0,
        "Did not reset failure count after coming back from timeout."
    );

    now_feeder.append_times(one_decay_later);
    service1.take.0.send(FAIL).unwrap();
    let restarted = fail_notify.recv().unwrap();
    service1.started.1.recv().unwrap();
    assert!(
        restarted && !backoff,
        "For some reason, got that we were backing off again. {restarted} {backoff}"
    );
}

#[test]
fn test_running_already_running() {
    let s = new_simple("A3");
    let (ctx, cancel) = context::with_cancel(&context::background());
    go_serve(&s, ctx);
    go::defer!(cancel.cancel());

    // ensure the supervisor has made it to its main loop
    s.sync();
    let panicked = catch_unwind(AssertUnwindSafe(|| s.serve(context::background()))).is_err();
    assert!(
        panicked,
        "Supervisor failed to prevent itself from double-running."
    );
}

#[test]
fn test_full_construction() {
    let s = new(
        "Moo",
        Spec {
            event_hook: Some(hook(|_| {})),
            failure_decay: 1.0,
            failure_threshold: 2.0,
            failure_backoff: Duration::from_nanos(3),
            timeout: Duration::from_secs(29),
            ..Spec::default()
        },
    );
    let spec = s.spec().clone();
    assert!(
        s.to_string() == "Moo"
            && spec.failure_decay == 1.0
            && spec.failure_threshold == 2.0
            && spec.failure_backoff == Duration::from_nanos(3)
            && spec.timeout == Duration::from_secs(29),
        "Full construction failed somehow"
    );
}

// This is mostly for coverage testing.
#[test]
fn test_default_logging() {
    let s = new_simple("A4");

    let service = new_service("B4");
    s.add(service.clone());

    s.spec().failure_threshold = 0.5;
    s.spec().failure_backoff = Duration::from_millis(25);
    let (ctx, cancel) = context::with_cancel(&context::background());
    go_serve(&s, ctx);
    s.sync();

    service.started.1.recv().unwrap();

    let (resume_tx, resume_rx) = bounded::<Instant>(0);
    set_after_chan(&s, resume_rx);

    service.take.0.send(USE_STOP_CHAN).unwrap();
    service.take.0.send(FAIL).unwrap();
    service.stop.1.recv().unwrap();
    resume_tx.send(Instant::now()).unwrap();

    service.started.1.recv().unwrap();

    service.take.0.send(HAPPY).unwrap();

    let hook = s.spec().event_hook.clone();
    hook(&Event::StopTimeout(EventStopTimeout {
        supervisor: s.clone(),
        supervisor_name: s.name().to_string(),
        service: service.clone(),
        service_name: service.name.clone(),
    }));
    hook(&Event::ServicePanic(EventServicePanic {
        supervisor: s.clone(),
        supervisor_name: s.name().to_string(),
        service: service.clone(),
        service_name: service.name.clone(),
        current_failures: 1.0,
        failure_threshold: 1.0,
        restarting: true,
        panic_msg: "test error".to_string(),
        stacktrace: String::new(),
    }));

    cancel.cancel();
}

#[test]
fn test_nested_supervisors() {
    let super1 = new_simple("Top5");
    let super2 = new_simple("Nested5");
    let service = new_service("Service5");

    set_hook(&super2, |e| {
        if e.event_type() == EventType::StopTimeout {
            panic!("Failed to copy LogBadStop");
        }
    });

    super1.add(Arc::new(super2.clone()));
    super2.add(service.clone());

    // test the functions got copied from super1; if this panics, it didn't
    // get copied
    let hook = super2.spec().event_hook.clone();
    hook(&Event::StopTimeout(EventStopTimeout {
        supervisor: super2.clone(),
        supervisor_name: super2.name().to_string(),
        service: service.clone(),
        service_name: service.name.clone(),
    }));

    let (ctx, cancel) = context::with_cancel(&context::background());
    go_serve(&super1, ctx);
    super1.sync();

    service.started.1.recv().unwrap();
    service.take.0.send(HAPPY).unwrap();

    cancel.cancel();
}

#[test]
fn test_stopping_supervisor_stops_services() {
    let s = new_simple("Top6");
    let service = new_service("Service 6");

    s.add(service.clone());

    let (ctx, cancel) = context::with_cancel(&context::background());
    go_serve(&s, ctx);
    s.sync();

    service.started.1.recv().unwrap();

    service.take.0.send(USE_STOP_CHAN).unwrap();

    cancel.cancel();
    service.stop.1.recv().unwrap();

    let err = s
        .send_control(crate::messages::SupervisorMessage::Sync)
        .unwrap_err();
    assert!(
        err.ptr_eq(&ERR_SUPERVISOR_NOT_RUNNING),
        "supervisor is shut down, should be returning ERR_SUPERVISOR_NOT_RUNNING for send_control"
    );
    assert!(
        s.services().is_empty(),
        "Non-running supervisor is returning services list"
    );
}

// This tests that even if a service is hung, the supervisor will stop.
#[test]
fn test_stopping_still_works_with_hung_services() {
    let s = new_simple("Top7");
    let service = new_service("Service WillHang7");

    s.add(service.clone());

    let (ctx, cancel) = context::with_cancel(&context::background());
    go_serve(&s, ctx);

    service.started.1.recv().unwrap();

    service.take.0.send(USE_STOP_CHAN).unwrap();
    service.take.0.send(HANG).unwrap();

    let (resume_tx, resume_rx) = bounded::<Instant>(0);
    set_after_chan(&s, resume_rx);
    let (fail_tx, fail_notify) = bounded::<()>(0);
    set_hook(&s, move |e| {
        if e.event_type() == EventType::StopTimeout {
            fail_tx.send(()).unwrap();
        }
    });

    // stop the supervisor, then immediately call time on it
    std::thread::spawn(move || cancel.cancel());

    resume_tx.send(Instant::now()).unwrap();
    fail_notify.recv().unwrap();
    service.release.0.send(true).unwrap();
    service.stop.1.recv().unwrap();
}

// This tests that even if a service is hung, the supervisor can still
// remove it.
#[test]
fn test_removing_hung_service() {
    let s = new_simple("TopHungService");
    let (fail_tx, fail_notify) = bounded::<()>(0);
    let (resume_tx, resume_rx) = bounded::<Instant>(0);
    set_after_chan(&s, resume_rx);
    set_hook(&s, move |e| {
        if e.event_type() == EventType::StopTimeout {
            fail_tx.send(()).unwrap();
        }
    });
    let service = new_service("Service WillHang");

    let s_token = s.add(service.clone());

    go_serve(&s, context::background());

    service.started.1.recv().unwrap();
    service.take.0.send(HANG).unwrap();

    let _ = s.remove(s_token);
    resume_tx.send(Instant::now()).unwrap();

    fail_notify.recv().unwrap();
    service.release.0.send(true).unwrap();
}

#[test]
fn test_remove_service() {
    let s = new_simple("Top");
    let service = new_service("ServiceToRemove8");

    let id = s.add(service.clone());

    go_serve(&s, context::background());

    service.started.1.recv().unwrap();
    service.take.0.send(USE_STOP_CHAN).unwrap();

    s.remove(id).expect("Removing service somehow failed");
    service.stop.1.recv().unwrap();

    let wrong_sup = ServiceToken {
        supervisor: id.supervisor + 1,
        service: id.service,
    };
    let err = s.remove(wrong_sup).unwrap_err();
    assert!(
        err.ptr_eq(&ERR_WRONG_SUPERVISOR),
        "Did not detect that the ServiceToken was wrong"
    );
    let err = s
        .remove_and_wait(wrong_sup, Duration::from_secs(1))
        .unwrap_err();
    assert!(
        err.ptr_eq(&ERR_WRONG_SUPERVISOR),
        "Did not detect that the ServiceToken was wrong"
    );
}

#[test]
fn test_service_report() {
    let s = new_simple("Top");
    s.spec().timeout = Duration::from_millis(1);
    let service = new_service("ServiceName");

    let id = s.add(service.clone());
    let (ctx, cancel) = context::with_cancel(&context::background());
    go_serve(&s, ctx);

    service.started.1.recv().unwrap();
    service.take.0.send(HANG).unwrap();

    cancel.cancel();

    let report = s.unstopped_service_report();
    assert_eq!(report.len(), 1, "did not get expected stop service report");
    let r = &report[0];
    assert!(
        r.supervisor_path.len() == 1
            && r.supervisor_path[0].ptr_eq(&s)
            && same_service(&r.service, &service)
            && r.name == "ServiceName"
            && r.service_token == id,
        "did not get expected stop service report"
    );
}

// https://github.com/thejerf/suture/issues/11
//
// The purpose of this test is to verify that it does not cause data races,
// so there are no obvious assertions.
#[test]
fn test_issue_11() {
    let s = new_simple("main");
    s.serve_background(context::background());

    let subsuper = new_simple("sub");
    s.add(Arc::new(subsuper.clone()));

    subsuper.add(new_service("may cause data race"));
}

#[test]
fn test_remove_and_wait() {
    let s = new_simple("main");
    s.spec().timeout = Duration::from_secs(1);
    let (ctx, cancel) = context::with_cancel(&context::background());
    s.serve_background(ctx);

    let service = new_service("A1");
    let token = s.add(service.clone());
    service.started.1.recv().unwrap();

    // Normal termination case; without the useStopChan flag on the
    // NewService, this will just terminate. So we can freely use a long
    // timeout, because it should not trigger.
    s.remove_and_wait(token, Duration::from_secs(1))
        .expect("Happy case for RemoveAndWait failed");
    // Removing already-removed service does unblock the channel
    s.remove_and_wait(token, Duration::from_secs(1))
        .expect("Removing already-removed service failed");

    let service = new_service("A2");
    let token = s.add(service.clone());
    service.started.1.recv().unwrap();
    service.take.0.send(HANG).unwrap();

    // Abnormal case; the service is hung until we release it
    let err = s
        .remove_and_wait(token, Duration::from_millis(1))
        .expect_err("RemoveAndWait unexpectedly returning that everything is fine");
    assert!(
        err.ptr_eq(&ERR_TIMEOUT),
        "Unexpected result for RemoveAndWait on frozen service: {err}"
    );

    // Abnormal case: The service is hung and we get the supervisor
    // stopping instead.
    let service = new_service("A3");
    let token = s.add(service.clone());
    service.started.1.recv().unwrap();
    cancel.cancel();
    let err = s
        .remove_and_wait(token, Duration::from_millis(10))
        .unwrap_err();
    assert!(
        err.ptr_eq(&ERR_SUPERVISOR_NOT_RUNNING),
        "Unexpected result for RemoveAndWait on a stopped service: {err}"
    );

    // Abnormal case: The service takes long to terminate, which takes more than the timeout of the spec, but
    // if the service eventually terminates, this does not hang RemoveAndWait.
    let s = new_simple("main");
    s.spec().timeout = Duration::from_millis(1);
    let (ctx, cancel) = context::with_cancel(&context::background());
    s.serve_background(ctx);
    go::defer!(cancel.cancel());
    let service = new_service("A1");
    let token = s.add(service.clone());
    service.started.1.recv().unwrap();
    service.take.0.send(HANG).unwrap();

    {
        let service = service.clone();
        std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(10));
            service.release.0.send(true).unwrap();
        });
    }

    s.remove_and_wait(token, Duration::ZERO)
        .expect("Unexpected result of RemoveAndWait");
}

#[test]
fn test_supervisor_management_issue_35() {
    let s = new_simple("issue 35");

    for _ in 1..100 {
        let s2 = new_simple("test");
        s.add(Arc::new(s2));
    }

    let (ctx, cancel) = context::with_cancel(&context::background());
    s.serve_background(ctx);
    // should not have any panics
    cancel.cancel();
}

#[test]
fn test_coverage() {
    new(
        "testing coverage",
        Spec {
            event_hook: Some(hook(|_| {})),
            ..Spec::default()
        },
    );
    NoJitter.jitter(Duration::from_millis(1));
}

#[test]
fn test_stop_after_remove_and_wait() {
    let bad_stop_error: Arc<Mutex<Option<String>>> = Arc::default();

    let s = new_simple("main");
    s.spec().timeout = Duration::from_secs(1);
    {
        let bad = bad_stop_error.clone();
        set_hook(&s, move |e| {
            if let Event::StopTimeout(ev) = e {
                *bad.lock().unwrap() = Some(format!(
                    "{}: Service {} failed to terminate in a timely manner",
                    ev.supervisor, ev.service_name
                ));
            }
        });
    }

    let (ctx, cancel) = context::with_cancel(&context::background());
    s.serve_background(ctx);

    let service = new_service("A1");
    let token = s.add(service.clone());

    service.started.1.recv().unwrap();
    service.take.0.send(USE_STOP_CHAN).unwrap();

    s.remove_and_wait(token, Duration::from_secs(1))
        .expect("Happy case for RemoveAndWait failed");
    service.stop.1.recv().unwrap();

    cancel.cancel();

    if let Some(e) = bad_stop_error.lock().unwrap().as_ref() {
        panic!("Unexpected timeout while stopping supervisor: {e}");
    }
}

// This tests that the entire supervisor tree is terminated when a service
// returns returns ErrTerminateTree directly.
#[test]
fn test_service_and_tree_termination() {
    let s1 = new_simple("TestTreeTermination1");
    let s2 = new_simple("TestTreeTermination2");
    s1.add(Arc::new(s2.clone()));

    let service1 = new_service("TestTreeTerminationService1");
    let service2 = new_service("TestTreeTerminationService2");
    let service3 = new_service("TestTreeTerminationService2");
    s2.add(service1.clone());
    s2.add(service2.clone());
    s2.add(service3.clone());

    let (terminated_tx, terminated) = bounded::<()>(0);
    {
        let s1 = s1.clone();
        std::thread::spawn(move || {
            // we don't need the context because the service is going
            // to terminate the supervisor.
            let _ = s1.serve(context::background());
            terminated_tx.send(()).unwrap();
        });
    }

    service1.started.1.recv().unwrap();
    service2.started.1.recv().unwrap();
    service3.started.1.recv().unwrap();

    // OK, everything is up and running. Start by telling one service
    // to terminate itself, and verify it isn't restarted.
    service3.take.0.send(DO_NOT_RESTART).unwrap();

    // I've got nothing other than just waiting for a suitable period
    // of time and hoping for the best here; it's hard to synchronize
    // on an event not happening...!
    std::thread::sleep(Duration::from_micros(250));
    let service3_running = service3.m.lock().unwrap().running;
    assert!(!service3_running, "service3 was restarted");

    service1.take.0.send(TERMINATE_TREE).unwrap();
    terminated.recv().unwrap();

    let running = |s: &FailableService| s.m.lock().unwrap().running;
    assert!(
        !running(&service1) && !running(&service2) && !running(&service3),
        "Didn't shut services & tree down properly."
    );
}

// Test that supervisors set to not propagate service failures upwards will
// not kill the whole tree.
#[test]
fn test_do_not_propagate() {
    let parent = new_simple("TestDoNotPropagate");
    let child = new(
        "TestDoNotPropgate Subtree",
        Spec {
            dont_propagate_termination: true,
            ..Spec::default()
        },
    );

    parent.add(Arc::new(child.clone()));

    let service1 = new_service("should keep running");
    let service2 = new_service("should end up terminating");
    parent.add(service1.clone());
    child.add(service2.clone());

    let (ctx, cancel) = context::with_cancel(&context::background());
    go_serve(&parent, ctx);
    go::defer!(cancel.cancel());

    service1.started.1.recv().unwrap();
    service2.started.1.recv().unwrap();

    service2.take.0.send(TERMINATE_TREE).unwrap();

    // service1 should be running
    eventually_running(&service1, true, Duration::from_millis(1));
    // service2 should not be running
    eventually_running(&service2, false, Duration::from_millis(1));
    // parent supervisor should be running normally
    eventually(&parent, State::Normal, Duration::from_millis(1));
    // child supervisor should be terminated
    eventually(&child, State::Terminated, Duration::from_millis(1));
}

fn eventually_running(s: &FailableService, running: bool, interval: Duration) {
    loop {
        if s.m.lock().unwrap().running == running {
            return;
        }
        std::thread::sleep(interval);
    }
}

fn eventually(s: &Supervisor, want: State, interval: Duration) {
    loop {
        if state(s) == want {
            return;
        }
        std::thread::sleep(interval);
    }
}

#[test]
fn test_add_after_stopping() {
    let s = new_simple("main");
    let (ctx, cancel) = context::with_cancel(&context::background());

    let service = new_service("A1");
    let (sup_done_tx, sup_done) = bounded::<()>(0);
    let (add_done_tx, add_done) = bounded::<()>(0);

    {
        let s = s.clone();
        std::thread::spawn(move || {
            let _ = s.serve(ctx);
            drop(sup_done_tx);
        });
    }

    cancel.cancel();
    let _ = sup_done.recv();

    {
        let s = s.clone();
        std::thread::spawn(move || {
            s.add(service);
            drop(add_done_tx);
        });
    }

    select! {
        recv(after(Duration::from_secs(5))) -> _ => panic!("Timed out waiting for Add to return"),
        recv(add_done) -> _ => {}
    }
}

// Issue 77 is that returning a context.DeadlineExceeded or
// context.Canceled from the job, when the context itself is not
// canceled or deadlined, gets interpreted as an order to shut the
// service down. This tests that the service is in fact restarted.
#[test]
fn test_issue_77() {
    let s = new_simple("TestIssue77");
    let (ctx, cancel) = context::with_cancel(&context::background());
    go::defer!(cancel.cancel());

    let service = new_service("cance1lling");
    s.add(service.clone());

    go_serve(&s, ctx);

    // Service starts
    service.started.1.recv().unwrap();
    // service returns spurious context.Canceled
    service.take.0.send(FAKE_CONTEXT_CANCEL).unwrap();
    // Service restarts
    service.started.1.recv().unwrap();
}

// A test service that can be induced to fail, panic, or hang on demand.
fn new_service(name: &str) -> Arc<FailableService> {
    Arc::new(FailableService {
        name: name.to_string(),
        started: bounded(0),
        take: bounded(0),
        release: bounded(0),
        stop: bounded(1),
        m: Mutex::new(FailableState {
            existing: 0,
            running: false,
        }),
    })
}

struct FailableService {
    name: String,
    started: (Sender<bool>, Receiver<bool>),
    take: (Sender<i64>, Receiver<i64>),
    release: (Sender<bool>, Receiver<bool>),
    stop: (Sender<bool>, Receiver<bool>),
    m: Mutex<FailableState>,
}

struct FailableState {
    existing: i64,
    running: bool,
}

impl Service for FailableService {
    fn serve(&self, ctx: Context) -> Result<(), Error> {
        {
            let mut m = self.m.lock().unwrap();
            if m.existing != 0 {
                // Go makes this an unrecoverable fatal error: the service
                // must never run twice at once.
                eprintln!("FailableService {} started twice", self.name);
                std::process::abort();
            }
            m.existing += 1;
            m.running = true;
        }
        go::defer!(self.m.lock().unwrap().running = false);

        let release_existence = || self.m.lock().unwrap().existing -= 1;

        self.started.0.send(true).unwrap();

        let mut use_stop_chan = false;

        loop {
            select! {
                recv(self.take.1) -> val => match val.unwrap() {
                    HAPPY => {
                        // Do nothing on purpose. Life is good!
                    }
                    FAIL => {
                        release_existence();
                        if use_stop_chan {
                            self.stop.0.send(true).unwrap();
                        }
                        return Ok(());
                    }
                    PANIC => {
                        release_existence();
                        panic!("Panic!");
                    }
                    HANG => {
                        // or more specifically, "hang until I release you"
                        self.release.1.recv().unwrap();
                    }
                    USE_STOP_CHAN => use_stop_chan = true,
                    TERMINATE_TREE => return Err(ERR_TERMINATE_SUPERVISOR_TREE.clone()),
                    DO_NOT_RESTART => return Err(ERR_DO_NOT_RESTART.clone()),
                    FAKE_CONTEXT_CANCEL => {
                        release_existence();
                        return Err(context::CANCELED.clone());
                    }
                    other => panic!("unknown instruction {other}"),
                },
                recv(ctx.done()) -> _ => {
                    release_existence();
                    if use_stop_chan {
                        self.stop.0.send(true).unwrap();
                    }
                    return Err(ctx.err().unwrap());
                }
            }
        }
    }

    fn name(&self) -> String {
        self.name.clone()
    }
}

#[derive(Clone)]
struct NowFeeder {
    values: Arc<Mutex<VecDeque<Time>>>,
}

impl NowFeeder {
    fn new() -> NowFeeder {
        NowFeeder {
            values: Arc::default(),
        }
    }

    fn get(&self) -> Time {
        self.values
            .lock()
            .unwrap()
            .pop_front()
            .expect("Ran out of values for NowFeeder")
    }

    fn append_times(&self, t: Time) {
        self.values.lock().unwrap().push_back(t);
    }
}
