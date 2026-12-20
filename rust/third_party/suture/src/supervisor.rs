//! The [Supervisor]: runs services, restarts them when they fail, backs
//! off when they fail too often, and stops them when its context ends.

use std::any::Any;
use std::collections::HashMap;
use std::fmt;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, LazyLock, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use go::chan::{Receiver, Sender, bounded, never, select};
use go::context::{self, CancelFunc, Context};
use go::errorf;
use go::errors::{self, Error};
use go::sync::Done;
use go::time::Time;

use crate::errors_after_13::{ERR_DO_NOT_RESTART, ERR_TERMINATE_SUPERVISOR_TREE, is_err};
use crate::events::{
    Event, EventBackoff, EventHook, EventResume, EventServicePanic, EventServiceTerminate,
    EventStopTimeout,
};
use crate::messages::SupervisorMessage;
use crate::service::Service;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum State {
    NotRunning,
    Normal,
    Paused,
    Terminated,
}

pub(crate) type SupervisorId = u32;
pub(crate) type ServiceId = u32;

/// `ErrSupervisorNotRunning`.
pub static ERR_SUPERVISOR_NOT_RUNNING: LazyLock<Error> =
    LazyLock::new(|| errors::new("supervisor not running"));
/// `ErrWrongSupervisor`.
pub static ERR_WRONG_SUPERVISOR: LazyLock<Error> =
    LazyLock::new(|| errors::new("wrong supervisor for this service token, no service removed"));
/// `ErrTimeout`.
pub static ERR_TIMEOUT: LazyLock<Error> =
    LazyLock::new(|| errors::new("waiting for service to stop has timed out"));
/// `ErrSupervisorNotTerminated`.
pub static ERR_SUPERVISOR_NOT_TERMINATED: LazyLock<Error> =
    LazyLock::new(|| errors::new("supervisor not terminated"));
/// `ErrSupervisorNotStarted`.
pub static ERR_SUPERVISOR_NOT_STARTED: LazyLock<Error> =
    LazyLock::new(|| errors::new("supervisor not started yet"));

/// Go's `*suture.Supervisor`. Clones are the same supervisor.
///
/// Start it with [Supervisor::serve], [Supervisor::serve_background], or by
/// adding it to another supervisor.
#[derive(Clone)]
pub struct Supervisor(pub(crate) Arc<Inner>);

pub(crate) struct Inner {
    pub(crate) name: String,
    pub(crate) id: SupervisorId,
    pub(crate) spec: Mutex<ResolvedSpec>,
    /// What the serving thread owns in Go; also touched by `add` before
    /// the supervisor runs. Locked before `m`.
    pub(crate) run: Mutex<Run>,
    /// Go's `s.m`.
    pub(crate) m: Mutex<Shared>,
    pub(crate) control: (Sender<SupervisorMessage>, Receiver<SupervisorMessage>),
    pub(crate) notify_service_done: (Sender<ServiceId>, Receiver<ServiceId>),
    /// Closed when the supervisor has stopped.
    pub(crate) liveness: Done,
    /// The context `serve` runs under, and its cancel.
    pub(crate) ctx: Mutex<Option<(Context, CancelFunc)>>,
    pub(crate) clock: Mutex<Clock>,
}

pub(crate) struct Run {
    pub(crate) services: HashMap<ServiceId, ServiceWithName>,
    pub(crate) cancellations: HashMap<ServiceId, Cancellation>,
    pub(crate) services_shutting_down: HashMap<ServiceId, ServiceWithName>,
    pub(crate) last_fail: Time,
    pub(crate) failures: f64,
    pub(crate) restart_queue: Vec<ServiceId>,
    pub(crate) service_counter: ServiceId,
    pub(crate) resume_timer: Receiver<Instant>,
}

pub(crate) struct Shared {
    pub(crate) state: State,
    pub(crate) unstopped_service_report: UnstoppedServiceReport,
}

/// Go's `getNow` and `getAfterChan`, replaceable by tests.
pub(crate) struct Clock {
    pub(crate) now: Arc<dyn Fn() -> Time + Send + Sync>,
    pub(crate) after: Arc<dyn Fn(Duration) -> Receiver<Instant> + Send + Sync>,
}

/// Cancels a running service and waits for its `serve` to return.
pub(crate) type Cancellation = Arc<dyn Fn() + Send + Sync>;

#[derive(Clone)]
pub(crate) struct ServiceWithName {
    pub(crate) service: Arc<dyn Service>,
    pub(crate) name: String,
}

static CURRENT_SUPERVISOR_ID: AtomicU32 = AtomicU32::new(0);

fn next_supervisor_id() -> SupervisorId {
    CURRENT_SUPERVISOR_ID.fetch_add(1, Ordering::Relaxed) + 1
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

/// Go's `suture.New(name, spec)`. Unset spec fields take the defaults listed
/// on [Spec].
pub fn new(name: impl Into<String>, spec: Spec) -> Supervisor {
    let name = name.into();
    Supervisor(Arc::new(Inner {
        id: next_supervisor_id(),
        spec: Mutex::new(spec.configure_defaults()),
        run: Mutex::new(Run {
            services: HashMap::new(),
            cancellations: HashMap::new(),
            services_shutting_down: HashMap::new(),
            last_fail: Time::default(),
            failures: 0.0,
            restart_queue: Vec::new(),
            service_counter: 0,
            resume_timer: never(),
        }),
        m: Mutex::new(Shared {
            state: State::NotRunning,
            unstopped_service_report: Vec::new(),
        }),
        control: bounded(0),
        notify_service_done: bounded(0),
        liveness: Done::new(),
        ctx: Mutex::new(None),
        clock: Mutex::new(Clock {
            now: Arc::new(go::time::now),
            after: Arc::new(go::chan::after),
        }),
        name,
    }))
}

/// Go's `suture.NewSimple(name)`: a supervisor with the default spec.
pub fn new_simple(name: impl Into<String>) -> Supervisor {
    new(name, Spec::default())
}

impl Supervisor {
    /// Go's `s.Name`.
    pub fn name(&self) -> &str {
        &self.0.name
    }

    pub(crate) fn spec(&self) -> MutexGuard<'_, ResolvedSpec> {
        lock(&self.0.spec)
    }

    fn event_hook(&self) -> EventHook {
        self.spec().event_hook.clone()
    }

    pub(crate) fn get_now(&self) -> Time {
        let now = lock(&self.0.clock).now.clone();
        now()
    }

    pub(crate) fn get_after_chan(&self, d: Duration) -> Receiver<Instant> {
        let after = lock(&self.0.clock).after.clone();
        after(d)
    }

    /// Go's `s.Add(service)`: starts the service now if the supervisor runs,
    /// when it starts if it has not yet, and not at all (an empty token) if
    /// it has stopped. A child supervisor takes this one's event hook.
    pub fn add(&self, service: Arc<dyn Service>) -> ServiceToken {
        if let Some(child) = service.supervisor() {
            let hook = self.event_hook();
            child.spec().event_hook = hook;
        }
        let name = service.name();
        {
            let mut run = lock(&self.0.run);
            let st = lock(&self.0.m);
            if st.state == State::NotRunning {
                let id = run.service_counter;
                run.service_counter += 1;
                run.services.insert(id, ServiceWithName { service, name });
                run.restart_queue.push(id);
                return ServiceToken {
                    supervisor: self.0.id,
                    service: id,
                };
            }
        }
        let (response, answer) = bounded(0);
        if self
            .send_control(SupervisorMessage::AddService {
                service,
                name,
                response,
            })
            .is_err()
        {
            return ServiceToken::default();
        }
        let id = answer
            .recv()
            .expect("a supervisor answers every add it takes");
        ServiceToken {
            supervisor: self.0.id,
            service: id,
        }
    }

    /// Go's `s.ServeBackground(ctx)`: serves on a new thread and returns once
    /// the supervisor runs. The channel delivers what [Supervisor::serve] returns.
    pub fn serve_background(&self, ctx: Context) -> Receiver<Result<(), Error>> {
        let (tx, rx) = bounded(1);
        let s = self.clone();
        std::thread::Builder::new()
            .name(format!("suture {}", self.0.name))
            .spawn(move || {
                let _ = tx.send(s.serve(ctx));
            })
            .expect("spawning a thread");
        self.sync();
        rx
    }

    /// Go's `s.Serve(ctx)`: runs the supervisor until `ctx` is done (returning
    /// its error) or a service terminates the tree.
    ///
    /// Panics if the supervisor is already serving.
    pub fn serve(&self, ctx: Context) -> Result<(), Error> {
        let (ctx, my_cancel) = context::with_cancel(&ctx);
        {
            let mut st = lock(&self.0.m);
            if st.state == State::Normal || st.state == State::Paused {
                drop(st);
                panic!("Called .Serve() on a supervisor that is already Serve()ing");
            }
            *lock(&self.0.ctx) = Some((ctx.clone(), my_cancel));
            st.state = State::Normal;
        }
        let me = self.clone();
        go::defer!(lock(&me.0.m).state = State::Terminated);

        {
            let mut run = lock(&self.0.run);
            for id in std::mem::take(&mut run.restart_queue) {
                if let Some(named) = run.services.get(&id).cloned() {
                    self.run_service(&mut run, &ctx, named.service, id);
                }
            }
        }

        let control = self.0.control.1.clone();
        let notify_service_done = self.0.notify_service_done.1.clone();
        loop {
            let resume_timer = lock(&self.0.run).resume_timer.clone();
            select! {
                recv(ctx.done()) -> _ => {
                    self.stop_supervisor();
                    return Err(ctx.err().expect("a done context has an error"));
                }
                recv(control) -> m => {
                    let m = m.expect("the supervisor holds its own control sender");
                    if let Some(result) = self.handle_message(&ctx, m) {
                        return result;
                    }
                }
                recv(notify_service_done) -> id => {
                    let id = id.expect("the supervisor holds its own notification sender");
                    lock(&self.0.run).services_shutting_down.remove(&id);
                }
                recv(resume_timer) -> _ => {
                    let mut run = lock(&self.0.run);
                    lock(&self.0.m).state = State::Normal;
                    run.failures = 0.0;
                    run.resume_timer = never();
                    (self.event_hook())(&Event::Resume(EventResume {
                        supervisor: self.clone(),
                        supervisor_name: self.0.name.clone(),
                    }));
                    for id in std::mem::take(&mut run.restart_queue) {
                        if let Some(named) = run.services.get(&id).cloned() {
                            self.run_service(&mut run, &ctx, named.service, id);
                        }
                    }
                }
            }
        }
    }

    /// Handles one control message; `Some` when `serve` must return.
    fn handle_message(&self, ctx: &Context, m: SupervisorMessage) -> Option<Result<(), Error>> {
        match m {
            SupervisorMessage::ServiceFailed {
                id,
                panic_val,
                stacktrace,
            } => {
                let mut run = lock(&self.0.run);
                self.handle_failed_service(
                    &mut run,
                    ctx,
                    id,
                    Failure::Panic(panic_val, stacktrace),
                );
            }
            SupervisorMessage::ServiceEnded { id, err } => {
                let mut run = lock(&self.0.run);
                if run.services.contains_key(&id) {
                    if is_err(err.as_ref(), &ERR_DO_NOT_RESTART) || ctx.err().is_some() {
                        run.services.remove(&id);
                        // The service has returned, so this does not block.
                        if let Some(cancel) = run.cancellations.remove(&id) {
                            cancel();
                        }
                    } else if is_err(err.as_ref(), &ERR_TERMINATE_SUPERVISOR_TREE) {
                        drop(run);
                        self.stop_supervisor();
                        if self.spec().dont_propagate_termination {
                            return Some(Err(ERR_DO_NOT_RESTART.clone()));
                        }
                        return Some(Err(err.expect("matched ERR_TERMINATE_SUPERVISOR_TREE")));
                    } else {
                        let err = match err {
                            Some(e)
                                if errors::is(&e, &context::DEADLINE_EXCEEDED)
                                    || errors::is(&e, &context::CANCELED) =>
                            {
                                Some(
                                    errorf!(e; "from some other context, not the service's context, so service is being restarted: {}", e),
                                )
                            }
                            other => other,
                        };
                        self.handle_failed_service(&mut run, ctx, id, Failure::Returned(err));
                    }
                }
            }
            SupervisorMessage::AddService {
                service,
                name,
                response,
            } => {
                let mut run = lock(&self.0.run);
                let id = run.service_counter;
                run.service_counter += 1;
                run.services.insert(
                    id,
                    ServiceWithName {
                        service: service.clone(),
                        name,
                    },
                );
                self.run_service(&mut run, ctx, service, id);
                drop(run);
                let _ = response.send(id);
            }
            SupervisorMessage::RemoveService { id, notification } => {
                let mut run = lock(&self.0.run);
                self.remove_service(&mut run, id, notification);
            }
            SupervisorMessage::ListServices(c) => {
                let services = lock(&self.0.run)
                    .services
                    .values()
                    .map(|s| s.service.clone())
                    .collect();
                let _ = c.send(services);
            }
            SupervisorMessage::Sync => {}
        }
        None
    }

    /// Go's `s.UnstoppedServiceReport()`: waits for the supervisor to stop and
    /// returns the services that had not stopped within its timeout.
    pub fn unstopped_service_report(&self) -> UnstoppedServiceReport {
        self.0.liveness.wait();
        lock(&self.0.m).unstopped_service_report.clone()
    }

    fn handle_failed_service(&self, run: &mut Run, ctx: &Context, id: ServiceId, failure: Failure) {
        let now = self.get_now();
        let spec = self.spec().clone();
        if run.last_fail.is_zero() {
            run.last_fail = now;
            run.failures = 1.0;
        } else {
            let since_last_fail = now.sub_nanos(&run.last_fail) as f64 / 1e9;
            let intervals = since_last_fail / spec.failure_decay;
            run.failures = run.failures * 0.5f64.powf(intervals) + 1.0;
        }

        if run.failures > spec.failure_threshold {
            lock(&self.0.m).state = State::Paused;
            (spec.event_hook)(&Event::Backoff(EventBackoff {
                supervisor: self.clone(),
                supervisor_name: self.0.name.clone(),
            }));
            run.resume_timer =
                self.get_after_chan(spec.backoff_jitter.jitter(spec.failure_backoff));
        }

        run.last_fail = now;

        let Some(failed) = run.services.get(&id).cloned() else {
            return;
        };
        let cur_state = lock(&self.0.m).state;
        if cur_state == State::Normal {
            self.run_service(run, ctx, failed.service.clone(), id);
        } else {
            run.restart_queue.push(id);
        }
        let event = match failure {
            Failure::Panic(panic_val, stacktrace) => Event::ServicePanic(EventServicePanic {
                supervisor: self.clone(),
                supervisor_name: self.0.name.clone(),
                service: failed.service,
                service_name: failed.name,
                current_failures: run.failures,
                failure_threshold: spec.failure_threshold,
                restarting: cur_state == State::Normal,
                panic_msg: panic_message(&*panic_val),
                stacktrace,
            }),
            Failure::Returned(err) => Event::ServiceTerminate(EventServiceTerminate {
                supervisor: self.clone(),
                supervisor_name: self.0.name.clone(),
                service: failed.service,
                service_name: failed.name,
                current_failures: run.failures,
                failure_threshold: spec.failure_threshold,
                restarting: cur_state == State::Normal,
                err,
            }),
        };
        (spec.event_hook)(&event);
    }

    fn run_service(&self, run: &mut Run, ctx: &Context, service: Arc<dyn Service>, id: ServiceId) {
        let (child_ctx, cancel) = context::with_cancel(ctx);
        let done = Arc::new(Done::new());
        let blocking_cancellation: Cancellation = {
            let (cancel, done) = (cancel.clone(), done.clone());
            Arc::new(move || {
                cancel.cancel();
                done.wait();
            })
        };
        run.cancellations.insert(id, blocking_cancellation);
        let pass_through_panics = self.spec().pass_through_panics;
        let s = self.clone();
        std::thread::Builder::new()
            .name(format!("suture {}", s.0.name))
            .spawn(move || {
                let result = catch_unwind(AssertUnwindSafe(|| service.serve(child_ctx)));
                cancel.cancel();
                done.close();
                match result {
                    Ok(r) => s.service_ended(id, r.err()),
                    // Go lets the panic crash the program; the panic hook
                    // has already printed it. Exit status 2 is Go's.
                    Err(_) if pass_through_panics => std::process::exit(2),
                    Err(panic_val) => {
                        let stacktrace = std::backtrace::Backtrace::force_capture().to_string();
                        s.fail(id, panic_val, stacktrace);
                    }
                }
            })
            .expect("spawning a thread");
    }

    fn remove_service(&self, run: &mut Run, id: ServiceId, notification: Option<Sender<()>>) {
        let Some(named) = run.services.remove(&id) else {
            if let Some(n) = notification {
                let _ = n.send(());
            }
            return;
        };
        let cancel = run.cancellations.remove(&id);
        run.services_shutting_down.insert(id, named.clone());
        let s = self.clone();
        std::thread::Builder::new()
            .name(format!("suture {} remove", s.0.name))
            .spawn(move || {
                let (success_tx, success_rx) = bounded::<()>(0);
                std::thread::Builder::new()
                    .name(format!("suture {} stop", s.0.name))
                    .spawn(move || {
                        if let Some(cancel) = cancel {
                            cancel();
                        }
                        drop(success_tx);
                        if let Some(n) = notification {
                            let _ = n.send(());
                        }
                    })
                    .expect("spawning a thread");
                let timeout = s.get_after_chan(s.spec().timeout);
                select! {
                    recv(success_rx) -> _ => {}
                    recv(timeout) -> _ => {
                        (s.event_hook())(&Event::StopTimeout(EventStopTimeout {
                            supervisor: s.clone(),
                            supervisor_name: s.0.name.clone(),
                            service: named.service,
                            service_name: named.name,
                        }));
                    }
                }
                // Go blocks here forever if the supervisor has stopped;
                // returning then frees the thread.
                select! {
                    send(s.0.notify_service_done.0, id) -> _ => {}
                    recv(s.0.liveness.chan()) -> _ => {}
                }
            })
            .expect("spawning a thread");
    }

    fn stop_supervisor(&self) -> UnstoppedServiceReport {
        let mut run = lock(&self.0.run);
        let (notify_tx, notify_rx) = bounded(run.services.len());
        for (id, named) in std::mem::take(&mut run.services) {
            let cancel = run.cancellations.remove(&id);
            run.services_shutting_down.insert(id, named);
            let notify = notify_tx.clone();
            std::thread::Builder::new()
                .name(format!("suture {} stop", self.0.name))
                .spawn(move || {
                    // A service waiting in the restart queue has nothing to cancel.
                    if let Some(cancel) = cancel {
                        cancel();
                    }
                    let _ = notify.send(id);
                })
                .expect("spawning a thread");
        }
        drop(notify_tx);

        let timeout = self.get_after_chan(self.spec().timeout);
        let notify_service_done = self.0.notify_service_done.1.clone();
        while !run.services_shutting_down.is_empty() {
            select! {
                recv(notify_rx) -> id => {
                    if let Ok(id) = id {
                        run.services_shutting_down.remove(&id);
                    }
                }
                recv(notify_service_done) -> id => {
                    if let Ok(id) = id {
                        run.services_shutting_down.remove(&id);
                    }
                }
                recv(timeout) -> _ => {
                    let hook = self.event_hook();
                    for named in run.services_shutting_down.values() {
                        hook(&Event::StopTimeout(EventStopTimeout {
                            supervisor: self.clone(),
                            supervisor_name: self.0.name.clone(),
                            service: named.service.clone(),
                            service_name: named.name.clone(),
                        }));
                    }
                    break;
                }
            }
        }
        if let Some((_, cancel)) = lock(&self.0.ctx).as_ref() {
            cancel.cancel();
        }
        let liveness = &self.0.liveness;
        go::defer!(liveness.close());

        let report: UnstoppedServiceReport = run
            .services_shutting_down
            .iter()
            .map(|(&id, named)| UnstoppedService {
                supervisor_path: vec![self.clone()],
                service: named.service.clone(),
                name: named.name.clone(),
                service_token: ServiceToken {
                    supervisor: self.0.id,
                    service: id,
                },
            })
            .collect();
        if !report.is_empty() {
            lock(&self.0.m).unstopped_service_report = report.clone();
        }
        report
    }

    pub(crate) fn send_control(&self, sm: SupervisorMessage) -> Result<(), Error> {
        let done = match lock(&self.0.ctx).as_ref() {
            None => return Err(ERR_SUPERVISOR_NOT_STARTED.clone()),
            Some((ctx, _)) => ctx.done().clone(),
        };
        select! {
            send(self.0.control.0, sm) -> _ => Ok(()),
            recv(done) -> _ => Err(ERR_SUPERVISOR_NOT_RUNNING.clone()),
        }
    }

    /// Go's `s.Remove(token)`: stops the service without waiting for it.
    pub fn remove(&self, id: ServiceToken) -> Result<(), Error> {
        if id.supervisor != self.0.id {
            return Err(ERR_WRONG_SUPERVISOR.clone());
        }
        match self.send_control(SupervisorMessage::RemoveService {
            id: id.service,
            notification: None,
        }) {
            Err(e) if e.ptr_eq(&ERR_SUPERVISOR_NOT_RUNNING) => Ok(()),
            r => r,
        }
    }

    /// Go's `s.RemoveAndWait(token, timeout)`: stops the service and waits for
    /// it up to `timeout` (zero waits forever). [ERR_TIMEOUT] if it did not
    /// stop in time or the supervisor stopped first.
    pub fn remove_and_wait(&self, id: ServiceToken, timeout: Duration) -> Result<(), Error> {
        if id.supervisor != self.0.id {
            return Err(ERR_WRONG_SUPERVISOR.clone());
        }
        let timeout_c = if timeout > Duration::ZERO {
            go::chan::after(timeout)
        } else {
            never()
        };
        let (notification, notified) = bounded(0);
        self.send_control(SupervisorMessage::RemoveService {
            id: id.service,
            notification: Some(notification),
        })?;
        let done = match lock(&self.0.ctx).as_ref() {
            Some((ctx, _)) => ctx.done().clone(),
            None => never(),
        };
        select! {
            recv(notified) -> _ => Ok(()),
            recv(done) -> _ => Err(ERR_TIMEOUT.clone()),
            recv(timeout_c) -> _ => Err(ERR_TIMEOUT.clone()),
        }
    }

    /// Go's `s.Services()`: the services this supervisor runs; empty when it
    /// is not running (Go returns nil).
    pub fn services(&self) -> Vec<Arc<dyn Service>> {
        let (c, services) = bounded(0);
        if self
            .send_control(SupervisorMessage::ListServices(c))
            .is_ok()
        {
            return services.recv().unwrap_or_default();
        }
        Vec::new()
    }

    /// Whether two handles are the same supervisor.
    pub fn ptr_eq(&self, other: &Supervisor) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

enum Failure {
    Panic(Box<dyn Any + Send>, String),
    Returned(Option<Error>),
}

/// Go's `fmt.Sprintf("%v", recover())` for the payloads `panic!` makes.
fn panic_message(v: &(dyn Any + Send)) -> String {
    if let Some(s) = v.downcast_ref::<&str>() {
        s.to_string()
    } else if let Some(s) = v.downcast_ref::<String>() {
        s.clone()
    } else if let Some(e) = v.downcast_ref::<Error>() {
        e.to_string()
    } else {
        "<non-string panic value>".to_string()
    }
}

/// Go's `s.String()`.
impl fmt::Display for Supervisor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0.name)
    }
}

impl fmt::Debug for Supervisor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Supervisor({:?})", self.0.name)
    }
}

/// A supervisor is a service: added to another supervisor it runs as a subtree.
impl Service for Supervisor {
    fn serve(&self, ctx: Context) -> Result<(), Error> {
        Supervisor::serve(self, ctx)
    }

    fn name(&self) -> String {
        self.0.name.clone()
    }

    fn supervisor(&self) -> Option<&Supervisor> {
        Some(self)
    }
}

/// Go's `suture.ServiceToken`: identifies a service added to a supervisor.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
pub struct ServiceToken {
    pub(crate) supervisor: SupervisorId,
    pub(crate) service: ServiceId,
}

/// Go's `suture.UnstoppedService`.
#[derive(Clone)]
pub struct UnstoppedService {
    pub supervisor_path: Vec<Supervisor>,
    pub service: Arc<dyn Service>,
    pub name: String,
    pub service_token: ServiceToken,
}

/// Go's `suture.UnstoppedServiceReport`.
pub type UnstoppedServiceReport = Vec<UnstoppedService>;

/// Go's `suture.Jitter`: spreads out the backoff of supervisors that failed together.
pub trait Jitter: Send + Sync {
    fn jitter(&self, d: Duration) -> Duration;
}

/// Go's `suture.NoJitter`.
pub struct NoJitter;

impl Jitter for NoJitter {
    fn jitter(&self, d: Duration) -> Duration {
        d
    }
}

/// Go's `suture.DefaultJitter`: adds up to half of `d` at random.
#[derive(Default)]
pub struct DefaultJitter {
    state: Mutex<u64>,
}

impl Jitter for DefaultJitter {
    fn jitter(&self, d: Duration) -> Duration {
        let mut state = lock(&self.state);
        if *state == 0 {
            *state = go::time::now().unix_nano() as u64 | 1;
        }
        // splitmix64; Go uses math/rand, whose sequence nothing relies on.
        *state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = *state;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^= z >> 31;
        let jitter = (z >> 11) as f64 / (1u64 << 53) as f64 / 2.0;
        d + Duration::from_secs_f64(d.as_secs_f64() * jitter)
    }
}

/// Go's `suture.Spec`. Zero fields take Go's defaults: failure decay 30
/// (seconds), failure threshold 5, failure backoff 15 s, [DefaultJitter],
/// timeout 10 s, and an event hook that prints the event to stderr the way
/// Go's `log.Print` does.
#[derive(Clone, Default)]
pub struct Spec {
    pub event_hook: Option<EventHook>,
    pub failure_decay: f64,
    pub failure_threshold: f64,
    pub failure_backoff: Duration,
    pub backoff_jitter: Option<Arc<dyn Jitter>>,
    pub timeout: Duration,
    pub pass_through_panics: bool,
    pub dont_propagate_termination: bool,
}

/// A [Spec] with its defaults filled in.
#[derive(Clone)]
pub(crate) struct ResolvedSpec {
    pub(crate) event_hook: EventHook,
    pub(crate) failure_decay: f64,
    pub(crate) failure_threshold: f64,
    pub(crate) failure_backoff: Duration,
    pub(crate) backoff_jitter: Arc<dyn Jitter>,
    pub(crate) timeout: Duration,
    pub(crate) pass_through_panics: bool,
    pub(crate) dont_propagate_termination: bool,
}

impl Spec {
    fn configure_defaults(self) -> ResolvedSpec {
        let or = |v: f64, d: f64| if v == 0.0 { d } else { v };
        let or_d = |v: Duration, d: Duration| if v.is_zero() { d } else { v };
        ResolvedSpec {
            event_hook: self.event_hook.unwrap_or_else(|| {
                Arc::new(|e: &Event| {
                    eprintln!("{} {e}", go::time::now().format("2006/01/02 15:04:05"))
                })
            }),
            failure_decay: or(self.failure_decay, 30.0),
            failure_threshold: or(self.failure_threshold, 5.0),
            failure_backoff: or_d(self.failure_backoff, Duration::from_secs(15)),
            backoff_jitter: self
                .backoff_jitter
                .unwrap_or_else(|| Arc::new(DefaultJitter::default())),
            timeout: or_d(self.timeout, Duration::from_secs(10)),
            pass_through_panics: self.pass_through_panics,
            dont_propagate_termination: self.dont_propagate_termination,
        }
    }
}
