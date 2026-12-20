// Conversion of lib/svcutil/svcutil.go.

use std::fmt;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use go::chan::{self, select};
use go::context::{self, Context};
use go::errors::{self, Error, ErrorValue};
use go::slog::{Attr, Logger};
use suture::{Event, EventHook, Service, Spec, Supervisor};

pub const SERVICE_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Clone, Debug)]
pub struct FatalErr {
    pub err: Error,
    pub status: ExitStatus,
}

/// AsFatalErr wraps the given error creating a FatalErr. If the given error
/// already is of type FatalErr, it is not wrapped again.
pub fn as_fatal_err(err: Error, status: ExitStatus) -> FatalErr {
    if let Some(ferr) = errors::as_ref::<FatalErr>(&err) {
        return ferr.clone();
    }
    FatalErr { err, status }
}

pub fn is_fatal(err: &Error) -> bool {
    errors::as_ref::<FatalErr>(err).is_some()
}

impl fmt::Display for FatalErr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.err)
    }
}

impl ErrorValue for FatalErr {
    fn unwrap(&self) -> Option<&Error> {
        Some(&self.err)
    }

    fn is(&self, target: &Error) -> bool {
        *target == *suture::ERR_TERMINATE_SUPERVISOR_TREE
    }
}

/// NoRestartErr wraps the given error err (which may be nil) to make sure that
/// `errors.Is(err, suture.ErrDoNotRestart) == true`.
pub fn no_restart_err(err: Option<Error>) -> Error {
    match err {
        None => suture::ERR_DO_NOT_RESTART.clone(),
        Some(err) => Error::from_value(NoRestartErr { err }),
    }
}

struct NoRestartErr {
    err: Error,
}

impl fmt::Display for NoRestartErr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.err)
    }
}

impl ErrorValue for NoRestartErr {
    fn unwrap(&self) -> Option<&Error> {
        Some(&self.err)
    }

    fn is(&self, target: &Error) -> bool {
        *target == *suture::ERR_DO_NOT_RESTART
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct ExitStatus(pub i64);

pub const EXIT_SUCCESS: ExitStatus = ExitStatus(0);
pub const EXIT_ERROR: ExitStatus = ExitStatus(1);
pub const EXIT_NO_UPGRADE_AVAILABLE: ExitStatus = ExitStatus(2);
pub const EXIT_RESTART: ExitStatus = ExitStatus(3);
pub const EXIT_UPGRADE: ExitStatus = ExitStatus(4);
pub const EXIT_NO_RESTART: ExitStatus = ExitStatus(5); // do not get restarted by monitor

impl ExitStatus {
    pub fn as_int(self) -> i64 {
        self.0
    }
}

/// Go's `ServiceWithError`: a service with a name (`fmt.Stringer`) and the
/// error its last run returned.
pub trait ServiceWithError: Service + fmt::Display {
    fn error(&self) -> Option<Error>;
}

type ServeFn = Box<dyn Fn(Context) -> Result<(), Error> + Send + Sync>;

/// AsService wraps the given function to implement suture.Service. In addition
/// it keeps track of the returned error and allows querying that error.
pub fn as_service(
    f: impl Fn(Context) -> Result<(), Error> + Send + Sync + 'static,
    creator: &str,
) -> Arc<dyn ServiceWithError> {
    Arc::new(ServiceImpl {
        creator: creator.to_string(),
        serve: Box::new(f),
        err: Mutex::new(None),
    })
}

struct ServiceImpl {
    creator: String,
    serve: ServeFn,
    err: Mutex<Option<Error>>,
}

impl Service for ServiceImpl {
    fn serve(&self, ctx: Context) -> Result<(), Error> {
        *self.err.lock().unwrap() = None;

        // The error returned by serve() may well be a network timeout, which as
        // of Go 1.19 is a context.DeadlineExceeded, which Suture interprets as
        // a signal to stop the service instead of restarting it. This typically
        // isn't what we want, so we make sure to remove the context specific
        // error types unless *our* context is actually cancelled.
        let err = as_non_context_error(&ctx, (self.serve)(ctx.clone()).err());

        self.err.lock().unwrap().clone_from(&err);

        match err {
            Some(err) => Err(err),
            None => Ok(()),
        }
    }

    fn name(&self) -> String {
        self.to_string()
    }
}

impl ServiceWithError for ServiceImpl {
    fn error(&self) -> Option<Error> {
        self.err.lock().unwrap().clone()
    }
}

impl fmt::Display for ServiceImpl {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Service@{:p} created by {}", self, self.creator)
    }
}

struct DoneService(Box<dyn Fn() + Send + Sync>);

impl Service for DoneService {
    fn serve(&self, ctx: Context) -> Result<(), Error> {
        let _ = ctx.done().recv();
        (self.0)();
        Ok(())
    }
}

/// OnSupervisorDone calls fn when sup is done.
pub fn on_supervisor_done(sup: &Supervisor, f: impl Fn() + Send + Sync + 'static) {
    sup.add(Arc::new(DoneService(Box::new(f))));
}

/// Go ignores the loggers here and logs to the silent default logger.
pub fn spec_with_debug_logger(_loggers: Option<&Logger>) -> Spec {
    spec(Arc::new(|e: &Event| {
        slogutil::logger(None).debug(&e.to_string(), &[])
    }))
}

pub fn spec_with_info_logger(loggers: Option<&Logger>) -> Spec {
    spec(info_event_hook(loggers))
}

fn spec(event_hook: EventHook) -> Spec {
    Spec {
        event_hook: Some(event_hook),
        timeout: SERVICE_TIMEOUT,
        pass_through_panics: true,
        dont_propagate_termination: false,
        ..Default::default()
    }
}

/// infoEventHook prints service failures and failures to stop services at level
/// info. All other events and identical, consecutive failures are logged at
/// debug only.
fn info_event_hook(loggers: Option<&Logger>) -> EventHook {
    let logger = slogutil::logger(loggers);
    // Go's prevTerminate: the service name and error of the last failure.
    let prev_terminate: Mutex<(String, Option<Error>)> = Mutex::new((String::new(), None));
    Arc::new(move |ei: &Event| {
        let m = ei.map();
        let field = |k: &str| m.get(k).cloned().unwrap_or_default();
        let l = logger.with(&[
            Attr::new("supervisor", field("supervisor_name")),
            Attr::new("service", field("service_name")),
        ]);
        match ei {
            Event::StopTimeout(_) => {
                l.warn("Service failed to terminate in a timely manner", &[]);
            }
            Event::ServicePanic(e) => {
                l.error("Caught a service panic, which shouldn't happen", &[]);
                l.warn(&e.to_string(), &[]);
            }
            Event::ServiceTerminate(e) => {
                let mut prev = prev_terminate.lock().unwrap();
                if e.service_name == prev.0 && e.err == prev.1 {
                    l.debug("Service failed repeatedly", &[slogutil::error(&e.err)]);
                } else {
                    l.warn("Service failed", &[slogutil::error(&e.err)]);
                }
                *prev = (e.service_name.clone(), e.err.clone());
                drop(prev);
                l.debug(&e.to_string(), &[]); // Contains some backoff statistics
            }
            Event::Backoff(_) => {
                l.debug("Exiting the backoff state", &[]);
            }
            Event::Resume(_) => {
                l.debug(
                    "Too many service failures - entering the backoff state",
                    &[],
                );
            }
        }
    })
}

/// asNonContextError returns err, except if it is context.Canceled or
/// context.DeadlineExceeded in which case the error will be a simple string
/// representation instead. The given context is checked for cancellation,
/// and if it is cancelled then that error is returned instead of err.
fn as_non_context_error(ctx: &Context, err: Option<Error>) -> Option<Error> {
    if let Some(ctx_err) = ctx.err() {
        return Some(ctx_err);
    }
    if let Some(e) = &err
        && (errors::is(e, &context::CANCELED) || errors::is(e, &context::DEADLINE_EXCEEDED))
    {
        return Some(errors::new(format!("{} (non-context)", e.error())));
    }
    err
}

pub fn call_with_context(
    ctx: &Context,
    f: impl FnOnce() -> Result<(), Error> + Send + 'static,
) -> Result<(), Error> {
    let (done_tx, done) = chan::bounded(1);
    std::thread::Builder::new()
        .name("svcutil.CallWithContext".to_string())
        .spawn(move || {
            let _ = done_tx.send(f());
        })
        .expect("spawning a thread");
    select! {
        recv(done) -> err => err.expect("the call reports"),
        recv(ctx.done()) -> _ => Err(ctx.err().expect("a done context has an error")),
    }
}
