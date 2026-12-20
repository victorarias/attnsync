//! What a supervisor reports through its event hook.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

use go::errors::Error;
use go::slog::Value;

use crate::{Service, Supervisor};

/// Go's `suture.EventHook`.
pub type EventHook = Arc<dyn Fn(&Event) + Send + Sync>;

/// Go's `suture.EventType`.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum EventType {
    StopTimeout,
    ServicePanic,
    ServiceTerminate,
    Backoff,
    Resume,
}

/// Go's `suture.Event` interface, one variant per event type.
#[derive(Clone)]
pub enum Event {
    StopTimeout(EventStopTimeout),
    ServicePanic(EventServicePanic),
    ServiceTerminate(EventServiceTerminate),
    Backoff(EventBackoff),
    Resume(EventResume),
}

impl Event {
    /// Go's `e.Type()`.
    pub fn event_type(&self) -> EventType {
        match self {
            Event::StopTimeout(_) => EventType::StopTimeout,
            Event::ServicePanic(_) => EventType::ServicePanic,
            Event::ServiceTerminate(_) => EventType::ServiceTerminate,
            Event::Backoff(_) => EventType::Backoff,
            Event::Resume(_) => EventType::Resume,
        }
    }

    /// Go's `e.Map()`: the serializable fields by their Go keys.
    pub fn map(&self) -> BTreeMap<&'static str, Value> {
        match self {
            Event::StopTimeout(e) => e.map(),
            Event::ServicePanic(e) => e.map(),
            Event::ServiceTerminate(e) => e.map(),
            Event::Backoff(e) => e.map(),
            Event::Resume(e) => e.map(),
        }
    }
}

/// Go's `e.String()`.
impl fmt::Display for Event {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Event::StopTimeout(e) => e.fmt(f),
            Event::ServicePanic(e) => e.fmt(f),
            Event::ServiceTerminate(e) => e.fmt(f),
            Event::Backoff(e) => e.fmt(f),
            Event::Resume(e) => e.fmt(f),
        }
    }
}

impl fmt::Debug for Event {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:?}({self})", self.event_type())
    }
}

/// A service did not stop within the supervisor's timeout.
#[derive(Clone)]
pub struct EventStopTimeout {
    pub supervisor: Supervisor,
    pub supervisor_name: String,
    pub service: Arc<dyn Service>,
    pub service_name: String,
}

impl EventStopTimeout {
    pub fn map(&self) -> BTreeMap<&'static str, Value> {
        BTreeMap::from([
            ("supervisor_name", Value::from(&self.supervisor_name)),
            ("service_name", Value::from(&self.service_name)),
        ])
    }
}

impl fmt::Display for EventStopTimeout {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}: Service {} failed to terminate in a timely manner",
            self.supervisor, self.service_name
        )
    }
}

/// A service panicked (only when the supervisor recovers panics).
#[derive(Clone)]
pub struct EventServicePanic {
    pub supervisor: Supervisor,
    pub supervisor_name: String,
    pub service: Arc<dyn Service>,
    pub service_name: String,
    pub current_failures: f64,
    pub failure_threshold: f64,
    pub restarting: bool,
    pub panic_msg: String,
    pub stacktrace: String,
}

impl EventServicePanic {
    pub fn map(&self) -> BTreeMap<&'static str, Value> {
        BTreeMap::from([
            ("supervisor_name", Value::from(&self.supervisor_name)),
            ("service_name", Value::from(&self.service_name)),
            ("current_failures", Value::from(self.current_failures)),
            ("failure_threshold", Value::from(self.failure_threshold)),
            ("restarting", Value::from(self.restarting)),
            ("panic_msg", Value::from(&self.panic_msg)),
            ("stacktrace", Value::from(&self.stacktrace)),
        ])
    }
}

impl fmt::Display for EventServicePanic {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}, panic: {}, stacktrace: {}",
            service_failure_string(
                &self.supervisor_name,
                &self.service_name,
                self.current_failures,
                self.failure_threshold,
                self.restarting
            ),
            self.panic_msg,
            self.stacktrace
        )
    }
}

/// A service returned.
#[derive(Clone)]
pub struct EventServiceTerminate {
    pub supervisor: Supervisor,
    pub supervisor_name: String,
    pub service: Arc<dyn Service>,
    pub service_name: String,
    pub current_failures: f64,
    pub failure_threshold: f64,
    pub restarting: bool,
    /// What the service returned; `None` for a service that returned nil.
    pub err: Option<Error>,
}

impl EventServiceTerminate {
    pub fn map(&self) -> BTreeMap<&'static str, Value> {
        BTreeMap::from([
            ("supervisor_name", Value::from(&self.supervisor_name)),
            ("service_name", Value::from(&self.service_name)),
            ("current_failures", Value::from(self.current_failures)),
            ("failure_threshold", Value::from(self.failure_threshold)),
            ("restarting", Value::from(self.restarting)),
            ("error", Value::from(self.err.clone())),
        ])
    }
}

impl fmt::Display for EventServiceTerminate {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let failure = service_failure_string(
            &self.supervisor_name,
            &self.service_name,
            self.current_failures,
            self.failure_threshold,
            self.restarting,
        );
        match &self.err {
            Some(e) => write!(f, "{failure}, error: {e}"),
            // What Go's %s prints for a nil interface.
            None => write!(f, "{failure}, error: %!s(<nil>)"),
        }
    }
}

fn service_failure_string(
    supervisor: &str,
    service: &str,
    current_failures: f64,
    failure_threshold: f64,
    restarting: bool,
) -> String {
    format!(
        "{supervisor}: Failed service '{service}' ({current_failures:.6} failures of {failure_threshold:.6}), restarting: {restarting}"
    )
}

/// Too many failures: the supervisor stops restarting services for a while.
#[derive(Clone)]
pub struct EventBackoff {
    pub supervisor: Supervisor,
    pub supervisor_name: String,
}

impl EventBackoff {
    pub fn map(&self) -> BTreeMap<&'static str, Value> {
        BTreeMap::from([("supervisor_name", Value::from(&self.supervisor_name))])
    }
}

impl fmt::Display for EventBackoff {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: Entering the backoff state.", self.supervisor)
    }
}

/// The backoff is over; services restart again.
#[derive(Clone)]
pub struct EventResume {
    pub supervisor: Supervisor,
    pub supervisor_name: String,
}

impl EventResume {
    pub fn map(&self) -> BTreeMap<&'static str, Value> {
        BTreeMap::from([("supervisor_name", Value::from(&self.supervisor_name))])
    }
}

impl fmt::Display for EventResume {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: Exiting backoff state.", self.supervisor)
    }
}
