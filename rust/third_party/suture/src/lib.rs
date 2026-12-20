//! Erlang-like supervisor trees: a port of the parts of
//! github.com/thejerf/suture/v4 (v4.0.6) that the engine uses.
//!
//! Create a [Supervisor] with [new] or [new_simple], [Supervisor::add]
//! services (anything implementing [Service], including other supervisors),
//! and call [Supervisor::serve]. A service that returns or panics is
//! restarted; one failing too often makes the supervisor back off. A child
//! supervisor takes its parent's event hook when added. See ../NOTES.md for
//! what differs from Go.

mod errors_after_13;
mod events;
mod messages;
mod service;
mod supervisor;

pub use errors_after_13::{ERR_DO_NOT_RESTART, ERR_TERMINATE_SUPERVISOR_TREE};
pub use events::{
    Event, EventBackoff, EventHook, EventResume, EventServicePanic, EventServiceTerminate,
    EventStopTimeout, EventType,
};
pub use service::Service;
pub use supervisor::{
    DefaultJitter, ERR_SUPERVISOR_NOT_RUNNING, ERR_SUPERVISOR_NOT_STARTED,
    ERR_SUPERVISOR_NOT_TERMINATED, ERR_TIMEOUT, ERR_WRONG_SUPERVISOR, Jitter, NoJitter,
    ServiceToken, Spec, Supervisor, UnstoppedService, UnstoppedServiceReport, new, new_simple,
};

#[cfg(test)]
mod complete_test;
#[cfg(test)]
mod suture_simple_test;
#[cfg(test)]
mod suture_test;
