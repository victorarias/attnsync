//! The [Service] trait.

use go::context::Context;
use go::errors::Error;

use crate::Supervisor;

/// Go's `suture.Service`: something a [Supervisor] runs and restarts.
///
/// `serve` runs on its own thread until `ctx` is done or the service fails.
/// Returning (or panicking) gets it restarted, unless the error is
/// [crate::ERR_DO_NOT_RESTART] or [crate::ERR_TERMINATE_SUPERVISOR_TREE],
/// or the context is done. `serve` should not return before the service has
/// stopped.
pub trait Service: Send + Sync {
    fn serve(&self, ctx: Context) -> Result<(), Error>;

    /// The name the supervisor logs the service under: Go's `String()` when
    /// the service has one, else its type name (Go prints `%#v`).
    fn name(&self) -> String {
        std::any::type_name::<Self>().to_string()
    }

    /// Go's `HasSupervisor`: a service that is or embeds a supervisor returns
    /// it, so the parent can hand down its event hook on `add`.
    fn supervisor(&self) -> Option<&Supervisor> {
        None
    }
}
