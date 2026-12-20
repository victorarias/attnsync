//! The two errors a service returns to steer its supervisor.

use std::sync::LazyLock;

use go::errors::{self, Error};

/// Go's `isErr` (`errors.Is` since Go 1.13).
pub(crate) fn is_err(err: Option<&Error>, target: &Error) -> bool {
    err.is_some_and(|e| errors::is(e, target))
}

/// Returned by a service to be removed instead of restarted; anything that
/// `errors::is` this error counts.
pub static ERR_DO_NOT_RESTART: LazyLock<Error> =
    LazyLock::new(|| errors::new("service should not be restarted"));

/// Returned by a service to terminate its supervisor, and through it the
/// tree above, unless a supervisor sets `dont_propagate_termination`.
pub static ERR_TERMINATE_SUPERVISOR_TREE: LazyLock<Error> =
    LazyLock::new(|| errors::new("tree should be terminated"));
