//! Conversion of `lib/svcutil`: service helpers for suture: fatal and no-restart errors, function services and supervisor specs.

mod svcutil;

pub use svcutil::{
    EXIT_ERROR, EXIT_NO_RESTART, EXIT_NO_UPGRADE_AVAILABLE, EXIT_RESTART, EXIT_SUCCESS,
    EXIT_UPGRADE, ExitStatus, FatalErr, SERVICE_TIMEOUT, ServiceWithError, as_fatal_err,
    as_service, call_with_context, is_fatal, no_restart_err, on_supervisor_done,
    spec_with_debug_logger, spec_with_info_logger,
};
