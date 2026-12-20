// Conversion of internal/slogutil/slogadapter.go.

use std::fmt;
use std::panic::Location;

use go::context;
use go::slog::{Level, Logger, Record};

use crate::formatting::file_to_pkg;
use crate::sloginit::{GLOBAL_LEVELS, SLOG_DEF, logger};

// Log levels:
// - DEBUG: programmers only (not user troubleshooting)
// - INFO: most stuff, files syncing properly
// - WARN: errors that can be ignored or will be retried (e.g., sync failures)
// - ERROR: errors that need handling, shown in the GUI

#[track_caller]
pub fn register_package(descr: &str) {
    register_package_at(descr, Location::caller());
}

#[track_caller]
pub fn new_adapter(descr: &str) -> Adapter {
    register_package_at(descr, Location::caller());
    Adapter {
        l: SLOG_DEF.clone(),
    }
}

/// Go's `registerPackage(descr, frames)`: the caller is the location
/// `#[track_caller]` hands over, not a count of stack frames.
fn register_package_at(descr: &str, caller: &'static Location<'static>) {
    let pkg_name = file_to_pkg(caller.file());
    GLOBAL_LEVELS.set_descr(&pkg_name, descr);
}

/// Go's unexported `adapter`, which callers hold as `*adapter`.
#[derive(Clone, Debug)]
pub struct Adapter {
    l: Logger,
}

impl Adapter {
    /// Go's `Debugln(vals...)`: the operands joined by spaces, as
    /// `fmt.Sprintln` does, then trimmed.
    #[track_caller]
    pub fn debugln(&self, vals: &[&dyn fmt::Display]) {
        if !self.l.enabled(&context::background(), Level::DEBUG) {
            return;
        }
        let msg = vals
            .iter()
            .map(|v| v.to_string())
            .collect::<Vec<_>>()
            .join(" ");
        self.log(go::strings::trim_space(&msg), Level::DEBUG);
    }

    /// Go's `Debugf(format, vals...)`: `l.debugf(format_args!(…))`, formatted
    /// only when debug logging is on.
    #[track_caller]
    pub fn debugf(&self, args: fmt::Arguments<'_>) {
        if !self.l.enabled(&context::background(), Level::DEBUG) {
            return;
        }
        self.log(&args.to_string(), Level::DEBUG);
    }

    #[track_caller]
    fn log(&self, msg: &str, level: Level) {
        let h = self.l.handler();
        if !h.enabled(&context::background(), level) {
            return;
        }
        // The caller of debugln or debugf, as Go skips
        // [runtime.Callers, this function, this function's caller].
        let r = Record::new(go::time::now(), level, msg, Some(Location::caller()));
        let _ = h.handle(&context::background(), r);
    }

    pub fn should_debug(&self, _facility: &str) -> bool {
        self.l.enabled(&context::background(), Level::DEBUG)
    }
}

pub fn adapter(l: Option<&Logger>) -> Adapter {
    Adapter { l: logger(l) }
}
