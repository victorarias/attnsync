// Conversion of lib/osutil/lowprio_unix.go (macOS).

use go::errors::{Errno, Error};

/// SetLowPriority lowers the process CPU scheduling priority, and possibly
/// I/O priority depending on the platform and OS.
pub fn set_low_priority() -> Result<(), Error> {
    // Process zero is "self", niceness value 9 is something between 0
    // (default) and 19 (worst priority).
    const PID_SELF: libc::id_t = 0;
    const WANT_NICE_LEVEL: libc::c_int = 9;

    // getpriority may legitimately return -1, so errno tells errors apart.
    // SAFETY: __error returns the calling thread's errno location.
    unsafe { *libc::__error() = 0 };
    // SAFETY: getpriority has no memory arguments.
    let cur = unsafe { libc::getpriority(libc::PRIO_PROCESS, PID_SELF) };
    // SAFETY: as above.
    let failed = cur == -1 && unsafe { *libc::__error() } != 0;
    if !failed && cur >= WANT_NICE_LEVEL {
        // We're done here.
        return Ok(());
    }

    // SAFETY: setpriority has no memory arguments.
    if unsafe { libc::setpriority(libc::PRIO_PROCESS, PID_SELF, WANT_NICE_LEVEL) } != 0 {
        let err = Error::from_value(Errno(
            std::io::Error::last_os_error().raw_os_error().unwrap_or(0),
        ));
        return Err(go::errorf!(err; "set niceness: {}", err));
    }
    Ok(())
}
