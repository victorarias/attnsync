// Conversion of lib/osutil/lowprio_linux.go.

use go::errors::{Errno, Error};

/// SetLowPriority lowers the process CPU scheduling priority, and possibly
/// I/O priority depending on the platform and OS.
pub fn set_low_priority() -> Result<(), Error> {
    // Process zero is "self", niceness value 9 is something between 0
    // (default) and 19 (worst priority). But then, this is Linux, so of
    // course we get this to take care of as well:
    //
    // "C library/kernel differences
    //
    // Within  the  kernel,  nice  values are actually represented using the
    // range 40..1 (since negative numbers are error codes) and  these  are
    // the  values employed  by  the  setpriority() and getpriority() system
    // calls.  The glibc wrapper functions for these system calls handle the
    // translations  between the user-land and kernel representations of the
    // nice value according to the formula unice = 20 - knice. (Thus, the
    // kernel's 40..1 range corresponds to the range -20..19 as seen by user
    // space.)"

    const PID_SELF: libc::id_t = 0;
    const WANT_NICE_LEVEL: libc::c_int = 20 - 9;

    // Remember Linux kernel nice levels are upside down. Go's
    // syscall.Getpriority is the raw system call, which returns the kernel
    // value; glibc's getpriority would translate it.
    // SAFETY: getpriority has no memory arguments.
    let cur = unsafe { libc::syscall(libc::SYS_getpriority, libc::PRIO_PROCESS, 0) };
    if cur >= 0 && cur <= libc::c_long::from(WANT_NICE_LEVEL) {
        // We're done here.
        return Ok(());
    }

    // Move ourselves to a new process group so that we can use the process
    // group variants of Setpriority etc to affect all of our threads in one
    // go. If this fails, bail, so that we don't affect things we shouldn't.
    // If we are already the leader of our own process group, do nothing.
    //
    // Oh and this is because Linux doesn't follow the POSIX threading model
    // where setting the niceness of the process would actually set the
    // niceness of the process, instead it just affects the current thread
    // so we need this workaround...
    // SAFETY: getpgid has no memory arguments.
    let pgid = unsafe { libc::getpgid(PID_SELF as libc::pid_t) };
    if pgid < 0 {
        // This error really shouldn't happen
        let err = Error::from_value(Errno(last_errno()));
        return Err(go::errorf!(err; "get process group: {}", err));
    } else if pgid != std::process::id() as libc::pid_t {
        // We are not process group leader. Elevate!
        // SAFETY: setpgid has no memory arguments.
        if unsafe { libc::setpgid(PID_SELF as libc::pid_t, 0) } != 0 {
            let err = Error::from_value(Errno(last_errno()));
            return Err(go::errorf!(err; "set process group: {}", err));
        }
    }

    // For any new process, the default is to be assigned the IOPRIO_CLASS_BE
    // scheduling class. This class directly maps the BE prio level to the
    // niceness of a process, determined as: io_nice = (cpu_nice + 20) / 5.
    // For example, a niceness of 11 results in an I/O priority of B6.
    // https://www.kernel.org/doc/Documentation/block/ioprio.txt
    // SAFETY: setpriority has no memory arguments.
    if unsafe { libc::setpriority(libc::PRIO_PGRP, PID_SELF, WANT_NICE_LEVEL) } != 0 {
        let err = Error::from_value(Errno(last_errno()));
        return Err(go::errorf!(err; "set niceness: {}", err));
    }
    Ok(())
}

fn last_errno() -> i32 {
    std::io::Error::last_os_error().raw_os_error().unwrap_or(0)
}
