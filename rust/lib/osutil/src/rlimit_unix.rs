// Conversion of lib/osutil/rlimit_unix.go.

use go::errors::{Errno, Error};

const DARWIN_OPEN_MAX: libc::rlim_t = 10240;

/// MaximizeOpenFileLimit tries to set the resource limit RLIMIT_NOFILE (number
/// of open file descriptors) to the max (hard limit), if the current (soft
/// limit) is below the max. Returns the new (though possibly unchanged) limit,
/// or an error if it could not be changed.
///
/// Go also returns the old limit alongside a failed Setrlimit; here an error
/// carries no limit.
pub fn maximize_open_file_limit() -> Result<i64, Error> {
    // Get the current limit on number of open files.
    let mut lim = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    getrlimit(&mut lim)?;

    // If we're already at max, there's no need to try to raise the limit.
    if lim.rlim_cur >= lim.rlim_max {
        return Ok(lim.rlim_cur as i64);
    }

    // macOS doesn't like a soft limit greater then OPEN_MAX
    // See also: man setrlimit
    if build::IS_DARWIN && lim.rlim_max > DARWIN_OPEN_MAX {
        lim.rlim_max = DARWIN_OPEN_MAX;
    }

    // Try to increase the limit to the max.
    lim.rlim_cur = lim.rlim_max;
    // SAFETY: lim is a valid rlimit.
    if unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &lim) } != 0 {
        return Err(last_error());
    }

    // If the set succeeded, perform a new get to see what happened. We might
    // have gotten a value lower than the one in lim.Max, if lim.Max was
    // something that indicated "unlimited" (i.e. intmax).
    getrlimit(&mut lim)?;

    Ok(lim.rlim_cur as i64)
}

fn getrlimit(lim: &mut libc::rlimit) -> Result<(), Error> {
    // SAFETY: lim is a valid rlimit to write to.
    if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, lim) } != 0 {
        return Err(last_error());
    }
    Ok(())
}

fn last_error() -> Error {
    Error::from_value(Errno(
        std::io::Error::last_os_error().raw_os_error().unwrap_or(0),
    ))
}
