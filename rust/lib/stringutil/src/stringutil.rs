// Conversion of lib/stringutil/stringutil.go.

use std::collections::HashSet;
use std::time::Duration;

/// UniqueTrimmedStrings returns a list of all unique strings in ss,
/// in the order in which they first appear in ss, after trimming away
/// leading and trailing spaces.
pub fn unique_trimmed_strings<S: AsRef<str>>(ss: &[S]) -> Vec<String> {
    let mut m = HashSet::with_capacity(ss.len());
    let mut us = Vec::with_capacity(ss.len());
    for v in ss {
        let v = v.as_ref().trim_matches(' ');
        if m.contains(v) {
            continue;
        }
        m.insert(v);
        us.push(v.to_string());
    }

    us
}

pub fn nice_duration_string(mut d: Duration) -> String {
    const MILLISECOND: Duration = Duration::from_millis(1);
    const SECOND: Duration = Duration::from_secs(1);
    const MINUTE: Duration = Duration::from_secs(60);
    const HOUR: Duration = Duration::from_secs(3600);
    if d > 24 * HOUR {
        d = round(d, HOUR);
    } else if d > HOUR {
        d = round(d, MINUTE);
    } else if d > MINUTE {
        d = round(d, SECOND);
    } else if d > SECOND {
        d = round(d, MILLISECOND);
    } else if d > MILLISECOND {
        d = round(d, Duration::from_micros(1));
    }
    go::time::format_duration(d)
}

/// Go's `d.Round(m)` for a positive duration: halfway values round up,
/// saturating at Go's largest duration.
fn round(d: Duration, m: Duration) -> Duration {
    const MAX_DURATION: u128 = i64::MAX as u128;
    let (dn, mn) = (d.as_nanos(), m.as_nanos());
    let r = dn % mn;
    if r + r < mn {
        return Duration::from_nanos((dn - r) as u64);
    }
    let d1 = dn + mn - r;
    if d1 <= MAX_DURATION {
        return Duration::from_nanos(d1 as u64);
    }
    Duration::from_nanos(MAX_DURATION as u64)
}
