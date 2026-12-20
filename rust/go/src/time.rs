//! Go's `time.Time`, its layouts, `time.Duration` text, and Go timers.
//!
//! [Time] has Go's semantics: a zero value (`January 1, year 1, 00:00:00 UTC`),
//! a location (UTC, Local or a fixed zone), `Format`/`Parse` with Go layouts,
//! JSON/text as RFC 3339 and `MarshalBinary`'s bytes. It carries no monotonic
//! reading; time that is only measured uses `std::time::Instant`.
//!
//! Durations are `std::time::Duration`. Where Go's `time.Duration` can be
//! negative there are `_nanos` variants that take or return `i64` nanoseconds.

use std::cmp::Ordering;
use std::collections::{BTreeMap, HashSet};
use std::fmt;
use std::sync::{Arc, Condvar, LazyLock, Mutex, Once};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crossbeam_channel::{Receiver, Sender};

use crate::errors::{self, Error, ErrorValue};

const NANOS_PER_SEC: i64 = 1_000_000_000;
/// Seconds from January 1, year 1 to the Unix epoch.
const UNIX_TO_YEAR1: i64 = 62_135_596_800;

pub const LAYOUT: &str = "01/02 03:04:05PM '06 -0700";
pub const ANSIC: &str = "Mon Jan _2 15:04:05 2006";
pub const UNIX_DATE: &str = "Mon Jan _2 15:04:05 MST 2006";
pub const RUBY_DATE: &str = "Mon Jan 02 15:04:05 -0700 2006";
pub const RFC822: &str = "02 Jan 06 15:04 MST";
pub const RFC822Z: &str = "02 Jan 06 15:04 -0700";
pub const RFC850: &str = "Monday, 02-Jan-06 15:04:05 MST";
pub const RFC1123: &str = "Mon, 02 Jan 2006 15:04:05 MST";
pub const RFC1123Z: &str = "Mon, 02 Jan 2006 15:04:05 -0700";
pub const RFC3339: &str = "2006-01-02T15:04:05Z07:00";
pub const RFC3339_NANO: &str = "2006-01-02T15:04:05.999999999Z07:00";
pub const KITCHEN: &str = "3:04PM";
pub const STAMP: &str = "Jan _2 15:04:05";
pub const STAMP_MILLI: &str = "Jan _2 15:04:05.000";
pub const STAMP_MICRO: &str = "Jan _2 15:04:05.000000";
pub const STAMP_NANO: &str = "Jan _2 15:04:05.000000000";
pub const DATE_TIME: &str = "2006-01-02 15:04:05";
pub const DATE_ONLY: &str = "2006-01-02";
pub const TIME_ONLY: &str = "15:04:05";

// ---------------------------------------------------------------------------
// Location

/// Go's `*time.Location`: UTC, the process's local zone, or a fixed offset.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
pub enum Location {
    #[default]
    Utc,
    /// The zone from `TZ` or `/etc/localtime`, through the C library.
    Local,
    /// Go's `time.FixedZone(name, offset)`; offset in seconds east of UTC.
    Fixed { name: &'static str, offset: i32 },
}

pub const UTC: Location = Location::Utc;
pub const LOCAL: Location = Location::Local;

/// Go's `time.FixedZone`.
pub fn fixed_zone(name: &str, offset: i32) -> Location {
    Location::Fixed {
        name: intern(name),
        offset,
    }
}

impl Location {
    /// The zone abbreviation and offset (seconds east of UTC) in effect at the
    /// given Unix second.
    pub fn lookup(&self, unix: i64) -> (&'static str, i32) {
        match *self {
            Location::Utc => ("UTC", 0),
            Location::Fixed { name, offset } => (name, offset),
            Location::Local => local_lookup(unix),
        }
    }

    /// Go's `Location.String()`.
    pub fn name(&self) -> &'static str {
        match *self {
            Location::Utc => "UTC",
            Location::Local => "Local",
            Location::Fixed { name, .. } => name,
        }
    }
}

impl fmt::Display for Location {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

fn intern(s: &str) -> &'static str {
    static NAMES: LazyLock<Mutex<HashSet<&'static str>>> =
        LazyLock::new(|| Mutex::new(HashSet::new()));
    let mut names = NAMES.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(&n) = names.get(s) {
        return n;
    }
    let n: &'static str = Box::leak(s.to_string().into_boxed_str());
    names.insert(n);
    n
}

fn local_lookup(unix: i64) -> (&'static str, i32) {
    static TZSET: Once = Once::new();
    TZSET.call_once(|| {
        unsafe extern "C" {
            fn tzset();
        }
        // SAFETY: tzset reads TZ and the zone files into libc's globals.
        unsafe { tzset() };
    });
    let t = unix as libc::time_t;
    // SAFETY: tm is plain data; localtime_r writes it and reads only t.
    let mut tm: libc::tm = unsafe { std::mem::zeroed() };
    let r = unsafe { libc::localtime_r(&t, &mut tm) };
    if r.is_null() {
        return ("UTC", 0);
    }
    let name = if tm.tm_zone.is_null() {
        ""
    } else {
        // SAFETY: tm_zone points at a NUL-terminated abbreviation owned by libc.
        let c = unsafe { std::ffi::CStr::from_ptr(tm.tm_zone) };
        intern(&c.to_string_lossy())
    };
    (name, tm.tm_gmtoff as i32)
}

// ---------------------------------------------------------------------------
// Calendar arithmetic

/// Days since 1970-01-01 of the given proleptic Gregorian date.
/// Months and days outside their range carry over, as in Go's `time.Date`.
fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    let m0 = month - 1;
    let year = year + m0.div_euclid(12);
    let month = m0.rem_euclid(12) + 1;
    let y = if month <= 2 { year - 1 } else { year };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let mp = (month + 9) % 12;
    let doy = (153 * mp + 2) / 5;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468 + (day - 1)
}

/// The date of the given day since 1970-01-01: (year, month 1-12, day 1-31).
fn civil_from_days(days: i64) -> (i64, i64, i64) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    (if m <= 2 { y + 1 } else { y }, m, d)
}

fn is_leap(year: i64) -> bool {
    year % 4 == 0 && (year % 100 != 0 || year % 400 == 0)
}

fn days_in(month: i64, year: i64) -> i64 {
    match month {
        2 if is_leap(year) => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    }
}

const LONG_DAY_NAMES: [&str; 7] = [
    "Sunday",
    "Monday",
    "Tuesday",
    "Wednesday",
    "Thursday",
    "Friday",
    "Saturday",
];
const SHORT_DAY_NAMES: [&str; 7] = ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"];
const SHORT_MONTH_NAMES: [&str; 12] = [
    "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
];
const LONG_MONTH_NAMES: [&str; 12] = [
    "January",
    "February",
    "March",
    "April",
    "May",
    "June",
    "July",
    "August",
    "September",
    "October",
    "November",
    "December",
];

// ---------------------------------------------------------------------------
// Time

/// Go's `time.Time` without a monotonic reading. `==` compares instant and
/// location, as Go's `==` does; [Time::equal] compares instants.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct Time {
    /// Seconds since the Unix epoch.
    sec: i64,
    /// Nanoseconds within the second, 0..1e9.
    nsec: u32,
    loc: Location,
}

/// The zero time, January 1, year 1, 00:00:00 UTC.
impl Default for Time {
    fn default() -> Time {
        Time {
            sec: -UNIX_TO_YEAR1,
            nsec: 0,
            loc: Location::Utc,
        }
    }
}

/// Go's `time.Now()`, in the local zone.
pub fn now() -> Time {
    let d = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    Time {
        sec: d.as_secs() as i64,
        nsec: d.subsec_nanos(),
        loc: Location::Local,
    }
}

/// Go's `time.Unix(sec, nsec)`, in the local zone. `nsec` may be outside
/// [0, 999999999].
pub fn unix(sec: i64, nsec: i64) -> Time {
    let sec = sec.wrapping_add(nsec.div_euclid(NANOS_PER_SEC));
    let nsec = nsec.rem_euclid(NANOS_PER_SEC) as u32;
    Time {
        sec,
        nsec,
        loc: Location::Local,
    }
}

/// Go's `time.UnixMilli`.
pub fn unix_milli(msec: i64) -> Time {
    unix(msec / 1000, (msec % 1000) * 1_000_000)
}

/// Go's `time.Date`: fields outside their ranges carry over.
#[allow(clippy::too_many_arguments)]
pub fn date(
    year: i64,
    month: i64,
    day: i64,
    hour: i64,
    min: i64,
    sec: i64,
    nsec: i64,
    loc: Location,
) -> Time {
    let sec_total = sec + nsec.div_euclid(NANOS_PER_SEC);
    let nsec = nsec.rem_euclid(NANOS_PER_SEC) as u32;
    let days = days_from_civil(year, month, day);
    let wall = days * 86_400 + hour * 3600 + min * 60 + sec_total;
    // Find the zone offset for the wall-clock time, as Go's Date does: look up
    // the offset as if the wall time were UTC, and look again if subtracting it
    // crosses a zone transition.
    let (_, offset) = loc.lookup(wall);
    let mut unix = wall;
    if offset != 0 {
        let (_, offset2) = loc.lookup(wall - i64::from(offset));
        unix -= i64::from(offset2);
    }
    Time {
        sec: unix,
        nsec,
        loc,
    }
}

/// Go's `time.Since(t)`; zero if `t` is in the future.
pub fn since(t: Time) -> Duration {
    now().sub(&t)
}

/// Go's `time.Until(t)`; zero if `t` is in the past.
pub fn until(t: Time) -> Duration {
    t.sub(&now())
}

impl Time {
    /// Go's `t.Unix()`.
    pub fn unix(&self) -> i64 {
        self.sec
    }

    /// Go's `t.UnixMilli()`.
    pub fn unix_milli(&self) -> i64 {
        self.sec
            .wrapping_mul(1000)
            .wrapping_add(i64::from(self.nsec) / 1_000_000)
    }

    /// Go's `t.UnixNano()`, wrapping outside the representable range as Go does.
    pub fn unix_nano(&self) -> i64 {
        self.sec
            .wrapping_mul(NANOS_PER_SEC)
            .wrapping_add(i64::from(self.nsec))
    }

    /// Go's `t.Nanosecond()`.
    pub fn nanosecond(&self) -> i64 {
        i64::from(self.nsec)
    }

    /// Go's `t.IsZero()`.
    pub fn is_zero(&self) -> bool {
        self.sec == -UNIX_TO_YEAR1 && self.nsec == 0
    }

    /// Go's `t.Location()`.
    pub fn location(&self) -> Location {
        self.loc
    }

    /// Go's `t.Zone()`: abbreviation and offset in seconds east of UTC.
    pub fn zone(&self) -> (&'static str, i32) {
        self.loc.lookup(self.sec)
    }

    /// Go's `t.In(loc)`.
    pub fn in_location(&self, loc: Location) -> Time {
        Time { loc, ..*self }
    }

    /// Go's `t.UTC()`.
    pub fn utc(&self) -> Time {
        self.in_location(Location::Utc)
    }

    /// Go's `t.Local()`.
    pub fn local(&self) -> Time {
        self.in_location(Location::Local)
    }

    /// Go's `t.Equal(u)`: the same instant.
    pub fn equal(&self, u: &Time) -> bool {
        self.sec == u.sec && self.nsec == u.nsec
    }

    /// Go's `t.Before(u)`.
    pub fn before(&self, u: &Time) -> bool {
        self.compare(u) == Ordering::Less
    }

    /// Go's `t.After(u)`.
    pub fn after(&self, u: &Time) -> bool {
        self.compare(u) == Ordering::Greater
    }

    /// Go's `t.Compare(u)`, on instants.
    pub fn compare(&self, u: &Time) -> Ordering {
        (self.sec, self.nsec).cmp(&(u.sec, u.nsec))
    }

    fn total_nanos(&self) -> i128 {
        i128::from(self.sec) * i128::from(NANOS_PER_SEC) + i128::from(self.nsec)
    }

    fn from_total_nanos(n: i128, loc: Location) -> Time {
        let ns = i128::from(NANOS_PER_SEC);
        Time {
            sec: n.div_euclid(ns) as i64,
            nsec: n.rem_euclid(ns) as u32,
            loc,
        }
    }

    /// Go's `t.Sub(u)` in nanoseconds, saturating at the `i64` range as Go does.
    pub fn sub_nanos(&self, u: &Time) -> i64 {
        let d = self.total_nanos() - u.total_nanos();
        d.clamp(i128::from(i64::MIN), i128::from(i64::MAX)) as i64
    }

    /// Go's `t.Sub(u)` where only a non-negative result matters; zero if `u`
    /// is after `t`.
    pub fn sub(&self, u: &Time) -> Duration {
        Duration::from_nanos(self.sub_nanos(u).max(0) as u64)
    }

    /// Go's `t.Add(d)`.
    pub fn add(&self, d: Duration) -> Time {
        Time::from_total_nanos(self.total_nanos() + d.as_nanos() as i128, self.loc)
    }

    /// Go's `t.Add(d)` with a signed nanosecond count.
    pub fn add_nanos(&self, d: i64) -> Time {
        Time::from_total_nanos(self.total_nanos() + i128::from(d), self.loc)
    }

    /// Go's `t.Truncate(d)`: rounds down to a multiple of `d` since the zero
    /// time. `d` of zero returns `t` unchanged.
    pub fn truncate(&self, d: Duration) -> Time {
        let d = d.as_nanos() as i128;
        if d == 0 {
            return *self;
        }
        let since_zero = self.total_nanos() + i128::from(UNIX_TO_YEAR1) * i128::from(NANOS_PER_SEC);
        Time::from_total_nanos(self.total_nanos() - since_zero.rem_euclid(d), self.loc)
    }

    /// Seconds since the Unix epoch, shifted to the wall clock of the location.
    fn abs_local(&self) -> (&'static str, i32, i64) {
        let (name, offset) = self.zone();
        (name, offset, self.sec + i64::from(offset))
    }

    /// Go's `t.Date()`: year, month (1-12), day.
    pub fn date(&self) -> (i64, i64, i64) {
        civil_from_days(self.abs_local().2.div_euclid(86_400))
    }

    /// Go's `t.Clock()`: hour, minute, second.
    pub fn clock(&self) -> (i64, i64, i64) {
        let s = self.abs_local().2.rem_euclid(86_400);
        (s / 3600, s % 3600 / 60, s % 60)
    }

    pub fn year(&self) -> i64 {
        self.date().0
    }

    pub fn month(&self) -> i64 {
        self.date().1
    }

    pub fn day(&self) -> i64 {
        self.date().2
    }

    pub fn hour(&self) -> i64 {
        self.clock().0
    }

    pub fn minute(&self) -> i64 {
        self.clock().1
    }

    pub fn second(&self) -> i64 {
        self.clock().2
    }

    /// Go's `t.Weekday()`: 0 is Sunday.
    pub fn weekday(&self) -> i64 {
        (self.abs_local().2.div_euclid(86_400) + 4).rem_euclid(7)
    }

    /// Go's `t.YearDay()`: 1 to 366.
    pub fn year_day(&self) -> i64 {
        let days = self.abs_local().2.div_euclid(86_400);
        let (y, _, _) = civil_from_days(days);
        days - days_from_civil(y, 1, 1) + 1
    }

    /// Go's `t.Format(layout)`.
    pub fn format(&self, layout: &str) -> String {
        let mut b = Vec::with_capacity(layout.len() + 10);
        self.append_format(&mut b, layout);
        String::from_utf8(b).expect("layouts and zone names are UTF-8")
    }

    fn append_format(&self, b: &mut Vec<u8>, mut layout: &str) {
        let (name, offset, abs) = self.abs_local();
        let days = abs.div_euclid(86_400);
        let secs = abs.rem_euclid(86_400);
        let (year, month, day) = civil_from_days(days);
        let (hour, min, sec) = (secs / 3600, secs % 3600 / 60, secs % 60);
        loop {
            let (prefix, std, suffix) = next_std_chunk(layout);
            b.extend_from_slice(prefix.as_bytes());
            if std == 0 {
                break;
            }
            layout = suffix;
            match std & STD_MASK {
                STD_YEAR => append_int(b, year.abs() % 100, 2),
                STD_LONG_YEAR => append_int(b, year, 4),
                STD_MONTH => {
                    b.extend_from_slice(SHORT_MONTH_NAMES[(month - 1) as usize].as_bytes())
                }
                STD_LONG_MONTH => {
                    b.extend_from_slice(LONG_MONTH_NAMES[(month - 1) as usize].as_bytes())
                }
                STD_NUM_MONTH => append_int(b, month, 0),
                STD_ZERO_MONTH => append_int(b, month, 2),
                STD_WEEK_DAY => {
                    b.extend_from_slice(SHORT_DAY_NAMES[self.weekday() as usize].as_bytes())
                }
                STD_LONG_WEEK_DAY => {
                    b.extend_from_slice(LONG_DAY_NAMES[self.weekday() as usize].as_bytes())
                }
                STD_DAY => append_int(b, day, 0),
                STD_UNDER_DAY => {
                    if day < 10 {
                        b.push(b' ');
                    }
                    append_int(b, day, 0);
                }
                STD_ZERO_DAY => append_int(b, day, 2),
                STD_UNDER_YEAR_DAY => {
                    let yday = self.year_day();
                    if yday < 100 {
                        b.push(b' ');
                        if yday < 10 {
                            b.push(b' ');
                        }
                    }
                    append_int(b, yday, 0);
                }
                STD_ZERO_YEAR_DAY => append_int(b, self.year_day(), 3),
                STD_HOUR => append_int(b, hour, 2),
                STD_HOUR12 | STD_ZERO_HOUR12 => {
                    let hr = match hour % 12 {
                        0 => 12,
                        h => h,
                    };
                    append_int(b, hr, if std == STD_HOUR12 { 0 } else { 2 });
                }
                STD_MINUTE => append_int(b, min, 0),
                STD_ZERO_MINUTE => append_int(b, min, 2),
                STD_SECOND => append_int(b, sec, 0),
                STD_ZERO_SECOND => append_int(b, sec, 2),
                STD_PM => b.extend_from_slice(if hour >= 12 { b"PM" } else { b"AM" }),
                STD_PM_LOWER => b.extend_from_slice(if hour >= 12 { b"pm" } else { b"am" }),
                STD_ISO8601_TZ
                | STD_ISO8601_COLON_TZ
                | STD_ISO8601_SECONDS_TZ
                | STD_ISO8601_SHORT_TZ
                | STD_ISO8601_COLON_SECONDS_TZ
                | STD_NUM_TZ
                | STD_NUM_COLON_TZ
                | STD_NUM_SECONDS_TZ
                | STD_NUM_SHORT_TZ
                | STD_NUM_COLON_SECONDS_TZ => {
                    let iso = matches!(
                        std,
                        STD_ISO8601_TZ
                            | STD_ISO8601_COLON_TZ
                            | STD_ISO8601_SECONDS_TZ
                            | STD_ISO8601_SHORT_TZ
                            | STD_ISO8601_COLON_SECONDS_TZ
                    );
                    if offset == 0 && iso {
                        b.push(b'Z');
                        continue;
                    }
                    let mut zone = i64::from(offset) / 60;
                    let mut absoffset = i64::from(offset);
                    if zone < 0 {
                        b.push(b'-');
                        zone = -zone;
                        absoffset = -absoffset;
                    } else {
                        b.push(b'+');
                    }
                    append_int(b, zone / 60, 2);
                    if matches!(
                        std,
                        STD_ISO8601_COLON_TZ
                            | STD_NUM_COLON_TZ
                            | STD_ISO8601_COLON_SECONDS_TZ
                            | STD_NUM_COLON_SECONDS_TZ
                    ) {
                        b.push(b':');
                    }
                    if std != STD_NUM_SHORT_TZ && std != STD_ISO8601_SHORT_TZ {
                        append_int(b, zone % 60, 2);
                    }
                    if matches!(
                        std,
                        STD_ISO8601_SECONDS_TZ
                            | STD_NUM_SECONDS_TZ
                            | STD_NUM_COLON_SECONDS_TZ
                            | STD_ISO8601_COLON_SECONDS_TZ
                    ) {
                        if std == STD_NUM_COLON_SECONDS_TZ || std == STD_ISO8601_COLON_SECONDS_TZ {
                            b.push(b':');
                        }
                        append_int(b, absoffset % 60, 2);
                    }
                }
                STD_TZ => {
                    if !name.is_empty() {
                        b.extend_from_slice(name.as_bytes());
                        continue;
                    }
                    let mut zone = i64::from(offset) / 60;
                    if zone < 0 {
                        b.push(b'-');
                        zone = -zone;
                    } else {
                        b.push(b'+');
                    }
                    append_int(b, zone / 60, 2);
                    append_int(b, zone % 60, 2);
                }
                STD_FRAC_SECOND0 | STD_FRAC_SECOND9 => append_nano(b, i64::from(self.nsec), std),
                _ => {}
            }
        }
    }

    /// Go's `t.MarshalText()` (and the JSON string): RFC 3339 with nanoseconds,
    /// refusing years outside 0..9999 and zone hours past 23.
    pub fn marshal_text(&self) -> Result<String, Error> {
        self.append_strict_rfc3339()
            .map_err(|e| errors::new(format!("Time.MarshalText: {e}")))
    }

    /// Go's `t.MarshalJSON()`: the quoted [Time::marshal_text].
    pub fn marshal_json(&self) -> Result<String, Error> {
        match self.append_strict_rfc3339() {
            Ok(s) => Ok(format!("\"{s}\"")),
            Err(e) => Err(errors::new(format!("Time.MarshalJSON: {e}"))),
        }
    }

    fn append_strict_rfc3339(&self) -> Result<String, &'static str> {
        let s = self.format(RFC3339_NANO);
        let b = s.as_bytes();
        if b.get(4) != Some(&b'-') {
            return Err("year outside of range [0,9999]");
        }
        if b[b.len() - 1] != b'Z' {
            let c = b[b.len() - 6];
            let num2 = |x: &[u8]| 10 * (x[0] - b'0') + (x[1] - b'0');
            if c.is_ascii_digit() || num2(&b[b.len() - 5..]) >= 24 {
                return Err("timezone hour outside of range [0,23]");
            }
        }
        Ok(s)
    }

    /// Go's `t.MarshalBinary()` bytes.
    pub fn marshal_binary(&self) -> Result<Vec<u8>, Error> {
        let mut version = 1u8;
        let mut offset_sec = 0i8;
        let offset_min: i16 = if self.loc == Location::Utc {
            -1
        } else {
            let (_, offset) = self.zone();
            if offset % 60 != 0 {
                version = 2;
                offset_sec = (offset % 60) as i8;
            }
            let m = offset / 60;
            if !(-32768..=32767).contains(&m) || m == -1 {
                return Err(errors::new("Time.MarshalBinary: unexpected zone offset"));
            }
            m as i16
        };
        let sec = self.sec + UNIX_TO_YEAR1;
        let mut b = Vec::with_capacity(16);
        b.push(version);
        b.extend_from_slice(&sec.to_be_bytes());
        b.extend_from_slice(&(self.nsec as i32).to_be_bytes());
        b.extend_from_slice(&offset_min.to_be_bytes());
        if version == 2 {
            b.push(offset_sec as u8);
        }
        Ok(b)
    }
}

/// Go's `t.UnmarshalBinary(data)`.
pub fn unmarshal_binary(data: &[u8]) -> Result<Time, Error> {
    let Some(&version) = data.first() else {
        return Err(errors::new("Time.UnmarshalBinary: no data"));
    };
    if version != 1 && version != 2 {
        return Err(errors::new("Time.UnmarshalBinary: unsupported version"));
    }
    let want = if version == 2 { 16 } else { 15 };
    if data.len() != want {
        return Err(errors::new("Time.UnmarshalBinary: invalid length"));
    }
    let sec = i64::from_be_bytes(data[1..9].try_into().expect("8 bytes")) - UNIX_TO_YEAR1;
    let nsec = i32::from_be_bytes(data[9..13].try_into().expect("4 bytes"));
    let mut offset = i32::from(i16::from_be_bytes([data[13], data[14]])) * 60;
    if version == 2 {
        offset += i32::from(data[15] as i8);
    }
    let t = unix(sec, i64::from(nsec));
    let loc = if offset == -60 {
        Location::Utc
    } else if Location::Local.lookup(t.sec).1 == offset {
        Location::Local
    } else {
        fixed_zone("", offset)
    };
    Ok(t.in_location(loc))
}

/// Go's `t.UnmarshalText(data)`: RFC 3339.
pub fn unmarshal_text(s: &str) -> Result<Time, Error> {
    if let Some(t) = parse_rfc3339(s, Location::Local) {
        return Ok(t);
    }
    parse(RFC3339, s)
}

/// Go's `t.UnmarshalJSON(data)`: `null` is the zero time.
pub fn unmarshal_json(data: &str) -> Result<Time, Error> {
    if data == "null" {
        return Ok(Time::default());
    }
    let b = data.as_bytes();
    if b.len() < 2 || b[0] != b'"' || b[b.len() - 1] != b'"' {
        return Err(errors::new(
            "Time.UnmarshalJSON: input is not a JSON string",
        ));
    }
    unmarshal_text(&data[1..data.len() - 1])
}

/// Go's `t.String()`.
impl fmt::Display for Time {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.format("2006-01-02 15:04:05.999999999 -0700 MST"))
    }
}

impl fmt::Debug for Time {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

impl serde::Serialize for Time {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        let text = self.marshal_text().map_err(serde::ser::Error::custom)?;
        s.serialize_str(&text)
    }
}

impl<'de> serde::Deserialize<'de> for Time {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Time, D::Error> {
        struct V;
        impl serde::de::Visitor<'_> for V {
            type Value = Time;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("an RFC 3339 time string")
            }
            fn visit_str<E: serde::de::Error>(self, v: &str) -> Result<Time, E> {
                unmarshal_text(v).map_err(E::custom)
            }
            fn visit_unit<E: serde::de::Error>(self) -> Result<Time, E> {
                Ok(Time::default())
            }
            fn visit_none<E: serde::de::Error>(self) -> Result<Time, E> {
                Ok(Time::default())
            }
        }
        d.deserialize_any(V)
    }
}

// ---------------------------------------------------------------------------
// Layouts (a port of Go's time/format.go)

const STD_NEED_DATE: i32 = 1 << 8;
const STD_NEED_YDAY: i32 = 1 << 9;
const STD_NEED_CLOCK: i32 = 1 << 10;
const STD_ARG_SHIFT: i32 = 16;
const STD_SEPARATOR_SHIFT: i32 = 28;
const STD_MASK: i32 = (1 << STD_ARG_SHIFT) - 1;

const STD_LONG_MONTH: i32 = 1 + STD_NEED_DATE;
const STD_MONTH: i32 = 2 + STD_NEED_DATE;
const STD_NUM_MONTH: i32 = 3 + STD_NEED_DATE;
const STD_ZERO_MONTH: i32 = 4 + STD_NEED_DATE;
const STD_LONG_WEEK_DAY: i32 = 5 + STD_NEED_DATE;
const STD_WEEK_DAY: i32 = 6 + STD_NEED_DATE;
const STD_DAY: i32 = 7 + STD_NEED_DATE;
const STD_UNDER_DAY: i32 = 8 + STD_NEED_DATE;
const STD_ZERO_DAY: i32 = 9 + STD_NEED_DATE;
const STD_UNDER_YEAR_DAY: i32 = 10 + STD_NEED_YDAY;
const STD_ZERO_YEAR_DAY: i32 = 11 + STD_NEED_YDAY;
const STD_HOUR: i32 = 12 + STD_NEED_CLOCK;
const STD_HOUR12: i32 = 13 + STD_NEED_CLOCK;
const STD_ZERO_HOUR12: i32 = 14 + STD_NEED_CLOCK;
const STD_MINUTE: i32 = 15 + STD_NEED_CLOCK;
const STD_ZERO_MINUTE: i32 = 16 + STD_NEED_CLOCK;
const STD_SECOND: i32 = 17 + STD_NEED_CLOCK;
const STD_ZERO_SECOND: i32 = 18 + STD_NEED_CLOCK;
const STD_LONG_YEAR: i32 = 19 + STD_NEED_DATE;
const STD_YEAR: i32 = 20 + STD_NEED_DATE;
const STD_PM: i32 = 21 + STD_NEED_CLOCK;
const STD_PM_LOWER: i32 = 22 + STD_NEED_CLOCK;
const STD_TZ: i32 = 23;
const STD_ISO8601_TZ: i32 = 24;
const STD_ISO8601_SECONDS_TZ: i32 = 25;
const STD_ISO8601_SHORT_TZ: i32 = 26;
const STD_ISO8601_COLON_TZ: i32 = 27;
const STD_ISO8601_COLON_SECONDS_TZ: i32 = 28;
const STD_NUM_TZ: i32 = 29;
const STD_NUM_SECONDS_TZ: i32 = 30;
const STD_NUM_SHORT_TZ: i32 = 31;
const STD_NUM_COLON_TZ: i32 = 32;
const STD_NUM_COLON_SECONDS_TZ: i32 = 33;
const STD_FRAC_SECOND0: i32 = 34;
const STD_FRAC_SECOND9: i32 = 35;

const STD0X: [i32; 6] = [
    STD_ZERO_MONTH,
    STD_ZERO_DAY,
    STD_ZERO_HOUR12,
    STD_ZERO_MINUTE,
    STD_ZERO_SECOND,
    STD_YEAR,
];

fn starts_with_lower_case(s: &[u8]) -> bool {
    s.first().is_some_and(|c| c.is_ascii_lowercase())
}

fn is_digit(s: &[u8], i: usize) -> bool {
    s.get(i).is_some_and(|c| c.is_ascii_digit())
}

fn std_frac_second(code: i32, n: usize, c: u8) -> i32 {
    let n = (n as i32) & 0xfff;
    if c == b'.' {
        code | (n << STD_ARG_SHIFT)
    } else {
        code | (n << STD_ARG_SHIFT) | (1 << STD_SEPARATOR_SHIFT)
    }
}

fn digits_len(std: i32) -> usize {
    ((std >> STD_ARG_SHIFT) & 0xfff) as usize
}

fn separator(std: i32) -> u8 {
    if (std >> STD_SEPARATOR_SHIFT) == 0 {
        b'.'
    } else {
        b','
    }
}

/// The text before the first std chunk in `layout`, the chunk, and the rest.
fn next_std_chunk(layout: &str) -> (&str, i32, &str) {
    let l = layout.as_bytes();
    let has = |i: usize, s: &str| l.len() >= i + s.len() && &l[i..i + s.len()] == s.as_bytes();
    for i in 0..l.len() {
        let c = l[i];
        let found = match c {
            b'J' if has(i, "Jan") => {
                if has(i, "January") {
                    Some((STD_LONG_MONTH, 7))
                } else if !starts_with_lower_case(&l[i + 3..]) {
                    Some((STD_MONTH, 3))
                } else {
                    None
                }
            }
            b'M' if l.len() >= i + 3 => {
                if has(i, "Mon") {
                    if has(i, "Monday") {
                        Some((STD_LONG_WEEK_DAY, 6))
                    } else if !starts_with_lower_case(&l[i + 3..]) {
                        Some((STD_WEEK_DAY, 3))
                    } else {
                        None
                    }
                } else if has(i, "MST") {
                    Some((STD_TZ, 3))
                } else {
                    None
                }
            }
            b'0' => {
                if l.len() >= i + 2 && (b'1'..=b'6').contains(&l[i + 1]) {
                    Some((STD0X[(l[i + 1] - b'1') as usize], 2))
                } else if l.len() >= i + 3 && l[i + 1] == b'0' && l[i + 2] == b'2' {
                    Some((STD_ZERO_YEAR_DAY, 3))
                } else {
                    None
                }
            }
            b'1' => {
                if l.len() >= i + 2 && l[i + 1] == b'5' {
                    Some((STD_HOUR, 2))
                } else {
                    Some((STD_NUM_MONTH, 1))
                }
            }
            b'2' => {
                if has(i, "2006") {
                    Some((STD_LONG_YEAR, 4))
                } else {
                    Some((STD_DAY, 1))
                }
            }
            b'_' => {
                if l.len() >= i + 2 && l[i + 1] == b'2' {
                    if has(i + 1, "2006") {
                        // "_2006" is a literal "_" followed by the long year.
                        return (&layout[..i + 1], STD_LONG_YEAR, &layout[i + 5..]);
                    }
                    Some((STD_UNDER_DAY, 2))
                } else if l.len() >= i + 3 && l[i + 1] == b'_' && l[i + 2] == b'2' {
                    Some((STD_UNDER_YEAR_DAY, 3))
                } else {
                    None
                }
            }
            b'3' => Some((STD_HOUR12, 1)),
            b'4' => Some((STD_MINUTE, 1)),
            b'5' => Some((STD_SECOND, 1)),
            b'P' if l.len() >= i + 2 && l[i + 1] == b'M' => Some((STD_PM, 2)),
            b'p' if l.len() >= i + 2 && l[i + 1] == b'm' => Some((STD_PM_LOWER, 2)),
            b'-' => {
                if has(i, "-070000") {
                    Some((STD_NUM_SECONDS_TZ, 7))
                } else if has(i, "-07:00:00") {
                    Some((STD_NUM_COLON_SECONDS_TZ, 9))
                } else if has(i, "-0700") {
                    Some((STD_NUM_TZ, 5))
                } else if has(i, "-07:00") {
                    Some((STD_NUM_COLON_TZ, 6))
                } else if has(i, "-07") {
                    Some((STD_NUM_SHORT_TZ, 3))
                } else {
                    None
                }
            }
            b'Z' => {
                if has(i, "Z070000") {
                    Some((STD_ISO8601_SECONDS_TZ, 7))
                } else if has(i, "Z07:00:00") {
                    Some((STD_ISO8601_COLON_SECONDS_TZ, 9))
                } else if has(i, "Z0700") {
                    Some((STD_ISO8601_TZ, 5))
                } else if has(i, "Z07:00") {
                    Some((STD_ISO8601_COLON_TZ, 6))
                } else if has(i, "Z07") {
                    Some((STD_ISO8601_SHORT_TZ, 3))
                } else {
                    None
                }
            }
            b'.' | b',' if i + 1 < l.len() && (l[i + 1] == b'0' || l[i + 1] == b'9') => {
                let ch = l[i + 1];
                let mut j = i + 1;
                while j < l.len() && l[j] == ch {
                    j += 1;
                }
                if !is_digit(l, j) {
                    let code = if ch == b'9' {
                        STD_FRAC_SECOND9
                    } else {
                        STD_FRAC_SECOND0
                    };
                    let std = std_frac_second(code, j - (i + 1), c);
                    return (&layout[..i], std, &layout[j..]);
                }
                None
            }
            _ => None,
        };
        if let Some((std, len)) = found {
            return (&layout[..i], std, &layout[i + len..]);
        }
    }
    (layout, 0, "")
}

/// Appends `x` in decimal, zero-padded to `width` digits after the sign.
fn append_int(b: &mut Vec<u8>, x: i64, width: usize) {
    if x < 0 {
        b.push(b'-');
    }
    let digits = x.unsigned_abs().to_string();
    for _ in digits.len()..width {
        b.push(b'0');
    }
    b.extend_from_slice(digits.as_bytes());
}

fn append_nano(b: &mut Vec<u8>, nanosec: i64, std: i32) {
    let trim = std & STD_MASK == STD_FRAC_SECOND9;
    let n = digits_len(std);
    if trim && (n == 0 || nanosec == 0) {
        return;
    }
    let dot = separator(std);
    b.push(dot);
    let start = b.len();
    append_int(b, nanosec, 9);
    if n < 9 {
        b.truncate(start + n);
    }
    if trim {
        while b.last() == Some(&b'0') {
            b.pop();
        }
        if b.last() == Some(&dot) {
            b.pop();
        }
    }
}

/// Go's `time.ParseError`.
#[derive(Clone, Debug)]
pub struct ParseError {
    pub layout: String,
    pub value: String,
    pub layout_elem: String,
    pub value_elem: String,
    pub message: String,
}

impl fmt::Display for ParseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.message.is_empty() {
            write!(
                f,
                "parsing time {} as {}: cannot parse {} as {}",
                quote(&self.value),
                quote(&self.layout),
                quote(&self.value_elem),
                quote(&self.layout_elem)
            )
        } else {
            write!(f, "parsing time {}{}", quote(&self.value), self.message)
        }
    }
}

impl ErrorValue for ParseError {}

fn parse_error(
    layout: &str,
    value: &str,
    layout_elem: &str,
    value_elem: &str,
    message: &str,
) -> Error {
    Error::from_value(ParseError {
        layout: layout.to_string(),
        value: value.to_string(),
        layout_elem: layout_elem.to_string(),
        value_elem: value_elem.to_string(),
        message: message.to_string(),
    })
}

/// Go's `time.quote`, a cheaper `strconv.Quote` used in time's error texts.
fn quote(s: &str) -> String {
    const LOWERHEX: &[u8] = b"0123456789abcdef";
    let mut buf = String::with_capacity(s.len() + 2);
    buf.push('"');
    for c in s.chars() {
        if c as u32 >= 0x80 || c < ' ' {
            let mut tmp = [0u8; 4];
            for &byte in c.encode_utf8(&mut tmp).as_bytes() {
                buf.push_str("\\x");
                buf.push(LOWERHEX[(byte >> 4) as usize] as char);
                buf.push(LOWERHEX[(byte & 0xf) as usize] as char);
            }
        } else {
            if c == '"' || c == '\\' {
                buf.push('\\');
            }
            buf.push(c);
        }
    }
    buf.push('"');
    buf
}

struct Bad;

fn match_fold(s1: &[u8], s2: &[u8]) -> bool {
    s1.iter().zip(s2).all(|(&c1, &c2)| {
        if c1 == c2 {
            return true;
        }
        let (c1, c2) = (c1 | 0x20, c2 | 0x20);
        c1 == c2 && c1.is_ascii_lowercase()
    })
}

fn lookup_name<'v>(tab: &[&str], val: &'v str) -> Result<(i64, &'v str), Bad> {
    for (i, v) in tab.iter().enumerate() {
        if val.len() >= v.len() && match_fold(&val.as_bytes()[..v.len()], v.as_bytes()) {
            return Ok((i as i64, &val[v.len()..]));
        }
    }
    Err(Bad)
}

/// Consumes a leading `[0-9]*`; fails on overflow.
fn leading_int(s: &str) -> Result<(u64, &str), Bad> {
    let b = s.as_bytes();
    let mut x: u64 = 0;
    let mut i = 0;
    while i < b.len() && b[i].is_ascii_digit() {
        if x > (1 << 63) / 10 {
            return Err(Bad);
        }
        x = x * 10 + u64::from(b[i] - b'0');
        if x > 1 << 63 {
            return Err(Bad);
        }
        i += 1;
    }
    Ok((x, &s[i..]))
}

fn atoi(s: &str) -> Result<i64, Bad> {
    let (neg, s) = match s.as_bytes().first() {
        Some(b'-') => (true, &s[1..]),
        Some(b'+') => (false, &s[1..]),
        _ => (false, s),
    };
    let (q, rem) = leading_int(s)?;
    if !rem.is_empty() {
        return Err(Bad);
    }
    let x = q as i64;
    Ok(if neg { x.wrapping_neg() } else { x })
}

fn getnum(s: &str, fixed: bool) -> Result<(i64, &str), Bad> {
    let b = s.as_bytes();
    if !is_digit(b, 0) {
        return Err(Bad);
    }
    if !is_digit(b, 1) {
        if fixed {
            return Err(Bad);
        }
        return Ok((i64::from(b[0] - b'0'), &s[1..]));
    }
    Ok((
        i64::from(b[0] - b'0') * 10 + i64::from(b[1] - b'0'),
        &s[2..],
    ))
}

fn getnum3(s: &str, fixed: bool) -> Result<(i64, &str), Bad> {
    let b = s.as_bytes();
    let mut n = 0;
    let mut i = 0;
    while i < 3 && is_digit(b, i) {
        n = n * 10 + i64::from(b[i] - b'0');
        i += 1;
    }
    if i == 0 || (fixed && i != 3) {
        return Err(Bad);
    }
    Ok((n, &s[i..]))
}

fn cutspace(s: &str) -> &str {
    s.trim_start_matches(' ')
}

fn skip<'v>(mut value: &'v str, mut prefix: &str) -> Result<&'v str, &'v str> {
    while !prefix.is_empty() {
        if prefix.as_bytes()[0] == b' ' {
            if !value.is_empty() && value.as_bytes()[0] != b' ' {
                return Err(value);
            }
            prefix = cutspace(prefix);
            value = cutspace(value);
            continue;
        }
        if value.is_empty() || value.as_bytes()[0] != prefix.as_bytes()[0] {
            return Err(value);
        }
        prefix = &prefix[1..];
        value = &value[1..];
    }
    Ok(value)
}

fn comma_or_period(b: u8) -> bool {
    b == b'.' || b == b','
}

/// Parses `value[..nbytes]` (a separator then digits) as nanoseconds.
fn parse_nanoseconds(value: &str, nbytes: usize) -> Result<(i64, &'static str), Bad> {
    if !comma_or_period(value.as_bytes()[0]) {
        return Err(Bad);
    }
    let nbytes = nbytes.min(10);
    let ns = atoi(&value[1..nbytes])?;
    if ns < 0 {
        return Ok((0, "fractional second"));
    }
    Ok((ns * 10i64.pow((10 - nbytes) as u32), ""))
}

fn parse_time_zone(value: &str) -> Option<usize> {
    let b = value.as_bytes();
    if b.len() < 3 {
        return None;
    }
    if b.len() >= 4 && (&b[..4] == b"ChST" || &b[..4] == b"MeST") {
        return Some(4);
    }
    if &b[..3] == b"GMT" {
        return Some(parse_gmt(value));
    }
    if b[0] == b'+' || b[0] == b'-' {
        let n = parse_signed_offset(value);
        return (n > 0).then_some(n);
    }
    let mut n_upper = 0;
    while n_upper < 6 {
        if n_upper >= b.len() || !b[n_upper].is_ascii_uppercase() {
            break;
        }
        n_upper += 1;
    }
    match n_upper {
        5 if b[4] == b'T' => Some(5),
        4 if b[3] == b'T' || &b[..4] == b"WITA" => Some(4),
        3 => Some(3),
        _ => None,
    }
}

fn parse_gmt(value: &str) -> usize {
    let rest = &value[3..];
    if rest.is_empty() {
        return 3;
    }
    3 + parse_signed_offset(rest)
}

fn parse_signed_offset(value: &str) -> usize {
    let sign = value.as_bytes()[0];
    if sign != b'-' && sign != b'+' {
        return 0;
    }
    match leading_int(&value[1..]) {
        Ok((x, rem)) if rem.len() != value.len() - 1 && x <= 23 => value.len() - rem.len(),
        _ => 0,
    }
}

/// Go's `time.Parse(layout, value)`: a time without a zone is UTC.
pub fn parse(layout: &str, value: &str) -> Result<Time, Error> {
    if (layout == RFC3339 || layout == RFC3339_NANO)
        && let Some(t) = parse_rfc3339(value, Location::Local)
    {
        return Ok(t);
    }
    parse_with(layout, value, Location::Utc, Location::Local)
}

/// Go's `time.ParseInLocation(layout, value, loc)`.
pub fn parse_in_location(layout: &str, value: &str, loc: Location) -> Result<Time, Error> {
    if (layout == RFC3339 || layout == RFC3339_NANO)
        && let Some(t) = parse_rfc3339(value, loc)
    {
        return Ok(t);
    }
    parse_with(layout, value, loc, loc)
}

fn parse_rfc3339(s: &str, local: Location) -> Option<Time> {
    let b = s.as_bytes();
    if b.len() < "2006-01-02T15:04:05".len() {
        return None;
    }
    let parse_uint = |x: &[u8], min: i64, max: i64| -> Option<i64> {
        let mut v = 0i64;
        for &c in x {
            if !c.is_ascii_digit() {
                return None;
            }
            v = v * 10 + i64::from(c - b'0');
        }
        (min..=max).contains(&v).then_some(v)
    };
    let year = parse_uint(&b[0..4], 0, 9999)?;
    let month = parse_uint(&b[5..7], 1, 12)?;
    let day = parse_uint(&b[8..10], 1, days_in(month, year))?;
    let hour = parse_uint(&b[11..13], 0, 23)?;
    let min = parse_uint(&b[14..16], 0, 59)?;
    let sec = parse_uint(&b[17..19], 0, 59)?;
    if !(b[4] == b'-' && b[7] == b'-' && b[10] == b'T' && b[13] == b':' && b[16] == b':') {
        return None;
    }
    let mut rest = &s[19..];
    let mut nsec = 0;
    let rb = rest.as_bytes();
    if rb.len() >= 2 && rb[0] == b'.' && is_digit(rb, 1) {
        let mut n = 2;
        while n < rb.len() && is_digit(rb, n) {
            n += 1;
        }
        nsec = parse_nanoseconds(rest, n).map(|(ns, _)| ns).unwrap_or(0);
        rest = &rest[n..];
    }
    let mut t = date(year, month, day, hour, min, sec, nsec, Location::Utc);
    let rb = rest.as_bytes();
    if rb.len() != 1 || rb[0] != b'Z' {
        if rb.len() != "-07:00".len() {
            return None;
        }
        let hr = parse_uint(&rb[1..3], 0, 23)?;
        let mm = parse_uint(&rb[4..6], 0, 59)?;
        if !((rb[0] == b'-' || rb[0] == b'+') && rb[3] == b':') {
            return None;
        }
        let mut zone_offset = ((hr * 60 + mm) * 60) as i32;
        if rb[0] == b'-' {
            zone_offset = -zone_offset;
        }
        t.sec -= i64::from(zone_offset);
        t.loc = if local.lookup(t.sec).1 == zone_offset {
            local
        } else {
            fixed_zone("", zone_offset)
        };
    }
    Some(t)
}

fn parse_with(
    layout: &str,
    value: &str,
    default_location: Location,
    local: Location,
) -> Result<Time, Error> {
    let (alayout, avalue) = (layout, value);
    let mut layout = layout;
    let mut value = value;
    let mut range_err_string = "";
    let mut am_set = false;
    let mut pm_set = false;

    let mut year: i64 = 0;
    let mut month: i64 = -1;
    let mut day: i64 = -1;
    let mut yday: i64 = -1;
    let mut hour: i64 = 0;
    let mut min: i64 = 0;
    let mut sec: i64 = 0;
    let mut nsec: i64 = 0;
    let mut z: Option<Location> = None;
    let mut zone_offset: i64 = -1;
    let mut zone_name = "";

    loop {
        let (prefix, std, suffix) = next_std_chunk(layout);
        let stdstr = &layout[prefix.len()..layout.len() - suffix.len()];
        value = match skip(value, prefix) {
            Ok(v) => v,
            Err(v) => return Err(parse_error(alayout, avalue, prefix, v, "")),
        };
        if std == 0 {
            if !value.is_empty() {
                return Err(parse_error(
                    alayout,
                    avalue,
                    "",
                    value,
                    &format!(": extra text: {}", quote(value)),
                ));
            }
            break;
        }
        layout = suffix;
        let hold = value;
        let res: Result<(), Bad> = (|| {
            match std & STD_MASK {
                STD_YEAR => {
                    if value.len() < 2 {
                        return Err(Bad);
                    }
                    let p;
                    (p, value) = value.split_at(2);
                    year = atoi(p)?;
                    year += if year >= 69 { 1900 } else { 2000 };
                }
                STD_LONG_YEAR => {
                    if value.len() < 4 || !is_digit(value.as_bytes(), 0) {
                        return Err(Bad);
                    }
                    let p;
                    (p, value) = value.split_at(4);
                    year = atoi(p)?;
                }
                STD_MONTH => {
                    (month, value) = lookup_name(&SHORT_MONTH_NAMES, value)?;
                    month += 1;
                }
                STD_LONG_MONTH => {
                    (month, value) = lookup_name(&LONG_MONTH_NAMES, value)?;
                    month += 1;
                }
                STD_NUM_MONTH | STD_ZERO_MONTH => {
                    (month, value) = getnum(value, std == STD_ZERO_MONTH)?;
                    if month <= 0 || 12 < month {
                        range_err_string = "month";
                    }
                }
                STD_WEEK_DAY => {
                    (_, value) = lookup_name(&SHORT_DAY_NAMES, value)?;
                }
                STD_LONG_WEEK_DAY => {
                    (_, value) = lookup_name(&LONG_DAY_NAMES, value)?;
                }
                STD_DAY | STD_UNDER_DAY | STD_ZERO_DAY => {
                    if std == STD_UNDER_DAY && value.starts_with(' ') {
                        value = &value[1..];
                    }
                    (day, value) = getnum(value, std == STD_ZERO_DAY)?;
                }
                STD_UNDER_YEAR_DAY | STD_ZERO_YEAR_DAY => {
                    for _ in 0..2 {
                        if std == STD_UNDER_YEAR_DAY && value.starts_with(' ') {
                            value = &value[1..];
                        }
                    }
                    (yday, value) = getnum3(value, std == STD_ZERO_YEAR_DAY)?;
                }
                STD_HOUR => {
                    (hour, value) = getnum(value, false)?;
                    if !(0..24).contains(&hour) {
                        range_err_string = "hour";
                    }
                }
                STD_HOUR12 | STD_ZERO_HOUR12 => {
                    (hour, value) = getnum(value, std == STD_ZERO_HOUR12)?;
                    if !(0..=12).contains(&hour) {
                        range_err_string = "hour";
                    }
                }
                STD_MINUTE | STD_ZERO_MINUTE => {
                    (min, value) = getnum(value, std == STD_ZERO_MINUTE)?;
                    if !(0..60).contains(&min) {
                        range_err_string = "minute";
                    }
                }
                STD_SECOND | STD_ZERO_SECOND => {
                    (sec, value) = getnum(value, std == STD_ZERO_SECOND)?;
                    if !(0..60).contains(&sec) {
                        range_err_string = "second";
                        return Ok(());
                    }
                    // A fractional second in the value but not in the layout.
                    let vb = value.as_bytes();
                    if vb.len() >= 2 && comma_or_period(vb[0]) && is_digit(vb, 1) {
                        let (_, next, _) = next_std_chunk(layout);
                        let next = next & STD_MASK;
                        if next == STD_FRAC_SECOND0 || next == STD_FRAC_SECOND9 {
                            return Ok(());
                        }
                        let mut n = 2;
                        while n < vb.len() && is_digit(vb, n) {
                            n += 1;
                        }
                        (nsec, range_err_string) = parse_nanoseconds(value, n)?;
                        value = &value[n..];
                    }
                }
                STD_PM | STD_PM_LOWER => {
                    if value.len() < 2 {
                        return Err(Bad);
                    }
                    let p;
                    (p, value) = value.split_at(2);
                    match (std == STD_PM, p) {
                        (true, "PM") | (false, "pm") => pm_set = true,
                        (true, "AM") | (false, "am") => am_set = true,
                        _ => return Err(Bad),
                    }
                }
                STD_ISO8601_TZ
                | STD_ISO8601_SHORT_TZ
                | STD_ISO8601_COLON_TZ
                | STD_ISO8601_SECONDS_TZ
                | STD_ISO8601_COLON_SECONDS_TZ
                | STD_NUM_TZ
                | STD_NUM_SHORT_TZ
                | STD_NUM_COLON_TZ
                | STD_NUM_SECONDS_TZ
                | STD_NUM_COLON_SECONDS_TZ => {
                    let iso = matches!(
                        std,
                        STD_ISO8601_TZ
                            | STD_ISO8601_SHORT_TZ
                            | STD_ISO8601_COLON_TZ
                            | STD_ISO8601_SECONDS_TZ
                            | STD_ISO8601_COLON_SECONDS_TZ
                    );
                    if iso && value.starts_with('Z') {
                        value = &value[1..];
                        z = Some(Location::Utc);
                        return Ok(());
                    }
                    let vb = value.as_bytes();
                    let (sign, hh, mm, ss);
                    if std == STD_ISO8601_COLON_TZ || std == STD_NUM_COLON_TZ {
                        if vb.len() < 6 || vb[3] != b':' {
                            return Err(Bad);
                        }
                        (sign, hh, mm, ss) = (&value[0..1], &value[1..3], &value[4..6], "00");
                        value = &value[6..];
                    } else if std == STD_NUM_SHORT_TZ || std == STD_ISO8601_SHORT_TZ {
                        if vb.len() < 3 {
                            return Err(Bad);
                        }
                        (sign, hh, mm, ss) = (&value[0..1], &value[1..3], "00", "00");
                        value = &value[3..];
                    } else if std == STD_ISO8601_COLON_SECONDS_TZ || std == STD_NUM_COLON_SECONDS_TZ
                    {
                        if vb.len() < 9 || vb[3] != b':' || vb[6] != b':' {
                            return Err(Bad);
                        }
                        (sign, hh, mm, ss) =
                            (&value[0..1], &value[1..3], &value[4..6], &value[7..9]);
                        value = &value[9..];
                    } else if std == STD_ISO8601_SECONDS_TZ || std == STD_NUM_SECONDS_TZ {
                        if vb.len() < 7 {
                            return Err(Bad);
                        }
                        (sign, hh, mm, ss) =
                            (&value[0..1], &value[1..3], &value[3..5], &value[5..7]);
                        value = &value[7..];
                    } else {
                        if vb.len() < 5 {
                            return Err(Bad);
                        }
                        (sign, hh, mm, ss) = (&value[0..1], &value[1..3], &value[3..5], "00");
                        value = &value[5..];
                    }
                    let (hr, _) = getnum(hh, true)?;
                    let (mn, _) = getnum(mm, true)?;
                    let (sc, _) = getnum(ss, true)?;
                    if hr > 24 {
                        range_err_string = "time zone offset hour";
                    }
                    if mn > 60 {
                        range_err_string = "time zone offset minute";
                    }
                    if sc > 60 {
                        range_err_string = "time zone offset second";
                    }
                    zone_offset = (hr * 60 + mn) * 60 + sc;
                    match sign {
                        "+" => {}
                        "-" => zone_offset = -zone_offset,
                        _ => return Err(Bad),
                    }
                }
                STD_TZ => {
                    if value.starts_with("UTC") {
                        z = Some(Location::Utc);
                        value = &value[3..];
                        return Ok(());
                    }
                    let n = parse_time_zone(value).ok_or(Bad)?;
                    (zone_name, value) = value.split_at(n);
                }
                STD_FRAC_SECOND0 => {
                    let ndigit = 1 + digits_len(std);
                    if value.len() < ndigit {
                        return Err(Bad);
                    }
                    (nsec, range_err_string) = parse_nanoseconds(value, ndigit)?;
                    value = &value[ndigit..];
                }
                STD_FRAC_SECOND9 => {
                    let vb = value.as_bytes();
                    if vb.len() < 2 || !comma_or_period(vb[0]) || !vb[1].is_ascii_digit() {
                        return Ok(());
                    }
                    let mut i = 0;
                    while i + 1 < vb.len() && vb[i + 1].is_ascii_digit() {
                        i += 1;
                    }
                    (nsec, range_err_string) = parse_nanoseconds(value, 1 + i)?;
                    value = &value[1 + i..];
                }
                _ => {}
            }
            Ok(())
        })();
        if !range_err_string.is_empty() {
            return Err(parse_error(
                alayout,
                avalue,
                stdstr,
                value,
                &format!(": {range_err_string} out of range"),
            ));
        }
        if res.is_err() {
            return Err(parse_error(alayout, avalue, stdstr, hold, ""));
        }
    }
    if pm_set && hour < 12 {
        hour += 12;
    } else if am_set && hour == 12 {
        hour = 0;
    }

    if yday >= 0 {
        let mut d = 0;
        let mut m = 0;
        if is_leap(year) {
            if yday == 31 + 29 {
                m = 2;
                d = 29;
            } else if yday > 31 + 29 {
                yday -= 1;
            }
        }
        if !(1..=365).contains(&yday) {
            return Err(parse_error(
                alayout,
                avalue,
                "",
                value,
                ": day-of-year out of range",
            ));
        }
        if m == 0 {
            let days_before = |m: i64| days_from_civil(2001, m, 1) - days_from_civil(2001, 1, 1);
            m = (yday - 1) / 31 + 1;
            if days_before(m + 1) < yday {
                m += 1;
            }
            d = yday - days_before(m);
        }
        if month >= 0 && month != m {
            return Err(parse_error(
                alayout,
                avalue,
                "",
                value,
                ": day-of-year does not match month",
            ));
        }
        month = m;
        if day >= 0 && day != d {
            return Err(parse_error(
                alayout,
                avalue,
                "",
                value,
                ": day-of-year does not match day",
            ));
        }
        day = d;
    } else {
        if month < 0 {
            month = 1;
        }
        if day < 0 {
            day = 1;
        }
    }

    if day < 1 || day > days_in(month, year) {
        return Err(parse_error(
            alayout,
            avalue,
            "",
            value,
            ": day out of range",
        ));
    }

    if let Some(z) = z {
        return Ok(date(year, month, day, hour, min, sec, nsec, z));
    }

    if zone_offset != -1 {
        let mut t = date(year, month, day, hour, min, sec, nsec, Location::Utc);
        t.sec -= zone_offset;
        let (name, offset) = local.lookup(t.sec);
        if i64::from(offset) == zone_offset && (zone_name.is_empty() || name == zone_name) {
            t.loc = local;
            return Ok(t);
        }
        t.loc = fixed_zone(zone_name, zone_offset as i32);
        return Ok(t);
    }

    if !zone_name.is_empty() {
        let mut t = date(year, month, day, hour, min, sec, nsec, Location::Utc);
        if let Some(offset) = lookup_zone_name(local, zone_name, t.sec) {
            t.sec -= i64::from(offset);
            t.loc = local;
            return Ok(t);
        }
        let mut offset = 0;
        if zone_name.len() > 3 && zone_name.starts_with("GMT") {
            offset = atoi(&zone_name[3..]).unwrap_or(0) as i32 * 3600;
        }
        t.loc = fixed_zone(zone_name, offset);
        return Ok(t);
    }

    Ok(date(
        year,
        month,
        day,
        hour,
        min,
        sec,
        nsec,
        default_location,
    ))
}

/// Go's `Location.lookupName`: the offset of a zone called `name` near the
/// wall-clock second `unix`, preferring one in effect at that time.
fn lookup_zone_name(loc: Location, name: &str, unix: i64) -> Option<i32> {
    const HALF_YEAR: i64 = 183 * 86_400;
    let candidates = [
        loc.lookup(unix),
        loc.lookup(unix - HALF_YEAR),
        loc.lookup(unix + HALF_YEAR),
    ];
    for &(n, offset) in &candidates {
        if n == name && loc.lookup(unix - i64::from(offset)).0 == name {
            return Some(offset);
        }
    }
    candidates
        .iter()
        .find(|(n, _)| *n == name)
        .map(|&(_, offset)| offset)
}

// ---------------------------------------------------------------------------
// Durations

/// Go's `time.Duration.String()` for a non-negative duration (saturating at
/// Go's largest duration).
pub fn format_duration(d: Duration) -> String {
    format_duration_nanos(i64::try_from(d.as_nanos()).unwrap_or(i64::MAX))
}

/// Go's `time.Duration.String()` for a nanosecond count.
pub fn format_duration_nanos(d: i64) -> String {
    let mut buf = [0u8; 32];
    let mut w = buf.len();
    let neg = d < 0;
    let mut u = d.unsigned_abs();
    if u < NANOS_PER_SEC as u64 {
        let prec;
        w -= 1;
        buf[w] = b's';
        w -= 1;
        if u == 0 {
            buf[w] = b'0';
            return String::from_utf8_lossy(&buf[w..]).into_owned();
        } else if u < 1000 {
            prec = 0;
            buf[w] = b'n';
        } else if u < 1_000_000 {
            prec = 3;
            w -= 1;
            buf[w..w + 2].copy_from_slice("µ".as_bytes());
        } else {
            prec = 6;
            buf[w] = b'm';
        }
        (w, u) = fmt_frac(&mut buf[..w], u, prec);
        w = fmt_int(&mut buf[..w], u);
    } else {
        w -= 1;
        buf[w] = b's';
        (w, u) = fmt_frac(&mut buf[..w], u, 9);
        w = fmt_int(&mut buf[..w], u % 60);
        u /= 60;
        if u > 0 {
            w -= 1;
            buf[w] = b'm';
            w = fmt_int(&mut buf[..w], u % 60);
            u /= 60;
            if u > 0 {
                w -= 1;
                buf[w] = b'h';
                w = fmt_int(&mut buf[..w], u);
            }
        }
    }
    if neg {
        w -= 1;
        buf[w] = b'-';
    }
    String::from_utf8_lossy(&buf[w..]).into_owned()
}

fn fmt_frac(buf: &mut [u8], mut v: u64, prec: usize) -> (usize, u64) {
    let mut w = buf.len();
    let mut print = false;
    for _ in 0..prec {
        let digit = v % 10;
        print = print || digit != 0;
        if print {
            w -= 1;
            buf[w] = digit as u8 + b'0';
        }
        v /= 10;
    }
    if print {
        w -= 1;
        buf[w] = b'.';
    }
    (w, v)
}

fn fmt_int(buf: &mut [u8], mut v: u64) -> usize {
    let mut w = buf.len();
    if v == 0 {
        w -= 1;
        buf[w] = b'0';
    } else {
        while v > 0 {
            w -= 1;
            buf[w] = (v % 10) as u8 + b'0';
            v /= 10;
        }
    }
    w
}

fn duration_error(message: &str, value: &str) -> Error {
    errors::new(format!("time: {message} {}", quote(value)))
}

/// Go's `time.ParseDuration`, returning nanoseconds (Go durations can be
/// negative).
pub fn parse_duration(s: &str) -> Result<i64, Error> {
    let orig = s;
    let mut s = s;
    let mut d: u64 = 0;
    let mut neg = false;
    if let Some(&c) = s.as_bytes().first()
        && (c == b'-' || c == b'+')
    {
        neg = c == b'-';
        s = &s[1..];
    }
    if s == "0" {
        return Ok(0);
    }
    if s.is_empty() {
        return Err(duration_error("invalid duration", orig));
    }
    while !s.is_empty() {
        let c = s.as_bytes()[0];
        if !(c == b'.' || c.is_ascii_digit()) {
            return Err(duration_error("invalid duration", orig));
        }
        let pl = s.len();
        let (mut v, rest) = leading_int(s).map_err(|_| duration_error("invalid duration", orig))?;
        s = rest;
        let pre = pl != s.len();
        let mut post = false;
        let mut f: u64 = 0;
        let mut scale: f64 = 1.0;
        if s.starts_with('.') {
            s = &s[1..];
            let pl = s.len();
            (f, scale, s) = leading_fraction(s);
            post = pl != s.len();
        }
        if !pre && !post {
            return Err(duration_error("invalid duration", orig));
        }
        let i = s
            .bytes()
            .position(|c| c == b'.' || c.is_ascii_digit())
            .unwrap_or(s.len());
        if i == 0 {
            return Err(duration_error("missing unit in duration", orig));
        }
        let u = &s[..i];
        s = &s[i..];
        let unit: u64 = match u {
            "ns" => 1,
            "us" | "\u{b5}s" | "\u{3bc}s" => 1000,
            "ms" => 1_000_000,
            "s" => 1_000_000_000,
            "m" => 60_000_000_000,
            "h" => 3_600_000_000_000,
            _ => {
                return Err(duration_error(
                    &format!("unknown unit {} in duration", quote(u)),
                    orig,
                ));
            }
        };
        if v > (1u64 << 63) / unit {
            return Err(duration_error("invalid duration", orig));
        }
        v *= unit;
        if f > 0 {
            v += (f as f64 * (unit as f64 / scale)) as u64;
            if v > 1 << 63 {
                return Err(duration_error("invalid duration", orig));
            }
        }
        d += v;
        if d > 1 << 63 {
            return Err(duration_error("invalid duration", orig));
        }
    }
    if neg {
        return Ok((d as i64).wrapping_neg());
    }
    if d > (1 << 63) - 1 {
        return Err(duration_error("invalid duration", orig));
    }
    Ok(d as i64)
}

fn leading_fraction(s: &str) -> (u64, f64, &str) {
    let b = s.as_bytes();
    let mut i = 0;
    let mut x: u64 = 0;
    let mut scale = 1.0;
    let mut overflow = false;
    while i < b.len() && b[i].is_ascii_digit() {
        if !overflow {
            if x > ((1u64 << 63) - 1) / 10 {
                overflow = true;
            } else {
                let y = x * 10 + u64::from(b[i] - b'0');
                if y > 1 << 63 {
                    overflow = true;
                } else {
                    x = y;
                    scale *= 10.0;
                }
            }
        }
        i += 1;
    }
    (x, scale, &s[i..])
}

// ---------------------------------------------------------------------------
// Timers

/// Go's `*time.Timer` with Go 1.23 semantics: after [Timer::stop] or
/// [Timer::reset] returns, no stale expiry is received from [Timer::c].
/// `stop` and `reset` return true when the timer was pending, which includes
/// an expiry nobody received yet.
pub struct Timer {
    inner: Arc<TimerInner>,
    c: Receiver<Instant>,
}

struct TimerInner {
    /// The scheduler key while the timer is pending.
    key: Mutex<Option<(Instant, u64)>>,
    action: TimerAction,
}

enum TimerAction {
    Send(Sender<Instant>, Receiver<Instant>),
    Func(Arc<dyn Fn() + Send + Sync>),
}

impl Timer {
    /// Go's `time.NewTimer(d)`.
    pub fn new(d: Duration) -> Timer {
        let (tx, rx) = crossbeam_channel::bounded(1);
        let t = Timer {
            inner: Arc::new(TimerInner {
                key: Mutex::new(None),
                action: TimerAction::Send(tx, rx.clone()),
            }),
            c: rx,
        };
        t.reset(d);
        t
    }

    /// Go's `t.C`.
    pub fn c(&self) -> &Receiver<Instant> {
        &self.c
    }

    /// Go's `t.Stop()`.
    pub fn stop(&self) -> bool {
        let mut key = self.inner.key.lock().unwrap_or_else(|e| e.into_inner());
        self.inner.disarm(&mut key)
    }

    /// Go's `t.Reset(d)`.
    pub fn reset(&self, d: Duration) -> bool {
        let mut key = self.inner.key.lock().unwrap_or_else(|e| e.into_inner());
        let was_pending = self.inner.disarm(&mut key);
        let when = Instant::now().checked_add(d).unwrap_or_else(far_future);
        *key = Some(SCHEDULER.add(when, self.inner.clone()));
        was_pending
    }
}

fn far_future() -> Instant {
    Instant::now() + Duration::from_secs(100 * 365 * 86_400)
}

impl TimerInner {
    /// Unschedules the timer and drops an undelivered expiry; whether either
    /// was there.
    fn disarm(&self, key: &mut Option<(Instant, u64)>) -> bool {
        let mut pending = false;
        if let Some(k) = key.take() {
            SCHEDULER.remove(k);
            pending = true;
        }
        if let TimerAction::Send(_, rx) = &self.action {
            while rx.try_recv().is_ok() {
                pending = true;
            }
        }
        pending
    }

    fn fire(&self, fired: (Instant, u64)) {
        let mut key = self.key.lock().unwrap_or_else(|e| e.into_inner());
        if *key != Some(fired) {
            return; // stopped or reset after the scheduler took it
        }
        *key = None;
        match &self.action {
            TimerAction::Send(tx, _) => {
                let _ = tx.try_send(Instant::now());
            }
            TimerAction::Func(f) => {
                let f = f.clone();
                drop(key);
                std::thread::Builder::new()
                    .name("time.AfterFunc".to_string())
                    .spawn(move || f())
                    .expect("spawning a thread");
            }
        }
    }
}

/// Go's `time.AfterFunc(d, f)`: runs `f` on its own thread after `d`. The
/// returned timer's [Timer::stop] keeps `f` from running; its channel never
/// delivers.
pub fn after_func(d: Duration, f: impl Fn() + Send + Sync + 'static) -> Timer {
    let t = Timer {
        inner: Arc::new(TimerInner {
            key: Mutex::new(None),
            action: TimerAction::Func(Arc::new(f)),
        }),
        c: crossbeam_channel::never(),
    };
    t.reset(d);
    t
}

impl fmt::Debug for Timer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let pending = self
            .inner
            .key
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_some();
        f.debug_struct("Timer").field("pending", &pending).finish()
    }
}

/// One thread fires every timer, in deadline order.
struct Scheduler {
    timers: Mutex<SchedState>,
    wake: Condvar,
}

struct SchedState {
    queue: BTreeMap<(Instant, u64), Arc<TimerInner>>,
    next_id: u64,
    started: bool,
}

static SCHEDULER: LazyLock<Scheduler> = LazyLock::new(|| Scheduler {
    timers: Mutex::new(SchedState {
        queue: BTreeMap::new(),
        next_id: 0,
        started: false,
    }),
    wake: Condvar::new(),
});

impl Scheduler {
    fn add(&'static self, when: Instant, t: Arc<TimerInner>) -> (Instant, u64) {
        let mut st = self.timers.lock().unwrap_or_else(|e| e.into_inner());
        if !st.started {
            st.started = true;
            std::thread::Builder::new()
                .name("go-timers".to_string())
                .spawn(move || self.run())
                .expect("spawning the timer thread");
        }
        let key = (when, st.next_id);
        st.next_id += 1;
        let earliest = st.queue.first_key_value().is_none_or(|(k, _)| key < *k);
        st.queue.insert(key, t);
        if earliest {
            self.wake.notify_one();
        }
        key
    }

    fn remove(&self, key: (Instant, u64)) {
        self.timers
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .queue
            .remove(&key);
    }

    fn run(&self) {
        let mut st = self.timers.lock().unwrap_or_else(|e| e.into_inner());
        loop {
            let Some((&key, _)) = st.queue.first_key_value() else {
                st = self.wake.wait(st).unwrap_or_else(|e| e.into_inner());
                continue;
            };
            let now = Instant::now();
            if key.0 > now {
                st = self
                    .wake
                    .wait_timeout(st, key.0 - now)
                    .unwrap_or_else(|e| e.into_inner())
                    .0;
                continue;
            }
            let t = st.queue.remove(&key).expect("first key is present");
            drop(st);
            t.fire(key);
            st = self.timers.lock().unwrap_or_else(|e| e.into_inner());
        }
    }
}
