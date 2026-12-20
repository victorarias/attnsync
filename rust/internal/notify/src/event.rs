// Copyright (c) 2014-2015 The Notify Authors. All rights reserved.
// Use of this source code is governed by the MIT license that can be
// found in the LICENSE file.

use std::any::Any;
use std::fmt;
use std::ops::{BitAnd, BitAndAssign, BitOr, BitOrAssign, BitXor, BitXorAssign, Not};

use go::errors::Error;

#[cfg(target_os = "macos")]
pub(crate) use crate::event_fsevents::{
    Event_, OMIT, OS_SPECIFIC_CREATE, OS_SPECIFIC_REMOVE, OS_SPECIFIC_RENAME, OS_SPECIFIC_WRITE,
    OSESTR, RECURSIVE,
};
#[cfg(target_os = "linux")]
pub(crate) use crate::event_inotify::{
    Event_, OMIT, OS_SPECIFIC_CREATE, OS_SPECIFIC_REMOVE, OS_SPECIFIC_RENAME, OS_SPECIFIC_WRITE,
    OSESTR, RECURSIVE,
};

/// Event represents the type of filesystem action.
///
/// Number of available event values is dependent on the target system or the
/// watcher implmenetation used (e.g. it's possible to use either kqueue or
/// FSEvents on Darwin).
///
/// Please consult documentation for your target platform to see list of all
/// available events.
///
/// Go's `&^` (and not) is `a & !b`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Event(pub u32);

// Create, Remove, Write and Rename are the only event values guaranteed to be
// present on all platforms.
pub const CREATE: Event = OS_SPECIFIC_CREATE;
pub const REMOVE: Event = OS_SPECIFIC_REMOVE;
pub const WRITE: Event = OS_SPECIFIC_WRITE;
pub const RENAME: Event = OS_SPECIFIC_RENAME;

/// All is handful alias for all platform-independent event values.
pub const ALL: Event = Event(CREATE.0 | REMOVE.0 | WRITE.0 | RENAME.0);

pub(crate) const INTERNAL: Event = Event(RECURSIVE.0 | OMIT.0);

/// Go's `String()`. The names come in the order of the tables below (Go
/// ranges over maps, so its order varies from call to call).
impl fmt::Display for Event {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut s: Vec<&str> = Vec::new();
        for strmap in [ESTR, OSESTR] {
            for &(ev, str) in strmap {
                if *self & ev == ev {
                    s.push(str);
                }
            }
        }
        f.write_str(&s.join("|"))
    }
}

impl BitOr for Event {
    type Output = Event;
    fn bitor(self, rhs: Event) -> Event {
        Event(self.0 | rhs.0)
    }
}

impl BitAnd for Event {
    type Output = Event;
    fn bitand(self, rhs: Event) -> Event {
        Event(self.0 & rhs.0)
    }
}

impl BitXor for Event {
    type Output = Event;
    fn bitxor(self, rhs: Event) -> Event {
        Event(self.0 ^ rhs.0)
    }
}

impl Not for Event {
    type Output = Event;
    fn not(self) -> Event {
        Event(!self.0)
    }
}

impl BitOrAssign for Event {
    fn bitor_assign(&mut self, rhs: Event) {
        self.0 |= rhs.0;
    }
}

impl BitAndAssign for Event {
    fn bitand_assign(&mut self, rhs: Event) {
        self.0 &= rhs.0;
    }
}

impl BitXorAssign for Event {
    fn bitxor_assign(&mut self, rhs: Event) {
        self.0 ^= rhs.0;
    }
}

/// EventInfo describes an event reported by the underlying filesystem notification
/// subsystem.
///
/// It always describes single event, even if the OS reported a coalesced action.
/// Reported path is absolute and clean.
///
/// For non-recursive watchpoints its base is always equal to the path passed
/// to corresponding Watch call.
///
/// The value of Sys if system-dependent and can be nil.
///
/// # Sys
///
/// Under Darwin (FSEvents) Sys() always returns a non-nil `notify::FSEvent` value
/// (path, ID and joint FSEvents* flags of the event).
///
/// For possible values of Flags see Darwin godoc for notify or FSEvents
/// documentation for FSEventStreamEventFlags constants:
///
///   <https://developer.apple.com/library/mac/documentation/Darwin/Reference/FSEvents_Ref/index.html#//apple_ref/doc/constant_group/FSEventStreamEventFlags>
///
/// Under Linux (inotify) Sys() always returns a non-nil `libc::inotify_event`
/// value (wd, mask, cookie; len is 0, the name is in Path).
///
/// More information about inotify masks and the usage of inotify_event structure
/// can be found at:
///
///   <http://man7.org/linux/man-pages/man7/inotify.7.html>
///
/// The channels events travel on are `go::chan::Sender<Arc<dyn EventInfo>>`.
pub trait EventInfo: Any + Send + Sync {
    /// event value for the filesystem action
    fn event(&self) -> Event;
    /// real path of the file or directory
    fn path(&self) -> &str;
    /// underlying data source (can return nil)
    fn sys(&self) -> Option<&dyn Any>;
}

pub(crate) trait IsDirer {
    fn is_dir(&self) -> Result<bool, Error>;
}

/// Go's `String()` of `*event`.
impl fmt::Display for Event_ {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: \"{}\"", self.event(), self.path())
    }
}

static ESTR: &[(Event, &str)] = &[
    (CREATE, "notify.Create"),
    (REMOVE, "notify.Remove"),
    (WRITE, "notify.Write"),
    (RENAME, "notify.Rename"),
    // Display name for recursive event is added only for debugging
    // purposes. It's an internal event after all and won't be exposed to the
    // user. Having Recursive event printable is helpful, e.g. for reading
    // testing failure messages:
    //
    //    --- FAIL: TestWatchpoint (0.00 seconds)
    //    watchpoint_test.go:64: want diff=[notify.Remove notify.Create|notify.Remove];
    //    got [notify.Remove notify.Remove|notify.Create] (i=1)
    //
    // Yup, here the diff have Recursive event inside. Go figure.
    (RECURSIVE, "recursive"),
    (OMIT, "omit"),
];
