// Copyright (c) 2014-2015 The Notify Authors. All rights reserved.
// Use of this source code is governed by the MIT license that can be
// found in the LICENSE file.

use std::any::Any;

use go::errors::Error;

use crate::event::{Event, EventInfo, IsDirer};

// Platform independent event values.
pub(crate) const OS_SPECIFIC_CREATE: Event = Event(0x100000);
pub(crate) const OS_SPECIFIC_REMOVE: Event = Event(0x100000 << 1);
pub(crate) const OS_SPECIFIC_WRITE: Event = Event(0x100000 << 2);
pub(crate) const OS_SPECIFIC_RENAME: Event = Event(0x100000 << 3);
// internal
// recursive is used to distinguish recursive eventsets from non-recursive ones
pub(crate) const RECURSIVE: Event = Event(0x100000 << 4);
// omit is used for dispatching internal events; only those events are sent
// for which both the event and the watchpoint has omit in theirs event sets.
pub(crate) const OMIT: Event = Event(0x100000 << 5);

// Inotify specific masks are legal, implemented events that are guaranteed to
// work with notify package on linux-based systems.
pub const IN_ACCESS: Event = Event(libc::IN_ACCESS); // File was accessed
pub const IN_MODIFY: Event = Event(libc::IN_MODIFY); // File was modified
pub const IN_ATTRIB: Event = Event(libc::IN_ATTRIB); // Metadata changed
pub const IN_CLOSE_WRITE: Event = Event(libc::IN_CLOSE_WRITE); // Writtable file was closed
pub const IN_CLOSE_NOWRITE: Event = Event(libc::IN_CLOSE_NOWRITE); // Unwrittable file closed
pub const IN_OPEN: Event = Event(libc::IN_OPEN); // File was opened
pub const IN_MOVED_FROM: Event = Event(libc::IN_MOVED_FROM); // File was moved from X
pub const IN_MOVED_TO: Event = Event(libc::IN_MOVED_TO); // File was moved to Y
pub const IN_CREATE: Event = Event(libc::IN_CREATE); // Subfile was created
pub const IN_DELETE: Event = Event(libc::IN_DELETE); // Subfile was deleted
pub const IN_DELETE_SELF: Event = Event(libc::IN_DELETE_SELF); // Self was deleted
pub const IN_MOVE_SELF: Event = Event(libc::IN_MOVE_SELF); // Self was moved

pub(crate) static OSESTR: &[(Event, &str)] = &[
    (IN_ACCESS, "notify.InAccess"),
    (IN_MODIFY, "notify.InModify"),
    (IN_ATTRIB, "notify.InAttrib"),
    (IN_CLOSE_WRITE, "notify.InCloseWrite"),
    (IN_CLOSE_NOWRITE, "notify.InCloseNowrite"),
    (IN_OPEN, "notify.InOpen"),
    (IN_MOVED_FROM, "notify.InMovedFrom"),
    (IN_MOVED_TO, "notify.InMovedTo"),
    (IN_CREATE, "notify.InCreate"),
    (IN_DELETE, "notify.InDelete"),
    (IN_DELETE_SELF, "notify.InDeleteSelf"),
    (IN_MOVE_SELF, "notify.InMoveSelf"),
];

// Inotify behavior events are not **currently** supported by notify package.
#[allow(dead_code)]
const IN_DONT_FOLLOW: Event = Event(libc::IN_DONT_FOLLOW);
#[allow(dead_code)]
const IN_EXCL_UNLINK: Event = Event(libc::IN_EXCL_UNLINK);
#[allow(dead_code)]
const IN_MASK_ADD: Event = Event(libc::IN_MASK_ADD);
#[allow(dead_code)]
const IN_ONESHOT: Event = Event(libc::IN_ONESHOT);
#[allow(dead_code)]
const IN_ONLYDIR: Event = Event(libc::IN_ONLYDIR);

/// Go's `event` (named `Event_` beside the exported `Event`).
pub(crate) struct Event_ {
    pub(crate) sys: libc::inotify_event,
    pub(crate) path: String,
    pub(crate) event: Event,
}

impl EventInfo for Event_ {
    fn event(&self) -> Event {
        self.event
    }
    fn path(&self) -> &str {
        &self.path
    }
    fn sys(&self) -> Option<&dyn Any> {
        Some(&self.sys)
    }
}

impl IsDirer for Event_ {
    fn is_dir(&self) -> Result<bool, Error> {
        Ok(self.sys.mask & libc::IN_ISDIR != 0)
    }
}
