// Copyright (c) 2014-2015 The Notify Authors. All rights reserved.
// Use of this source code is governed by the MIT license that can be
// found in the LICENSE file.

use std::any::Any;

use go::errors::Error;

use crate::event::{Event, EventInfo, IsDirer};
use crate::watcher_fsevents::FSEvent;

pub(crate) const OS_SPECIFIC_CREATE: Event = FS_EVENTS_CREATED;
pub(crate) const OS_SPECIFIC_REMOVE: Event = FS_EVENTS_REMOVED;
pub(crate) const OS_SPECIFIC_WRITE: Event = FS_EVENTS_MODIFIED;
pub(crate) const OS_SPECIFIC_RENAME: Event = FS_EVENTS_RENAMED;
// internal = Event(0x100000)
// recursive is used to distinguish recursive eventsets from non-recursive ones
pub(crate) const RECURSIVE: Event = Event(0x200000);
// omit is used for dispatching internal events; only those events are sent
// for which both the event and the watchpoint has omit in theirs event sets.
pub(crate) const OMIT: Event = Event(0x400000);

// FSEvents specific event values.
pub const FS_EVENTS_MUST_SCAN_SUB_DIRS: Event = Event(0x00001);
pub const FS_EVENTS_USER_DROPPED: Event = Event(0x00002);
pub const FS_EVENTS_KERNEL_DROPPED: Event = Event(0x00004);
pub const FS_EVENTS_EVENT_IDS_WRAPPED: Event = Event(0x00008);
pub const FS_EVENTS_HISTORY_DONE: Event = Event(0x00010);
pub const FS_EVENTS_ROOT_CHANGED: Event = Event(0x00020);
pub const FS_EVENTS_MOUNT: Event = Event(0x00040);
pub const FS_EVENTS_UNMOUNT: Event = Event(0x00080);
pub const FS_EVENTS_CREATED: Event = Event(0x00100);
pub const FS_EVENTS_REMOVED: Event = Event(0x00200);
pub const FS_EVENTS_INODE_META_MOD: Event = Event(0x00400);
pub const FS_EVENTS_RENAMED: Event = Event(0x00800);
pub const FS_EVENTS_MODIFIED: Event = Event(0x01000);
pub const FS_EVENTS_FINDER_INFO_MOD: Event = Event(0x02000);
pub const FS_EVENTS_CHANGE_OWNER: Event = Event(0x04000);
pub const FS_EVENTS_XATTR_MOD: Event = Event(0x08000);
pub const FS_EVENTS_IS_FILE: Event = Event(0x10000);
pub const FS_EVENTS_IS_DIR: Event = Event(0x20000);
pub const FS_EVENTS_IS_SYMLINK: Event = Event(0x40000);

pub(crate) static OSESTR: &[(Event, &str)] = &[
    (
        FS_EVENTS_MUST_SCAN_SUB_DIRS,
        "notify.FSEventsMustScanSubDirs",
    ),
    (FS_EVENTS_USER_DROPPED, "notify.FSEventsUserDropped"),
    (FS_EVENTS_KERNEL_DROPPED, "notify.FSEventsKernelDropped"),
    (
        FS_EVENTS_EVENT_IDS_WRAPPED,
        "notify.FSEventsEventIdsWrapped",
    ),
    (FS_EVENTS_HISTORY_DONE, "notify.FSEventsHistoryDone"),
    (FS_EVENTS_ROOT_CHANGED, "notify.FSEventsRootChanged"),
    (FS_EVENTS_MOUNT, "notify.FSEventsMount"),
    (FS_EVENTS_UNMOUNT, "notify.FSEventsUnmount"),
    (FS_EVENTS_INODE_META_MOD, "notify.FSEventsInodeMetaMod"),
    (FS_EVENTS_FINDER_INFO_MOD, "notify.FSEventsFinderInfoMod"),
    (FS_EVENTS_CHANGE_OWNER, "notify.FSEventsChangeOwner"),
    (FS_EVENTS_XATTR_MOD, "notify.FSEventsXattrMod"),
    (FS_EVENTS_IS_FILE, "notify.FSEventsIsFile"),
    (FS_EVENTS_IS_DIR, "notify.FSEventsIsDir"),
    (FS_EVENTS_IS_SYMLINK, "notify.FSEventsIsSymlink"),
];

/// Go's `event` (named `Event_` beside the exported `Event`).
pub(crate) struct Event_ {
    pub(crate) fse: FSEvent,
    pub(crate) event: Event,
}

impl EventInfo for Event_ {
    fn event(&self) -> Event {
        self.event
    }
    fn path(&self) -> &str {
        &self.fse.path
    }
    fn sys(&self) -> Option<&dyn Any> {
        Some(&self.fse)
    }
}

impl IsDirer for Event_ {
    fn is_dir(&self) -> Result<bool, Error> {
        Ok(self.fse.flags & FS_EVENTS_IS_DIR.0 != 0)
    }
}
