// Conversion of lib/fs/basicfs_watch_eventtypes_darwin.go.

use notify::{
    CREATE, Event, FS_EVENTS_CHANGE_OWNER, FS_EVENTS_INODE_META_MOD, FS_EVENTS_XATTR_MOD, REMOVE,
    RENAME, WRITE,
};

pub(crate) const SUB_EVENT_MASK: Event = Event(
    CREATE.0 | REMOVE.0 | WRITE.0 | RENAME.0 | FS_EVENTS_INODE_META_MOD.0 | FS_EVENTS_XATTR_MOD.0,
);
// FSEventsChangeOwner fires on permission change
pub(crate) const PERM_EVENT_MASK: Event = FS_EVENTS_CHANGE_OWNER;
pub(crate) const RM_EVENT_MASK: Event = Event(REMOVE.0 | RENAME.0);
