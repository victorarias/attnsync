// Conversion of lib/fs/basicfs_watch_eventtypes_inotify.go.

use notify::{
    Event, IN_ATTRIB, IN_CREATE, IN_DELETE, IN_DELETE_SELF, IN_MODIFY, IN_MOVE_SELF, IN_MOVED_FROM,
    IN_MOVED_TO,
};

// notify.InAttrib is not only required for permissions, but also mod. time changes
pub(crate) const SUB_EVENT_MASK: Event = Event(
    IN_CREATE.0
        | IN_MOVED_TO.0
        | IN_DELETE.0
        | IN_DELETE_SELF.0
        | IN_MODIFY.0
        | IN_MOVED_FROM.0
        | IN_MOVE_SELF.0
        | IN_ATTRIB.0,
);
pub(crate) const PERM_EVENT_MASK: Event = Event(0);
pub(crate) const RM_EVENT_MASK: Event =
    Event(IN_DELETE.0 | IN_DELETE_SELF.0 | IN_MOVED_FROM.0 | IN_MOVE_SELF.0);
