//! Conversion of `internal/notify`: filesystem events from inotify (linux) and FSEvents (macOS), dispatched to channels through a watchpoint tree.
//!
//! Notify is a high-level abstraction over filesystem watchers like inotify,
//! kqueue, FSEvents, FEN or ReadDirectoryChangesW. Watcher implementations are
//! split into two groups: ones that natively support recursive notifications
//! (FSEvents and ReadDirectoryChangesW) and ones that do not (inotify, kqueue, FEN).
//! For more details see watcher and recursiveWatcher interfaces in watcher.go
//! source file.
//!
//! On top of filesystem watchers notify maintains a watchpoint tree, which provides
//! a strategy for creating and closing filesystem watches and dispatching filesystem
//! events to user channels.
//!
//! An event set is just an event list joint using bitwise OR operator
//! into a single event value.
//! Both the platform-independent (see Constants) and specific events can be used.
//! Refer to the event_*.go source files for information about the available
//! events.
//!
//! A filesystem watch or just a watch is platform-specific entity which represents
//! a single path registered for notifications for specific event set. Setting a watch
//! means using platform-specific API calls for creating / initializing said watch.
//! For each watcher the API call is:
//!
//!   - FSEvents: FSEventStreamCreate
//!   - inotify:  notify_add_watch
//!   - kqueue:   kevent
//!   - ReadDirectoryChangesW: CreateFile+ReadDirectoryChangesW
//!   - FEN:      port_get
//!
//! To rewatch means to either shrink or expand an event set that was previously
//! registered during watch operation for particular filesystem watch.
//!
//! A watchpoint is a list of user channel and event set pairs for particular
//! path (watchpoint tree's node). A single watchpoint can contain multiple
//! different user channels registered to listen for one or more events. A single
//! user channel can be registered in one or more watchpoints, recursive and
//! non-recursive ones as well.

mod debug;
mod debug_nodebug;
mod event;
#[cfg(target_os = "macos")]
mod event_fsevents;
#[cfg(target_os = "linux")]
mod event_inotify;
mod node;
mod notify;
#[cfg(not(target_os = "macos"))]
mod prepare_other;
mod tree;
mod tree_nonrecursive;
mod tree_recursive;
mod util;
mod watcher;
#[cfg(target_os = "macos")]
mod watcher_fsevents;
#[cfg(target_os = "macos")]
mod watcher_fsevents_cgo;
#[cfg(target_os = "linux")]
mod watcher_inotify;
mod watcher_stub;
mod watchpoint;
mod watchpoint_other;

#[cfg(test)]
mod notify_test;
pub use event::{ALL, CREATE, Event, EventInfo, REMOVE, RENAME, WRITE};
#[cfg(target_os = "macos")]
pub use event_fsevents::{
    FS_EVENTS_CHANGE_OWNER, FS_EVENTS_CREATED, FS_EVENTS_EVENT_IDS_WRAPPED,
    FS_EVENTS_FINDER_INFO_MOD, FS_EVENTS_HISTORY_DONE, FS_EVENTS_INODE_META_MOD, FS_EVENTS_IS_DIR,
    FS_EVENTS_IS_FILE, FS_EVENTS_IS_SYMLINK, FS_EVENTS_KERNEL_DROPPED, FS_EVENTS_MODIFIED,
    FS_EVENTS_MOUNT, FS_EVENTS_MUST_SCAN_SUB_DIRS, FS_EVENTS_REMOVED, FS_EVENTS_RENAMED,
    FS_EVENTS_ROOT_CHANGED, FS_EVENTS_UNMOUNT, FS_EVENTS_USER_DROPPED, FS_EVENTS_XATTR_MOD,
};
#[cfg(target_os = "linux")]
pub use event_inotify::{
    IN_ACCESS, IN_ATTRIB, IN_CLOSE_NOWRITE, IN_CLOSE_WRITE, IN_CREATE, IN_DELETE, IN_DELETE_SELF,
    IN_MODIFY, IN_MOVE_SELF, IN_MOVED_FROM, IN_MOVED_TO, IN_OPEN,
};
pub use notify::{DoNotWatchFn, stop, watch, watch_with_filter};
#[cfg(not(target_os = "macos"))]
pub use prepare_other::prepare;
#[cfg(target_os = "macos")]
pub use watcher_fsevents::FSEvent;
#[cfg(target_os = "macos")]
pub use watcher_fsevents_cgo::prepare;
