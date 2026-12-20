// Copyright (c) 2014-2015 The Notify Authors. All rights reserved.
// Use of this source code is governed by the MIT license that can be
// found in the LICENSE file.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicU32, Ordering};
use std::sync::{Arc, LazyLock, Weak};

use go::errors::{self, Error};
use parking_lot::Mutex;

use crate::debug::dbgprintf;
use crate::event::{Event, Event_};
use crate::event_fsevents::{
    FS_EVENTS_CREATED, FS_EVENTS_HISTORY_DONE, FS_EVENTS_INODE_META_MOD, FS_EVENTS_KERNEL_DROPPED,
    FS_EVENTS_MODIFIED, FS_EVENTS_MUST_SCAN_SUB_DIRS, FS_EVENTS_REMOVED, FS_EVENTS_RENAMED,
    FS_EVENTS_USER_DROPPED,
};
use crate::watcher::{
    ERR_ALREADY_WATCHED, ERR_INVALID_EVENT_SET, ERR_NOT_WATCHED, RecursiveWatcher, Watcher,
};
use crate::watcher_fsevents_cgo::{Stream, new_stream};
use crate::watchpoint::Chan;

const FAILURE: u32 =
    FS_EVENTS_MUST_SCAN_SUB_DIRS.0 | FS_EVENTS_USER_DROPPED.0 | FS_EVENTS_KERNEL_DROPPED.0;
#[allow(dead_code)] // unused in Go as well
const FILTER: u32 = FS_EVENTS_CREATED.0
    | FS_EVENTS_REMOVED.0
    | FS_EVENTS_RENAMED.0
    | FS_EVENTS_MODIFIED.0
    | FS_EVENTS_INODE_META_MOD.0;

/// FSEvent represents single file event. It is created out of values passed by
/// FSEvents to FSEventStreamCallback function.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct FSEvent {
    pub path: String, // real path of the file or directory
    pub id: u64,      // ID of the event (FSEventStreamEventId)
    pub flags: u32,   // joint FSEvents* flags (FSEventStreamEventFlags)
}

/// splitflags separates event flags from single set into slice of flags.
fn splitflags(mut set: u32) -> Vec<u32> {
    let mut e = Vec::new();
    let mut i = 1u32;
    while set != 0 {
        if set & 1 != 0 {
            e.push(i);
        }
        i = i.wrapping_shl(1);
        set >>= 1;
    }
    e
}

/// watch represents a filesystem watchpoint. It is a higher level abstraction
/// over FSEvents' stream, which implements filtering of file events based
/// on path and event set. It emulates non-recursive watch-point by filtering out
/// events which paths are more than 1 level deeper than the watched path.
///
/// The stream's callback runs on a serial dispatch queue; `prev` and
/// `flushed`, which only it touches, sit behind a lock and an atomic so the
/// watch can be shared.
pub(crate) struct Watch {
    // prev stores last event set  per path in order to filter out old flags
    // for new events, which appratenly FSEvents likes to retain. It's a disgusting
    // hack, it should be researched how to get rid of it.
    prev: Mutex<HashMap<String, u32>>,
    c: Chan,
    stream: Mutex<Stream>,
    path: String,
    events: AtomicU32,
    isrec: AtomicI32,
    flushed: AtomicBool,
}

impl Watch {
    // Example format:
    //
    //	~ $ (trigger command) # (event set) -> (effective event set)
    //
    // Heuristics:
    //
    // 1. Create event is removed when it was present in previous event set.
    // Example:
    //
    //	~ $ echo > file # Create|Write -> Create|Write
    //	~ $ echo > file # Create|Write|InodeMetaMod -> Write|InodeMetaMod
    //
    // 2. Remove event is removed if it was present in previouse event set.
    // Example:
    //
    //	~ $ touch file # Create -> Create
    //	~ $ rm file    # Create|Remove -> Remove
    //	~ $ touch file # Create|Remove -> Create
    //
    // 3. Write event is removed if not followed by InodeMetaMod on existing
    // file. Example:
    //
    //	~ $ echo > file   # Create|Write -> Create|Write
    //	~ $ chmod +x file # Create|Write|ChangeOwner -> ChangeOwner
    //
    // 4. Write&InodeMetaMod is removed when effective event set contain Remove event.
    // Example:
    //
    //	~ $ echo > file # Write|InodeMetaMod -> Write|InodeMetaMod
    //	~ $ rm file     # Remove|Write|InodeMetaMod -> Remove
    fn strip(&self, base: &str, mut set: u32) -> u32 {
        const WRITE: u32 = FS_EVENTS_MODIFIED.0 | FS_EVENTS_INODE_META_MOD.0;
        const BOTH: u32 = FS_EVENTS_CREATED.0 | FS_EVENTS_REMOVED.0;
        let mut prev = self.prev.lock();
        match prev.get(base).copied().unwrap_or(0) {
            p if p == FS_EVENTS_CREATED.0 => {
                set &= !FS_EVENTS_CREATED.0;
                if set & FS_EVENTS_REMOVED.0 != 0 {
                    prev.insert(base.to_string(), FS_EVENTS_REMOVED.0);
                    set &= !WRITE;
                }
            }
            p if p == FS_EVENTS_REMOVED.0 => {
                set &= !FS_EVENTS_REMOVED.0;
                if set & FS_EVENTS_CREATED.0 != 0 {
                    prev.insert(base.to_string(), FS_EVENTS_CREATED.0);
                }
            }
            _ => match set & BOTH {
                b if b == FS_EVENTS_CREATED.0 => {
                    prev.insert(base.to_string(), FS_EVENTS_CREATED.0);
                }
                b if b == FS_EVENTS_REMOVED.0 => {
                    prev.insert(base.to_string(), FS_EVENTS_REMOVED.0);
                    set &= !WRITE;
                }
                _ => {}
            },
        }
        dbgprintf!("split()={}\n", Event(set));
        set
    }

    /// Dispatch is a stream function which forwards given file events for the watched
    /// path to underlying FileInfo channel.
    fn dispatch(&self, ev: Vec<FSEvent>) {
        let events = self.events.load(Ordering::SeqCst);
        let isrec = self.isrec.load(Ordering::SeqCst) == 1;
        for (i, fse) in ev.iter().enumerate() {
            if fse.flags & FS_EVENTS_HISTORY_DONE.0 != 0 {
                self.flushed.store(true, Ordering::SeqCst);
                continue;
            }
            if !self.flushed.load(Ordering::SeqCst) {
                continue;
            }
            dbgprintf!(
                "{} (0x{:x}) ({}, i={}, ID={}, len={})\n",
                Event(fse.flags),
                fse.flags,
                fse.path,
                i,
                fse.id,
                ev.len()
            );
            if fse.flags & FAILURE != 0 && FAILURE & events == 0 {
                // TODO(rjeczalik): missing error handling
                continue;
            }
            if !fse.path.starts_with(&self.path) {
                continue;
            }
            let n = self.path.len();
            let mut base = "";
            if fse.path.len() > n {
                if fse.path.as_bytes()[n] != b'/' {
                    continue;
                }
                base = &fse.path[n + 1..];
                if !isrec && base.contains('/') {
                    continue;
                }
            }
            // TODO(rjeczalik): get diff only from filtered events?
            let e = self.strip(base, fse.flags) & events;
            if e == 0 {
                continue;
            }
            for e in splitflags(e) {
                dbgprintf!("{}: single event: {}", fse.id, Event(e));
                let _ = self.c.send(Arc::new(Event_ {
                    fse: fse.clone(),
                    event: Event(e),
                }));
            }
        }
    }

    /// Stop closes underlying FSEvents stream and stops dispatching events.
    fn stop(&self) {
        self.stream.lock().stop();
        // TODO(rjeczalik): make (*stream).Stop flush synchronously undelivered events,
        // so the following hack can be removed. It should flush all the streams
        // concurrently as we care not to block too much here.
        self.events.store(0, Ordering::SeqCst);
        self.isrec.store(0, Ordering::SeqCst);
    }
}

/// fsevents implements Watcher and RecursiveWatcher interfaces backed by FSEvents
/// framework.
///
/// Go leaves `watches` unlocked (the tree calls under its own lock); the
/// trait's `&self` methods need the Mutex.
pub(crate) struct Fsevents {
    watches: Mutex<HashMap<String, Arc<Watch>>>,
    c: Chan,
}

pub(crate) fn new_watcher(c: Chan) -> Arc<dyn Watcher> {
    Arc::new(Fsevents {
        watches: Mutex::new(HashMap::new()),
        c,
    })
}

static ERR_INVALID_EVENT_STATE_DIFF: LazyLock<Error> =
    LazyLock::new(|| errors::new("invalid event state diff"));

impl Fsevents {
    /// Go's `watch` (named `watch_` beside the `Watch` method).
    fn watch_(&self, path: &str, event: Event, isrec: i32) -> Result<(), Error> {
        let mut watches = self.watches.lock();
        if watches.contains_key(path) {
            return Err(ERR_ALREADY_WATCHED.clone());
        }
        let w = Arc::new_cyclic(|this: &Weak<Watch>| {
            let this = this.clone();
            Watch {
                prev: Mutex::new(HashMap::new()),
                c: self.c.clone(),
                stream: Mutex::new(new_stream(
                    path,
                    Arc::new(move |ev| {
                        if let Some(w) = this.upgrade() {
                            w.dispatch(ev);
                        }
                    }),
                )),
                path: path.to_string(),
                events: AtomicU32::new(event.0),
                isrec: AtomicI32::new(isrec),
                flushed: AtomicBool::new(false),
            }
        });
        w.stream.lock().start()?;
        watches.insert(path.to_string(), w);
        Ok(())
    }

    /// Go's `unwatch` (named `unwatch_` beside the `Unwatch` method).
    fn unwatch_(&self, path: &str) -> Result<(), Error> {
        let Some(w) = self.watches.lock().remove(path) else {
            return Err(ERR_NOT_WATCHED.clone());
        };
        w.stream.lock().stop();
        Ok(())
    }
}

impl Watcher for Fsevents {
    /// Watch implements Watcher interface. It fails with non-nil error when setting
    /// the watch-point by FSEvents fails or with errAlreadyWatched error when
    /// the given path is already watched.
    fn watch(&self, path: &str, event: Event) -> Result<(), Error> {
        self.watch_(path, event, 0)
    }

    /// Unwatch implements Watcher interface. It fails with errNotWatched when
    /// the given path is not being watched.
    fn unwatch(&self, path: &str) -> Result<(), Error> {
        self.unwatch_(path)
    }

    /// Rewatch implements Watcher interface. It fails with errNotWatched when
    /// the given path is not being watched or with errInvalidEventSet when oldevent
    /// does not match event set the watch-point currently holds.
    fn rewatch(&self, path: &str, oldevent: Event, newevent: Event) -> Result<(), Error> {
        let watches = self.watches.lock();
        let Some(w) = watches.get(path) else {
            return Err(ERR_NOT_WATCHED.clone());
        };
        if w.events
            .compare_exchange(oldevent.0, newevent.0, Ordering::SeqCst, Ordering::SeqCst)
            .is_err()
        {
            return Err(ERR_INVALID_EVENT_SET.clone());
        }
        w.isrec.store(0, Ordering::SeqCst);
        Ok(())
    }

    /// Close unwatches all watch-points.
    fn close(&self) -> Result<(), Error> {
        let mut watches = self.watches.lock();
        for w in watches.values() {
            w.stop();
        }
        watches.clear();
        Ok(())
    }

    fn as_recursive(self: Arc<Self>) -> Option<Arc<dyn RecursiveWatcher>> {
        Some(self)
    }
}

impl RecursiveWatcher for Fsevents {
    /// RecursiveWatch implements RecursiveWatcher interface. It fails with non-nil
    /// error when setting the watch-point by FSEvents fails or with errAlreadyWatched
    /// error when the given path is already watched.
    fn recursive_watch(&self, path: &str, event: Event) -> Result<(), Error> {
        self.watch_(path, event, 1)
    }

    /// RecursiveUnwatch implements RecursiveWatcher interface. It fails with
    /// errNotWatched when the given path is not being watched.
    ///
    /// TODO(rjeczalik): fail if w.isrec == 0?
    fn recursive_unwatch(&self, path: &str) -> Result<(), Error> {
        self.unwatch_(path)
    }

    /// RecursiveRewatch implements RecursiveWatcher interface. It fails:
    ///
    ///   - with errNotWatched when the given path is not being watched
    ///   - with errInvalidEventSet when oldevent does not match the current event set
    ///   - with errAlreadyWatched when watch-point given by the oldpath was meant to
    ///     be relocated to newpath, but the newpath is already watched
    ///   - a non-nil error when setting the watch-point with FSEvents fails
    ///
    /// TODO(rjeczalik): Improve handling of watch-point relocation? See two TODOs
    /// that follows.
    fn recursive_rewatch(
        &self,
        oldpath: &str,
        newpath: &str,
        oldevent: Event,
        newevent: Event,
    ) -> Result<(), Error> {
        match (oldpath == newpath, oldevent == newevent) {
            (true, true) => {
                let watches = self.watches.lock();
                let Some(w) = watches.get(oldpath) else {
                    return Err(ERR_NOT_WATCHED.clone());
                };
                w.isrec.store(1, Ordering::SeqCst);
                Ok(())
            }
            (true, false) => {
                let watches = self.watches.lock();
                let Some(w) = watches.get(oldpath) else {
                    return Err(ERR_NOT_WATCHED.clone());
                };
                if w.events
                    .compare_exchange(oldevent.0, newevent.0, Ordering::SeqCst, Ordering::SeqCst)
                    .is_err()
                {
                    return Err(ERR_INVALID_EVENT_STATE_DIFF.clone());
                }
                w.isrec.store(1, Ordering::SeqCst);
                Ok(())
            }
            _ => {
                // TODO(rjeczalik): rewatch newpath only if exists?
                // TODO(rjeczalik): migrate w.prev to new watch?
                if self.watches.lock().contains_key(newpath) {
                    return Err(ERR_ALREADY_WATCHED.clone());
                }
                self.unwatch(oldpath)?;
                // TODO(rjeczalik): revert unwatch if watch fails?
                self.watch_(newpath, newevent, 1)
            }
        }
    }
}
