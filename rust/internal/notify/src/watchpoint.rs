// Copyright (c) 2014-2015 The Notify Authors. All rights reserved.
// Use of this source code is governed by the MIT license that can be
// found in the LICENSE file.

use std::ops::{Index, IndexMut};
use std::sync::Arc;

use parking_lot::Mutex;

use crate::debug::dbgprintf;
use crate::event::{Event, EventInfo, INTERNAL, OMIT, RECURSIVE};
use crate::watchpoint_other::{eventmask, matches};

/// Go's `chan<- EventInfo`: the key of a watchpoint, compared by identity.
pub(crate) type Chan = go::chan::Sender<Arc<dyn EventInfo>>;

/// EventDiff describes a change to an event set - EventDiff[0] is an old state,
/// while EventDiff[1] is a new state. If event set has not changed (old == new),
/// functions typically return the None value.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct EventDiff(pub(crate) [Event; 2]);

impl EventDiff {
    pub(crate) fn event(&self) -> Event {
        self[1] & !self[0]
    }
}

impl Index<usize> for EventDiff {
    type Output = Event;
    fn index(&self, i: usize) -> &Event {
        &self.0[i]
    }
}

impl IndexMut<usize> for EventDiff {
    fn index_mut(&mut self, i: usize) -> &mut Event {
        &mut self.0[i]
    }
}

/// Watchpoint
///
/// The nil key holds total event set - logical sum for all registered events.
/// It speeds up computing EventDiff for Add method.
///
/// The rec key holds an event set for a watchpoints created by RecursiveWatch
/// for a Watcher implementation which is not natively recursive.
///
/// Go's `map[chan<- EventInfo]Event`, a reference type: clones share the map,
/// `Default` is the nil map. The nil key is `None`.
#[derive(Clone, Default)]
pub(crate) struct Watchpoint(Option<Arc<Mutex<Entries>>>);

type Entries = Vec<(Option<Chan>, Event)>;

fn same(a: Option<&Chan>, b: Option<&Chan>) -> bool {
    match (a, b) {
        (None, None) => true,
        (Some(a), Some(b)) => a.same_channel(b),
        _ => false,
    }
}

/// None is an empty event diff, think null object.
pub(crate) const NONE: EventDiff = EventDiff([Event(0), Event(0)]);

impl Watchpoint {
    /// Go's `make(watchpoint)`.
    pub(crate) fn make() -> Watchpoint {
        Watchpoint(Some(Arc::default()))
    }

    pub(crate) fn is_nil(&self) -> bool {
        self.0.is_none()
    }

    pub(crate) fn len(&self) -> usize {
        self.0.as_ref().map_or(0, |m| m.lock().len())
    }

    /// Go's `wp[c]`.
    pub(crate) fn get(&self, c: Option<&Chan>) -> Event {
        self.lookup(c).unwrap_or_default()
    }

    /// Go's `e, ok := wp[c]`.
    pub(crate) fn lookup(&self, c: Option<&Chan>) -> Option<Event> {
        let m = self.0.as_ref()?.lock();
        m.iter().find(|(k, _)| same(k.as_ref(), c)).map(|&(_, e)| e)
    }

    /// Go's `wp[c] = e`; like Go, it panics on the nil map.
    pub(crate) fn set(&self, c: Option<&Chan>, e: Event) {
        let mut m = self
            .0
            .as_ref()
            .expect("assignment to entry in nil map")
            .lock();
        match m.iter_mut().find(|(k, _)| same(k.as_ref(), c)) {
            Some(entry) => entry.1 = e,
            None => m.push((c.cloned(), e)),
        }
    }

    /// Go's `delete(wp, c)`.
    pub(crate) fn delete(&self, c: Option<&Chan>) {
        if let Some(m) = &self.0 {
            m.lock().retain(|(k, _)| !same(k.as_ref(), c));
        }
    }

    /// The entries, for Go's `range wp`.
    pub(crate) fn entries(&self) -> Entries {
        self.0.as_ref().map_or_else(Vec::new, |m| m.lock().clone())
    }

    pub(crate) fn dry_add(&self, ch: &Chan, e: Event) -> EventDiff {
        let e = e & !INTERNAL;
        if self.get(Some(ch)) & e == e {
            return NONE;
        }
        let total = self.get(Some(ch)) & !INTERNAL;
        EventDiff([total, total | e])
    }

    /// Add assumes neither c nor e are nil or zero values.
    pub(crate) fn add(&self, c: &Chan, e: Event) -> EventDiff {
        let mut diff = EventDiff::default();
        self.set(Some(c), self.get(Some(c)) | e);
        diff[0] = self.get(None);
        diff[1] = diff[0] | e;
        self.set(None, diff[1] & !OMIT);
        // Strip diff from internal events.
        diff[0] &= !INTERNAL;
        diff[1] &= !INTERNAL;
        if diff[0] == diff[1] {
            return NONE;
        }
        diff
    }

    pub(crate) fn del(&self, c: &Chan, e: Event) -> EventDiff {
        let mut diff = EventDiff::default();
        self.set(Some(c), self.get(Some(c)) & !e);
        if self.get(Some(c)) == Event(0) {
            self.delete(Some(c));
        }
        diff[0] = self.get(None);
        self.delete(None);
        if self.len() != 0 {
            // Recalculate total event set.
            for (_, e) in self.entries() {
                diff[1] |= e;
            }
            self.set(None, diff[1] & !OMIT);
        }
        // Strip diff from internal events.
        diff[0] &= !INTERNAL;
        diff[1] &= !INTERNAL;
        if diff[0] == diff[1] {
            return NONE;
        }
        diff
    }

    pub(crate) fn dispatch(&self, ei: &Arc<dyn EventInfo>, extra: Event) {
        let e = eventmask(&**ei, extra);
        if !matches(self.get(None), e) {
            return;
        }
        let Some(m) = &self.0 else { return };
        for (ch, eset) in m.lock().iter() {
            if let Some(ch) = ch
                && matches(*eset, e)
                && ch.try_send(ei.clone()).is_err()
            {
                // Drop event if receiver is too slow
                dbgprintf!(
                    "dropped {} on {}: receiver too slow",
                    ei.event(),
                    go::strconv::quote(ei.path())
                );
            }
        }
    }

    pub(crate) fn total(&self) -> Event {
        self.get(None) & !INTERNAL
    }

    pub(crate) fn is_recursive(&self) -> bool {
        self.get(None) & RECURSIVE != Event(0)
    }
}
