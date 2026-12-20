// Copyright (c) 2014-2015 The Notify Authors. All rights reserved.
// Use of this source code is governed by the MIT license that can be
// found in the LICENSE file.

use std::any::Any;
use std::sync::Arc;

use go::chan::{Receiver, select};
use go::errors::Error;
use go::sync::Done;
use parking_lot::RwLock;

use crate::debug::{dbgprint, dbgprintf};
use crate::event::{CREATE, Event, Event_, EventInfo, INTERNAL, IsDirer, OMIT, RECURSIVE, REMOVE};
use crate::node::{ERR_SKIP, Node, Root, WalkFunc, newnode};
use crate::notify::DoNotWatchFn;
use crate::tree::Tree;
use crate::util::{ALL_, cleanpath, joinevents, split};
use crate::watcher::Watcher;
use crate::watchpoint::{Chan, EventDiff, NONE};

/// nonrecursiveTree TODO(rjeczalik)
pub(crate) struct NonrecursiveTree {
    rw: RwLock<Root>, // protects root
    w: Arc<dyn Watcher>,
    /// Go's `close(t.c)`: dispatch drains c and ends once this is closed.
    c: Done,
    rec: Chan,
}

/// newNonrecursiveTree TODO(rjeczalik)
pub(crate) fn new_nonrecursive_tree(
    w: Arc<dyn Watcher>,
    c: Receiver<Arc<dyn EventInfo>>,
    rec: (Chan, Receiver<Arc<dyn EventInfo>>),
) -> Arc<NonrecursiveTree> {
    let (rec, rec_rx) = rec;
    let t = Arc::new(NonrecursiveTree {
        rw: RwLock::new(Root { nd: newnode("") }),
        w,
        c: Done::new(),
        rec,
    });
    let td = t.clone();
    std::thread::Builder::new()
        .name("notify dispatch".to_string())
        .spawn(move || td.dispatch(c))
        .expect("notify: spawning the dispatch thread");
    let ti = t.clone();
    std::thread::Builder::new()
        .name("notify internal".to_string())
        .spawn(move || ti.internal(rec_rx))
        .expect("notify: spawning the internal thread");
    t
}

type WalkWatchpointFunc<'a> = dyn FnMut(Event, &Node) -> Result<(), Error> + 'a;

impl NonrecursiveTree {
    /// dispatch TODO(rjeczalik)
    fn dispatch(self: Arc<Self>, c: Receiver<Arc<dyn EventInfo>>) {
        loop {
            // Go's `for ei := range c`: after close, what is buffered still comes.
            let ei = select! {
                recv(c) -> ei => ei.ok(),
                recv(self.c.chan()) -> _ => c.try_recv().ok(),
            };
            let Some(ei) = ei else { return };
            dbgprintf!(
                "dispatching {} on {}",
                ei.event(),
                go::strconv::quote(ei.path())
            );
            let t = self.clone();
            std::thread::Builder::new()
                .name("notify dispatch event".to_string())
                .spawn(move || t.dispatch_event(ei))
                .expect("notify: spawning a dispatch thread");
        }
    }

    /// The goroutine dispatch starts for each event.
    fn dispatch_event(&self, ei: Arc<dyn EventInfo>) {
        let mut nd = Node::default();
        let mut isrec = false;
        let (dir, base) = split(ei.path());
        {
            let root = self.rw.read();
            let mut f = |it: &Node, isbase: bool| {
                isrec = isrec || it.watch.is_recursive();
                if isbase {
                    nd = it.clone();
                } else {
                    it.watch.dispatch(&ei, RECURSIVE);
                }
                Ok(())
            };
            // Notify recursive watchpoints found on the path.
            if let Err(err) = root.walk_path(dir, &mut f) {
                dbgprint!("dispatch did not reach leaf:", err);
                return;
            }
            // Notify parent watchpoint.
            nd.watch.dispatch(&ei, Event(0));
            isrec = isrec || nd.watch.is_recursive();
            // If leaf watchpoint exists, notify it.
            if let Some(nd) = nd.child.lookup(base) {
                isrec = isrec || nd.watch.is_recursive();
                nd.watch.dispatch(&ei, Event(0));
            }
        }
        // If the event describes newly leaf directory created within
        if !isrec || ei.event() & (CREATE | REMOVE) == Event(0) {
            return;
        }
        let isdirer = (&*ei as &dyn Any)
            .downcast_ref::<Event_>()
            .expect("interface conversion: notify.EventInfo is not notify.isDirer");
        match isdirer.is_dir() {
            Ok(true) => {}
            _ => return,
        }
        let _ = self.rec.send(ei);
    }

    /// internal TODO(rjeczalik)
    fn internal(self: Arc<Self>, rec: Receiver<Arc<dyn EventInfo>>) {
        for ei in rec.iter() {
            let root = self.rw.write();
            if ei.event() == REMOVE {
                let Ok(nd) = root.get(ei.path()) else {
                    continue;
                };
                let _ = self.walk_watchpoint(&nd, &mut |_, nd| {
                    let _ = self.w.unwatch(&nd.name);
                    Ok(())
                });
                let _ = root.del(ei.path());
                continue;
            }
            let mut nd = Node::default();
            let mut eset = INTERNAL;
            let _ = root.walk_path(ei.path(), &mut |it, _| {
                let e = it.watch.get(Some(&self.rec));
                if e != Event(0) && e > eset {
                    eset = e;
                }
                nd = it.clone();
                Ok(())
            });
            if eset == INTERNAL {
                continue;
            }
            if ei.path() != nd.name {
                nd = nd.add(ei.path());
            }
            let err = nd.add_dir(&mut self.rec_func(eset), None);
            drop(root);
            if let Err(err) = err {
                dbgprintf!("internal({:p}) error: {}", &rec, err);
            }
        }
    }

    /// watchAdd TODO(rjeczalik)
    fn watch_add(&self, nd: &Node, c: &Chan, e: Event) -> EventDiff {
        if e & RECURSIVE != Event(0) {
            let diff = nd.watch.add(&self.rec, e | CREATE | OMIT);
            nd.watch.add(c, e);
            return diff;
        }
        nd.watch.add(c, e)
    }

    /// watchDelMin TODO(rjeczalik)
    fn watch_del_min(&self, min: Event, nd: &Node, c: &Chan, e: Event) -> EventDiff {
        let old = nd.watch.lookup(Some(&self.rec));
        if old.is_some() {
            nd.watch.set(Some(&self.rec), min);
        }
        let mut diff = nd.watch.del(c, e);
        if let Some(mut old) = old {
            old &= !(diff[0] & !diff[1]);
            if old | INTERNAL == INTERNAL {
                nd.watch.delete(Some(&self.rec));
                if let Some(set) = nd.watch.lookup(None)
                    && nd.watch.len() == 1
                    && set == Event(0)
                {
                    nd.watch.delete(None);
                }
            } else {
                nd.watch.add(&self.rec, old | CREATE);
                if diff == NONE {
                } else if diff[1] | CREATE == diff[0] {
                    diff = NONE;
                } else {
                    diff[1] |= CREATE;
                }
            }
        }
        diff
    }

    /// watchDel TODO(rjeczalik)
    #[allow(dead_code)] // unused in Go as well
    fn watch_del(&self, nd: &Node, c: &Chan, e: Event) -> EventDiff {
        self.watch_del_min(Event(0), nd, c, e)
    }

    /// Go's `watch` (named `watch_` beside the `Watch` method).
    fn watch_(&self, nd: &Node, c: &Chan, e: Event) -> Result<(), Error> {
        let diff = nd.watch.add(c, e);
        let err = if diff == NONE {
            return Ok(());
        } else if diff[1] == Event(0) {
            // TODO(rjeczalik): cleanup this panic after implementation is stable
            panic!("eset is empty: {}", nd.name);
        } else if diff[0] == Event(0) {
            self.w.watch(&nd.name, diff[1])
        } else {
            self.w.rewatch(&nd.name, diff[0], diff[1])
        };
        if let Err(err) = err {
            nd.watch.del(c, diff.event());
            return Err(err);
        }
        Ok(())
    }

    fn rec_func(&self, e: Event) -> impl FnMut(&Node) -> Result<(), Error> + '_ {
        move |nd: &Node| {
            let diff = nd.watch.add(&self.rec, e | OMIT | CREATE);
            if diff == NONE {
                Ok(())
            } else if diff[1] == Event(0) {
                // TODO(rjeczalik): cleanup this panic after implementation is stable
                panic!("eset is empty: {}", nd.name);
            } else if diff[0] == Event(0) {
                self.w.watch(&nd.name, diff[1])
            } else {
                self.w.rewatch(&nd.name, diff[0], diff[1])
            }
        }
    }

    fn watchrec(
        &self,
        nd: &Node,
        c: &Chan,
        e: Event,
        do_not_watch: Option<&DoNotWatchFn>,
    ) -> Result<(), Error> {
        type Traverse = fn(&Node, &mut WalkFunc<'_>, Option<&DoNotWatchFn>) -> Result<(), Error>;
        // Non-recursive tree listens on Create event for every recursive
        // watchpoint in order to automagically set a watch for every
        // created directory.
        let diff = nd.watch.dry_add(&self.rec, e | CREATE);
        let traverse: Traverse = if diff == NONE {
            self.watch_add(nd, c, e);
            nd.watch.add(&self.rec, e | OMIT | CREATE);
            return Ok(());
        } else if diff[1] == Event(0) {
            // TODO(rjeczalik): cleanup this panic after implementation is stable
            panic!("eset is empty: {}", nd.name);
        } else if diff[0] == Event(0) {
            // TODO(rjeczalik): BFS into directories and skip subtree as soon as first
            // recursive watchpoint is encountered.
            Node::add_dir
        } else {
            Node::walk
        };
        // TODO(rjeczalik): account every path that failed to be (re)watched
        // and retry.
        traverse(nd, &mut self.rec_func(e), do_not_watch)?;
        self.watch_add(nd, c, e);
        Ok(())
    }

    fn walk_watchpoint(&self, nd: &Node, f: &mut WalkWatchpointFunc<'_>) -> Result<(), Error> {
        struct Minode {
            min: Event,
            nd: Node,
        }
        let mut stack = vec![Minode {
            min: Event(0),
            nd: nd.clone(),
        }];
        while let Some(mnd) = stack.pop() {
            // There must be no recursive watchpoints if the node has no watchpoints
            // itself (every node in subtree rooted at recursive watchpoints must
            // have at least nil (total) and t.rec watchpoints).
            if mnd.nd.watch.len() != 0 {
                match f(mnd.min, &mnd.nd) {
                    Ok(()) => {}
                    Err(err) if err == *ERR_SKIP => continue,
                    Err(err) => return Err(err),
                }
            }
            for (_, nd) in mnd.nd.child.entries() {
                stack.push(Minode {
                    min: mnd.nd.watch.get(Some(&self.rec)),
                    nd,
                });
            }
        }
        Ok(())
    }
}

impl Tree for NonrecursiveTree {
    /// Watch TODO(rjeczalik)
    fn watch(
        &self,
        path: &str,
        c: &Chan,
        do_not_watch: Option<&DoNotWatchFn>,
        events: &[Event],
    ) -> Result<(), Error> {
        // Expanding with empty event set is a nop.
        if events.is_empty() {
            return Ok(());
        }
        let (path, isrec) = cleanpath(path)?;
        let eset = joinevents(events);
        let root = self.rw.write();
        let nd = root.add(&path);
        if isrec {
            return self.watchrec(&nd, c, eset | RECURSIVE, do_not_watch);
        }
        self.watch_(&nd, c, eset)
    }

    /// Stop TODO(rjeczalik)
    fn stop(&self, c: &Chan) {
        let mut f = |min: Event, nd: &Node| {
            // TODO(rjeczalik): aggregate watcher errors and retry; in worst case
            // forward to the user.
            let diff = self.watch_del_min(min, nd, c, ALL_);
            if diff == NONE {
                return Ok(());
            } else if diff[1] == Event(0) {
                let _ = self.w.unwatch(&nd.name);
            } else {
                let _ = self.w.rewatch(&nd.name, diff[0], diff[1]);
            }
            Ok(())
        };
        let root = self.rw.write();
        let err = self.walk_watchpoint(&root.nd, &mut f); // TODO(rjeczalik): store max root per c
        drop(root);
        dbgprintf!("Stop({:p}) error: {:?}\n", c, err.err());
    }

    /// Close TODO(rjeczalik)
    fn close(&self) -> Result<(), Error> {
        let err = self.w.close();
        self.c.close();
        err
    }
}
