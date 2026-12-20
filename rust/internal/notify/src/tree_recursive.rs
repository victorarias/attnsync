// Copyright (c) 2014-2015 The Notify Authors. All rights reserved.
// Use of this source code is governed by the MIT license that can be
// found in the LICENSE file.

use std::sync::Arc;

use go::chan::{Receiver, select};
use go::errors::Error;
use go::sync::Done;
use parking_lot::RwLock;

use crate::debug::{dbgprint, dbgprintf};
use crate::event::{Event, EventInfo, RECURSIVE};
use crate::node::{Children, ERR_SKIP, Node, Root, newnode};
use crate::notify::DoNotWatchFn;
use crate::tree::Tree;
use crate::util::{ALL_, cleanpath, joinevents, must, nonil, split};
use crate::watcher::RecursiveWatcher;
use crate::watchpoint::{Chan, EventDiff, NONE, Watchpoint};

/// watchAdd TODO(rjeczalik)
fn watch_add(nd: &Node, c: &Chan, e: Event) -> EventDiff {
    let mut diff = nd.watch.add(c, e);
    let wp = nd.child.get("").watch;
    if wp.len() != 0 {
        let e = wp.total();
        diff[0] |= e;
        diff[1] |= e;
        if diff[0] == diff[1] {
            return NONE;
        }
    }
    diff
}

/// watchAddInactive TODO(rjeczalik)
fn watch_add_inactive(nd: &Node, c: &Chan, e: Event) -> EventDiff {
    let mut wp = nd.child.get("").watch;
    if wp.is_nil() {
        wp = Watchpoint::make();
        nd.child.set(
            String::new(),
            Node {
                name: String::new(),
                watch: wp.clone(),
                child: Children::default(),
            },
        );
    }
    let mut diff = wp.add(c, e);
    let e = nd.watch.total();
    diff[0] |= e;
    diff[1] |= e;
    if diff[0] == diff[1] {
        return NONE;
    }
    diff
}

/// watchCopy TODO(rjeczalik)
fn watch_copy(src: &Node, dst: &Node) {
    for (c, e) in src.watch.entries() {
        let Some(c) = c else { continue };
        watch_add_inactive(dst, &c, e);
    }
    let wpsrc = src.child.get("").watch;
    if wpsrc.len() != 0 {
        let wpdst = dst.child.get("").watch;
        for (c, e) in wpsrc.entries() {
            let Some(c) = c else { continue };
            wpdst.add(&c, e);
        }
    }
}

/// watchDel TODO(rjeczalik)
fn watch_del(nd: &Node, c: &Chan, e: Event) -> EventDiff {
    let mut diff = nd.watch.del(c, e);
    let wp = nd.child.get("").watch;
    if wp.len() != 0 {
        let diff_inactive = wp.del(c, e);
        let e = wp.total();
        // TODO(rjeczalik): add e if e != all?
        diff[0] |= diff_inactive[0] | e;
        diff[1] |= diff_inactive[1] | e;
        if diff[0] == diff[1] {
            return NONE;
        }
    }
    diff
}

/// watchTotal TODO(rjeczalik)
fn watch_total(nd: &Node) -> Event {
    let mut e = nd.watch.total();
    let wp = nd.child.get("").watch;
    if wp.len() != 0 {
        e |= wp.total();
    }
    e
}

/// watchIsRecursive TODO(rjeczalik)
fn watch_is_recursive(nd: &Node) -> bool {
    let mut ok = nd.watch.is_recursive();
    // TODO(rjeczalik): add a test for len(wp) != 0 change the condition.
    let wp = nd.child.get("").watch;
    if wp.len() != 0 {
        // If a watchpoint holds inactive watchpoints, it means it's a parent
        // one, which is recursive by nature even though it may be not recursive
        // itself.
        ok = true;
    }
    ok
}

/// recursiveTree TODO(rjeczalik)
pub(crate) struct RecursiveTree {
    rw: RwLock<Root>, // protects root
    // TODO(rjeczalik): merge watcher + recursiveWatcher after #5 and #6
    w: Arc<dyn RecursiveWatcher>,
    /// Go's `close(t.c)`: dispatch drains c and ends once this is closed.
    c: Done,
}

/// newRecursiveTree TODO(rjeczalik)
pub(crate) fn new_recursive_tree(
    w: Arc<dyn RecursiveWatcher>,
    c: Receiver<Arc<dyn EventInfo>>,
) -> Arc<RecursiveTree> {
    let t = Arc::new(RecursiveTree {
        rw: RwLock::new(Root { nd: newnode("") }),
        w,
        c: Done::new(),
    });
    let td = t.clone();
    std::thread::Builder::new()
        .name("notify dispatch".to_string())
        .spawn(move || td.dispatch(c))
        .expect("notify: spawning the dispatch thread");
    t
}

impl RecursiveTree {
    /// dispatch TODO(rjeczalik)
    fn dispatch(self: Arc<Self>, c: Receiver<Arc<dyn EventInfo>>) {
        loop {
            // Go's `for ei := range t.c`: after close, what is buffered still comes.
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
        let (dir, base) = split(ei.path());
        let mut f = |it: &Node, isbase: bool| {
            if isbase {
                nd = it.clone();
            } else {
                it.watch.dispatch(&ei, RECURSIVE);
            }
            Ok(())
        };
        let root = self.rw.read();
        // Notify recursive watchpoints found on the path.
        if let Err(err) = root.walk_path(dir, &mut f) {
            dbgprint!("dispatch did not reach leaf:", err);
            return;
        }
        // Notify parent watchpoint.
        nd.watch.dispatch(&ei, Event(0));
        // If leaf watchpoint exists, notify it.
        if let Some(nd) = nd.child.lookup(base) {
            nd.watch.dispatch(&ei, Event(0));
        }
    }
}

impl Tree for RecursiveTree {
    /// Watch TODO(rjeczalik)
    fn watch(
        &self,
        path: &str,
        c: &Chan,
        _: Option<&DoNotWatchFn>,
        events: &[Event],
    ) -> Result<(), Error> {
        // Expanding with empty event set is a nop.
        if events.is_empty() {
            return Ok(());
        }
        let (path, isrec) = cleanpath(path)?;
        let mut eventset = joinevents(events);
        if isrec {
            eventset |= RECURSIVE;
        }
        let root = self.rw.write();
        // case 1: cur is a child
        //
        // Look for parent watch which already covers the given path.
        let mut parent = Node::default();
        let mut self_ = false;
        let err = root.walk_path(&path, &mut |nd, isbase| {
            if watch_total(nd) != Event(0) {
                parent = nd.clone();
                self_ = isbase;
                return Err(ERR_SKIP.clone());
            }
            Ok(())
        });
        let cur = root.add(&path); // add after the walk, so it's less to traverse
        if err.is_ok() && !parent.watch.is_nil() {
            // Parent watch found. Register inactive watchpoint, so we have enough
            // information to shrink the eventset on eventual Stop.
            // return t.resetwatchpoint(parent, parent, c, eventset|inactive)
            let diff = if self_ {
                watch_add(&cur, c, eventset)
            } else {
                watch_add_inactive(&parent, c, eventset)
            };
            if diff == NONE {
                // the parent watchpoint already covers requested subtree with its
                // eventset
            } else if diff[0] == Event(0) {
                // TODO(rjeczalik): cleanup this panic after implementation is stable
                panic!("dangling watchpoint: {}", parent.name);
            } else {
                let err = if isrec || watch_is_recursive(&parent) {
                    self.w
                        .recursive_rewatch(&parent.name, &parent.name, diff[0], diff[1])
                } else {
                    self.w.rewatch(&parent.name, diff[0], diff[1])
                };
                if let Err(err) = err {
                    watch_del(&parent, c, diff.event());
                    return Err(err);
                }
                watch_add(&cur, c, eventset);
                // TODO(rjeczalik): account top-most path for c
                return Ok(());
            }
            if !self_ {
                watch_add(&cur, c, eventset);
            }
            return Ok(());
        }
        // case 2: cur is new parent
        //
        // Look for children nodes, unwatch n-1 of them and rewatch the last one.
        let mut children: Vec<Node> = Vec::new();
        must(cur.walk(
            &mut |nd| {
                if nd.watch.len() == 0 {
                    return Ok(());
                }
                children.push(nd.clone());
                Err(ERR_SKIP.clone())
            },
            None,
        ));
        match children.len() {
            0 => {
                // no child watches, cur holds a new watch
            }
            1 => {
                watch_add(&cur, c, eventset); // TODO(rjeczalik): update cache c subtree root?
                watch_copy(&children[0], &cur);
                let err = self.w.recursive_rewatch(
                    &children[0].name,
                    &cur.name,
                    watch_total(&children[0]),
                    watch_total(&cur),
                );
                if let Err(err) = err {
                    // Clean inactive watchpoint. The c chan did not exist before.
                    cur.child.set(String::new(), Node::default());
                    cur.watch.delete(Some(c));
                    return Err(err);
                }
                return Ok(());
            }
            _ => {
                watch_add(&cur, c, eventset);
                // Copy children inactive watchpoints to the new parent.
                for nd in &children {
                    watch_copy(nd, &cur);
                }
                // Watch parent subtree.
                if let Err(err) = self.w.recursive_watch(&cur.name, watch_total(&cur)) {
                    // Clean inactive watchpoint. The c chan did not exist before.
                    cur.child.set(String::new(), Node::default());
                    cur.watch.delete(Some(c));
                    return Err(err);
                }
                // Unwatch children subtrees.
                let mut err: Option<Error> = None;
                for nd in &children {
                    let e = if watch_is_recursive(nd) {
                        self.w.recursive_unwatch(&nd.name)
                    } else {
                        self.w.unwatch(&nd.name)
                    };
                    if let Err(e) = e {
                        err = nonil(&[err, Some(e)]);
                        // TODO(rjeczalik): child is still watched, warn all its watchpoints
                        // about possible duplicate events via Error event
                    }
                }
                return err.map_or(Ok(()), Err);
            }
        }
        // case 3: cur is new, alone node
        let diff = watch_add(&cur, c, eventset);
        if diff == NONE {
            // TODO(rjeczalik): cleanup this panic after implementation is stable
            panic!(
                "watch requested but no parent watchpoint found: {}",
                cur.name
            );
        } else if diff[0] == Event(0) {
            let err = if isrec {
                self.w.recursive_watch(&cur.name, diff[1])
            } else {
                self.w.watch(&cur.name, diff[1])
            };
            if let Err(err) = err {
                watch_del(&cur, c, diff.event());
                return Err(err);
            }
        } else {
            // TODO(rjeczalik): cleanup this panic after implementation is stable
            panic!(
                "watch requested but no parent watchpoint found: {}",
                cur.name
            );
        }
        Ok(())
    }

    /// Stop TODO(rjeczalik)
    ///
    /// TODO(rjeczalik): Split parent watchpoint - transfer watches to children
    /// if parent is no longer needed. This carries a risk that underlying
    /// watcher calls could fail - reconsider if it's worth the effort.
    fn stop(&self, c: &Chan) {
        let mut err: Option<Error> = None;
        let e = {
            let mut f = |nd: &Node| -> Result<(), Error> {
                let diff = watch_del(nd, c, ALL_);
                let mut e = None;
                if diff == NONE && watch_total(nd) == Event(0) {
                    // TODO(rjeczalik): There's no watchpoints deeper in the tree,
                    // probably we should remove the nodes as well.
                    return Ok(());
                } else if diff == NONE {
                    // Removing c from nd does not require shrinking its eventset.
                } else if diff[1] == Event(0) {
                    e = if watch_is_recursive(nd) {
                        self.w.recursive_unwatch(&nd.name)
                    } else {
                        self.w.unwatch(&nd.name)
                    }
                    .err();
                } else {
                    e = if watch_is_recursive(nd) {
                        self.w
                            .recursive_rewatch(&nd.name, &nd.name, diff[0], diff[1])
                    } else {
                        self.w.rewatch(&nd.name, diff[0], diff[1])
                    }
                    .err();
                }
                let walked = nd
                    .walk(
                        &mut |nd| {
                            watch_del(nd, c, ALL_);
                            Ok(())
                        },
                        None,
                    )
                    .err();
                err = nonil(&[err.take(), e, walked]);
                // TODO(rjeczalik): if e != nil store dummy chan in nd.Watch just to
                // retry un/rewatching next time and/or let the user handle the failure
                // vie Error event?
                Err(ERR_SKIP.clone())
            };
            let root = self.rw.write();
            root.walk("", &mut f, None) // TODO(rjeczalik): use max root per c
        };
        if let Err(e) = e {
            err = nonil(&[err, Some(e)]);
        }
        dbgprintf!("Stop({:p}) error: {:?}\n", c, err);
    }

    /// Close TODO(rjeczalik)
    fn close(&self) -> Result<(), Error> {
        let err = self.w.close();
        self.c.close();
        err
    }
}
