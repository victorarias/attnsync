// Copyright (c) 2014-2015 The Notify Authors. All rights reserved.
// Use of this source code is governed by the MIT license that can be
// found in the LICENSE file.

use std::sync::Arc;

use go::errors::Error;

use crate::event::Event;
use crate::notify::DoNotWatchFn;
use crate::tree_nonrecursive::new_nonrecursive_tree;
use crate::tree_recursive::new_recursive_tree;
use crate::watcher::new_watcher;
use crate::watchpoint::Chan;

pub(crate) const BUFFER: usize = 128;

pub(crate) trait Tree: Send + Sync {
    fn watch(
        &self,
        path: &str,
        c: &Chan,
        do_not_watch: Option<&DoNotWatchFn>,
        events: &[Event],
    ) -> Result<(), Error>;
    fn stop(&self, c: &Chan);
    #[allow(dead_code)] // unused in Go outside its tests as well
    fn close(&self) -> Result<(), Error>;
}

pub(crate) fn new_tree() -> Arc<dyn Tree> {
    let (c, c_rx) = go::chan::bounded(BUFFER);
    let w = new_watcher(c);
    if let Some(rw) = w.clone().as_recursive() {
        return new_recursive_tree(rw, c_rx);
    }
    new_nonrecursive_tree(w, c_rx, go::chan::bounded(BUFFER))
}
