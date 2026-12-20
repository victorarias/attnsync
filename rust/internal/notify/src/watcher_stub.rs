// Copyright (c) 2014-2018 The Notify Authors. All rights reserved.
// Use of this source code is governed by the MIT license that can be
// found in the LICENSE file.

// Only watcher_notimplemented.go (not converted: neither linux nor macOS)
// constructs it; Go compiles this file on every platform.

use go::errors::Error;

use crate::event::Event;
use crate::watcher::Watcher;

#[allow(dead_code)]
pub(crate) struct WatcherStub(pub(crate) Error);

// Following methods implement notify.watcher interface.
impl Watcher for WatcherStub {
    fn watch(&self, _: &str, _: Event) -> Result<(), Error> {
        Err(self.0.clone())
    }
    fn rewatch(&self, _: &str, _: Event, _: Event) -> Result<(), Error> {
        Err(self.0.clone())
    }
    fn unwatch(&self, _: &str) -> Result<(), Error> {
        Err(self.0.clone())
    }
    fn close(&self) -> Result<(), Error> {
        Err(self.0.clone())
    }
}
