// Copyright (c) 2014-2015 The Notify Authors. All rights reserved.
// Use of this source code is governed by the MIT license that can be
// found in the LICENSE file.

use crate::event::{Event, EventInfo, OMIT};

/// eventmask uses ei to create a new event which contains internal flags used by
/// notify package logic.
pub(crate) fn eventmask(ei: &dyn EventInfo, extra: Event) -> Event {
    ei.event() | extra
}

/// matches reports a match only when:
///
///   - for user events, when event is present in the given set
///   - for internal events, when additionally both event and set have omit bit set
///
/// Internal events must not be sent to user channels and vice versa.
pub(crate) fn matches(set: Event, event: Event) -> bool {
    ((set & OMIT) ^ (event & OMIT)) == Event(0) && set & event == event
}
