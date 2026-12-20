// Conversion of lib/events/debug.go.

use std::sync::LazyLock;

/// Go's `dl`. Nothing in the package logs through it, but creating it
/// registers the package's description.
#[allow(dead_code)]
pub(crate) static DL: LazyLock<slogutil::Adapter> =
    LazyLock::new(|| slogutil::new_adapter("Event generation and logging"));
