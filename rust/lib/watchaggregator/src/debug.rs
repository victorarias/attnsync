// Conversion of lib/watchaggregator/debug.go.

use std::sync::LazyLock;

pub(crate) static L: LazyLock<slogutil::Adapter> =
    LazyLock::new(|| slogutil::new_adapter("Filesystem event watcher"));
