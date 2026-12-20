// Conversion of lib/model/debug.go.

use std::sync::LazyLock;

/// Go's `l`.
#[allow(dead_code)]
pub(crate) static L: LazyLock<slogutil::Adapter> =
    LazyLock::new(|| slogutil::new_adapter("The root hub"));
