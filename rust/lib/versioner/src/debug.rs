// Conversion of lib/versioner/debug.go.

use std::sync::LazyLock;

/// Go's `l`. Nothing in the package logs through it, but creating it
/// registers the package's description.
#[allow(dead_code)]
pub(crate) static L: LazyLock<slogutil::Adapter> =
    LazyLock::new(|| slogutil::new_adapter("File versioning"));
