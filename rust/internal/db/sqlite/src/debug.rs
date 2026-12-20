// Conversion of internal/db/sqlite/debug.go.

use std::sync::Once;

static INIT: Once = Once::new();

/// Go's `init()`, which registers the package's log description; run by
/// `open` and `open_for_migration` as Rust has no package initializers.
pub(crate) fn init() {
    INIT.call_once(|| slogutil::register_package("SQLite database"));
}
