// Conversion of lib/config/debug.go.

use std::fmt;
use std::sync::{Arc, LazyLock};

use go::slog::Logger;

/// Go's `l`. Nothing in the package logs through it, but creating it
/// registers the package's description.
#[allow(dead_code)]
pub(crate) static L: LazyLock<slogutil::Adapter> =
    LazyLock::new(|| slogutil::new_adapter("Configuration loading and saving"));

/// Go's unexported `sl *slog.Logger` field of [crate::Configuration],
/// [crate::FolderConfiguration] and [crate::DeviceConfiguration], set by
/// `Configuration::set_logger`. It is public only so that other crates can
/// write struct literals with `..Default::default()`.
///
/// Go's `reflect.DeepEqual` compares the pointers: two values are equal
/// when both are unset or share a handler. Serialization skips it.
#[derive(Clone, Default)]
pub struct InstanceLogger(pub Option<Logger>);

impl PartialEq for InstanceLogger {
    fn eq(&self, other: &InstanceLogger) -> bool {
        match (&self.0, &other.0) {
            (None, None) => true,
            (Some(a), Some(b)) => {
                std::ptr::addr_eq(Arc::as_ptr(a.handler()), Arc::as_ptr(b.handler()))
            }
            _ => false,
        }
    }
}

impl fmt::Debug for InstanceLogger {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.0 {
            Some(_) => f.write_str("slog.Logger"),
            None => f.write_str("<nil>"),
        }
    }
}
