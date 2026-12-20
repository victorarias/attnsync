// Conversion of lib/fs/logger.go.

use std::any::Any;
use std::fmt;
use std::sync::Arc;

use go::slog;

use crate::filesystem::Filesystem;

#[derive(Clone, Debug)]
pub struct OptionLogger {
    pub logger: slog::Logger,
}

impl crate::Option for OptionLogger {
    fn apply(&self, f: Arc<dyn Filesystem>) -> Arc<dyn Filesystem> {
        f
    }
}

impl fmt::Display for OptionLogger {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("logger")
    }
}

/// Go's `Logger(f)`: the logger of the filesystem's OptionLogger, or a
/// silent logger.
pub fn logger(f: &dyn Filesystem) -> slog::Logger {
    for option in f.options() {
        let any: &dyn Any = &*option;
        if let Some(o) = any.downcast_ref::<OptionLogger>() {
            return slogutil::logger(Some(&o.logger));
        }
    }
    slogutil::logger(None)
}
