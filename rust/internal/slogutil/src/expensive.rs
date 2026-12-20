// Conversion of internal/slogutil/expensive.go.

use go::slog::{LogValuer, Value};

/// Expensive wraps a log value that is expensive to compute and should only
/// be called if the log line is actually emitted.
pub fn expensive(f: impl Fn() -> Value + Send + Sync + 'static) -> Expensive {
    Expensive { f: Box::new(f) }
}

pub struct Expensive {
    f: Box<dyn Fn() -> Value + Send + Sync>,
}

impl LogValuer for Expensive {
    fn log_value(&self) -> Value {
        (self.f)()
    }
}

impl From<Expensive> for Value {
    fn from(e: Expensive) -> Value {
        Value::log_valuer(e)
    }
}
