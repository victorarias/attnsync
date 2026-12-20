// Conversion of internal/slogutil/sloginit.go.

use std::collections::HashMap;
use std::sync::{Arc, LazyLock, Mutex, RwLock};

use go::slog::{DiscardHandler, Level, Logger};

use crate::formatting::{FormattingHandler, FormattingOptions, LineFormat};
use crate::leveler::{LevelTracker, LevelTrackerInner};
use crate::recorder::LineRecorder;

pub static GLOBAL_RECORDER: LazyLock<Arc<LineRecorder>> =
    LazyLock::new(|| Arc::new(LineRecorder::new(Level(-1000))));
pub static ERROR_RECORDER: LazyLock<Arc<LineRecorder>> =
    LazyLock::new(|| Arc::new(LineRecorder::new(Level::ERROR)));
pub static DEFAULT_LINE_FORMAT: LazyLock<LineFormat> = LazyLock::new(|| LineFormat {
    timestamp_format: go::time::DATE_TIME.to_string(),
    level_string: true,
    level_syslog: false,
});
pub(crate) static GLOBAL_LEVELS: LazyLock<LevelTracker> = LazyLock::new(|| LevelTracker {
    mut_: RwLock::new(LevelTrackerInner {
        levels: HashMap::new(),
        descrs: HashMap::new(),
        ..Default::default()
    }),
});
pub(crate) static GLOBAL_FORMATTER: LazyLock<Arc<FormattingOptions>> = LazyLock::new(|| {
    Arc::new(FormattingOptions {
        line_format: RwLock::new(DEFAULT_LINE_FORMAT.clone()),
        recs: vec![GLOBAL_RECORDER.clone(), ERROR_RECORDER.clone()],
        out: Mutex::new(Some(Box::new(std::io::sink()))),
        time_override: Default::default(),
    })
});
pub(crate) static SLOG_DEF: LazyLock<Logger> = LazyLock::new(|| {
    Logger::new(Arc::new(FormattingHandler {
        attrs: Vec::new(),
        groups: Vec::new(),
        opts: GLOBAL_FORMATTER.clone(),
    }))
});

/// Logger returns the supplied instance logger, or a silent logger for standalone helpers.
///
/// Go's `Logger(loggers ...*slog.Logger)`: `logger(None)` is `Logger()`,
/// `logger(Some(&l))` is `Logger(l)`, and a caller passing its own
/// variadic loggers on writes `logger(loggers.first())`.
pub fn logger(l: Option<&Logger>) -> Logger {
    if let Some(l) = l {
        return l.clone();
    }
    Logger::new(Arc::new(DiscardHandler))
}
