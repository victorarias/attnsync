// Conversion of internal/slogutil/recorder.go.

use std::sync::{Arc, Mutex};

use go::slog::Level;
use go::time::Time;

use crate::line::Line;

const MAX_LOG_LINES: usize = 1000;

pub trait Recorder: Send + Sync {
    fn since(&self, t: Time) -> Vec<Line>;
    fn clear(&self);
}

pub fn new_recorder(level: Level) -> Arc<dyn Recorder> {
    Arc::new(LineRecorder::new(level))
}

/// Go's unexported `lineRecorder`, public here because the exported
/// `GlobalRecorder` and `ErrorRecorder` have its type.
pub struct LineRecorder {
    level: Level,
    lines: Mutex<Vec<Line>>,
}

impl LineRecorder {
    pub(crate) fn new(level: Level) -> LineRecorder {
        LineRecorder {
            level,
            lines: Mutex::new(Vec::new()),
        }
    }

    pub(crate) fn record(&self, line: Line) {
        if line.level < self.level {
            return;
        }
        let mut lines = self.lines.lock().unwrap();
        lines.push(line);
        if lines.len() > MAX_LOG_LINES {
            let excess = lines.len() - MAX_LOG_LINES;
            lines.drain(..excess);
        }
    }
}

impl Recorder for LineRecorder {
    fn clear(&self) {
        self.lines.lock().unwrap().clear();
    }

    fn since(&self, t: Time) -> Vec<Line> {
        let lines = self.lines.lock().unwrap();
        for i in 0..lines.len() {
            if lines[i].when.after(&t) {
                return lines[i..].to_vec();
            }
        }
        Vec::new()
    }
}
