// Conversion of internal/slogutil/line.go.

use std::io::Write;

use go::errors::Error;
use go::slog::Level;
use go::time::Time;

/// A Line is our internal representation of a formatted log line. This is
/// what we present in the API and what we buffer internally.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Line {
    pub when: Time,
    pub message: String,
    pub level: Level,
}

impl Line {
    pub fn write_to(&self, w: &mut dyn Write, f: &crate::LineFormat) -> Result<i64, Error> {
        let mut buf = String::new();
        if f.level_syslog {
            buf.push_str(&format!("<{}>", self.syslog_priority()));
        }
        if !f.timestamp_format.is_empty() {
            buf.push_str(&self.when.format(&f.timestamp_format));
            buf.push(' ');
        }
        if f.level_string {
            buf.push_str(&self.level_str());
            buf.push(' ');
        }
        buf.push_str(&self.message);
        buf.push('\n');
        w.write_all(buf.as_bytes())?;
        Ok(buf.len() as i64)
    }

    fn level_str(&self) -> String {
        let str = |base: &str, val: i64| {
            if val == 0 {
                return base.to_string();
            }
            format!("{base}{val:+}")
        };

        let l = self.level;
        if l < Level::INFO {
            str("DBG", l.0 - Level::DEBUG.0)
        } else if l < Level::WARN {
            str("INF", l.0 - Level::INFO.0)
        } else if l < Level::ERROR {
            str("WRN", l.0 - Level::WARN.0)
        } else {
            str("ERR", l.0 - Level::ERROR.0)
        }
    }

    fn syslog_priority(&self) -> i64 {
        let l = self.level;
        if l < Level::INFO {
            7
        } else if l < Level::WARN {
            6
        } else if l < Level::ERROR {
            4
        } else {
            3
        }
    }

    /// Go's `MarshalJSON`: keys in Go's sorted map order, and Go's HTML-safe
    /// escaping of `<`, `>`, `&`, U+2028 and U+2029.
    pub fn marshal_json(&self) -> Result<String, Error> {
        // Custom marshal to get short level strings instead of default JSON serialisation
        let m = serde_json::json!({
            "when": self.when,
            "message": self.message,
            "level": self.level_str(),
        });
        let s = serde_json::to_string(&m).map_err(|e| go::errors::new(e.to_string()))?;
        let mut out = String::with_capacity(s.len());
        for c in s.chars() {
            match c {
                '<' | '>' | '&' | '\u{2028}' | '\u{2029}' => {
                    out.push_str(&format!("\\u{:04x}", c as u32))
                }
                c => out.push(c),
            }
        }
        Ok(out)
    }
}
