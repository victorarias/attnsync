// Conversion of internal/slogutil/formatting.go.

use std::io::Write;
use std::sync::{Arc, Mutex, RwLock};

use go::context::Context;
use go::errors::Error;
use go::slog::{self, Attr, Handler, Kind, Level, Record};
use go::time::Time;

use crate::line::Line;
use crate::recorder::LineRecorder;
use crate::sloginit::{GLOBAL_FORMATTER, GLOBAL_LEVELS};

#[derive(Clone, Debug, Default, PartialEq)]
pub struct LineFormat {
    pub timestamp_format: String,
    pub level_string: bool,
    pub level_syslog: bool,
}

pub(crate) struct FormattingOptions {
    pub(crate) line_format: RwLock<LineFormat>,

    pub(crate) out: Mutex<Option<Box<dyn Write + Send>>>,
    pub(crate) recs: Vec<Arc<LineRecorder>>,
    pub(crate) time_override: Time,
}

pub(crate) struct FormattingHandler {
    pub(crate) attrs: Vec<Attr>,
    pub(crate) groups: Vec<String>,
    pub(crate) opts: Arc<FormattingOptions>,
}

pub fn set_line_format(f: LineFormat) {
    *GLOBAL_FORMATTER.line_format.write().unwrap() = f;
}

impl Handler for FormattingHandler {
    fn enabled(&self, _: &Context, _: Level) -> bool {
        true
    }

    fn handle(&self, _: &Context, rec: Record) -> Result<(), Error> {
        let mut log_attrs = Vec::new();
        if let Some(src) = rec.source {
            let pkg_name = file_to_pkg(src.file());
            let lvl = GLOBAL_LEVELS.get(&pkg_name);
            if lvl > rec.level {
                // Logging not enabled at the record's level
                return Ok(());
            }
            log_attrs.push(Attr::new("pkg", pkg_name));
            if lvl <= Level::DEBUG {
                // We are debugging, add additional source line data
                log_attrs.push(slog::group(
                    "src",
                    vec![
                        Attr::new("file", go::path::base(src.file())),
                        Attr::new("line", src.line()),
                    ],
                ));
            }
        }

        let mut prefix = String::new();
        if !self.groups.is_empty() {
            prefix = self.groups.join(".") + ".";
        }

        // Build the message string.
        let mut sb = String::new();
        sb.push_str(&rec.message);

        // Collect all the attributes, adding the handler prefix.
        let mut attrs = Vec::with_capacity(rec.num_attrs() + self.attrs.len() + 1);
        rec.attrs(|attr| {
            let mut attr = attr.clone();
            attr.key = prefix.clone() + &attr.key;
            attrs.push(attr);
            true
        });
        attrs.extend(self.attrs.iter().cloned());
        attrs.push(slog::group("log", log_attrs));

        // Expand and format attributes
        let mut attr_count = 0;
        for attr in &attrs {
            for attr in expand_attrs("", attr.clone()) {
                append_attr(&mut sb, "", &attr, &mut attr_count);
            }
        }
        if attr_count > 0 {
            sb.push(')');
        }

        let line = Line {
            when: if self.opts.time_override.is_zero() {
                rec.time
            } else {
                self.opts.time_override
            },
            message: sb,
            level: rec.level,
        };

        // If there is a recorder, record the line.
        for rec in &self.opts.recs {
            rec.record(line.clone());
        }

        // If there's an output, print the line.
        let mut out = self.opts.out.lock().unwrap();
        if let Some(out) = out.as_mut() {
            let format = self.opts.line_format.read().unwrap().clone();
            let _ = line.write_to(out, &format);
        }
        Ok(())
    }

    fn with_attrs(&self, mut attrs: Vec<Attr>) -> Arc<dyn Handler> {
        if !self.groups.is_empty() {
            let prefix = self.groups.join(".") + ".";
            for attr in &mut attrs {
                attr.key = prefix.clone() + &attr.key;
            }
        }
        let mut all = self.attrs.clone();
        all.extend(attrs);
        Arc::new(FormattingHandler {
            attrs: all,
            groups: self.groups.clone(),
            opts: self.opts.clone(),
        })
    }

    fn with_group(&self, name: &str) -> Arc<dyn Handler> {
        // Go returns the handler itself for an empty name.
        let mut groups = Vec::with_capacity(self.groups.len() + 1);
        if !name.is_empty() {
            groups.push(name.to_string());
        }
        groups.extend(self.groups.iter().cloned());
        Arc::new(FormattingHandler {
            attrs: self.attrs.clone(),
            groups,
            opts: self.opts.clone(),
        })
    }
}

fn expand_attrs(prefix: &str, mut a: Attr) -> Vec<Attr> {
    if !prefix.is_empty() {
        a.key = format!("{prefix}.{}", a.key);
    }
    let val = a.value.resolve();
    if val.kind() != Kind::Group {
        return vec![a];
    }
    let mut attrs = Vec::new();
    for attr in val.as_group() {
        attrs.extend(expand_attrs(&a.key, attr.clone()));
    }
    attrs
}

fn append_attr(sb: &mut String, prefix: &str, a: &Attr, attr_count: &mut usize) {
    const CONFUSABLES: &str = " \"()[]{},";
    if a.key.is_empty() {
        return;
    }
    sb.push(' ');
    if *attr_count == 0 {
        sb.push('(');
    }
    sb.push_str(prefix);
    sb.push_str(&a.key);
    sb.push('=');
    let mut v = a.value.resolve().to_string();
    if v.is_empty() || go::strings::contains_any(&v, CONFUSABLES) {
        v = go::strconv::quote(&v);
    }
    sb.push_str(&v);
    *attr_count += 1;
}

/// Go's `funcNameToPkg` takes the package from the caller's function name;
/// a Rust record has only the caller's source file, so the package is the
/// crate directory that holds the file, after its last `lib/` or
/// `internal/` (`lib/model/src/folder.rs` is `model`,
/// `internal/db/sqlite/src/db.rs` is `db/sqlite`), and there is no type
/// name. See NOTES.md.
pub(crate) fn file_to_pkg(file: &str) -> String {
    let file = format!("/{}", go::strings::to_lower(file));
    // The crate directory: the path before its src/ (or tests/) directory.
    let dir = match file.find("/src/").or_else(|| file.find("/tests/")) {
        Some(i) => file[..i].to_string(),
        None => go::path::dir(&file),
    };
    let after = |marker: &str| dir.rfind(marker).map(|i| i + marker.len());
    let start = after("/lib/").max(after("/internal/")).unwrap_or(1);
    dir[start..].to_string()
}
