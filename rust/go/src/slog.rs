//! Go's `log/slog`: what `internal/slogutil` and the engine's log calls use.
//!
//! `slog.Info("msg", "k", v)` is `logger.info("msg", &[attr!("k", v)])`. Each
//! [Record] carries the caller's source location (`std::panic::Location`) in
//! place of Go's program counter.

use std::any::Any;
use std::fmt;
use std::panic::Location as SourceLocation;
use std::sync::Arc;
use std::time::Duration;

use crate::context::{self, Context};
use crate::errors::{self, Error};
use crate::strconv;
use crate::time::{self, Time};

/// Go's `slog.Level`.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Default)]
pub struct Level(pub i64);

impl Level {
    pub const DEBUG: Level = Level(-4);
    pub const INFO: Level = Level(0);
    pub const WARN: Level = Level(4);
    pub const ERROR: Level = Level(8);

    /// Go's `Level.UnmarshalText`: "DEBUG", "info+2", "WARN-1", case-insensitive.
    pub fn parse(s: &str) -> Result<Level, Error> {
        Level::parse_inner(s)
            .map_err(|e| crate::errorf!(e; "slog: level string {}: {}", strconv::quote(s), e))
    }

    fn parse_inner(s: &str) -> Result<Level, Error> {
        let (name, offset) = match s.find(['+', '-']) {
            Some(i) => (&s[..i], strconv::atoi(&s[i..])?),
            None => (s, 0),
        };
        let base = match name.to_ascii_uppercase().as_str() {
            "DEBUG" => Level::DEBUG,
            "INFO" => Level::INFO,
            "WARN" => Level::WARN,
            "ERROR" => Level::ERROR,
            _ => return Err(errors::new("unknown name")),
        };
        Ok(Level(base.0 + offset))
    }
}

/// Go's `Level.String()`: "DEBUG", "INFO+2", "ERROR-1".
impl fmt::Display for Level {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let s = |f: &mut fmt::Formatter<'_>, base: &str, val: i64| {
            if val == 0 {
                f.write_str(base)
            } else {
                write!(f, "{base}{val:+}")
            }
        };
        let l = self.0;
        if l < Level::INFO.0 {
            s(f, "DEBUG", l - Level::DEBUG.0)
        } else if l < Level::WARN.0 {
            s(f, "INFO", l - Level::INFO.0)
        } else if l < Level::ERROR.0 {
            s(f, "WARN", l - Level::WARN.0)
        } else {
            s(f, "ERROR", l - Level::ERROR.0)
        }
    }
}

/// Go's `slog.Kind`.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Kind {
    Any,
    Bool,
    Duration,
    Float64,
    Int64,
    String,
    Time,
    Uint64,
    Group,
    LogValuer,
}

/// A value `slog.Any` holds: anything printable.
pub trait AnyValue: fmt::Display + Send + Sync + Any {}
impl<T: fmt::Display + Send + Sync + Any> AnyValue for T {}

/// Go's `slog.LogValuer`: a value that computes what to log when logged.
pub trait LogValuer: Send + Sync {
    fn log_value(&self) -> Value;
}

struct Nil;

impl fmt::Display for Nil {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("<nil>")
    }
}

/// Go's `slog.Value`. The default is Go's zero Value, `slog.AnyValue(nil)`.
#[derive(Clone)]
pub enum Value {
    String(String),
    Int64(i64),
    Uint64(u64),
    Float64(f64),
    Bool(bool),
    Duration(Duration),
    Time(Time),
    Group(Vec<Attr>),
    Any(Arc<dyn AnyValue>),
    LogValuer(Arc<dyn LogValuer>),
}

impl Default for Value {
    fn default() -> Value {
        Value::Any(Arc::new(Nil))
    }
}

impl Value {
    /// Go's `slog.AnyValue(v)` for a value with no specific kind.
    pub fn any(v: impl AnyValue) -> Value {
        Value::Any(Arc::new(v))
    }

    /// Go's `slog.GroupValue(attrs...)`: drops attributes that are empty groups.
    pub fn group(attrs: Vec<Attr>) -> Value {
        Value::Group(
            attrs
                .into_iter()
                .filter(|a| !a.value.is_empty_group())
                .collect(),
        )
    }

    /// A value computed only when the record is handled.
    pub fn log_valuer(v: impl LogValuer + 'static) -> Value {
        Value::LogValuer(Arc::new(v))
    }

    /// Go's `v.Kind()`.
    pub fn kind(&self) -> Kind {
        match self {
            Value::String(_) => Kind::String,
            Value::Int64(_) => Kind::Int64,
            Value::Uint64(_) => Kind::Uint64,
            Value::Float64(_) => Kind::Float64,
            Value::Bool(_) => Kind::Bool,
            Value::Duration(_) => Kind::Duration,
            Value::Time(_) => Kind::Time,
            Value::Group(_) => Kind::Group,
            Value::Any(_) => Kind::Any,
            Value::LogValuer(_) => Kind::LogValuer,
        }
    }

    /// Go's `v.Group()`; empty for other kinds.
    pub fn as_group(&self) -> &[Attr] {
        match self {
            Value::Group(g) => g,
            _ => &[],
        }
    }

    /// The value behind `Any`, for a handler that formats some types itself.
    pub fn as_any(&self) -> Option<&dyn Any> {
        match self {
            Value::Any(v) => {
                let a: &dyn Any = &**v;
                Some(a)
            }
            _ => None,
        }
    }

    /// Go's `v.Resolve()`: calls `LogValue` until the value is not a
    /// [LogValuer], at most 100 times.
    pub fn resolve(&self) -> Value {
        let mut v = self.clone();
        for _ in 0..100 {
            match v {
                Value::LogValuer(lv) => v = lv.log_value(),
                other => return other,
            }
        }
        Value::any(errors::new("LogValue called too many times on Value"))
    }

    fn is_empty_group(&self) -> bool {
        matches!(self, Value::Group(g) if g.is_empty())
    }

    fn is_nil(&self) -> bool {
        matches!(self, Value::Any(v) if { let a: &dyn Any = &**v; a.is::<Nil>() })
    }
}

/// Go's `v.String()`.
impl fmt::Display for Value {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Value::String(s) => f.write_str(s),
            Value::Int64(i) => write!(f, "{i}"),
            Value::Uint64(u) => write!(f, "{u}"),
            Value::Float64(x) => f.write_str(&strconv::format_float_g(*x)),
            Value::Bool(b) => write!(f, "{b}"),
            Value::Duration(d) => f.write_str(&time::format_duration(*d)),
            Value::Time(t) => write!(f, "{t}"),
            Value::Group(g) => {
                f.write_str("[")?;
                for (i, a) in g.iter().enumerate() {
                    if i > 0 {
                        f.write_str(" ")?;
                    }
                    write!(f, "{a}")?;
                }
                f.write_str("]")
            }
            Value::Any(v) => write!(f, "{v}"),
            Value::LogValuer(_) => write!(f, "{}", self.resolve()),
        }
    }
}

impl fmt::Debug for Value {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:?}({})", self.kind(), self)
    }
}

impl From<String> for Value {
    fn from(v: String) -> Value {
        Value::String(v)
    }
}
impl From<&String> for Value {
    fn from(v: &String) -> Value {
        Value::String(v.clone())
    }
}
impl From<&str> for Value {
    fn from(v: &str) -> Value {
        Value::String(v.to_string())
    }
}
macro_rules! from_int {
    ($($t:ty),*) => {$(
        impl From<$t> for Value {
            fn from(v: $t) -> Value { Value::Int64(v as i64) }
        }
    )*};
}
from_int!(i8, i16, i32, i64, isize, u8, u16, u32, usize);
impl From<u64> for Value {
    fn from(v: u64) -> Value {
        Value::Uint64(v)
    }
}
impl From<f64> for Value {
    fn from(v: f64) -> Value {
        Value::Float64(v)
    }
}
impl From<f32> for Value {
    fn from(v: f32) -> Value {
        Value::Float64(f64::from(v))
    }
}
impl From<bool> for Value {
    fn from(v: bool) -> Value {
        Value::Bool(v)
    }
}
impl From<Duration> for Value {
    fn from(v: Duration) -> Value {
        Value::Duration(v)
    }
}
impl From<Time> for Value {
    fn from(v: Time) -> Value {
        Value::Time(v)
    }
}
impl From<Level> for Value {
    fn from(v: Level) -> Value {
        Value::any(v)
    }
}
impl From<Error> for Value {
    fn from(v: Error) -> Value {
        Value::any(v)
    }
}
impl From<&Error> for Value {
    fn from(v: &Error) -> Value {
        Value::any(v.clone())
    }
}
/// A nil error logs as `<nil>`, as in Go.
impl From<Option<Error>> for Value {
    fn from(v: Option<Error>) -> Value {
        v.map(Value::from).unwrap_or_default()
    }
}
impl From<Vec<Attr>> for Value {
    fn from(v: Vec<Attr>) -> Value {
        Value::group(v)
    }
}

/// Go's `slog.Attr`.
#[derive(Clone, Debug, Default)]
pub struct Attr {
    pub key: String,
    pub value: Value,
}

impl Attr {
    pub fn new(key: impl Into<String>, value: impl Into<Value>) -> Attr {
        Attr {
            key: key.into(),
            value: value.into(),
        }
    }

    /// Go's `slog.Attr{}`, which handlers skip.
    pub fn empty() -> Attr {
        Attr::default()
    }

    /// Go's `a.isEmpty()`: no key and a nil value.
    pub fn is_empty(&self) -> bool {
        self.key.is_empty() && self.value.is_nil()
    }
}

/// Go's `a.String()`: `key=value`.
impl fmt::Display for Attr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}={}", self.key, self.value)
    }
}

/// Go's `slog.Group(key, attrs...)`.
pub fn group(key: impl Into<String>, attrs: Vec<Attr>) -> Attr {
    Attr {
        key: key.into(),
        value: Value::group(attrs),
    }
}

/// Go's `slog.Record`.
#[derive(Clone, Debug)]
pub struct Record {
    pub time: Time,
    pub message: String,
    pub level: Level,
    /// Where the log call is, in place of Go's `PC`.
    pub source: Option<&'static SourceLocation<'static>>,
    attrs: Vec<Attr>,
}

impl Record {
    /// Go's `slog.NewRecord(t, level, msg, pc)`.
    pub fn new(
        time: Time,
        level: Level,
        message: impl Into<String>,
        source: Option<&'static SourceLocation<'static>>,
    ) -> Record {
        Record {
            time,
            message: message.into(),
            level,
            source,
            attrs: Vec::new(),
        }
    }

    /// Go's `r.NumAttrs()`.
    pub fn num_attrs(&self) -> usize {
        self.attrs.len()
    }

    /// Go's `r.Attrs(f)`: calls `f` on each attribute until it returns false.
    pub fn attrs(&self, mut f: impl FnMut(&Attr) -> bool) {
        for a in &self.attrs {
            if !f(a) {
                return;
            }
        }
    }

    /// Go's `r.AddAttrs(attrs...)`: drops attributes that are empty groups.
    pub fn add_attrs(&mut self, attrs: &[Attr]) {
        self.attrs
            .extend(attrs.iter().filter(|a| !a.value.is_empty_group()).cloned());
    }
}

/// Go's `slog.Handler`.
pub trait Handler: Send + Sync {
    fn enabled(&self, ctx: &Context, level: Level) -> bool;
    fn handle(&self, ctx: &Context, record: Record) -> Result<(), Error>;
    fn with_attrs(&self, attrs: Vec<Attr>) -> Arc<dyn Handler>;
    fn with_group(&self, name: &str) -> Arc<dyn Handler>;
}

/// Go's `slog.DiscardHandler`.
pub struct DiscardHandler;

impl Handler for DiscardHandler {
    fn enabled(&self, _: &Context, _: Level) -> bool {
        false
    }
    fn handle(&self, _: &Context, _: Record) -> Result<(), Error> {
        Ok(())
    }
    fn with_attrs(&self, _: Vec<Attr>) -> Arc<dyn Handler> {
        Arc::new(DiscardHandler)
    }
    fn with_group(&self, _: &str) -> Arc<dyn Handler> {
        Arc::new(DiscardHandler)
    }
}

/// Go's `*slog.Logger`. Clones share the handler.
#[derive(Clone)]
pub struct Logger {
    handler: Arc<dyn Handler>,
}

impl fmt::Debug for Logger {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("slog.Logger")
    }
}

impl Logger {
    /// Go's `slog.New(h)`.
    pub fn new(handler: Arc<dyn Handler>) -> Logger {
        Logger { handler }
    }

    /// Go's `l.Handler()`.
    pub fn handler(&self) -> &Arc<dyn Handler> {
        &self.handler
    }

    /// Go's `l.With(attrs...)`.
    pub fn with(&self, attrs: &[Attr]) -> Logger {
        if attrs.is_empty() {
            return self.clone();
        }
        Logger {
            handler: self.handler.with_attrs(attrs.to_vec()),
        }
    }

    /// Go's `l.WithGroup(name)`.
    pub fn with_group(&self, name: &str) -> Logger {
        if name.is_empty() {
            return self.clone();
        }
        Logger {
            handler: self.handler.with_group(name),
        }
    }

    /// Go's `l.Enabled(ctx, level)`.
    pub fn enabled(&self, ctx: &Context, level: Level) -> bool {
        self.handler.enabled(ctx, level)
    }

    /// Go's `l.Log(ctx, level, msg, attrs...)`.
    #[track_caller]
    pub fn log(&self, ctx: &Context, level: Level, msg: &str, attrs: &[Attr]) {
        self.log_at(ctx, level, msg, attrs, SourceLocation::caller());
    }

    fn log_at(
        &self,
        ctx: &Context,
        level: Level,
        msg: &str,
        attrs: &[Attr],
        source: &'static SourceLocation<'static>,
    ) {
        if !self.enabled(ctx, level) {
            return;
        }
        let mut r = Record::new(time::now(), level, msg, Some(source));
        r.add_attrs(attrs);
        let _ = self.handler.handle(ctx, r);
    }

    #[track_caller]
    pub fn debug(&self, msg: &str, attrs: &[Attr]) {
        self.log_at(
            &context::background(),
            Level::DEBUG,
            msg,
            attrs,
            SourceLocation::caller(),
        );
    }

    #[track_caller]
    pub fn info(&self, msg: &str, attrs: &[Attr]) {
        self.log_at(
            &context::background(),
            Level::INFO,
            msg,
            attrs,
            SourceLocation::caller(),
        );
    }

    #[track_caller]
    pub fn warn(&self, msg: &str, attrs: &[Attr]) {
        self.log_at(
            &context::background(),
            Level::WARN,
            msg,
            attrs,
            SourceLocation::caller(),
        );
    }

    #[track_caller]
    pub fn error(&self, msg: &str, attrs: &[Attr]) {
        self.log_at(
            &context::background(),
            Level::ERROR,
            msg,
            attrs,
            SourceLocation::caller(),
        );
    }

    #[track_caller]
    pub fn debug_context(&self, ctx: &Context, msg: &str, attrs: &[Attr]) {
        self.log_at(ctx, Level::DEBUG, msg, attrs, SourceLocation::caller());
    }

    #[track_caller]
    pub fn info_context(&self, ctx: &Context, msg: &str, attrs: &[Attr]) {
        self.log_at(ctx, Level::INFO, msg, attrs, SourceLocation::caller());
    }

    #[track_caller]
    pub fn warn_context(&self, ctx: &Context, msg: &str, attrs: &[Attr]) {
        self.log_at(ctx, Level::WARN, msg, attrs, SourceLocation::caller());
    }

    #[track_caller]
    pub fn error_context(&self, ctx: &Context, msg: &str, attrs: &[Attr]) {
        self.log_at(ctx, Level::ERROR, msg, attrs, SourceLocation::caller());
    }
}
