// Conversion of internal/slogutil/slogvalues.go.

use std::collections::HashMap;

use go::errors::Error;
use go::slog::{Attr, Value};

pub fn address(v: impl Into<Value>) -> Attr {
    Attr::new("address", v)
}

/// What Go's `Error(err any)` is given: an error, or a nil one.
pub trait ErrorArg {
    fn into_error(self) -> Option<Error>;
}

impl ErrorArg for Error {
    fn into_error(self) -> Option<Error> {
        Some(self)
    }
}
impl ErrorArg for &Error {
    fn into_error(self) -> Option<Error> {
        Some(self.clone())
    }
}
impl ErrorArg for Option<Error> {
    fn into_error(self) -> Option<Error> {
        self
    }
}
impl ErrorArg for Option<&Error> {
    fn into_error(self) -> Option<Error> {
        self.cloned()
    }
}
impl ErrorArg for &Option<Error> {
    fn into_error(self) -> Option<Error> {
        self.clone()
    }
}

pub fn error(err: impl ErrorArg) -> Attr {
    match err.into_error() {
        None => Attr::empty(),
        Some(err) => Attr::new("error", err),
    }
}

pub fn file_path(path: &str) -> Attr {
    Attr::new("path", path)
}

pub fn uri(v: impl Into<Value>) -> Attr {
    Attr::new("uri", v)
}

pub fn map<T: Clone + Into<Value>>(m: &HashMap<String, T>) -> Vec<Attr> {
    let mut keys: Vec<&String> = m.keys().collect();
    keys.sort();
    let mut attrs = Vec::new();
    for key in keys {
        attrs.push(Attr::new(key.clone(), m[key].clone()));
    }
    attrs
}
