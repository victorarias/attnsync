// Copyright (c) 2014-2015 The Notify Authors. All rights reserved.
// Use of this source code is governed by the MIT license that can be
// found in the LICENSE file.

use std::ffi::OsStr;
use std::os::unix::ffi::{OsStrExt, OsStringExt};
use std::sync::LazyLock;

use go::errors::{self, Error, PathError};
use go::filepath;

use crate::event::{ALL, Event};

/// Go's `all` (named `ALL_` beside the exported `All`).
pub(crate) const ALL_: Event = Event(!0);

static ERR_DEPTH: LazyLock<Error> =
    LazyLock::new(|| errors::new("exceeded allowed iteration count (circular symlink?)"));

/// must panics if err is non-nil.
pub(crate) fn must(err: Result<(), Error>) {
    if let Err(err) = err {
        panic!("{err}");
    }
}

/// nonil gives first non-nil error from the given arguments.
pub(crate) fn nonil(err: &[Option<Error>]) -> Option<Error> {
    err.iter().flatten().next().cloned()
}

/// The error Go's `os` functions return: `&os.PathError{Op: op, Path: path, Err: errno}`.
pub(crate) fn path_error(op: &str, path: &str, err: std::io::Error) -> Error {
    Error::from_value(PathError {
        op: op.to_string(),
        path: path.to_string(),
        err: Error::from(err),
    })
}

pub(crate) fn cleanpath(path: &str) -> Result<(String, bool), Error> {
    let mut isrec = false;
    let mut path = path;
    if let Some(p) = path.strip_suffix("...") {
        isrec = true;
        path = p;
    }
    let path = filepath::abs(path)?;
    let path = canonical(&path)?;
    Ok((path, isrec))
}

/// canonical resolves any symlink in the given path and returns it in a clean form.
/// It expects the path to be absolute. It fails to resolve circular symlinks by
/// maintaining a simple iteration limit.
///
/// The path is spliced as bytes, as Go does; a result that is not UTF-8 is an
/// error.
fn canonical(p: &str) -> Result<String, Error> {
    let mut p = filepath::abs(p)?.into_bytes();
    let (mut i, mut depth) = (1usize, 1);
    while i < p.len() {
        if depth > 128 {
            return Err(Error::from_value(PathError {
                op: "canonical".to_string(),
                path: String::from_utf8_lossy(&p).into_owned(),
                err: ERR_DEPTH.clone(),
            }));
        }
        let j = i;
        i = match p[i..].iter().position(|&b| b == b'/') {
            None => p.len(),
            Some(k) => i + k,
        };
        let name = OsStr::from_bytes(&p[..i]);
        let fi = std::fs::symlink_metadata(name)
            .map_err(|e| path_error("lstat", &name.to_string_lossy(), e))?;
        if fi.file_type().is_symlink() {
            let s = std::fs::read_link(name)
                .map_err(|e| path_error("readlink", &name.to_string_lossy(), e))?
                .into_os_string()
                .into_vec();
            p = if s.first() == Some(&b'/') {
                [b"/".as_slice(), &s, &p[i..]].concat()
            } else {
                [&p[..j], &s, &p[i..]].concat()
            };
            i = 1; // no guarantee s is canonical, start all over
        }
        i += 1;
        depth += 1;
    }
    let p = String::from_utf8(p).map_err(|e| {
        Error::from_value(PathError {
            op: "canonical".to_string(),
            path: String::from_utf8_lossy(e.as_bytes()).into_owned(),
            err: errors::ERR_INVALID.clone(),
        })
    })?;
    Ok(filepath::clean(&p))
}

pub(crate) fn joinevents(events: &[Event]) -> Event {
    let mut e = Event(0);
    if events.is_empty() {
        e = ALL;
    } else {
        for &event in events {
            e |= event;
        }
    }
    e
}

pub(crate) fn split(s: &str) -> (&str, &str) {
    if let Some(i) = last_index_sep(s) {
        return (&s[..i], &s[i + 1..]);
    }
    ("", s)
}

pub(crate) fn base(s: &str) -> &str {
    if let Some(i) = last_index_sep(s) {
        return &s[i + 1..];
    }
    s
}

/// indexrel returns the index of the first char of name that is
/// below/relative to root. It returns -1 (None) if name is not a child of root.
pub(crate) fn indexrel(root: &str, name: &str) -> Option<usize> {
    let (n, m) = (root.len(), name.len());
    if m > n && &name.as_bytes()[..n] == root.as_bytes() && name.as_bytes()[n] == b'/' {
        return Some(n + 1);
    }
    None
}

pub(crate) fn index_sep(s: &str) -> Option<usize> {
    s.bytes().position(|b| b == b'/')
}

pub(crate) fn last_index_sep(s: &str) -> Option<usize> {
    s.bytes().rposition(|b| b == b'/')
}
