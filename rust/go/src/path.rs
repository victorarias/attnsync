//! Go's `path` package: slash-separated paths, byte for byte as Go computes
//! them. `go::filepath` builds on it for OS paths (also slash-separated on
//! the platforms the engine ships on).

use std::sync::LazyLock;

use crate::errors::{self, Error};

/// `path.ErrBadPattern` (also `filepath.ErrBadPattern`).
pub static ERR_BAD_PATTERN: LazyLock<Error> =
    LazyLock::new(|| errors::new("syntax error in pattern"));

/// Go's `path.Clean`.
pub fn clean(path: &str) -> String {
    clean_bytes(path.as_bytes())
}

pub(crate) fn clean_bytes(path: &[u8]) -> String {
    if path.is_empty() {
        return ".".to_string();
    }
    let rooted = path[0] == b'/';
    let n = path.len();
    let mut out: Vec<u8> = Vec::with_capacity(n);
    let (mut r, mut dotdot) = (0, 0);
    if rooted {
        out.push(b'/');
        (r, dotdot) = (1, 1);
    }
    while r < n {
        if path[r] == b'/' || (path[r] == b'.' && (r + 1 == n || path[r + 1] == b'/')) {
            // An empty or "." element.
            r += 1;
        } else if path[r] == b'.' && path[r + 1] == b'.' && (r + 2 == n || path[r + 2] == b'/') {
            r += 2;
            if out.len() > dotdot {
                // Back up to the slash before the last element, dropping both.
                let mut w = out.len() - 1;
                while w > dotdot && out[w] != b'/' {
                    w -= 1;
                }
                out.truncate(w);
            } else if !rooted {
                if !out.is_empty() {
                    out.push(b'/');
                }
                out.extend_from_slice(b"..");
                dotdot = out.len();
            }
        } else {
            if (rooted && out.len() != 1) || (!rooted && !out.is_empty()) {
                out.push(b'/');
            }
            while r < n && path[r] != b'/' {
                out.push(path[r]);
                r += 1;
            }
        }
    }
    if out.is_empty() {
        return ".".to_string();
    }
    String::from_utf8(out).expect("cleaning keeps UTF-8 intact")
}

/// Go's `path.Split`: everything up to and including the last slash, and the rest.
pub fn split(path: &str) -> (&str, &str) {
    let i = path.rfind('/').map_or(0, |i| i + 1);
    (&path[..i], &path[i..])
}

/// Go's `path.Join`: joins the non-empty elements with slashes and cleans the
/// result; empty if all elements are empty.
pub fn join<S: AsRef<str>>(elems: &[S]) -> String {
    let size: usize = elems.iter().map(|e| e.as_ref().len()).sum();
    if size == 0 {
        return String::new();
    }
    let mut buf = Vec::with_capacity(size + elems.len());
    for e in elems {
        let e = e.as_ref();
        if !buf.is_empty() || !e.is_empty() {
            if !buf.is_empty() {
                buf.push(b'/');
            }
            buf.extend_from_slice(e.as_bytes());
        }
    }
    clean_bytes(&buf)
}

/// Go's `path.Ext`: the suffix from the final dot in the last element.
pub fn ext(path: &str) -> &str {
    let b = path.as_bytes();
    for i in (0..b.len()).rev() {
        if b[i] == b'/' {
            break;
        }
        if b[i] == b'.' {
            return &path[i..];
        }
    }
    ""
}

/// Go's `path.Base`: the last element; "." for an empty path, "/" for slashes only.
pub fn base(path: &str) -> &str {
    if path.is_empty() {
        return ".";
    }
    let path = path.trim_end_matches('/');
    let path = match path.rfind('/') {
        Some(i) => &path[i + 1..],
        None => path,
    };
    if path.is_empty() {
        return "/";
    }
    path
}

/// Go's `path.IsAbs`.
pub fn is_abs(path: &str) -> bool {
    path.starts_with('/')
}

/// Go's `path.Dir`: all but the last element, cleaned.
pub fn dir(path: &str) -> String {
    clean(split(path).0)
}

/// Go's `path.Match`: shell pattern matching of the whole name; `*` and `?`
/// do not match `/`.
pub fn is_match(pattern: &str, name: &str) -> Result<bool, Error> {
    match_bytes(pattern.as_bytes(), name.as_bytes())
}

pub(crate) fn match_bytes(mut pattern: &[u8], mut name: &[u8]) -> Result<bool, Error> {
    'pattern: while !pattern.is_empty() {
        let (star, chunk, rest) = scan_chunk(pattern);
        pattern = rest;
        if star && chunk.is_empty() {
            // A trailing * matches the rest unless it has a /.
            return Ok(!name.contains(&b'/'));
        }
        // Look for a match at the current position.
        let (t, ok) = match_chunk(chunk, name)?;
        // The last chunk must exhaust the name.
        if ok && (t.is_empty() || !pattern.is_empty()) {
            name = t;
            continue;
        }
        if star {
            // Look for a match skipping i+1 bytes; * cannot skip /.
            let mut i = 0;
            while i < name.len() && name[i] != b'/' {
                let (t, ok) = match_chunk(chunk, &name[i + 1..])?;
                if ok {
                    if pattern.is_empty() && !t.is_empty() {
                        i += 1;
                        continue;
                    }
                    name = t;
                    continue 'pattern;
                }
                i += 1;
            }
        }
        // Before returning false, check that the rest of the pattern is valid.
        while !pattern.is_empty() {
            let (_, chunk, rest) = scan_chunk(pattern);
            pattern = rest;
            match_chunk(chunk, b"")?;
        }
        return Ok(false);
    }
    Ok(name.is_empty())
}

fn scan_chunk(mut pattern: &[u8]) -> (bool, &[u8], &[u8]) {
    let mut star = false;
    while pattern.first() == Some(&b'*') {
        pattern = &pattern[1..];
        star = true;
    }
    let mut inrange = false;
    let mut i = 0;
    while i < pattern.len() {
        match pattern[i] {
            b'\\' => {
                if i + 1 < pattern.len() {
                    i += 1;
                }
            }
            b'[' => inrange = true,
            b']' => inrange = false,
            b'*' if !inrange => break,
            _ => {}
        }
        i += 1;
    }
    (star, &pattern[..i], &pattern[i..])
}

/// Decodes one UTF-8 character as Go's `utf8.DecodeRune` does: invalid bytes
/// are U+FFFD of width 1, empty input is width 0.
pub(crate) fn decode_rune(b: &[u8]) -> (u32, usize) {
    let Some(&c) = b.first() else {
        return (0xFFFD, 0);
    };
    let n = match c {
        0x00..=0x7f => return (u32::from(c), 1),
        0xc2..=0xdf => 2,
        0xe0..=0xef => 3,
        0xf0..=0xf4 => 4,
        _ => return (0xFFFD, 1),
    };
    match b.get(..n).and_then(|p| std::str::from_utf8(p).ok()) {
        Some(s) => (s.chars().next().map_or(0xFFFD, u32::from), n),
        None => (0xFFFD, 1),
    }
}

fn match_chunk<'s>(mut chunk: &[u8], mut s: &'s [u8]) -> Result<(&'s [u8], bool), Error> {
    // After the match fails, keep scanning the chunk to check it is well formed.
    let mut failed = false;
    while !chunk.is_empty() {
        if !failed && s.is_empty() {
            failed = true;
        }
        match chunk[0] {
            b'[' => {
                let mut r = 0;
                if !failed {
                    let (c, n) = decode_rune(s);
                    r = c;
                    s = &s[n..];
                }
                chunk = &chunk[1..];
                let mut negated = false;
                if chunk.first() == Some(&b'^') {
                    negated = true;
                    chunk = &chunk[1..];
                }
                let mut matched = false;
                let mut nrange = 0;
                loop {
                    if chunk.first() == Some(&b']') && nrange > 0 {
                        chunk = &chunk[1..];
                        break;
                    }
                    let (lo, rest) = get_esc(chunk)?;
                    chunk = rest;
                    let mut hi = lo;
                    if chunk[0] == b'-' {
                        (hi, chunk) = get_esc(&chunk[1..])?;
                    }
                    if lo <= r && r <= hi {
                        matched = true;
                    }
                    nrange += 1;
                }
                if matched == negated {
                    failed = true;
                }
            }
            b'?' => {
                if !failed {
                    if s[0] == b'/' {
                        failed = true;
                    }
                    let (_, n) = decode_rune(s);
                    s = &s[n..];
                }
                chunk = &chunk[1..];
            }
            c => {
                let c = if c == b'\\' {
                    chunk = &chunk[1..];
                    match chunk.first() {
                        Some(&c) => c,
                        None => return Err(ERR_BAD_PATTERN.clone()),
                    }
                } else {
                    c
                };
                if !failed {
                    if c != s[0] {
                        failed = true;
                    }
                    s = &s[1..];
                }
                chunk = &chunk[1..];
            }
        }
    }
    if failed {
        return Ok((b"", false));
    }
    Ok((s, true))
}

fn get_esc(mut chunk: &[u8]) -> Result<(u32, &[u8]), Error> {
    if chunk.is_empty() || chunk[0] == b'-' || chunk[0] == b']' {
        return Err(ERR_BAD_PATTERN.clone());
    }
    if chunk[0] == b'\\' {
        chunk = &chunk[1..];
        if chunk.is_empty() {
            return Err(ERR_BAD_PATTERN.clone());
        }
    }
    let (r, n) = decode_rune(chunk);
    if r == 0xFFFD && n == 1 {
        return Err(ERR_BAD_PATTERN.clone());
    }
    let rest = &chunk[n..];
    if rest.is_empty() {
        return Err(ERR_BAD_PATTERN.clone());
    }
    Ok((r, rest))
}
