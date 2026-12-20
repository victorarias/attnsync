//! Go's `path/filepath` for unix (linux and macOS): separator `/`, no volume
//! names. Pure functions give Go's exact results; `abs`, `eval_symlinks` and
//! `glob` touch the file system as Go's do.

use std::sync::LazyLock;

use crate::errors::{self, Errno, Error, PathError, SyscallError};
use crate::path;

/// `filepath.Separator`.
pub const SEPARATOR: char = '/';
/// `filepath.ListSeparator`.
pub const LIST_SEPARATOR: char = ':';

pub use crate::path::ERR_BAD_PATTERN;

/// `filepath.SkipDir` (`fs.SkipDir`).
pub static SKIP_DIR: LazyLock<Error> = LazyLock::new(|| errors::new("skip this directory"));
/// `filepath.SkipAll` (`fs.SkipAll`).
pub static SKIP_ALL: LazyLock<Error> =
    LazyLock::new(|| errors::new("skip everything and stop the walk"));

/// Go's `os.IsPathSeparator`.
pub fn is_path_separator(c: u8) -> bool {
    c == b'/'
}

/// Go's `filepath.Clean`.
pub fn clean(p: &str) -> String {
    path::clean(p)
}

/// Go's `filepath.Join`.
pub fn join<S: AsRef<str>>(elems: &[S]) -> String {
    path::join(elems)
}

/// Go's `filepath.Split`.
pub fn split(p: &str) -> (&str, &str) {
    path::split(p)
}

/// Go's `filepath.Base`.
pub fn base(p: &str) -> &str {
    path::base(p)
}

/// Go's `filepath.Dir`.
pub fn dir(p: &str) -> String {
    path::dir(p)
}

/// Go's `filepath.Ext`.
pub fn ext(p: &str) -> &str {
    path::ext(p)
}

/// Go's `filepath.IsAbs`.
pub fn is_abs(p: &str) -> bool {
    path::is_abs(p)
}

/// Go's `filepath.ToSlash`: the identity on unix.
pub fn to_slash(p: &str) -> &str {
    p
}

/// Go's `filepath.FromSlash`: the identity on unix.
pub fn from_slash(p: &str) -> &str {
    p
}

/// Go's `filepath.VolumeName`: always empty on unix.
pub fn volume_name(_p: &str) -> &str {
    ""
}

/// Go's `filepath.SplitList`.
pub fn split_list(p: &str) -> Vec<&str> {
    if p.is_empty() {
        return Vec::new();
    }
    p.split(LIST_SEPARATOR).collect()
}

/// Go's `filepath.Match`.
pub fn is_match(pattern: &str, name: &str) -> Result<bool, Error> {
    path::is_match(pattern, name)
}

/// Go's `filepath.IsLocal` (unix rules): relative, non-empty, and not
/// escaping its directory through `..`.
pub fn is_local(p: &str) -> bool {
    if is_abs(p) || p.is_empty() {
        return false;
    }
    let has_dots = p.split('/').any(|part| part == "." || part == "..");
    let cleaned;
    let p = if has_dots {
        cleaned = clean(p);
        cleaned.as_str()
    } else {
        p
    };
    !(p == ".." || p.starts_with("../"))
}

/// Go's `filepath.Rel`.
pub fn rel(basepath: &str, targpath: &str) -> Result<String, Error> {
    let base_c = clean(basepath);
    let targ = clean(targpath);
    if targ == base_c {
        return Ok(".".to_string());
    }
    let base: &str = if base_c == "." { "" } else { &base_c };
    let cant = || errors::new(format!("Rel: can't make {targpath} relative to {basepath}"));
    let base_slashed = base.starts_with('/');
    let targ_slashed = targ.starts_with('/');
    if base_slashed != targ_slashed {
        return Err(cant());
    }
    // Position base[b0..bi] and targ[t0..ti] at the first differing elements.
    let (bb, tb) = (base.as_bytes(), targ.as_bytes());
    let (bl, tl) = (bb.len(), tb.len());
    let (mut b0, mut bi, mut t0, mut ti) = (0, 0, 0, 0);
    loop {
        while bi < bl && bb[bi] != b'/' {
            bi += 1;
        }
        while ti < tl && tb[ti] != b'/' {
            ti += 1;
        }
        if targ[t0..ti] != base[b0..bi] {
            break;
        }
        if bi < bl {
            bi += 1;
        }
        if ti < tl {
            ti += 1;
        }
        b0 = bi;
        t0 = ti;
    }
    if &base[b0..bi] == ".." {
        return Err(cant());
    }
    if b0 != bl {
        // Base elements left: go up before going down.
        let seps = base[b0..bl].matches('/').count();
        let mut buf = String::from("..");
        for _ in 0..seps {
            buf.push_str("/..");
        }
        if t0 != tl {
            buf.push('/');
            buf.push_str(&targ[t0..]);
        }
        return Ok(buf);
    }
    Ok(targ[t0..].to_string())
}

/// Go's `filepath.Abs`.
pub fn abs(p: &str) -> Result<String, Error> {
    if is_abs(p) {
        return Ok(clean(p));
    }
    let wd = std::env::current_dir().map_err(|e| {
        Error::from_value(SyscallError {
            syscall: "getwd".to_string(),
            err: Error::from(e),
        })
    })?;
    let wd = wd
        .to_str()
        .ok_or_else(|| errors::new("getwd: working directory is not UTF-8"))?;
    Ok(join(&[wd, p]))
}

fn path_error(op: &str, p: &str, e: std::io::Error) -> Error {
    Error::from_value(PathError {
        op: op.to_string(),
        path: p.to_string(),
        err: Error::from(e),
    })
}

/// Go's `filepath.EvalSymlinks`: the path with every symlink resolved,
/// relative if `p` is relative.
pub fn eval_symlinks(p: &str) -> Result<String, Error> {
    let mut path = p.to_string();
    let mut vol_len = 0;
    if path.starts_with('/') {
        vol_len = 1;
    }
    let mut vol = path[..vol_len].to_string();
    let mut dest = vol.clone();
    let mut links_walked = 0;
    let mut start = vol_len;
    let mut end;
    while start < path.len() {
        let b = path.as_bytes();
        while start < b.len() && b[start] == b'/' {
            start += 1;
        }
        end = start;
        while end < b.len() && b[end] != b'/' {
            end += 1;
        }
        if end == start {
            break;
        }
        let elem = &path[start..end];
        if elem == "." {
            start = end;
            continue;
        }
        if elem == ".." {
            // Back up to the previous component if possible.
            let r = dest.as_bytes()[vol_len.min(dest.len())..]
                .iter()
                .rposition(|&c| c == b'/')
                .map(|i| i + vol_len);
            match r {
                Some(r) if &dest[r + 1..] != ".." => dest.truncate(r),
                _ => {
                    if dest.len() > vol_len {
                        dest.push('/');
                    }
                    dest.push_str("..");
                }
            }
            start = end;
            continue;
        }
        if !dest.is_empty() && !dest.ends_with('/') {
            dest.push('/');
        }
        dest.push_str(elem);

        let md = std::fs::symlink_metadata(&dest).map_err(|e| path_error("lstat", &dest, e))?;
        if !md.file_type().is_symlink() {
            if !md.is_dir() && end < path.len() {
                return Err(Error::from_value(Errno(libc::ENOTDIR)));
            }
            start = end;
            continue;
        }
        links_walked += 1;
        if links_walked > 255 {
            return Err(errors::new("EvalSymlinks: too many links"));
        }
        let link = std::fs::read_link(&dest).map_err(|e| path_error("readlink", &dest, e))?;
        let link = link.into_os_string().into_string().map_err(|_| {
            errors::new(format!("EvalSymlinks: link target of {dest} is not UTF-8"))
        })?;
        path = format!("{link}{}", &path[end..]);
        if link.starts_with('/') {
            dest = "/".to_string();
            end = 1;
            vol = "/".to_string();
            vol_len = 1;
        } else {
            // A relative link replaces the last component of dest.
            match dest.as_bytes()[vol_len.min(dest.len())..]
                .iter()
                .rposition(|&c| c == b'/')
            {
                Some(i) => dest.truncate(i + vol_len),
                None => dest = vol.clone(),
            }
            end = 0;
        }
        start = end;
    }
    Ok(clean(&dest))
}

fn has_meta(p: &str) -> bool {
    p.contains(['*', '?', '[', '\\'])
}

/// Go's `filepath.Glob`: the names matching `pattern`, sorted per directory.
/// Names that are not UTF-8 are skipped.
pub fn glob(pattern: &str) -> Result<Vec<String>, Error> {
    glob_with_limit(pattern, 0)
}

fn glob_with_limit(pattern: &str, depth: usize) -> Result<Vec<String>, Error> {
    // Go's guard against stack exhaustion (CVE-2022-30632).
    const PATH_SEPARATORS_LIMIT: usize = 10_000;
    if depth == PATH_SEPARATORS_LIMIT {
        return Err(ERR_BAD_PATTERN.clone());
    }
    is_match(pattern, "")?;
    if !has_meta(pattern) {
        if std::fs::symlink_metadata(pattern).is_err() {
            return Ok(Vec::new());
        }
        return Ok(vec![pattern.to_string()]);
    }
    let (d, file) = split(pattern);
    let d = match d {
        "" => ".",
        "/" => "/",
        d => &d[..d.len() - 1],
    };
    if !has_meta(d) {
        return glob_dir(d, file, Vec::new());
    }
    if d == pattern {
        return Err(ERR_BAD_PATTERN.clone());
    }
    let mut matches = Vec::new();
    for m in glob_with_limit(d, depth + 1)? {
        matches = glob_dir(&m, file, matches)?;
    }
    Ok(matches)
}

fn glob_dir(d: &str, pattern: &str, mut matches: Vec<String>) -> Result<Vec<String>, Error> {
    let Ok(md) = std::fs::metadata(d) else {
        return Ok(matches);
    };
    if !md.is_dir() {
        return Ok(matches);
    }
    let Ok(rd) = std::fs::read_dir(d) else {
        return Ok(matches);
    };
    let mut names: Vec<String> = rd
        .filter_map(|e| e.ok()?.file_name().into_string().ok())
        .collect();
    names.sort();
    for n in names {
        if is_match(pattern, &n)? {
            matches.push(join(&[d, n.as_str()]));
        }
    }
    Ok(matches)
}
