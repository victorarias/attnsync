// Conversion of lib/fs/basicfs_xattr_linuxish.go.

use go::errors::{Errno, Error};

use crate::basicfs_xattr_unix::{compact, last_errno};
use crate::os::cstr;

/// The attribute names, sorted. Names that are not UTF-8 are skipped (see
/// NOTES.md).
pub(crate) fn list_xattr(path: &str) -> Result<Vec<String>, Error> {
    let wrap = |e: Errno| go::errorf!(Error::from_value(e); "Listxattr {}: {}", path, e);
    let mut buf = vec![0u8; 1024];
    let mut res = llistxattr(path, &mut buf);
    if matches!(&res, Err(e) if e.0 == libc::ERANGE) {
        // Buffer is too small. Try again with a zero sized buffer to get
        // the size, then allocate a buffer of the correct size.
        let size = llistxattr(path, &mut []).map_err(wrap)?;
        buf = vec![0u8; size];
        res = llistxattr(path, &mut buf);
    }
    let size = res.map_err(wrap)?;

    buf.truncate(size);
    let names: Vec<&str> = buf
        .split(|&b| b == 0)
        .filter_map(|b| std::str::from_utf8(b).ok())
        .collect();
    let mut attrs: Vec<String> = compact(names).into_iter().map(str::to_string).collect();

    attrs.sort();
    Ok(attrs)
}

// golang.org/x/sys/unix's Llistxattr.

#[cfg(target_os = "linux")]
fn llistxattr(path: &str, dest: &mut [u8]) -> Result<usize, Errno> {
    let p = cstr(path)?;
    let ptr = if dest.is_empty() {
        std::ptr::null_mut()
    } else {
        dest.as_mut_ptr()
    };
    // SAFETY: a valid C string and a buffer of the given size (or null and 0).
    let r = unsafe { libc::llistxattr(p.as_ptr(), ptr.cast(), dest.len()) };
    if r < 0 {
        return Err(last_errno());
    }
    Ok(r as usize)
}

#[cfg(target_os = "macos")]
fn llistxattr(path: &str, dest: &mut [u8]) -> Result<usize, Errno> {
    let p = cstr(path)?;
    let ptr = if dest.is_empty() {
        std::ptr::null_mut()
    } else {
        dest.as_mut_ptr()
    };
    // SAFETY: a valid C string and a buffer of the given size (or null and 0).
    let r = unsafe { libc::listxattr(p.as_ptr(), ptr.cast(), dest.len(), libc::XATTR_NOFOLLOW) };
    if r < 0 {
        return Err(last_errno());
    }
    Ok(r as usize)
}
