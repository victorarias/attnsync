// Conversion of lib/fs/basicfs_xattr_unix.go.

use std::collections::HashMap;

use go::errors::{Errno, Error};
use go::strconv::quote;
use protocol::Xattr;

use crate::basicfs::BasicFilesystem;
use crate::basicfs_xattr_linuxish::list_xattr;
use crate::filesystem::XattrFilter;
use crate::logger::logger;
use crate::os::cstr;

impl BasicFilesystem {
    pub(crate) fn get_xattr(
        &self,
        path: &str,
        xattr_filter: &dyn XattrFilter,
    ) -> Result<Vec<Xattr>, Error> {
        let path = self
            .rooted(path)
            .map_err(|err| go::errorf!(err; "get xattr {}: {}", path, err))?;

        let attrs =
            list_xattr(&path).map_err(|err| go::errorf!(err; "get xattr {}: {}", path, err))?;

        let mut res = Vec::with_capacity(attrs.len());
        let mut tot_size: i64 = 0;
        for attr in attrs {
            if !xattr_filter.permit(&attr) {
                slogutil::adapter(Some(&logger(self))).debugf(format_args!(
                    "get xattr {}: skipping attribute {} denied by filter",
                    path,
                    quote(&attr)
                ));
                continue;
            }
            let val = match get_xattr(&path, &attr) {
                Ok(val) => val,
                Err(err) => {
                    if go::errors::as_ref::<Errno>(&err).is_some_and(|e| e.0 == 0x5d) {
                        // ENOATTR, returned on BSD when asking for an attribute that
                        // doesn't exist (any more?)
                        continue;
                    }
                    return Err(go::errorf!(err; "get xattr {}: {}", path, err));
                }
            };
            let max = xattr_filter.get_max_single_entry_size();
            if max > 0 && (attr.len() + val.len()) as i64 > max {
                slogutil::adapter(Some(&logger(self))).debugf(format_args!(
                    "get xattr {}: attribute {} exceeds max size",
                    path,
                    quote(&attr)
                ));
                continue;
            }
            tot_size += (attr.len() + val.len()) as i64;
            let max = xattr_filter.get_max_total_size();
            if max > 0 && tot_size > max {
                slogutil::adapter(Some(&logger(self))).debugf(format_args!(
                    "get xattr {}: attribute {} would cause max size to be exceeded",
                    path,
                    quote(&attr)
                ));
                continue;
            }
            res.push(Xattr {
                name: attr,
                value: val,
            });
        }
        Ok(res)
    }

    pub(crate) fn set_xattr(
        &self,
        path: &str,
        xattrs: &[Xattr],
        xattr_filter: &dyn XattrFilter,
    ) -> Result<(), Error> {
        // Index the new attribute set.
        let mut xattrs_idx = HashMap::new();
        for (i, xa) in xattrs.iter().enumerate() {
            xattrs_idx.insert(xa.name.as_str(), i);
        }

        // Get and index the existing attribute set
        let current = self
            .get_xattr(path, xattr_filter)
            .map_err(|err| go::errorf!(err; "set xattrs {}: GetXattr: {}", path, err))?;
        let mut current_idx = HashMap::new();
        for (i, xa) in current.iter().enumerate() {
            current_idx.insert(xa.name.as_str(), i);
        }

        let path = self
            .rooted(path)
            .map_err(|err| go::errorf!(err; "set xattrs {}: {}", path, err))?;

        // Remove all existing xattrs that are not in the new set
        for xa in &current {
            if !xattrs_idx.contains_key(xa.name.as_str())
                && let Err(err) = lremovexattr(&path, &xa.name)
            {
                let err = Error::from_value(err);
                return Err(
                    go::errorf!(err; "set xattrs {}: Removexattr {}: {}", path, quote(&xa.name), err),
                );
            }
        }

        // Set all xattrs that are different in the new set
        for xa in xattrs {
            if let Some(&old) = current_idx.get(xa.name.as_str())
                && xa.value == current[old].value
            {
                continue;
            }
            if let Err(err) = lsetxattr(&path, &xa.name, &xa.value) {
                let err = Error::from_value(err);
                return Err(
                    go::errorf!(err; "set xattrs {}: Setxattr {}: {}", path, quote(&xa.name), err),
                );
            }
        }

        Ok(())
    }
}

/// Go's `getXattr` without the buffer pool (see NOTES.md): the value,
/// sized exactly.
fn get_xattr(path: &str, name: &str) -> Result<Vec<u8>, Error> {
    let wrap = |err: Error| go::errorf!(err; "Lgetxattr {} {}: {}", path, quote(name), err);
    let mut buf = vec![0u8; 1024];

    let mut res = lgetxattr(path, name, &mut buf);
    if matches!(&res, Err(e) if e.0 == libc::ERANGE) {
        // Buffer was too small. Figure out how large it needs to be, and
        // allocate.
        let size = lgetxattr(path, name, &mut []).map_err(|e| wrap(Error::from_value(e)))?;
        if size > buf.len() {
            buf = vec![0u8; size];
        }
        res = lgetxattr(path, name, &mut buf);
    }
    let size = res.map_err(|e| wrap(Error::from_value(e)))?;

    buf.truncate(size);
    Ok(buf)
}

pub(crate) fn compact(ss: Vec<&str>) -> Vec<&str> {
    ss.into_iter().filter(|s| !s.is_empty()).collect()
}

// golang.org/x/sys/unix's Lgetxattr, Lsetxattr and Lremovexattr.

#[cfg(target_os = "linux")]
fn lgetxattr(path: &str, name: &str, dest: &mut [u8]) -> Result<usize, Errno> {
    let p = cstr(path)?;
    let n = cstr(name)?;
    let ptr = if dest.is_empty() {
        std::ptr::null_mut()
    } else {
        dest.as_mut_ptr()
    };
    // SAFETY: valid C strings and a buffer of the given size (or null and 0).
    let r = unsafe { libc::lgetxattr(p.as_ptr(), n.as_ptr(), ptr.cast(), dest.len()) };
    if r < 0 {
        return Err(last_errno());
    }
    Ok(r as usize)
}

#[cfg(target_os = "macos")]
fn lgetxattr(path: &str, name: &str, dest: &mut [u8]) -> Result<usize, Errno> {
    let p = cstr(path)?;
    let n = cstr(name)?;
    let ptr = if dest.is_empty() {
        std::ptr::null_mut()
    } else {
        dest.as_mut_ptr()
    };
    // SAFETY: valid C strings and a buffer of the given size (or null and 0).
    let r = unsafe {
        libc::getxattr(
            p.as_ptr(),
            n.as_ptr(),
            ptr.cast(),
            dest.len(),
            0,
            libc::XATTR_NOFOLLOW,
        )
    };
    if r < 0 {
        return Err(last_errno());
    }
    Ok(r as usize)
}

#[cfg(target_os = "linux")]
fn lsetxattr(path: &str, name: &str, value: &[u8]) -> Result<(), Errno> {
    let p = cstr(path)?;
    let n = cstr(name)?;
    // SAFETY: valid C strings and a value buffer of the given size.
    let r = unsafe {
        libc::lsetxattr(
            p.as_ptr(),
            n.as_ptr(),
            value.as_ptr().cast(),
            value.len(),
            0,
        )
    };
    if r < 0 {
        return Err(last_errno());
    }
    Ok(())
}

#[cfg(target_os = "macos")]
fn lsetxattr(path: &str, name: &str, value: &[u8]) -> Result<(), Errno> {
    let p = cstr(path)?;
    let n = cstr(name)?;
    // SAFETY: valid C strings and a value buffer of the given size.
    let r = unsafe {
        libc::setxattr(
            p.as_ptr(),
            n.as_ptr(),
            value.as_ptr().cast(),
            value.len(),
            0,
            libc::XATTR_NOFOLLOW,
        )
    };
    if r < 0 {
        return Err(last_errno());
    }
    Ok(())
}

#[cfg(target_os = "linux")]
fn lremovexattr(path: &str, name: &str) -> Result<(), Errno> {
    let p = cstr(path)?;
    let n = cstr(name)?;
    // SAFETY: valid C strings.
    let r = unsafe { libc::lremovexattr(p.as_ptr(), n.as_ptr()) };
    if r < 0 {
        return Err(last_errno());
    }
    Ok(())
}

#[cfg(target_os = "macos")]
fn lremovexattr(path: &str, name: &str) -> Result<(), Errno> {
    let p = cstr(path)?;
    let n = cstr(name)?;
    // SAFETY: valid C strings.
    let r = unsafe { libc::removexattr(p.as_ptr(), n.as_ptr(), libc::XATTR_NOFOLLOW) };
    if r < 0 {
        return Err(last_errno());
    }
    Ok(())
}

pub(crate) fn last_errno() -> Errno {
    Errno(std::io::Error::last_os_error().raw_os_error().unwrap_or(0))
}
