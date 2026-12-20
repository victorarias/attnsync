// Go's `os` and `os/user` behaviour that basicfs relies on: the system
// calls with Go's error values (`*PathError` ops, EINTR retries) and Go's
// FileMode translation. Not a Go file: the shared runtime `go` has no `os`
// (see NOTES.md).

use std::any::Any;
use std::ffi::CString;
use std::fs::Metadata;
use std::io;
use std::os::unix::fs::MetadataExt;

use go::errors::{Errno, Error, LinkError, PathError};
use go::time::Time;

use crate::filesystem::{
    FileMode, OS_MODE_CHAR_DEVICE, OS_MODE_DEVICE, OS_MODE_DIR, OS_MODE_NAMED_PIPE, OS_MODE_PERM,
    OS_MODE_SETGID, OS_MODE_SETUID, OS_MODE_SOCKET, OS_MODE_STICKY, OS_MODE_SYMLINK,
};

pub(crate) fn path_error(op: &str, path: &str, err: impl Into<Error>) -> Error {
    Error::from_value(PathError {
        op: op.to_string(),
        path: path.to_string(),
        err: err.into(),
    })
}

fn link_error(op: &str, old: &str, new: &str, err: impl Into<Error>) -> Error {
    Error::from_value(LinkError {
        op: op.to_string(),
        old: old.to_string(),
        new: new.to_string(),
        err: err.into(),
    })
}

/// The path as a C string; Go's `syscall.BytePtrFromString` fails with
/// EINVAL on a NUL byte.
pub(crate) fn cstr(path: &str) -> Result<CString, Errno> {
    CString::new(path).map_err(|_| Errno(libc::EINVAL))
}

fn errno() -> Errno {
    Errno(io::Error::last_os_error().raw_os_error().unwrap_or(0))
}

/// Go's `ignoringEINTR` around a libc call returning -1 on error.
fn retry(mut f: impl FnMut() -> libc::c_int) -> Result<libc::c_int, Errno> {
    loop {
        let r = f();
        if r != -1 {
            return Ok(r);
        }
        let e = errno();
        if e.0 != libc::EINTR {
            return Err(e);
        }
    }
}

/// Go's `syscallMode`.
pub(crate) fn syscall_mode(i: FileMode) -> libc::mode_t {
    let mut o = (i.0 & OS_MODE_PERM) as libc::mode_t;
    if i.0 & OS_MODE_SETUID != 0 {
        o |= libc::S_ISUID as libc::mode_t;
    }
    if i.0 & OS_MODE_SETGID != 0 {
        o |= libc::S_ISGID as libc::mode_t;
    }
    if i.0 & OS_MODE_STICKY != 0 {
        o |= libc::S_ISVTX as libc::mode_t;
    }
    o
}

/// Go's `os.FileInfo` from `Stat`, `Lstat` or `File.Stat` on unix.
#[derive(Debug, Clone)]
pub(crate) struct OsFileInfo {
    pub(crate) name: String,
    pub(crate) md: Metadata,
}

impl OsFileInfo {
    pub(crate) fn new(path: &str, md: Metadata) -> OsFileInfo {
        OsFileInfo {
            name: go::filepath::base(path).to_string(),
            md,
        }
    }

    /// Go's `fillFileStatFromSys` mode translation.
    // `mode_t` is u32 on Linux and u16 on macOS.
    #[allow(clippy::unnecessary_cast)]
    pub(crate) fn mode(&self) -> FileMode {
        let st = self.md.mode();
        let mut mode = st & 0o777;
        match st & libc::S_IFMT as u32 {
            x if x == libc::S_IFBLK as u32 => mode |= OS_MODE_DEVICE,
            x if x == libc::S_IFCHR as u32 => mode |= OS_MODE_DEVICE | OS_MODE_CHAR_DEVICE,
            x if x == libc::S_IFDIR as u32 => mode |= OS_MODE_DIR,
            x if x == libc::S_IFIFO as u32 => mode |= OS_MODE_NAMED_PIPE,
            x if x == libc::S_IFLNK as u32 => mode |= OS_MODE_SYMLINK,
            x if x == libc::S_IFSOCK as u32 => mode |= OS_MODE_SOCKET,
            _ => {}
        }
        if st & libc::S_ISGID as u32 != 0 {
            mode |= OS_MODE_SETGID;
        }
        if st & libc::S_ISUID as u32 != 0 {
            mode |= OS_MODE_SETUID;
        }
        if st & libc::S_ISVTX as u32 != 0 {
            mode |= OS_MODE_STICKY;
        }
        FileMode(mode)
    }

    pub(crate) fn size(&self) -> i64 {
        self.md.size() as i64
    }

    pub(crate) fn mod_time(&self) -> Time {
        go::time::unix(self.md.mtime(), self.md.mtime_nsec())
    }

    pub(crate) fn is_dir(&self) -> bool {
        self.mode().is_dir()
    }

    /// Go's `Sys()`: here the `std::fs::Metadata` (Go: `*syscall.Stat_t`).
    pub(crate) fn sys(&self) -> &dyn Any {
        &self.md
    }
}

/// Go's `os.SameFile`: same device and inode.
pub(crate) fn same_file(a: &OsFileInfo, b: &OsFileInfo) -> bool {
    a.md.dev() == b.md.dev() && a.md.ino() == b.md.ino()
}

fn stat_with(
    op: &str,
    name: &str,
    f: fn(&str) -> io::Result<Metadata>,
) -> Result<OsFileInfo, Error> {
    loop {
        match f(name) {
            Ok(md) => return Ok(OsFileInfo::new(name, md)),
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(path_error(op, name, e)),
        }
    }
}

pub(crate) fn stat(name: &str) -> Result<OsFileInfo, Error> {
    stat_with("stat", name, |n| std::fs::metadata(n))
}

pub(crate) fn lstat(name: &str) -> Result<OsFileInfo, Error> {
    stat_with("lstat", name, |n| std::fs::symlink_metadata(n))
}

pub(crate) fn chmod(name: &str, mode: FileMode) -> Result<(), Error> {
    let c = cstr(name).map_err(|e| path_error("chmod", name, e))?;
    retry(|| unsafe { libc::chmod(c.as_ptr(), syscall_mode(mode)) })
        .map_err(|e| path_error("chmod", name, e))?;
    Ok(())
}

/// Go's `os.Chtimes`: a zero time leaves that time unchanged.
pub(crate) fn chtimes(name: &str, atime: Time, mtime: Time) -> Result<(), Error> {
    let ts = |t: Time| {
        if t.is_zero() {
            libc::timespec {
                tv_sec: 0,
                tv_nsec: libc::UTIME_OMIT,
            }
        } else {
            let nsec = t.unix_nano();
            // syscall.NsecToTimespec
            let mut sec = nsec / 1_000_000_000;
            let mut nsec = nsec % 1_000_000_000;
            if nsec < 0 {
                nsec += 1_000_000_000;
                sec -= 1;
            }
            libc::timespec {
                tv_sec: sec as libc::time_t,
                tv_nsec: nsec as _,
            }
        }
    };
    let times = [ts(atime), ts(mtime)];
    let c = cstr(name).map_err(|e| path_error("chtimes", name, e))?;
    retry(|| unsafe { libc::utimensat(libc::AT_FDCWD, c.as_ptr(), times.as_ptr(), 0) })
        .map_err(|e| path_error("chtimes", name, e))?;
    Ok(())
}

pub(crate) fn mkdir(name: &str, perm: FileMode) -> Result<(), Error> {
    let c = cstr(name).map_err(|e| path_error("mkdir", name, e))?;
    retry(|| unsafe { libc::mkdir(c.as_ptr(), syscall_mode(perm)) })
        .map_err(|e| path_error("mkdir", name, e))?;
    // mkdir(2) itself won't handle the sticky bit on *BSD and Solaris
    #[cfg(target_os = "macos")]
    if perm.0 & OS_MODE_STICKY != 0 {
        let set_sticky_bit = || chmod(name, FileMode(stat(name)?.mode().0 | OS_MODE_STICKY));
        if let Err(e) = set_sticky_bit() {
            let _ = remove(name);
            return Err(e);
        }
    }
    Ok(())
}

/// Go's `os.MkdirAll`.
pub(crate) fn mkdir_all(path: &str, perm: FileMode) -> Result<(), Error> {
    // Fast path: if we can tell whether path is a directory or file, stop with success or error.
    if let Ok(dir) = stat(path) {
        if dir.is_dir() {
            return Ok(());
        }
        return Err(path_error("mkdir", path, Errno(libc::ENOTDIR)));
    }

    // Slow path: make sure parent exists and then call Mkdir for path.
    let b = path.as_bytes();
    let mut i = b.len() as isize - 1;
    while i >= 0 && b[i as usize] == b'/' {
        i -= 1;
    }
    while i >= 0 && b[i as usize] != b'/' {
        i -= 1;
    }
    if i < 0 {
        i = 0;
    }

    // If there is a parent directory, and it is not the volume name,
    // recurse to ensure parent directory exists.
    let parent = &path[..i as usize];
    if !parent.is_empty() {
        mkdir_all(parent, perm)?;
    }

    // Parent now exists; invoke Mkdir and use its result.
    if let Err(err) = mkdir(path, perm) {
        // Handle arguments like "foo/." by
        // double-checking that directory doesn't exist.
        if let Ok(dir) = lstat(path)
            && dir.is_dir()
        {
            return Ok(());
        }
        return Err(err);
    }
    Ok(())
}

/// Go's `os.Remove`: unlink, then rmdir.
pub(crate) fn remove(name: &str) -> Result<(), Error> {
    let c = cstr(name).map_err(|e| path_error("remove", name, e))?;
    let e = match retry(|| unsafe { libc::unlink(c.as_ptr()) }) {
        Ok(_) => return Ok(()),
        Err(e) => e,
    };
    let e1 = match retry(|| unsafe { libc::rmdir(c.as_ptr()) }) {
        Ok(_) => return Ok(()),
        Err(e1) => e1,
    };
    // Both failed: figure out which error to return.
    // OS X and Linux differ on whether unlink(dir)
    // returns EISDIR, so can't use that. However,
    // both agree that rmdir(file) returns ENOTDIR,
    // so we can use that to decide which error is real.
    // Rmdir might also return ENOTDIR if given a bad
    // file path, like /etc/passwd/foo, but in that case,
    // both errors will be ENOTDIR, so it's okay to
    // use the error from unlink.
    let e = if e1.0 != libc::ENOTDIR { e1 } else { e };
    Err(path_error("remove", name, e))
}

/// Go's `os.RemoveAll`: nil when the path does not exist. The recursive
/// part is std's `remove_dir_all` (see NOTES.md).
pub(crate) fn remove_all(path: &str) -> Result<(), Error> {
    if path.is_empty() {
        return Ok(());
    }
    if path == "." || path.ends_with("/.") {
        return Err(path_error("RemoveAll", path, Errno(libc::EINVAL)));
    }

    // Simple case: if Remove works, we're done.
    match remove(path) {
        Ok(()) => return Ok(()),
        Err(err) if go::errors::is_not_exist(&err) => return Ok(()),
        Err(_) => {}
    }

    match std::fs::remove_dir_all(path) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(path_error("unlinkat", path, e)),
    }
}

/// Go's `os.Rename` on unix.
pub(crate) fn rename(oldname: &str, newname: &str) -> Result<(), Error> {
    if let Ok(fi) = lstat(newname)
        && fi.is_dir()
    {
        // There are two independent errors this function can return:
        // one for a bad oldname, and one for a bad newname.
        // At this point we've determined the newname is bad.
        // But just in case oldname is also bad, prioritize returning
        // the oldname error because that's what we did historically.
        // However, if the old name and new name are not the same, yet
        // they refer to the same file, it implies a case-only
        // rename on a case-insensitive filesystem, which is ok.
        match lstat(oldname) {
            Err(err) => {
                let err = match err.downcast_ref::<PathError>() {
                    Some(pe) => pe.err.clone(),
                    None => err,
                };
                return Err(link_error("rename", oldname, newname, err));
            }
            Ok(ofi) => {
                if newname == oldname || !same_file(&fi, &ofi) {
                    return Err(link_error("rename", oldname, newname, Errno(libc::EEXIST)));
                }
            }
        }
    }
    let o = cstr(oldname).map_err(|e| link_error("rename", oldname, newname, e))?;
    let n = cstr(newname).map_err(|e| link_error("rename", oldname, newname, e))?;
    retry(|| unsafe { libc::rename(o.as_ptr(), n.as_ptr()) })
        .map_err(|e| link_error("rename", oldname, newname, e))?;
    Ok(())
}

pub(crate) fn symlink(oldname: &str, newname: &str) -> Result<(), Error> {
    let o = cstr(oldname).map_err(|e| link_error("symlink", oldname, newname, e))?;
    let n = cstr(newname).map_err(|e| link_error("symlink", oldname, newname, e))?;
    retry(|| unsafe { libc::symlink(o.as_ptr(), n.as_ptr()) })
        .map_err(|e| link_error("symlink", oldname, newname, e))?;
    Ok(())
}

/// Go's `os.Readlink`. A target that is not UTF-8 fails with EILSEQ (Go
/// returns the bytes).
pub(crate) fn readlink(name: &str) -> Result<String, Error> {
    loop {
        match std::fs::read_link(name) {
            Ok(target) => {
                return match target.to_str() {
                    Some(s) => Ok(s.to_string()),
                    None => Err(path_error("readlink", name, Errno(libc::EILSEQ))),
                };
            }
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(path_error("readlink", name, e)),
        }
    }
}

pub(crate) fn lchown(name: &str, uid: i64, gid: i64) -> Result<(), Error> {
    let c = cstr(name).map_err(|e| path_error("lchown", name, e))?;
    retry(|| unsafe { libc::lchown(c.as_ptr(), uid as libc::uid_t, gid as libc::gid_t) })
        .map_err(|e| path_error("lchown", name, e))?;
    Ok(())
}

/// Go's `os.OpenFile`: open(2) with O_CLOEXEC added.
pub(crate) fn open_file(name: &str, flag: i64, perm: FileMode) -> Result<std::fs::File, Error> {
    use std::os::fd::FromRawFd;
    let c = cstr(name).map_err(|e| path_error("open", name, e))?;
    let fd = retry(|| unsafe {
        libc::open(
            c.as_ptr(),
            (flag as libc::c_int) | libc::O_CLOEXEC,
            syscall_mode(perm) as libc::c_uint,
        )
    })
    .map_err(|e| path_error("open", name, e))?;
    #[cfg(target_os = "macos")]
    if flag & libc::O_CREAT as i64 != 0 && perm.0 & OS_MODE_STICKY != 0 {
        // Go's setStickyBit on the BSDs
        if let Ok(fi) = stat(name) {
            let _ = chmod(name, FileMode(fi.mode().0 | OS_MODE_STICKY));
        }
    }
    // SAFETY: open returned a new descriptor that nothing else owns.
    Ok(unsafe { std::fs::File::from_raw_fd(fd) })
}

/// Go's `File.Readdirnames(-1)` on a directory opened by [open_file].
/// Names that are not UTF-8 are skipped (see NOTES.md).
pub(crate) fn readdirnames(name: &str, f: std::fs::File) -> Result<Vec<String>, Error> {
    use std::os::fd::IntoRawFd;
    let fd = f.into_raw_fd();
    // SAFETY: fd is a valid open descriptor we own; fdopendir takes it over.
    let dir = unsafe { libc::fdopendir(fd) };
    if dir.is_null() {
        let e = errno();
        unsafe { libc::close(fd) };
        return Err(path_error("readdirent", name, e));
    }
    let mut names = Vec::new();
    let res = loop {
        // readdir signals errors through errno only.
        unsafe { *errno_location() = 0 };
        let ent = unsafe { libc::readdir(dir) };
        if ent.is_null() {
            let e = errno();
            if e.0 == 0 {
                break Ok(());
            }
            if e.0 == libc::EINTR {
                continue;
            }
            break Err(path_error("readdirent", name, e));
        }
        // SAFETY: d_name is a NUL-terminated name inside the entry.
        let bytes = unsafe { std::ffi::CStr::from_ptr((*ent).d_name.as_ptr()) }.to_bytes();
        if bytes == b"." || bytes == b".." {
            continue;
        }
        if let Ok(s) = std::str::from_utf8(bytes) {
            names.push(s.to_string());
        }
    };
    unsafe { libc::closedir(dir) };
    res.map(|()| names)
}

#[cfg(target_os = "linux")]
unsafe fn errno_location() -> *mut libc::c_int {
    unsafe { libc::__errno_location() }
}

#[cfg(target_os = "macos")]
unsafe fn errno_location() -> *mut libc::c_int {
    unsafe { libc::__error() }
}

/// Go's `user.User`, the fields in use.
#[derive(Clone, Debug)]
pub(crate) struct User {
    pub(crate) username: String,
}

/// Go's `user.Group`, the fields in use.
#[derive(Clone, Debug)]
pub(crate) struct Group {
    pub(crate) name: String,
}

fn unknown(what: &str, id: &str) -> Error {
    go::errors::new(format!("{what}: unknown {id}"))
}

/// Go's `user.LookupId` (cgo: getpwuid_r).
pub(crate) fn lookup_id(uid: &str) -> Result<Option<User>, Error> {
    let id = go::strconv::atoi(uid)?;
    let mut buf = vec![0u8; 1024];
    loop {
        let mut pwd: libc::passwd = unsafe { std::mem::zeroed() };
        let mut result: *mut libc::passwd = std::ptr::null_mut();
        let r = unsafe {
            libc::getpwuid_r(
                id as libc::uid_t,
                &mut pwd,
                buf.as_mut_ptr().cast(),
                buf.len(),
                &mut result,
            )
        };
        if r == libc::ERANGE {
            buf.resize(buf.len() * 2, 0);
            continue;
        }
        if r != 0 {
            return Err(Error::from_value(Errno(r)));
        }
        if result.is_null() {
            return Err(unknown("user", &format!("userid {uid}")));
        }
        let name = unsafe { std::ffi::CStr::from_ptr(pwd.pw_name) };
        return Ok(Some(User {
            username: String::from_utf8_lossy(name.to_bytes()).into_owned(),
        }));
    }
}

/// Go's `user.LookupGroupId` (cgo: getgrgid_r).
pub(crate) fn lookup_group_id(gid: &str) -> Result<Option<Group>, Error> {
    let id = go::strconv::atoi(gid)?;
    let mut buf = vec![0u8; 1024];
    loop {
        let mut grp: libc::group = unsafe { std::mem::zeroed() };
        let mut result: *mut libc::group = std::ptr::null_mut();
        let r = unsafe {
            libc::getgrgid_r(
                id as libc::gid_t,
                &mut grp,
                buf.as_mut_ptr().cast(),
                buf.len(),
                &mut result,
            )
        };
        if r == libc::ERANGE {
            buf.resize(buf.len() * 2, 0);
            continue;
        }
        if r != 0 {
            return Err(Error::from_value(Errno(r)));
        }
        if result.is_null() {
            return Err(unknown("group", &format!("groupid {gid}")));
        }
        let name = unsafe { std::ffi::CStr::from_ptr(grp.gr_name) };
        return Ok(Some(Group {
            name: String::from_utf8_lossy(name.to_bytes()).into_owned(),
        }));
    }
}
