// Conversion of lib/model/folder_sendrecv_unix.go.

use std::ffi::CString;

use go::errors::Error;
use protocol::FileInfo;

use crate::SendReceiveFolder;

impl SendReceiveFolder {
    pub(crate) fn sync_ownership(&self, file: &FileInfo, path: &str) -> Result<(), Error> {
        let Some(unix) = &file.platform.unix else {
            // No owner data, nothing to do
            return Ok(());
        };

        // Try to look up the user and group by name, defaulting to the
        // numerical UID and GID if there is no match.

        let mut uid = unix.uid.to_string();
        if !unix.owner_name.is_empty()
            && let Some(us_uid) = lookup_user_uid(&unix.owner_name)
            && !us_uid.is_empty()
        {
            uid = us_uid;
        }

        let mut gid = unix.gid.to_string();
        if !unix.group_name.is_empty()
            && let Some(gr_gid) = lookup_group_gid(&unix.group_name)
            && !gr_gid.is_empty()
        {
            gid = gr_gid;
        }

        self.folder.mtimefs.lchown(path, &uid, &gid)
    }
}

/// Go's `user.Lookup(name)` (cgo: getpwnam_r), the `Uid` of a found user.
fn lookup_user_uid(name: &str) -> Option<String> {
    let cname = CString::new(name).ok()?;
    let mut buf: Vec<libc::c_char> = vec![0; 1024];
    loop {
        // SAFETY: passwd is plain data; getpwnam_r fills it and points its
        // strings into buf, which outlives every use of them below.
        let mut pwd: libc::passwd = unsafe { std::mem::zeroed() };
        let mut result: *mut libc::passwd = std::ptr::null_mut();
        let rc = unsafe {
            libc::getpwnam_r(
                cname.as_ptr(),
                &mut pwd,
                buf.as_mut_ptr(),
                buf.len(),
                &mut result,
            )
        };
        if rc == libc::ERANGE {
            let n = buf.len() * 2;
            buf.resize(n, 0);
            continue;
        }
        if rc != 0 || result.is_null() {
            return None;
        }
        return Some(pwd.pw_uid.to_string());
    }
}

/// Go's `user.LookupGroup(name)` (cgo: getgrnam_r), the `Gid` of a found group.
fn lookup_group_gid(name: &str) -> Option<String> {
    let cname = CString::new(name).ok()?;
    let mut buf: Vec<libc::c_char> = vec![0; 1024];
    loop {
        // SAFETY: as in lookup_user_uid.
        let mut grp: libc::group = unsafe { std::mem::zeroed() };
        let mut result: *mut libc::group = std::ptr::null_mut();
        let rc = unsafe {
            libc::getgrnam_r(
                cname.as_ptr(),
                &mut grp,
                buf.as_mut_ptr(),
                buf.len(),
                &mut result,
            )
        };
        if rc == libc::ERANGE {
            let n = buf.len() * 2;
            buf.resize(n, 0);
            continue;
        }
        if rc != 0 || result.is_null() {
            return None;
        }
        return Some(grp.gr_gid.to_string());
    }
}
