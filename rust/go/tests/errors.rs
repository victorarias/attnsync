//! `errors` and the `os`/`io`/`syscall` error values against Go 1.27.

use attnsync_go as go;
use go::errors::{self, Errno, Error, LinkError, PathError, SyscallError};
use go::{context, errorf, filepath, path};

#[cfg(target_os = "linux")]
#[test]
fn errno_strings_match_go_on_linux() {
    // (errno, syscall.Errno.Error())
    let rows: &[(i32, &str)] = &[
        (0, "errno 0"),
        (1, "operation not permitted"),
        (2, "no such file or directory"),
        (3, "no such process"),
        (4, "interrupted system call"),
        (5, "input/output error"),
        (6, "no such device or address"),
        (7, "argument list too long"),
        (8, "exec format error"),
        (9, "bad file descriptor"),
        (10, "no child processes"),
        (11, "resource temporarily unavailable"),
        (12, "cannot allocate memory"),
        (13, "permission denied"),
        (14, "bad address"),
        (15, "block device required"),
        (16, "device or resource busy"),
        (17, "file exists"),
        (18, "invalid cross-device link"),
        (19, "no such device"),
        (20, "not a directory"),
        (21, "is a directory"),
        (22, "invalid argument"),
        (23, "too many open files in system"),
        (24, "too many open files"),
        (25, "inappropriate ioctl for device"),
        (26, "text file busy"),
        (27, "file too large"),
        (28, "no space left on device"),
        (29, "illegal seek"),
        (30, "read-only file system"),
        (31, "too many links"),
        (32, "broken pipe"),
        (33, "numerical argument out of domain"),
        (34, "numerical result out of range"),
        (35, "resource deadlock avoided"),
        (36, "file name too long"),
        (37, "no locks available"),
        (38, "function not implemented"),
        (39, "directory not empty"),
        (40, "too many levels of symbolic links"),
        (41, "errno 41"),
        (42, "no message of desired type"),
        (43, "identifier removed"),
        (44, "channel number out of range"),
        (45, "level 2 not synchronized"),
        (46, "level 3 halted"),
        (47, "level 3 reset"),
        (48, "link number out of range"),
        (49, "protocol driver not attached"),
        (50, "no CSI structure available"),
        (51, "level 2 halted"),
        (52, "invalid exchange"),
        (53, "invalid request descriptor"),
        (54, "exchange full"),
        (55, "no anode"),
        (56, "invalid request code"),
        (57, "invalid slot"),
        (58, "errno 58"),
        (59, "bad font file format"),
        (60, "device not a stream"),
        (61, "no data available"),
        (62, "timer expired"),
        (63, "out of streams resources"),
        (64, "machine is not on the network"),
        (65, "package not installed"),
        (66, "object is remote"),
        (67, "link has been severed"),
        (68, "advertise error"),
        (69, "srmount error"),
        (70, "communication error on send"),
        (71, "protocol error"),
        (72, "multihop attempted"),
        (73, "RFS specific error"),
        (74, "bad message"),
        (75, "value too large for defined data type"),
        (76, "name not unique on network"),
        (77, "file descriptor in bad state"),
        (78, "remote address changed"),
        (79, "can not access a needed shared library"),
        (80, "accessing a corrupted shared library"),
        (81, ".lib section in a.out corrupted"),
        (82, "attempting to link in too many shared libraries"),
        (83, "cannot exec a shared library directly"),
        (84, "invalid or incomplete multibyte or wide character"),
        (85, "interrupted system call should be restarted"),
        (86, "streams pipe error"),
        (87, "too many users"),
        (88, "socket operation on non-socket"),
        (89, "destination address required"),
        (90, "message too long"),
        (91, "protocol wrong type for socket"),
        (92, "protocol not available"),
        (93, "protocol not supported"),
        (94, "socket type not supported"),
        (95, "operation not supported"),
        (96, "protocol family not supported"),
        (97, "address family not supported by protocol"),
        (98, "address already in use"),
        (99, "cannot assign requested address"),
        (100, "network is down"),
        (101, "network is unreachable"),
        (102, "network dropped connection on reset"),
        (103, "software caused connection abort"),
        (104, "connection reset by peer"),
        (105, "no buffer space available"),
        (106, "transport endpoint is already connected"),
        (107, "transport endpoint is not connected"),
        (108, "cannot send after transport endpoint shutdown"),
        (109, "too many references: cannot splice"),
        (110, "connection timed out"),
        (111, "connection refused"),
        (112, "host is down"),
        (113, "no route to host"),
        (114, "operation already in progress"),
        (115, "operation now in progress"),
        (116, "stale file handle"),
        (117, "structure needs cleaning"),
        (118, "not a XENIX named type file"),
        (119, "no XENIX semaphores available"),
        (120, "is a named type file"),
        (121, "remote I/O error"),
        (122, "disk quota exceeded"),
        (123, "no medium found"),
        (124, "wrong medium type"),
        (125, "operation canceled"),
        (126, "required key not available"),
        (127, "key has expired"),
        (128, "key has been revoked"),
        (129, "key was rejected by service"),
        (130, "owner died"),
        (131, "state not recoverable"),
        (132, "operation not possible due to RF-kill"),
        (133, "errno 133"),
        (134, "errno 134"),
    ];
    for &(n, want) in rows {
        assert_eq!(Errno(n).to_string(), want, "Errno({n})");
    }
}

#[test]
fn sentinel_texts_match_go() {
    let texts = [
        context::CANCELED.to_string(),
        context::DEADLINE_EXCEEDED.to_string(),
        errors::ERR_NOT_EXIST.to_string(),
        errors::ERR_EXIST.to_string(),
        errors::ERR_PERMISSION.to_string(),
        filepath::SKIP_DIR.to_string(),
        path::ERR_BAD_PATTERN.to_string(),
    ];
    assert_eq!(
        texts,
        [
            "context canceled",
            "context deadline exceeded",
            "file does not exist",
            "file already exists",
            "permission denied",
            "skip this directory",
            "syntax error in pattern",
        ]
    );
}

#[test]
fn os_errors_match_go() {
    let pe = Error::from(PathError {
        op: "open".into(),
        path: "/x".into(),
        err: Errno(libc::ENOENT).into(),
    });
    assert_eq!(pe.to_string(), "open /x: no such file or directory");
    // Go: errors.Is(pe, fs.ErrNotExist), os.IsNotExist(pe),
    // os.IsNotExist(fmt.Errorf("w: %w", pe)), errors.Is(wrapped, fs.ErrNotExist)
    let wrapped = errorf!(pe; "w: {}", pe);
    assert_eq!(
        (
            errors::is(&pe, &errors::ERR_NOT_EXIST),
            errors::is_not_exist(&pe),
            errors::is_not_exist(&wrapped),
            errors::is(&wrapped, &errors::ERR_NOT_EXIST)
        ),
        (true, true, false, true)
    );
    assert_eq!(errors::as_ref::<PathError>(&wrapped).unwrap().path, "/x");

    let le = LinkError {
        op: "rename".into(),
        old: "/a".into(),
        new: "/b".into(),
        err: Errno(libc::EXDEV).into(),
    };
    // Errno texts are per platform, as in Go's zerrors tables.
    let exdev = if cfg!(target_os = "macos") {
        "cross-device link"
    } else {
        "invalid cross-device link"
    };
    assert_eq!(le.to_string(), format!("rename /a /b: {exdev}"));
    let se = SyscallError {
        syscall: "getxattr".into(),
        err: Errno(libc::ENODATA).into(),
    };
    let enodata = if cfg!(target_os = "macos") {
        "no message available on STREAM"
    } else {
        "no data available"
    };
    assert_eq!(se.to_string(), format!("getxattr: {enodata}"));

    // Go: EEXIST and ENOTEMPTY are ErrExist, EPERM is ErrPermission, ENOTSUP is ErrUnsupported.
    let errno = |n| Error::from(Errno(n));
    assert!(errors::is(&errno(libc::EEXIST), &errors::ERR_EXIST));
    assert!(errors::is(&errno(libc::ENOTEMPTY), &errors::ERR_EXIST));
    assert!(errors::is(&errno(libc::EPERM), &errors::ERR_PERMISSION));
    assert!(errors::is(&errno(libc::ENOTSUP), &errors::ERR_UNSUPPORTED));
    assert_eq!(errors::ERR_UNSUPPORTED.to_string(), "unsupported operation");
    assert!(errors::is_exist(&Error::from(LinkError {
        op: "link".into(),
        old: "a".into(),
        new: "b".into(),
        err: errno(libc::EEXIST)
    })));
    assert!(errors::is_permission(&errno(libc::EACCES)));
}

#[test]
fn io_errors_convert_to_go_values() {
    let e = Error::from(std::fs::File::open("/nonexistent/attnsync-go").unwrap_err());
    assert!(errors::is_not_exist(&e));
    assert_eq!(e.downcast_ref::<Errno>(), Some(&Errno(libc::ENOENT)));
    let eof = Error::from(std::io::Error::from(std::io::ErrorKind::UnexpectedEof));
    assert!(errors::is(&eof, &errors::ERR_UNEXPECTED_EOF));
    // A go Error survives a trip through io::Error.
    let back = Error::from(std::io::Error::from(errors::EOF.clone()));
    assert!(back.ptr_eq(&errors::EOF));
}

#[test]
fn join_and_wrap_match_go() {
    let (a, b) = (errors::new("a"), errors::new("b"));
    let j = errors::join([a.clone(), b.clone()]).unwrap();
    assert_eq!(j.to_string(), "a\nb");
    assert!(errors::is(&j, &b));
    assert!(errors::join([]).is_none());

    // Two %w verbs wrap both errors.
    let w = errorf!(a, b; "{} and {}", a, b);
    assert_eq!(w.to_string(), "a and b");
    assert!(errors::is(&w, &a) && errors::is(&w, &b));
    assert!(
        errors::unwrap(&w).is_none(),
        "Go's Unwrap() error is nil for a multi-%w error"
    );
    let single = errorf!(a; "ctx: {}", a);
    assert!(errors::unwrap(&single).unwrap().ptr_eq(&a));
    // Distinct errors with the same text are different errors.
    assert!(!errors::is(&errors::new("a"), &a));
}

#[test]
fn defer_runs_in_reverse_order() {
    let log = std::cell::RefCell::new(Vec::new());
    {
        go::defer!(log.borrow_mut().push(1));
        go::defer!(log.borrow_mut().push(2));
        log.borrow_mut().push(0);
    }
    assert_eq!(*log.borrow(), [0, 2, 1]);
}
