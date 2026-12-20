//! Go's `errors` package and the error kinds of `os`, `io/fs` and `io`.
//!
//! An `error` is [Error]: a cheap-to-clone handle to a value implementing
//! [ErrorValue]. A Go `nil` error is `None` in an `Option<Error>` or `Ok` in a
//! `Result`. Sentinels (`var ErrX = errors.New(…)`) compare by identity, as
//! Go's pointer comparison does.

use std::any::Any;
use std::fmt;
use std::io;
use std::sync::{Arc, LazyLock};

use crate::errno::ERRNO_STRINGS;

/// A type implementing Go's `error` interface. `Display` is `Error()`.
pub trait ErrorValue: Any + fmt::Display + Send + Sync {
    /// Go's `Unwrap() error`.
    fn unwrap(&self) -> Option<&Error> {
        None
    }
    /// Go's `Unwrap() []error`, for errors that wrap several.
    fn unwrap_multi(&self) -> &[Error] {
        &[]
    }
    /// Go's `Is(target error) bool` method.
    fn is(&self, _target: &Error) -> bool {
        false
    }
}

/// Go's `error` value.
#[derive(Clone)]
pub struct Error(Arc<dyn ErrorValue>);

impl Error {
    /// Boxes a typed error.
    pub fn from_value<E: ErrorValue>(value: E) -> Error {
        Error(Arc::new(value))
    }

    /// Go's `err.Error()`.
    pub fn error(&self) -> String {
        self.0.to_string()
    }

    /// The value behind the handle.
    pub fn value(&self) -> &dyn ErrorValue {
        &*self.0
    }

    /// Go's type assertion `err.(*T)`: looks only at this error, not its chain.
    pub fn downcast_ref<T: ErrorValue>(&self) -> Option<&T> {
        let any: &dyn Any = &*self.0;
        any.downcast_ref::<T>()
    }

    /// Go's `err == target` for errors held by pointer: the same value.
    pub fn ptr_eq(&self, other: &Error) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }

    fn children(&self) -> &[Error] {
        match self.0.unwrap() {
            Some(e) => std::slice::from_ref(e),
            None => self.0.unwrap_multi(),
        }
    }
}

/// Go's `==` on errors: identity, or equal values for [Errno].
impl PartialEq for Error {
    fn eq(&self, other: &Error) -> bool {
        if self.ptr_eq(other) {
            return true;
        }
        match (self.downcast_ref::<Errno>(), other.downcast_ref::<Errno>()) {
            (Some(a), Some(b)) => a == b,
            _ => false,
        }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&*self.0, f)
    }
}

impl fmt::Debug for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Error({:?})", self.0.to_string())
    }
}

impl std::error::Error for Error {}

impl<E: ErrorValue> From<E> for Error {
    fn from(value: E) -> Error {
        Error::from_value(value)
    }
}

impl From<&Error> for Error {
    fn from(e: &Error) -> Error {
        e.clone()
    }
}

/// An OS error becomes an [Errno] (Go's `syscall.Errno`), so it prints and
/// matches as Go's does; an unexpected EOF becomes [ERR_UNEXPECTED_EOF]; an
/// `io::Error` made from an [Error] gives that error back; anything else
/// is kept as an [IoError].
impl From<io::Error> for Error {
    fn from(e: io::Error) -> Error {
        if let Some(code) = e.raw_os_error() {
            return Error::from_value(Errno(code));
        }
        if e.kind() == io::ErrorKind::UnexpectedEof && e.get_ref().is_none() {
            return ERR_UNEXPECTED_EOF.clone();
        }
        if e.get_ref().is_some_and(|inner| inner.is::<Error>()) {
            let inner = e.into_inner().expect("checked above");
            return *inner.downcast::<Error>().expect("checked above");
        }
        Error::from_value(IoError(e))
    }
}

/// For implementing `std::io` traits: an [Errno] becomes the OS error, anything
/// else is carried inside an `io::Error` and comes back out intact.
impl From<Error> for io::Error {
    fn from(e: Error) -> io::Error {
        if let Some(errno) = e.downcast_ref::<Errno>() {
            return io::Error::from_raw_os_error(errno.0);
        }
        io::Error::other(e)
    }
}

/// What the [errorf!](crate::errorf) macro accepts as a wrapped error.
pub trait ToError {
    fn to_error(&self) -> Error;
}

impl ToError for Error {
    fn to_error(&self) -> Error {
        self.clone()
    }
}

impl<T: ToError + ?Sized> ToError for &T {
    fn to_error(&self) -> Error {
        (**self).to_error()
    }
}

impl<T: ToError> ToError for LazyLock<T> {
    fn to_error(&self) -> Error {
        (**self).to_error()
    }
}

struct ErrorString(String);

impl fmt::Display for ErrorString {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl ErrorValue for ErrorString {}

/// Go's `errors.New`: a new error, distinct from every other.
pub fn new(text: impl Into<String>) -> Error {
    Error::from_value(ErrorString(text.into()))
}

struct Wrapped {
    msg: String,
    errs: Vec<Error>,
}

impl fmt::Display for Wrapped {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.msg)
    }
}

impl ErrorValue for Wrapped {
    fn unwrap(&self) -> Option<&Error> {
        match self.errs.as_slice() {
            [one] => Some(one),
            _ => None,
        }
    }
    fn unwrap_multi(&self) -> &[Error] {
        match self.errs.len() {
            1 => &[],
            _ => &self.errs,
        }
    }
}

/// What `fmt.Errorf` with `%w` builds: the message `msg`, wrapping `errs`.
/// One wrapped error unwraps with `Unwrap() error`, several with
/// `Unwrap() []error`, as in Go. Use the [errorf!](crate::errorf) macro.
pub fn wrap(msg: String, errs: Vec<Error>) -> Error {
    Error::from_value(Wrapped { msg, errs })
}

/// Go's `errors.Is`.
pub fn is(err: &Error, target: &Error) -> bool {
    if err == target || err.0.is(target) {
        return true;
    }
    err.children().iter().any(|e| is(e, target))
}

/// Go's `errors.As`: the first error of type `T` in the chain, depth first.
pub fn as_ref<T: ErrorValue>(err: &Error) -> Option<&T> {
    if let Some(t) = err.downcast_ref::<T>() {
        return Some(t);
    }
    err.children().iter().find_map(|e| as_ref::<T>(e))
}

/// Go's `errors.Unwrap`: only a single wrapped error, never a list.
pub fn unwrap(err: &Error) -> Option<Error> {
    err.0.unwrap().cloned()
}

struct Joined(Vec<Error>);

impl fmt::Display for Joined {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (i, e) in self.0.iter().enumerate() {
            if i > 0 {
                f.write_str("\n")?;
            }
            write!(f, "{e}")?;
        }
        Ok(())
    }
}

impl ErrorValue for Joined {
    fn unwrap_multi(&self) -> &[Error] {
        &self.0
    }
}

/// Go's `errors.Join`; pass only the non-nil errors. `None` when there are none.
pub fn join(errs: impl IntoIterator<Item = Error>) -> Option<Error> {
    let errs: Vec<Error> = errs.into_iter().collect();
    if errs.is_empty() {
        return None;
    }
    Some(Error::from_value(Joined(errs)))
}

/// `fs.ErrInvalid`, `os.ErrInvalid`.
pub static ERR_INVALID: LazyLock<Error> = LazyLock::new(|| new("invalid argument"));
/// `fs.ErrPermission`, `os.ErrPermission`.
pub static ERR_PERMISSION: LazyLock<Error> = LazyLock::new(|| new("permission denied"));
/// `fs.ErrExist`, `os.ErrExist`.
pub static ERR_EXIST: LazyLock<Error> = LazyLock::new(|| new("file already exists"));
/// `fs.ErrNotExist`, `os.ErrNotExist`.
pub static ERR_NOT_EXIST: LazyLock<Error> = LazyLock::new(|| new("file does not exist"));
/// `fs.ErrClosed`, `os.ErrClosed`.
pub static ERR_CLOSED: LazyLock<Error> = LazyLock::new(|| new("file already closed"));
/// `errors.ErrUnsupported`.
pub static ERR_UNSUPPORTED: LazyLock<Error> = LazyLock::new(|| new("unsupported operation"));
/// `io.EOF`.
pub static EOF: LazyLock<Error> = LazyLock::new(|| new("EOF"));
/// `io.ErrUnexpectedEOF`.
pub static ERR_UNEXPECTED_EOF: LazyLock<Error> = LazyLock::new(|| new("unexpected EOF"));
/// `io.ErrShortWrite`.
pub static ERR_SHORT_WRITE: LazyLock<Error> = LazyLock::new(|| new("short write"));

/// Go's `syscall.Errno`: an OS error number that prints Go's text for it.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub struct Errno(pub i32);

impl fmt::Display for Errno {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let text = usize::try_from(self.0)
            .ok()
            .and_then(|i| ERRNO_STRINGS.get(i))
            .filter(|s| !s.is_empty());
        match text {
            Some(s) => f.write_str(s),
            None => write!(f, "errno {}", self.0),
        }
    }
}

impl ErrorValue for Errno {
    fn is(&self, target: &Error) -> bool {
        let e = self.0;
        if target.ptr_eq(&ERR_PERMISSION) {
            e == libc::EACCES || e == libc::EPERM
        } else if target.ptr_eq(&ERR_EXIST) {
            e == libc::EEXIST || e == libc::ENOTEMPTY
        } else if target.ptr_eq(&ERR_NOT_EXIST) {
            e == libc::ENOENT
        } else if target.ptr_eq(&ERR_UNSUPPORTED) {
            e == libc::ENOSYS || e == libc::ENOTSUP || e == libc::EOPNOTSUPP
        } else {
            false
        }
    }
}

/// Go's `os.PathError` (`fs.PathError`): "op path: err".
#[derive(Clone, Debug)]
pub struct PathError {
    pub op: String,
    pub path: String,
    pub err: Error,
}

impl fmt::Display for PathError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} {}: {}", self.op, self.path, self.err)
    }
}

impl ErrorValue for PathError {
    fn unwrap(&self) -> Option<&Error> {
        Some(&self.err)
    }
}

/// Go's `os.LinkError`: "op old new: err".
#[derive(Clone, Debug)]
pub struct LinkError {
    pub op: String,
    pub old: String,
    pub new: String,
    pub err: Error,
}

impl fmt::Display for LinkError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} {} {}: {}", self.op, self.old, self.new, self.err)
    }
}

impl ErrorValue for LinkError {
    fn unwrap(&self) -> Option<&Error> {
        Some(&self.err)
    }
}

/// Go's `os.SyscallError`: "syscall: err".
#[derive(Clone, Debug)]
pub struct SyscallError {
    pub syscall: String,
    pub err: Error,
}

impl fmt::Display for SyscallError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.syscall, self.err)
    }
}

impl ErrorValue for SyscallError {
    fn unwrap(&self) -> Option<&Error> {
        Some(&self.err)
    }
}

/// An `io::Error` that carries no OS error number (made by Rust code, not
/// the OS). Its kind matches the `fs` sentinels.
#[derive(Debug)]
pub struct IoError(pub io::Error);

impl fmt::Display for IoError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.0, f)
    }
}

impl ErrorValue for IoError {
    fn is(&self, target: &Error) -> bool {
        let want = match self.0.kind() {
            io::ErrorKind::NotFound => &*ERR_NOT_EXIST,
            io::ErrorKind::AlreadyExists | io::ErrorKind::DirectoryNotEmpty => &*ERR_EXIST,
            io::ErrorKind::PermissionDenied => &*ERR_PERMISSION,
            io::ErrorKind::Unsupported => &*ERR_UNSUPPORTED,
            io::ErrorKind::InvalidInput => &*ERR_INVALID,
            io::ErrorKind::UnexpectedEof => &*ERR_UNEXPECTED_EOF,
            _ => return false,
        };
        target.ptr_eq(want)
    }
}

/// The error under a [PathError], [LinkError] or [SyscallError], one level
/// deep, as Go's `os.underlyingError`.
fn underlying(err: &Error) -> &Error {
    if let Some(e) = err.downcast_ref::<PathError>() {
        &e.err
    } else if let Some(e) = err.downcast_ref::<LinkError>() {
        &e.err
    } else if let Some(e) = err.downcast_ref::<SyscallError>() {
        &e.err
    } else {
        err
    }
}

fn underlying_is(err: &Error, target: &Error) -> bool {
    let err = underlying(err);
    err == target || err.downcast_ref::<Errno>().is_some_and(|e| e.is(target))
}

/// Go's `os.IsNotExist`. Unlike [is], it does not look through `%w` wrapping.
pub fn is_not_exist(err: &Error) -> bool {
    underlying_is(err, &ERR_NOT_EXIST)
}

/// Go's `os.IsExist`. Unlike [is], it does not look through `%w` wrapping.
pub fn is_exist(err: &Error) -> bool {
    underlying_is(err, &ERR_EXIST)
}

/// Go's `os.IsPermission`. Unlike [is], it does not look through `%w` wrapping.
pub fn is_permission(err: &Error) -> bool {
    underlying_is(err, &ERR_PERMISSION)
}
