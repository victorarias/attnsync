//! `errorf!`, `attr!` and `defer!`.

/// `fmt.Errorf` with `%w`: `errorf!(err; "reading {}: {}", name, err)`.
///
/// The errors before the `;` are the ones the `%w` verbs wrap, in order;
/// the rest is a `format!`. `errors::is` and `errors::as_ref` see through it.
/// Without `%w`, use `errors::new(format!(…))`.
#[macro_export]
macro_rules! errorf {
    ($($err:expr),+ ; $($fmt:tt)+) => {
        $crate::errors::wrap(
            ::std::format!($($fmt)+),
            ::std::vec![$($crate::errors::ToError::to_error(&$err)),+],
        )
    };
}

/// `slog.Any("k", v)` and its typed siblings: `attr!("k", v)` makes an
/// `slog::Attr` from anything that converts into an `slog::Value`.
#[macro_export]
macro_rules! attr {
    ($key:expr, $value:expr $(,)?) => {
        $crate::slog::Attr::new($key, $value)
    };
}

/// Go's `defer`: `defer!(f.close());` runs the statement when the enclosing
/// scope ends, in reverse order of the `defer!`s, also when unwinding.
#[macro_export]
macro_rules! defer {
    ($($body:tt)*) => {
        let _defer_guard = $crate::macros::DeferGuard::new(|| { $($body)*; });
    };
}

/// Runs a closure when dropped. What `defer!` expands to.
pub struct DeferGuard<F: FnOnce()>(Option<F>);

impl<F: FnOnce()> DeferGuard<F> {
    pub fn new(f: F) -> DeferGuard<F> {
        DeferGuard(Some(f))
    }
}

impl<F: FnOnce()> Drop for DeferGuard<F> {
    fn drop(&mut self) {
        if let Some(f) = self.0.take() {
            f();
        }
    }
}
