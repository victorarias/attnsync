//! What the fakes of this crate add to `protocol::mocks::FakeMethod`.
//!
//! `FakeMethod::invoke` answers an unconfigured call with `Zero::zero()`, Go's
//! zero value. Protocol implements `Zero` for the results its own fakes
//! need (`()`, `bool`, `Result<(), Error>` ...); those of model's fakes keep
//! a plain `FakeMethod`. The other results are std types around foreign
//! types (`Result<db::Counts, Error>`, `HashMap<String, Error>`), for which
//! the orphan rule forbids implementing protocol's `Zero` here: those fakes
//! store their result wrapped in the local `Ret`, which takes its zero value
//! from the local `ZeroValue`.

use std::collections::HashMap;
use std::convert::Infallible;
use std::sync::Arc;

use go::chan::Receiver;
use go::errors::Error;
use go::iter::Seq;
use go::time::Time;
use protocol::mocks::{FakeMethod, Zero};

/// A faked method whose result is `R`: `A` is the tuple of its arguments.
pub(crate) type Fake<A, R> = FakeMethod<A, Ret<R>>;

/// A fake's stored result.
#[derive(Clone)]
pub struct Ret<R>(pub R);

impl<R: ZeroValue> Zero for Ret<R> {
    fn zero() -> Ret<R> {
        Ret(R::zero_value())
    }
}

/// Go's zero value of a fake's result.
pub trait ZeroValue {
    fn zero_value() -> Self;
}

impl ZeroValue for () {
    fn zero_value() {}
}
impl ZeroValue for String {
    fn zero_value() -> String {
        String::new()
    }
}
impl ZeroValue for bool {
    fn zero_value() -> bool {
        false
    }
}
impl ZeroValue for i64 {
    fn zero_value() -> i64 {
        0
    }
}
impl ZeroValue for Time {
    fn zero_value() -> Time {
        Time::default()
    }
}
/// A nil channel: never ready.
impl ZeroValue for Receiver<Infallible> {
    fn zero_value() -> Receiver<Infallible> {
        go::chan::never()
    }
}
/// A nil error alongside the zero value.
impl<T: ZeroValue> ZeroValue for Result<T, Error> {
    fn zero_value() -> Result<T, Error> {
        Ok(T::zero_value())
    }
}
/// A nil pointer or interface.
impl<T> ZeroValue for Option<T> {
    fn zero_value() -> Option<T> {
        None
    }
}
/// A nil slice.
impl<T> ZeroValue for Vec<T> {
    fn zero_value() -> Vec<T> {
        Vec::new()
    }
}
/// A nil map.
impl<K, V> ZeroValue for HashMap<K, V> {
    fn zero_value() -> HashMap<K, V> {
        HashMap::new()
    }
}
impl<A: ZeroValue, B: ZeroValue> ZeroValue for (A, B) {
    fn zero_value() -> (A, B) {
        (A::zero_value(), B::zero_value())
    }
}
impl<A: ZeroValue, B: ZeroValue, C: ZeroValue> ZeroValue for (A, B, C) {
    fn zero_value() -> (A, B, C) {
        (A::zero_value(), B::zero_value(), C::zero_value())
    }
}
impl ZeroValue for db::Counts {
    fn zero_value() -> db::Counts {
        db::Counts::default()
    }
}
impl ZeroValue for crate::FolderCompletion {
    fn zero_value() -> crate::FolderCompletion {
        crate::FolderCompletion::default()
    }
}
impl ZeroValue for crate::FolderSummary {
    fn zero_value() -> crate::FolderSummary {
        crate::FolderSummary::default()
    }
}
/// Go's zero value is a nil `RequestResponse`, which the caller dereferences;
/// there is no nil `Arc`, so the unconfigured call panics where Go's caller
/// would.
impl ZeroValue for Arc<dyn protocol::RequestResponse> {
    fn zero_value() -> Arc<dyn protocol::RequestResponse> {
        panic!("mocks: Request called without a configured RequestResponse (Go returns nil)")
    }
}

/// Builds the iterator a Seq-returning fake answers with from its stored
/// items and error (a Seq is FnOnce and not Send, so it cannot be stored).
pub(crate) fn seq_of<'a, T: 'a>(
    (items, err): (Vec<T>, Option<Error>),
) -> (Seq<'a, T>, db::ErrFn<'a>) {
    (
        go::iter::from_iter(items),
        Box::new(move || match err {
            Some(err) => Err(err),
            None => Ok(()),
        }),
    )
}

/// Writes counterfeiter's five accessors for one method of a fake, as
/// protocol's mocks do: `plain` for a `FakeMethod` whose result has
/// protocol's `Zero`, else for a `Fake`, wrapping results in `Ret`.
macro_rules! accessors {
    (plain $field:ident: ($($aty:ty),*) -> $ret:ty {
        calls: $calls:ident,
        call_count: $count:ident,
        args_for_call: $args:ident,
        returns: $returns:ident,
        returns_on_call: $on_call:ident $(,)?
    }) => {
        #[allow(clippy::unused_unit)]
        pub fn $calls(&self, stub: impl Fn(($($aty,)*)) -> $ret + Send + Sync + 'static) {
            self.$field.calls(stub)
        }
        pub fn $count(&self) -> usize {
            self.$field.call_count()
        }
        pub fn $args(&self, i: usize) -> ($($aty,)*) {
            self.$field.args_for_call(i)
        }
        #[allow(clippy::unused_unit)]
        pub fn $returns(&self, ret: $ret) {
            self.$field.returns(ret)
        }
        #[allow(clippy::unused_unit)]
        pub fn $on_call(&self, i: usize, ret: $ret) {
            self.$field.returns_on_call(i, ret)
        }
    };
    ($field:ident: ($($aty:ty),*) -> $ret:ty {
        calls: $calls:ident,
        call_count: $count:ident,
        args_for_call: $args:ident,
        returns: $returns:ident,
        returns_on_call: $on_call:ident $(,)?
    }) => {
        #[allow(clippy::unused_unit)]
        pub fn $calls(&self, stub: impl Fn(($($aty,)*)) -> $ret + Send + Sync + 'static) {
            self.$field.calls(move |args| $crate::mocks::fake::Ret(stub(args)))
        }
        pub fn $count(&self) -> usize {
            self.$field.call_count()
        }
        pub fn $args(&self, i: usize) -> ($($aty,)*) {
            self.$field.args_for_call(i)
        }
        #[allow(clippy::unused_unit)]
        pub fn $returns(&self, ret: $ret) {
            self.$field.returns($crate::mocks::fake::Ret(ret))
        }
        #[allow(clippy::unused_unit)]
        pub fn $on_call(&self, i: usize, ret: $ret) {
            self.$field.returns_on_call(i, $crate::mocks::fake::Ret(ret))
        }
    };
}
pub(crate) use accessors;
