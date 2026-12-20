//! What counterfeiter generates for every method, written once: the
//! recorded arguments, the stub, and the canned return values.

use std::collections::HashMap;
use std::convert::Infallible;
use std::sync::Arc;

use go::chan::Receiver;
use go::errors::Error;
use go::time::Time;
use parking_lot::Mutex;

use crate::{Addr, DeviceID, Statistics};

/// The value a fake returns when nothing is configured: Go's zero value.
pub trait Zero {
    fn zero() -> Self;
}

impl Zero for () {
    fn zero() {}
}
impl Zero for String {
    fn zero() -> String {
        String::new()
    }
}
impl Zero for bool {
    fn zero() -> bool {
        false
    }
}
impl Zero for i64 {
    fn zero() -> i64 {
        0
    }
}
impl Zero for Time {
    fn zero() -> Time {
        Time::default()
    }
}
impl Zero for DeviceID {
    fn zero() -> DeviceID {
        DeviceID::default()
    }
}
impl Zero for Statistics {
    fn zero() -> Statistics {
        Statistics::default()
    }
}
/// A nil channel: never ready.
impl Zero for Receiver<Infallible> {
    fn zero() -> Receiver<Infallible> {
        go::chan::never()
    }
}
/// A nil `net.Addr`.
impl Zero for Option<Arc<dyn Addr>> {
    fn zero() -> Option<Arc<dyn Addr>> {
        None
    }
}
/// A nil error.
impl Zero for Result<(), Error> {
    fn zero() -> Result<(), Error> {
        Ok(())
    }
}
/// A nil slice and a nil error.
impl Zero for Result<Vec<u8>, Error> {
    fn zero() -> Result<Vec<u8>, Error> {
        Ok(Vec::new())
    }
}

type Stub<A, R> = Arc<dyn Fn(A) -> R + Send + Sync>;

struct State<A, R> {
    stub: Option<Stub<A, R>>,
    args_for_call: Vec<A>,
    returns: Option<R>,
    returns_on_call: HashMap<usize, R>,
}

/// One faked method: `A` is the tuple of its arguments, `R` its result.
pub struct FakeMethod<A, R> {
    state: Mutex<State<A, R>>,
}

impl<A, R> Default for FakeMethod<A, R> {
    fn default() -> Self {
        FakeMethod {
            state: Mutex::new(State {
                stub: None,
                args_for_call: Vec::new(),
                returns: None,
                returns_on_call: HashMap::new(),
            }),
        }
    }
}

impl<A: Clone, R: Clone + Zero> FakeMethod<A, R> {
    /// The faked method itself: records the arguments, then calls the stub,
    /// or returns the value set for this call or for every call.
    pub fn invoke(&self, args: A) -> R {
        let (stub, specific, fallback) = {
            let mut s = self.state.lock();
            let n = s.args_for_call.len();
            let specific = s.returns_on_call.get(&n).cloned();
            s.args_for_call.push(args.clone());
            (s.stub.clone(), specific, s.returns.clone())
        };
        if let Some(stub) = stub {
            return stub(args);
        }
        if let Some(ret) = specific {
            return ret;
        }
        fallback.unwrap_or_else(R::zero)
    }

    /// Go's `XCallCount()`.
    pub fn call_count(&self) -> usize {
        self.state.lock().args_for_call.len()
    }

    /// Go's `XCalls(stub)`.
    pub fn calls(&self, stub: impl Fn(A) -> R + Send + Sync + 'static) {
        self.state.lock().stub = Some(Arc::new(stub));
    }

    /// Go's `XArgsForCall(i)`.
    pub fn args_for_call(&self, i: usize) -> A {
        self.state.lock().args_for_call[i].clone()
    }

    /// Go's `XReturns(…)`: clears the stub.
    pub fn returns(&self, ret: R) {
        let mut s = self.state.lock();
        s.stub = None;
        s.returns = Some(ret);
    }

    /// Go's `XReturnsOnCall(i, …)`: clears the stub.
    pub fn returns_on_call(&self, i: usize, ret: R) {
        let mut s = self.state.lock();
        s.stub = None;
        s.returns_on_call.insert(i, ret);
    }
}

/// Writes counterfeiter's five accessors for one method of a fake.
macro_rules! fake_accessors {
    ($field:ident: ($($aty:ty),*) -> $ret:ty {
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
}
pub(crate) use fake_accessors;
