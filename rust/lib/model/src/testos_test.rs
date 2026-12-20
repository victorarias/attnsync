// Conversion of lib/model/testos_test.go.

use go::errors::Error;

/// Go's `must(t, err)`: fails the test on an error.
#[track_caller]
pub(crate) fn must(err: Result<(), Error>) {
    if let Err(err) = err {
        panic!("{}", err);
    }
}

/// Go's `mustV(v, err)`.
#[track_caller]
pub(crate) fn must_v<T>(r: Result<T, Error>) -> T {
    match r {
        Ok(v) => v,
        Err(err) => panic!("{}", err),
    }
}
