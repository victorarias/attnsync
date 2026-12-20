// Conversion of internal/itererr/itererr.go.

use std::cell::RefCell;
use std::rc::Rc;

use go::errors::Error;
use go::iter::Seq;

/// Go's `func() error` that reports how an iteration ended, as the database
/// returns it beside its iterator.
pub type ErrFn<'a> = Box<dyn FnOnce() -> Result<(), Error> + 'a>;

/// Collect returns a slice of the items from the iterator, plus the error if
/// any.
pub fn collect<T>(
    it: Seq<'_, T>,
    err_fn: impl FnOnce() -> Result<(), Error>,
) -> Result<Vec<T>, Error> {
    let mut s = Vec::new();
    it(&mut |v| {
        s.push(v);
        true
    });
    err_fn()?;
    Ok(s)
}

/// Zip interleaves the iterator value with the error. The iteration ends
/// after a non-nil error.
pub fn zip<'a, T: 'a>(
    it: Seq<'a, T>,
    err_fn: impl FnOnce() -> Result<(), Error> + 'a,
) -> Seq<'a, Result<T, Error>> {
    Box::new(move |yield_: &mut dyn FnMut(Result<T, Error>) -> bool| {
        let mut stopped = false;
        it(&mut |v| {
            if !yield_(Ok(v)) {
                stopped = true;
                return false;
            }
            true
        });
        // Go yields the error even after the consumer stopped, which Go's
        // runtime turns into a panic; here a stopped consumer is not called
        // again.
        if let Err(err) = err_fn()
            && !stopped
        {
            yield_(Err(err));
        }
    })
}

/// Map returns a new iterator by applying the map function, while respecting
/// the error function. Additionally, the map function can return an error if
/// its own.
pub fn map<'a, A: 'a, B: 'a>(
    i: Seq<'a, A>,
    err_fn: impl FnOnce() -> Result<(), Error> + 'a,
    mut map_fn: impl FnMut(A) -> Result<B, Error> + 'a,
) -> (Seq<'a, B>, ErrFn<'a>) {
    let ret_err: Rc<RefCell<Option<Error>>> = Rc::new(RefCell::new(None));
    let seq_err = ret_err.clone();
    (
        Box::new(move |yield_: &mut dyn FnMut(B) -> bool| {
            i(&mut |v| match map_fn(v) {
                Err(err) => {
                    *seq_err.borrow_mut() = Some(err);
                    false
                }
                Ok(mapped) => yield_(mapped),
            });
        }),
        Box::new(move || {
            err_fn()?;
            match ret_err.borrow_mut().take() {
                Some(err) => Err(err),
                None => Ok(()),
            }
        }),
    )
}

/// Map returns a new iterator by applying the map function, while respecting
/// the error function. Additionally, the map function can return an error if
/// its own.
pub fn map2<'a, A: 'a, B: 'a, C: 'a>(
    i: Seq<'a, A>,
    err_fn: impl FnOnce() -> Result<(), Error> + 'a,
    mut map_fn: impl FnMut(A) -> Result<(B, C), Error> + 'a,
) -> (go::iter::Seq2<'a, B, C>, ErrFn<'a>) {
    let ret_err: Rc<RefCell<Option<Error>>> = Rc::new(RefCell::new(None));
    let seq_err = ret_err.clone();
    (
        Box::new(move |yield_: &mut dyn FnMut(B, C) -> bool| {
            i(&mut |v| match map_fn(v) {
                Err(err) => {
                    *seq_err.borrow_mut() = Some(err);
                    false
                }
                Ok((ma, mb)) => yield_(ma, mb),
            });
        }),
        Box::new(move || {
            err_fn()?;
            match ret_err.borrow_mut().take() {
                Some(err) => Err(err),
                None => Ok(()),
            }
        }),
    )
}
