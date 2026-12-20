// Conversion of lib/sliceutil/sliceutil.go.

/// RemoveAndZero removes the element at index i from slice s and returns the
/// resulting slice. The slice ordering is preserved; the last slice element
/// is zeroed before shrinking.
///
/// In Rust the removed element is dropped, which is what zeroing it does
/// for Go's garbage collector.
pub fn remove_and_zero<E>(mut s: Vec<E>, i: usize) -> Vec<E> {
    s.remove(i);
    s
}

pub fn map<E, R>(s: &[E], f: impl FnMut(&E) -> R) -> Vec<R> {
    s.iter().map(f).collect()
}
