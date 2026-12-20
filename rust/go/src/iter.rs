//! Go's `iter.Seq` and `iter.Seq2`: push iterators. The function calls
//! `yield` for each element and stops when `yield` returns false.
//!
//! Prefer a Rust `Iterator` where the producer can be written as one; these
//! types exist for producers that hold a lock or a transaction while yielding.

/// Go's `iter.Seq[T]`.
pub type Seq<'a, T> = Box<dyn FnOnce(&mut dyn FnMut(T) -> bool) + 'a>;

/// Go's `iter.Seq2[K, V]`.
pub type Seq2<'a, K, V> = Box<dyn FnOnce(&mut dyn FnMut(K, V) -> bool) + 'a>;

/// A [Seq] over an iterator's items.
pub fn from_iter<'a, T: 'a>(it: impl IntoIterator<Item = T> + 'a) -> Seq<'a, T> {
    Box::new(move |yield_: &mut dyn FnMut(T) -> bool| {
        for v in it {
            if !yield_(v) {
                return;
            }
        }
    })
}

/// Go's `slices.Collect(seq)`.
pub fn collect<T>(seq: Seq<'_, T>) -> Vec<T> {
    let mut out = Vec::new();
    seq(&mut |v| {
        out.push(v);
        true
    });
    out
}

/// Collects a [Seq2] into pairs.
pub fn collect2<K, V>(seq: Seq2<'_, K, V>) -> Vec<(K, V)> {
    let mut out = Vec::new();
    seq(&mut |k, v| {
        out.push((k, v));
        true
    });
    out
}
