//! Go's `unicode/utf8` decoding on byte strings, for the glob packages.
//!
//! The matchers work on a Go `string`, which is bytes: a glob cuts its input
//! at byte offsets computed from rune counts, which can fall inside a rune,
//! and Go then reads the invalid bytes as `utf8.RuneError`, one byte wide.
//! This module gives the same reading of a `&[u8]`. It is not in Go's
//! package; it stands in for `unicode/utf8` until the shared `go` crate has
//! one (see NOTES.md).

/// utf8.RuneError, U+FFFD.
pub const RUNE_ERROR: char = '\u{FFFD}';

/// utf8.DecodeRune: the first rune of s and its width in bytes. An empty s
/// gives (RuneError, 0); an invalid or truncated encoding gives
/// (RuneError, 1).
pub fn decode_rune(s: &[u8]) -> (char, usize) {
    if s.is_empty() {
        return (RUNE_ERROR, 0);
    }
    let window = &s[..s.len().min(4)];
    let valid = match std::str::from_utf8(window) {
        Ok(v) => v,
        Err(e) => std::str::from_utf8(&window[..e.valid_up_to()]).unwrap_or_default(),
    };
    match valid.chars().next() {
        Some(r) => (r, r.len_utf8()),
        None => (RUNE_ERROR, 1),
    }
}

/// Go's `for i, r := range s` over a string: each rune's byte offset and the
/// rune, an invalid byte reading as RuneError one byte wide.
pub fn char_indices(s: &[u8]) -> impl Iterator<Item = (usize, char)> + '_ {
    let mut pos = 0;
    std::iter::from_fn(move || {
        if pos >= s.len() {
            return None;
        }
        let (r, w) = decode_rune(&s[pos..]);
        let i = pos;
        pos += w;
        Some((i, r))
    })
}
