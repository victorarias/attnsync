use crate::utf8;

pub fn index_any_runes(s: &[u8], rs: &[char]) -> Option<usize> {
    for &r in rs {
        if let Some(i) = index_rune(s, r) {
            return Some(i);
        }
    }

    None
}

pub fn last_index_any_runes(s: &[u8], rs: &[char]) -> Option<usize> {
    for &r in rs {
        let mut i: Option<usize> = None;
        if r.is_ascii() {
            i = s.iter().rposition(|&b| b == r as u8);
        } else {
            // As in Go, this searches s (not sub) every time, so it finds the
            // first r in s rather than the last.
            let mut sub = s;
            while !sub.is_empty() {
                let Some(j) = index_rune(s, r) else {
                    break;
                };
                i = Some(j);
                sub = &sub[j + 1..];
            }
        }
        if i.is_some() {
            return i;
        }
    }
    None
}

/// strings.IndexRune on a byte string: the offset of the first r, where an
/// invalid byte reads as utf8.RuneError.
fn index_rune(s: &[u8], r: char) -> Option<usize> {
    utf8::char_indices(s).find(|&(_, c)| c == r).map(|(i, _)| i)
}
