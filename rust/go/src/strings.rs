//! Go's `strings` and `bytes` helpers whose std counterparts behave
//! differently. Where std matches Go (`starts_with`, `contains`, `find`,
//! `split` on a non-empty separator, `replace`, `trim` of whitespace…), use std.

/// Go's `unicode.ToLower` (simple case mapping, one character to one).
pub fn to_lower_rune(c: char) -> char {
    if c == '\u{130}' {
        return 'i';
    }
    let mut it = c.to_lowercase();
    match (it.next(), it.next()) {
        (Some(l), None) => l,
        _ => c,
    }
}

/// Go's `unicode.ToUpper` (simple case mapping, one character to one).
pub fn to_upper_rune(c: char) -> char {
    let mut it = c.to_uppercase();
    match (it.next(), it.next()) {
        (Some(u), None) => u,
        // Characters whose full uppercase is several characters keep
        // themselves, except the Greek iota-subscript letters, whose simple
        // uppercase is the titlecase letter.
        _ => match u32::from(c) {
            0x1f80..=0x1f87 | 0x1f90..=0x1f97 | 0x1fa0..=0x1fa7 => {
                char::from_u32(u32::from(c) + 8).unwrap_or(c)
            }
            0x1fb3 => '\u{1fbc}',
            0x1fc3 => '\u{1fcc}',
            0x1ff3 => '\u{1ffc}',
            _ => c,
        },
    }
}

/// Go's `strings.ToLower`: maps each character on its own (no final-sigma
/// rule, no expansion).
pub fn to_lower(s: &str) -> String {
    s.chars().map(to_lower_rune).collect()
}

/// Go's `strings.ToUpper`: maps each character on its own (`ß` stays `ß`).
pub fn to_upper(s: &str) -> String {
    s.chars().map(to_upper_rune).collect()
}

/// The representative of a character's simple case-folding orbit.
fn fold(c: char) -> char {
    match c {
        // Dotted capital I and dotless small i fold only to themselves.
        '\u{130}' | '\u{131}' => c,
        _ => to_lower_rune(to_upper_rune(c)),
    }
}

/// Go's `strings.EqualFold`: equal under simple Unicode case folding.
pub fn equal_fold(s: &str, t: &str) -> bool {
    let mut a = s.chars();
    let mut b = t.chars();
    loop {
        match (a.next(), b.next()) {
            (None, None) => return true,
            (Some(x), Some(y)) => {
                if x != y && fold(x) != fold(y) {
                    return false;
                }
            }
            _ => return false,
        }
    }
}

/// Go's `strings.Trim(s, cutset)`.
pub fn trim<'a>(s: &'a str, cutset: &str) -> &'a str {
    s.trim_matches(|c| cutset.contains(c))
}

/// Go's `strings.TrimLeft(s, cutset)`.
pub fn trim_left<'a>(s: &'a str, cutset: &str) -> &'a str {
    s.trim_start_matches(|c| cutset.contains(c))
}

/// Go's `strings.TrimRight(s, cutset)`.
pub fn trim_right<'a>(s: &'a str, cutset: &str) -> &'a str {
    s.trim_end_matches(|c| cutset.contains(c))
}

/// Go's `strings.TrimSpace`: Go's notion of space (`unicode.IsSpace`).
pub fn trim_space(s: &str) -> &str {
    s.trim_matches(is_space)
}

/// Go's `unicode.IsSpace`.
pub fn is_space(c: char) -> bool {
    matches!(
        c,
        '\t' | '\n' | '\u{b}' | '\u{c}' | '\r' | ' ' | '\u{85}' | '\u{a0}'
    ) || (c as u32 > 0xff && c.is_whitespace())
}

/// Go's `strings.Fields`: splits around runs of Go spaces.
pub fn fields(s: &str) -> Vec<&str> {
    s.split(is_space).filter(|f| !f.is_empty()).collect()
}

/// Go's `strings.IndexAny(s, chars)`: byte offset of the first character of
/// `s` found in `chars`.
pub fn index_any(s: &str, chars: &str) -> Option<usize> {
    s.find(|c| chars.contains(c))
}

/// Go's `strings.LastIndexAny(s, chars)`.
pub fn last_index_any(s: &str, chars: &str) -> Option<usize> {
    s.rfind(|c| chars.contains(c))
}

/// Go's `strings.ContainsAny(s, chars)`.
pub fn contains_any(s: &str, chars: &str) -> bool {
    index_any(s, chars).is_some()
}

/// Go's `strings.Count`: non-overlapping instances; an empty `sep` counts
/// characters plus one.
pub fn count(s: &str, sep: &str) -> usize {
    if sep.is_empty() {
        return s.chars().count() + 1;
    }
    s.matches(sep).count()
}

/// Go's `strings.Split`: an empty separator splits into characters.
pub fn split<'a>(s: &'a str, sep: &str) -> Vec<&'a str> {
    split_n(s, sep, -1)
}

/// Go's `strings.SplitN`: `n < 0` all, `n == 0` none, else at most `n` parts.
pub fn split_n<'a>(s: &'a str, sep: &str, n: i64) -> Vec<&'a str> {
    if n == 0 {
        return Vec::new();
    }
    if sep.is_empty() {
        let mut out: Vec<&str> = Vec::new();
        let mut rest = s;
        while !rest.is_empty() {
            if n > 0 && out.len() as i64 == n - 1 {
                out.push(rest);
                return out;
            }
            let len = rest.chars().next().map_or(0, char::len_utf8);
            out.push(&rest[..len]);
            rest = &rest[len..];
        }
        return out;
    }
    if n < 0 {
        return s.split(sep).collect();
    }
    s.splitn(n as usize, sep).collect()
}
