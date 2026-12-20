pub fn index(s: &[char], needle: &[char]) -> Option<usize> {
    let (ls, ln) = (s.len(), needle.len());

    if ln == 0 {
        return Some(0);
    } else if ln == 1 {
        return index_rune(s, needle[0]);
    } else if ln == ls {
        if equal(s, needle) {
            return Some(0);
        }
        return None;
    } else if ln > ls {
        return None;
    }

    'head: for i in 0..=ls - ln {
        for y in 0..ln {
            if s[i + y] != needle[y] {
                continue 'head;
            }
        }

        return Some(i);
    }

    None
}

pub fn last_index(s: &[char], needle: &[char]) -> Option<usize> {
    let (ls, ln) = (s.len(), needle.len());

    if ln == 0 {
        if ls == 0 {
            return Some(0);
        }
        return Some(ls);
    } else if ln == 1 {
        return index_last_rune(s, needle[0]);
    } else if ln == ls {
        if equal(s, needle) {
            return Some(0);
        }
        return None;
    } else if ln > ls {
        return None;
    }

    // Go: for i := ls - 1; i >= 0 && i >= ln; i--
    'head: for i in (ln..ls).rev() {
        for y in (0..ln).rev() {
            if s[i - (ln - y - 1)] != needle[y] {
                continue 'head;
            }
        }

        return Some(i - ln + 1);
    }

    None
}

/// IndexAny returns the index of the first instance of any Unicode code point
/// from chars in s, or None if no Unicode code point from chars is present in s.
pub fn index_any(s: &[char], chars: &[char]) -> Option<usize> {
    if !chars.is_empty() {
        for (i, c) in s.iter().enumerate() {
            for m in chars {
                if c == m {
                    return Some(i);
                }
            }
        }
    }
    None
}

pub fn contains(s: &[char], needle: &[char]) -> bool {
    index(s, needle).is_some()
}

pub fn max(s: &[char]) -> char {
    let mut max = '\0';
    for &r in s {
        if r > max {
            max = r;
        }
    }

    max
}

/// Min returns the smallest rune in s, or None for an empty s (Go: -1).
pub fn min(s: &[char]) -> Option<char> {
    let mut min: Option<char> = None;
    for &r in s {
        match min {
            None => {
                min = Some(r);
                continue;
            }
            Some(m) if r < m => min = Some(r),
            Some(_) => {}
        }
    }

    min
}

pub fn index_rune(s: &[char], r: char) -> Option<usize> {
    for (i, &c) in s.iter().enumerate() {
        if c == r {
            return Some(i);
        }
    }
    None
}

pub fn index_last_rune(s: &[char], r: char) -> Option<usize> {
    s.iter().rposition(|&c| c == r)
}

pub fn equal(a: &[char], b: &[char]) -> bool {
    a == b
}

/// HasPrefix tests whether the string s begins with prefix.
pub fn has_prefix(s: &[char], prefix: &[char]) -> bool {
    s.len() >= prefix.len() && equal(&s[0..prefix.len()], prefix)
}

/// HasSuffix tests whether the string s ends with suffix.
pub fn has_suffix(s: &[char], suffix: &[char]) -> bool {
    s.len() >= suffix.len() && equal(&s[s.len() - suffix.len()..], suffix)
}
