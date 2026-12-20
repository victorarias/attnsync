//! Go's `strconv` functions whose output Go code prints: `Quote` (and `%q`),
//! `FormatFloat(f, 'g', -1, 64)` (and `%v` of a float), `Atoi`.

use std::fmt;
use std::sync::LazyLock;

use crate::errors::{self, Error, ErrorValue};
use crate::path::decode_rune;

/// `strconv.ErrSyntax`.
pub static ERR_SYNTAX: LazyLock<Error> = LazyLock::new(|| errors::new("invalid syntax"));
/// `strconv.ErrRange`.
pub static ERR_RANGE: LazyLock<Error> = LazyLock::new(|| errors::new("value out of range"));

/// Go's `strconv.NumError`.
#[derive(Clone, Debug)]
pub struct NumError {
    pub func: String,
    pub num: String,
    pub err: Error,
}

impl fmt::Display for NumError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "strconv.{}: parsing {}: {}",
            self.func,
            quote(&self.num),
            self.err
        )
    }
}

impl ErrorValue for NumError {
    fn unwrap(&self) -> Option<&Error> {
        Some(&self.err)
    }
}

/// Go's `strconv.Atoi`: an optional sign and decimal digits.
pub fn atoi(s: &str) -> Result<i64, Error> {
    let num_err = |err: &Error| {
        Error::from_value(NumError {
            func: "Atoi".to_string(),
            num: s.to_string(),
            err: err.clone(),
        })
    };
    let (neg, digits) = match s.as_bytes().first() {
        Some(b'+') => (false, &s[1..]),
        Some(b'-') => (true, &s[1..]),
        _ => (false, s),
    };
    if digits.is_empty() || !digits.bytes().all(|c| c.is_ascii_digit()) {
        return Err(num_err(&ERR_SYNTAX));
    }
    let mut v: i128 = 0;
    for c in digits.bytes() {
        v = v * 10 + i128::from(c - b'0');
        if v > i128::from(i64::MAX) + 1 {
            return Err(num_err(&ERR_RANGE));
        }
    }
    let v = if neg { -v } else { v };
    i64::try_from(v).map_err(|_| num_err(&ERR_RANGE))
}

/// Go's `strconv.Quote` (what `%q` prints for a string).
pub fn quote(s: &str) -> String {
    quote_bytes(s.as_bytes())
}

/// Go's `strconv.Quote` of bytes that need not be UTF-8: invalid bytes print
/// as `\xNN`.
pub fn quote_bytes(s: &[u8]) -> String {
    const LOWERHEX: &[u8] = b"0123456789abcdef";
    let mut buf = String::with_capacity(s.len() + 2);
    buf.push('"');
    let mut i = 0;
    while i < s.len() {
        let (r, width) = decode_rune(&s[i..]);
        if width == 1 && r == 0xFFFD {
            buf.push_str("\\x");
            buf.push(LOWERHEX[(s[i] >> 4) as usize] as char);
            buf.push(LOWERHEX[(s[i] & 0xf) as usize] as char);
            i += 1;
            continue;
        }
        i += width;
        let c = char::from_u32(r).unwrap_or('\u{fffd}');
        if c == '"' || c == '\\' {
            buf.push('\\');
            buf.push(c);
            continue;
        }
        if is_print(c) {
            buf.push(c);
            continue;
        }
        match c {
            '\u{7}' => buf.push_str("\\a"),
            '\u{8}' => buf.push_str("\\b"),
            '\u{c}' => buf.push_str("\\f"),
            '\n' => buf.push_str("\\n"),
            '\r' => buf.push_str("\\r"),
            '\t' => buf.push_str("\\t"),
            '\u{b}' => buf.push_str("\\v"),
            _ if c < ' ' || c == '\u{7f}' => buf.push_str(&format!("\\x{:02x}", c as u32)),
            _ if (c as u32) < 0x10000 => buf.push_str(&format!("\\u{:04x}", c as u32)),
            _ => buf.push_str(&format!("\\U{:08x}", c as u32)),
        }
    }
    buf.push('"');
    buf
}

/// Go's `strconv.IsPrint`: letters, marks, numbers, punctuation, symbols and
/// the ASCII space. Approximated without Unicode category tables: controls,
/// spaces other than U+0020, format characters, private use and
/// noncharacters are not printable; unassigned code points count as printable.
pub fn is_print(c: char) -> bool {
    if c == ' ' {
        return true;
    }
    if c.is_control() || c.is_whitespace() {
        return false;
    }
    let u = c as u32;
    let format = matches!(
        u,
        0xad | 0x600..=0x605
            | 0x61c
            | 0x6dd
            | 0x70f
            | 0x890..=0x891
            | 0x8e2
            | 0x180e
            | 0x200b..=0x200f
            | 0x202a..=0x202e
            | 0x2060..=0x2064
            | 0x2066..=0x206f
            | 0xfeff
            | 0xfff9..=0xfffb
            | 0x110bd
            | 0x110cd
            | 0x13430..=0x1343f
            | 0x1bca0..=0x1bca3
            | 0x1d173..=0x1d17a
            | 0xe0001
            | 0xe0020..=0xe007f
    );
    let private = matches!(u, 0xe000..=0xf8ff | 0xf0000..=0xffffd | 0x100000..=0x10fffd);
    let nonchar = (0xfdd0..=0xfdef).contains(&u) || (u & 0xfffe) == 0xfffe;
    !(format || private || nonchar)
}

/// Go's `strconv.FormatFloat(f, 'g', -1, 64)`, which is also what `%v` prints.
pub fn format_float_g(f: f64) -> String {
    if f.is_nan() {
        return "NaN".to_string();
    }
    if f.is_infinite() {
        return if f > 0.0 { "+Inf" } else { "-Inf" }.to_string();
    }
    let neg = f.is_sign_negative();
    let sign = if neg { "-" } else { "" };
    if f == 0.0 {
        return format!("{sign}0");
    }
    // Shortest round-trip digits and exponent, e.g. "1.2345e-7".
    let e = format!("{:e}", f.abs());
    let (mant, exp) = e.split_once('e').expect("{:e} has an exponent");
    let exp: i64 = exp.parse().expect("{:e} exponent is an integer");
    let digits: String = mant.chars().filter(|c| *c != '.').collect();
    let nd = digits.len() as i64;
    // Go's shortest %g switches to %e from exponent 6 (strconv.ftoa's eprec).
    if !(-4..6).contains(&exp) {
        // %e: d.ddde±XX
        let mut s = String::from(sign);
        s.push_str(&digits[..1]);
        if nd > 1 {
            s.push('.');
            s.push_str(&digits[1..]);
        }
        s.push('e');
        s.push(if exp < 0 { '-' } else { '+' });
        let x = exp.abs();
        if x < 10 {
            s.push('0');
        }
        s.push_str(&x.to_string());
        return s;
    }
    // %f with exactly the needed digits.
    let dp = exp + 1; // digits before the decimal point
    let mut s = String::from(sign);
    if dp <= 0 {
        s.push_str("0.");
        for _ in 0..-dp {
            s.push('0');
        }
        s.push_str(&digits);
    } else if dp >= nd {
        s.push_str(&digits);
        for _ in 0..dp - nd {
            s.push('0');
        }
    } else {
        s.push_str(&digits[..dp as usize]);
        s.push('.');
        s.push_str(&digits[dp as usize..]);
    }
    s
}
