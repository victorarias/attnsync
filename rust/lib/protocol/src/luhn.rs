use go::errors::{self, Error};

pub(crate) const LUHN_BASE32: &str = "ABCDEFGHIJKLMNOPQRSTUVWXYZ234567";

fn codepoint32(b: u8) -> i64 {
    match b {
        b'A'..=b'Z' => (b - b'A') as i64,
        b'2'..=b'7' => (b + 26 - b'2') as i64,
        _ => -1,
    }
}

/// luhn32 returns a check digit for the string s, which should be composed
/// of characters from the alphabet luhnBase32.
/// Doesn't follow the actual Luhn algorithm
/// see https://forum.syncthing.net/t/v0-9-0-new-node-id-format/478/6 for more.
pub(crate) fn luhn32(s: &[u8]) -> Result<u8, Error> {
    let mut factor = 1;
    let mut sum = 0;
    const N: i64 = 32;

    for &c in s {
        let codepoint = codepoint32(c);
        if codepoint == -1 {
            return Err(errors::new(format!(
                "digit {} not valid in alphabet {}",
                quote_rune(c as char),
                go::strconv::quote(LUHN_BASE32)
            )));
        }
        let mut addend = factor * codepoint;
        factor = if factor == 2 { 1 } else { 2 };
        addend = (addend / N) + (addend % N);
        sum += addend;
    }
    let remainder = sum % N;
    let check_codepoint = (N - remainder) % N;
    Ok(LUHN_BASE32.as_bytes()[check_codepoint as usize])
}

/// Go's `%q` of a byte or rune: a single-quoted character literal.
pub(crate) fn quote_rune(c: char) -> String {
    let q = go::strconv::quote(&c.to_string());
    let inner = &q[1..q.len() - 1];
    match inner {
        "\\\"" => "'\"'".to_string(),
        "'" => "'\\''".to_string(),
        _ => format!("'{inner}'"),
    }
}
