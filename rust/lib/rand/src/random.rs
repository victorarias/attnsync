// Package rand implements functions similar to math/rand in the standard
// library, but on top of a secure random number generator.

use std::io::Read as _;
use std::sync::LazyLock;

use go::errors::Error;

use crate::securesource::SecureSource;

/// Reader is the standard crypto/rand.Reader with added buffering. Read from
/// it through `&*READER` (`std::io::Read` is implemented for `&SecureSource`).
pub static READER: LazyLock<SecureSource> = LazyLock::new(SecureSource::new);

pub fn read(p: &mut [u8]) -> Result<usize, Error> {
    default_secure_source().read_exact(p)?;
    Ok(p.len())
}

// randomCharset contains the characters that can make up a rand.String().
const RANDOM_CHARSET: &[u8] = b"2345679abcdefghijkmnopqrstuvwxyzACDEFGHJKLMNPQRSTUVWXYZ";

// defaultSecureSource is a concurrency-safe, cryptographically secure
// math/rand.Source. (Go's defaultSecureRand, a math/rand.Rand on top of it,
// is the methods of [SecureSource] that mirror math/rand.Rand.) It is the
// same source as [READER], as in Go.
fn default_secure_source() -> &'static SecureSource {
    &READER
}

/// String returns a cryptographically secure random string of characters
/// (taken from randomCharset) of the specified length. The returned string
/// contains ~5.8 bits of entropy per character, due to the character set used.
pub fn string(l: usize) -> String {
    let mut sb = String::with_capacity(l);
    for _ in 0..l {
        sb.push(
            RANDOM_CHARSET[default_secure_source().intn(RANDOM_CHARSET.len() as i64) as usize]
                as char,
        );
    }
    sb
}

/// Int63 returns a cryptographically secure random int63.
pub fn int63() -> i64 {
    default_secure_source().int63()
}

/// Uint64 returns a cryptographically secure strongly random uint64.
pub fn uint64() -> u64 {
    default_secure_source().uint64()
}

/// Intn returns, as an int, a cryptographically secure non-negative
/// random number in [0,n). It panics if n <= 0.
pub fn intn(n: i64) -> i64 {
    default_secure_source().intn(n)
}

/// Shuffle the order of elements in slice.
pub fn shuffle<T>(slice: &mut [T]) {
    let length = slice.len();
    if length < 2 {
        return;
    }
    default_secure_source().shuffle(length, |i, j| slice.swap(i, j));
}
