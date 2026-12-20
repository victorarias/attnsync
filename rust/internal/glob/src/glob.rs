use std::fmt;
use std::sync::Arc;

use go::errors::Error;

/// Glob represents compiled glob pattern.
///
/// `Display` prints the compiled matcher, as Go's `%s` of the value does.
pub trait Glob: fmt::Display + Send + Sync {
    fn is_match(&self, s: &str) -> bool;
}

impl Glob for r#match::Matcher {
    fn is_match(&self, s: &str) -> bool {
        r#match::Matcher::is_match(self, s.as_bytes())
    }
}

/// Compile creates Glob for given pattern and strings (if any present after pattern) as separators.
/// The pattern syntax is:
///
/// ```text
/// pattern:
///     { term }
///
/// term:
///     `*`         matches any sequence of non-separator characters
///     `**`        matches any sequence of characters
///     `?`         matches any single non-separator character
///     `[` [ `!` ] { character-range } `]`
///                 character class (must be non-empty)
///     `{` pattern-list `}`
///                 pattern alternatives
///     c           matches character c (c != `*`, `**`, `?`, `\`, `[`, `{`, `}`)
///     `\` c       matches character c
///
/// character-range:
///     c           matches character c (c != `\\`, `-`, `]`)
///     `\` c       matches character c
///     lo `-` hi   matches character c for lo <= c <= hi
///
/// pattern-list:
///     pattern { `,` pattern }
///                 comma-separated (without spaces) patterns
/// ```
pub fn compile(pattern: &str, separators: &[char]) -> Result<Arc<dyn Glob>, Error> {
    let ast = syntax::parse(pattern)?;

    let matcher = compiler::compile(&ast, separators)?;

    Ok(Arc::new(matcher))
}

/// MustCompile is the same as Compile, except that if Compile returns error, this will panic
pub fn must_compile(pattern: &str, separators: &[char]) -> Arc<dyn Glob> {
    match compile(pattern, separators) {
        Ok(g) => g,
        Err(err) => panic!("{err}"),
    }
}

/// QuoteMeta returns a string that quotes all glob pattern meta characters
/// inside the argument text; For example, QuoteMeta(`{foo*}`) returns `\[foo\*\]`.
pub fn quote_meta(s: &str) -> String {
    let mut b = Vec::with_capacity(2 * s.len());

    // a byte loop is correct because all meta characters are ASCII
    for &c in s.as_bytes() {
        if syntax::special(c) {
            b.push(b'\\');
        }
        b.push(c);
    }

    String::from_utf8(b).expect("quote_meta: escaping ASCII bytes keeps the string UTF-8")
}
