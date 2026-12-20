use crate::*;

// The regexp_* constants of the Go file only feed its benchmarks.
const PATTERN_ALL: &str = "[a-z][!a-x]*cat*[h][!b]*eyes*";
const FIXTURE_ALL_MATCH: &str = "my cat has very bright eyes";
const FIXTURE_ALL_MISMATCH: &str = "my dog has very bright eyes";
const PATTERN_PLAIN: &str = "google.com";
const FIXTURE_PLAIN_MATCH: &str = "google.com";
const FIXTURE_PLAIN_MISMATCH: &str = "gobwas.com";
const PATTERN_MULTIPLE: &str = "https://*.google.*";
const FIXTURE_MULTIPLE_MATCH: &str = "https://account.google.com";
const FIXTURE_MULTIPLE_MISMATCH: &str = "https://google.com";
const PATTERN_ALTERNATIVES: &str = "{https://*.google.*,*yandex.*,*yahoo.*,*mail.ru}";
const FIXTURE_ALTERNATIVES_MATCH: &str = "http://yahoo.com";
const FIXTURE_ALTERNATIVES_MISMATCH: &str = "http://google.com";
const PATTERN_ALTERNATIVES_SUFFIX: &str = "{https://*gobwas.com,http://exclude.gobwas.com}";
const FIXTURE_ALTERNATIVES_SUFFIX_FIRST_MATCH: &str = "https://safe.gobwas.com";
const FIXTURE_ALTERNATIVES_SUFFIX_FIRST_MISMATCH: &str = "http://safe.gobwas.com";
const FIXTURE_ALTERNATIVES_SUFFIX_SECOND: &str = "http://exclude.gobwas.com";
const PATTERN_PREFIX: &str = "abc*";
const PATTERN_SUFFIX: &str = "*def";
const PATTERN_PREFIX_SUFFIX: &str = "ab*ef";
const FIXTURE_PREFIX_SUFFIX_MATCH: &str = "abcdef";
const FIXTURE_PREFIX_SUFFIX_MISMATCH: &str = "af";
const PATTERN_ALTERNATIVES_COMBINE_LITE: &str = "{abc*def,abc?def,abc[zte]def}";
const FIXTURE_ALTERNATIVES_COMBINE_LITE: &str = "abczdef";
const PATTERN_ALTERNATIVES_COMBINE_HARD: &str = "{abc*[a-c]def,abc?[d-g]def,abc[zte]?def}";
const FIXTURE_ALTERNATIVES_COMBINE_HARD: &str = "abczqdef";

struct Test {
    pattern: &'static str,
    r#match: &'static str,
    should: bool,
    delimiters: Vec<char>,
}

fn glob(s: bool, p: &'static str, m: &'static str, d: &[char]) -> Test {
    Test {
        pattern: p,
        r#match: m,
        should: s,
        delimiters: d.to_vec(),
    }
}

#[test]
fn test_glob() {
    let tests = [
        glob(true, "* ?at * eyes", "my cat has very bright eyes", &[]),
        glob(true, "", "", &[]),
        glob(false, "", "b", &[]),
        glob(true, "*ä", "åä", &[]),
        glob(true, "abc", "abc", &[]),
        glob(true, "a*c", "abc", &[]),
        glob(true, "a*c", "a12345c", &[]),
        glob(true, "a?c", "a1c", &[]),
        glob(true, "a.b", "a.b", &['.']),
        glob(true, "a.*", "a.b", &['.']),
        glob(true, "a.**", "a.b.c", &['.']),
        glob(true, "a.?.c", "a.b.c", &['.']),
        glob(true, "a.?.?", "a.b.c", &['.']),
        glob(true, "?at", "cat", &[]),
        glob(true, "?at", "fat", &[]),
        glob(true, "*", "abc", &[]),
        glob(true, r"\*", "*", &[]),
        glob(true, "**", "a.b.c", &['.']),
        glob(false, "?at", "at", &[]),
        glob(false, "?at", "fat", &['f']),
        glob(false, "a.*", "a.b.c", &['.']),
        glob(false, "a.?.c", "a.bb.c", &['.']),
        glob(false, "*", "a.b.c", &['.']),
        glob(true, "*test", "this is a test", &[]),
        glob(true, "this*", "this is a test", &[]),
        glob(true, "*is *", "this is a test", &[]),
        glob(true, "*is*a*", "this is a test", &[]),
        glob(true, "**test**", "this is a test", &[]),
        glob(true, "**is**a***test*", "this is a test", &[]),
        glob(false, "*is", "this is a test", &[]),
        glob(false, "*no*", "this is a test", &[]),
        glob(true, "[!a]*", "this is a test3", &[]),
        glob(true, "*abc", "abcabc", &[]),
        glob(true, "**abc", "abcabc", &[]),
        glob(true, "???", "abc", &[]),
        glob(true, "?*?", "abc", &[]),
        glob(true, "?*?", "ac", &[]),
        glob(false, "sta", "stagnation", &[]),
        glob(true, "sta*", "stagnation", &[]),
        glob(false, "sta?", "stagnation", &[]),
        glob(false, "sta?n", "stagnation", &[]),
        glob(true, "{abc,def}ghi", "defghi", &[]),
        glob(true, "{abc,abcd}a", "abcda", &[]),
        glob(true, "{a,ab}{bc,f}", "abc", &[]),
        glob(true, "{*,**}{a,b}", "ab", &[]),
        glob(false, "{*,**}{a,b}", "ac", &[]),
        glob(true, "/{rate,[a-z][a-z][a-z]}*", "/rate", &[]),
        glob(true, "/{rate,[0-9][0-9][0-9]}*", "/rate", &[]),
        glob(true, "/{rate,[a-z][a-z][a-z]}*", "/usd", &[]),
        glob(true, "{*.google.*,*.yandex.*}", "www.google.com", &['.']),
        glob(true, "{*.google.*,*.yandex.*}", "www.yandex.com", &['.']),
        glob(false, "{*.google.*,*.yandex.*}", "yandex.com", &['.']),
        glob(false, "{*.google.*,*.yandex.*}", "google.com", &['.']),
        glob(true, "{*.google.*,yandex.*}", "www.google.com", &['.']),
        glob(true, "{*.google.*,yandex.*}", "yandex.com", &['.']),
        glob(false, "{*.google.*,yandex.*}", "www.yandex.com", &['.']),
        glob(false, "{*.google.*,yandex.*}", "google.com", &['.']),
        glob(true, "*//{,*.}example.com", "https://www.example.com", &[]),
        glob(true, "*//{,*.}example.com", "http://example.com", &[]),
        glob(false, "*//{,*.}example.com", "http://example.com.net", &[]),
        glob(true, PATTERN_ALL, FIXTURE_ALL_MATCH, &[]),
        glob(false, PATTERN_ALL, FIXTURE_ALL_MISMATCH, &[]),
        glob(true, PATTERN_PLAIN, FIXTURE_PLAIN_MATCH, &[]),
        glob(false, PATTERN_PLAIN, FIXTURE_PLAIN_MISMATCH, &[]),
        glob(true, PATTERN_MULTIPLE, FIXTURE_MULTIPLE_MATCH, &[]),
        glob(false, PATTERN_MULTIPLE, FIXTURE_MULTIPLE_MISMATCH, &[]),
        glob(true, PATTERN_ALTERNATIVES, FIXTURE_ALTERNATIVES_MATCH, &[]),
        glob(
            false,
            PATTERN_ALTERNATIVES,
            FIXTURE_ALTERNATIVES_MISMATCH,
            &[],
        ),
        glob(
            true,
            PATTERN_ALTERNATIVES_SUFFIX,
            FIXTURE_ALTERNATIVES_SUFFIX_FIRST_MATCH,
            &[],
        ),
        glob(
            false,
            PATTERN_ALTERNATIVES_SUFFIX,
            FIXTURE_ALTERNATIVES_SUFFIX_FIRST_MISMATCH,
            &[],
        ),
        glob(
            true,
            PATTERN_ALTERNATIVES_SUFFIX,
            FIXTURE_ALTERNATIVES_SUFFIX_SECOND,
            &[],
        ),
        glob(
            true,
            PATTERN_ALTERNATIVES_COMBINE_HARD,
            FIXTURE_ALTERNATIVES_COMBINE_HARD,
            &[],
        ),
        glob(
            true,
            PATTERN_ALTERNATIVES_COMBINE_LITE,
            FIXTURE_ALTERNATIVES_COMBINE_LITE,
            &[],
        ),
        glob(true, PATTERN_PREFIX, FIXTURE_PREFIX_SUFFIX_MATCH, &[]),
        glob(false, PATTERN_PREFIX, FIXTURE_PREFIX_SUFFIX_MISMATCH, &[]),
        glob(true, PATTERN_SUFFIX, FIXTURE_PREFIX_SUFFIX_MATCH, &[]),
        glob(false, PATTERN_SUFFIX, FIXTURE_PREFIX_SUFFIX_MISMATCH, &[]),
        glob(
            true,
            PATTERN_PREFIX_SUFFIX,
            FIXTURE_PREFIX_SUFFIX_MATCH,
            &[],
        ),
        glob(
            false,
            PATTERN_PREFIX_SUFFIX,
            FIXTURE_PREFIX_SUFFIX_MISMATCH,
            &[],
        ),
        glob(true, "155ö", "155ö", &[]),
        glob(true, "1?5ö", "155ö", &[]), // <-
        glob(true, "1?ö5", "15ö5", &[]),
        glob(true, "155helloö", "155helloö", &[]),
        glob(true, "1?5helloö", "155helloö", &[]), // <-
        glob(true, "1?ö5hello", "15ö5hello", &[]),
        glob(true, "1?5heöllo", "155heöllo", &[]),
        glob(true, "1ö?5", "1ö55", &[]), // <-
        glob(true, "ö1?5", "ö155", &[]),
    ];
    for test in &tests {
        let g = must_compile(test.pattern, &test.delimiters);
        let result = g.is_match(test.r#match);
        assert_eq!(
            result, test.should,
            "pattern {:?} matching {:?} should be {} but got {}\n{}",
            test.pattern, test.r#match, test.should, result, g,
        );
    }
}

#[test]
fn test_quote_meta() {
    let tests = [
        (r"[foo*]", r"\[foo\*\]"),
        (r"{foo*}", r"\{foo\*\}"),
        (r"*?\[]{}", r"\*\?\\\[\]\{\}"),
        (r"some text and *?\[]{}", r"some text and \*\?\\\[\]\{\}"),
    ];
    for (id, (input, out)) in tests.into_iter().enumerate() {
        let act = quote_meta(input);
        assert_eq!(
            act, out,
            "#{id} QuoteMeta({input:?}) = {act:?}; want {out:?}"
        );
        if let Err(err) = compile(&act, &[]) {
            panic!("#{id} _, err := Compile(QuoteMeta({input:?}) = {act:?}); err = {err:?}");
        }
    }
}
