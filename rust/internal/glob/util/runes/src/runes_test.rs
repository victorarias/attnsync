use crate::*;

struct IndexTest {
    s: Vec<char>,
    sep: Vec<char>,
    out: i64,
}

struct EqualTest {
    a: Vec<char>,
    b: Vec<char>,
    out: bool,
}

fn new_index_test(s: &str, sep: &str, out: i64) -> IndexTest {
    IndexTest {
        s: s.chars().collect(),
        sep: sep.chars().collect(),
        out,
    }
}

fn new_equal_test(s: &str, sep: &str, out: bool) -> EqualTest {
    EqualTest {
        a: s.chars().collect(),
        b: sep.chars().collect(),
        out,
    }
}

const DOTS: &str = "1....2....3....4";

fn index_tests() -> Vec<IndexTest> {
    vec![
        new_index_test("", "", 0),
        new_index_test("", "a", -1),
        new_index_test("", "foo", -1),
        new_index_test("fo", "foo", -1),
        new_index_test("foo", "foo", 0),
        new_index_test("oofofoofooo", "f", 2),
        new_index_test("oofofoofooo", "foo", 4),
        new_index_test("barfoobarfoo", "foo", 3),
        new_index_test("foo", "", 0),
        new_index_test("foo", "o", 1),
        new_index_test("abcABCabc", "A", 3),
        // cases with one byte strings - test special case in Index()
        new_index_test("", "a", -1),
        new_index_test("x", "a", -1),
        new_index_test("x", "x", 0),
        new_index_test("abc", "a", 0),
        new_index_test("abc", "b", 1),
        new_index_test("abc", "c", 2),
        new_index_test("abc", "x", -1),
    ]
}

fn last_index_tests() -> Vec<IndexTest> {
    vec![
        new_index_test("", "", 0),
        new_index_test("", "a", -1),
        new_index_test("", "foo", -1),
        new_index_test("fo", "foo", -1),
        new_index_test("foo", "foo", 0),
        new_index_test("foo", "f", 0),
        new_index_test("oofofoofooo", "f", 7),
        new_index_test("oofofoofooo", "foo", 7),
        new_index_test("barfoobarfoo", "foo", 9),
        new_index_test("foo", "", 3),
        new_index_test("foo", "o", 2),
        new_index_test("abcABCabc", "A", 3),
        new_index_test("abcABCabc", "a", 6),
    ]
}

fn index_any_tests() -> Vec<IndexTest> {
    let dots3 = format!("{DOTS}{DOTS}{DOTS}");
    vec![
        new_index_test("", "", -1),
        new_index_test("", "a", -1),
        new_index_test("", "abc", -1),
        new_index_test("a", "", -1),
        new_index_test("a", "a", 0),
        new_index_test("aaa", "a", 0),
        new_index_test("abc", "xyz", -1),
        new_index_test("abc", "xcz", 2),
        new_index_test("a☺b☻c☹d", "uvw☻xyz", 3),
        new_index_test("aRegExp*", ".(|)*+?^$[]", 7),
        new_index_test(&dots3, " ", -1),
    ]
}

// Execute f on each test case.  func_name should be the name of f; it's used
// in failure reports.
fn run_index_tests(
    f: fn(&[char], &[char]) -> Option<usize>,
    func_name: &str,
    test_cases: &[IndexTest],
) {
    for test in test_cases {
        let actual = f(&test.s, &test.sep).map_or(-1, |i| i as i64);
        assert_eq!(
            actual, test.out,
            "{}({:?},{:?}) = {}; want {}",
            func_name, test.s, test.sep, actual, test.out
        );
    }
}

#[test]
fn test_index() {
    run_index_tests(index, "Index", &index_tests())
}

#[test]
fn test_last_index() {
    run_index_tests(last_index, "LastIndex", &last_index_tests())
}

#[test]
fn test_index_any() {
    run_index_tests(index_any, "IndexAny", &index_any_tests())
}

#[test]
fn test_equal() {
    let equal_tests = [
        new_equal_test("a", "a", true),
        new_equal_test("a", "b", false),
        new_equal_test("a☺b☻c☹d", "uvw☻xyz", false),
        new_equal_test("a☺b☻c☹d", "a☺b☻c☹d", true),
    ];
    for test in &equal_tests {
        let actual = equal(&test.a, &test.b);
        assert_eq!(
            actual, test.out,
            "Equal({:?},{:?}) = {}; want {}",
            test.a, test.b, actual, test.out
        );
    }
}
