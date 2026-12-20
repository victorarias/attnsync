use crate::deviceid::ShortID;
use crate::vector::{Counter, Ordering, Ordering::*, Vector};

fn v(cs: &[(u64, u64)]) -> Vector {
    Vector {
        counters: cs
            .iter()
            .map(|&(id, value)| Counter {
                id: ShortID(id),
                value,
            })
            .collect(),
    }
}

#[test]
fn test_update() {
    let mut v0 = Vector::default();

    // Append

    v0 = v0.update_with_now(ShortID(42), 5);
    let mut expected = v(&[(42, 5)]);

    assert_eq!(
        v0.compare(&expected),
        Equal,
        "Update error, {v0:?} != {expected:?}"
    );

    // Insert at front

    v0 = v0.update_with_now(ShortID(36), 6);
    expected = v(&[(36, 6), (42, 5)]);

    assert_eq!(
        v0.compare(&expected),
        Equal,
        "Update error, {v0:?} != {expected:?}"
    );

    // Insert in middle

    v0 = v0.update_with_now(ShortID(37), 7);
    expected = v(&[(36, 6), (37, 7), (42, 5)]);

    assert_eq!(
        v0.compare(&expected),
        Equal,
        "Update error, {v0:?} != {expected:?}"
    );

    // Update existing

    v0 = v0.update_with_now(ShortID(37), 1);
    expected = v(&[(36, 6), (37, 8), (42, 5)]);

    assert_eq!(
        v0.compare(&expected),
        Equal,
        "Update error, {v0:?} != {expected:?}"
    );

    // Update existing with higher current time

    v0 = v0.update_with_now(ShortID(37), 100);
    expected = v(&[(36, 6), (37, 100), (42, 5)]);

    assert_eq!(
        v0.compare(&expected),
        Equal,
        "Update error, {v0:?} != {expected:?}"
    );

    // Update existing with lower current time

    v0 = v0.update_with_now(ShortID(37), 50);
    expected = v(&[(36, 6), (37, 101), (42, 5)]);

    assert_eq!(
        v0.compare(&expected),
        Equal,
        "Update error, {v0:?} != {expected:?}"
    );
}

#[test]
fn test_copy() {
    let v0 = v(&[(42, 1)]);
    // Go's Update changes the copy in place; here it returns the result.
    let v1 = v0.copy().update(ShortID(42));
    assert_eq!(
        v0.compare(&v1),
        Lesser,
        "Copy error, {v0:?} should be ancestor of {v1:?}"
    );
}

#[test]
fn test_merge() {
    let testcases: Vec<(Vector, Vector, Vector)> = vec![
        // No-ops
        (v(&[]), v(&[]), v(&[])),
        (
            v(&[(22, 1), (42, 1)]),
            v(&[(22, 1), (42, 1)]),
            v(&[(22, 1), (42, 1)]),
        ),
        // Appends
        (v(&[]), v(&[(22, 1), (42, 1)]), v(&[(22, 1), (42, 1)])),
        (v(&[(22, 1)]), v(&[(42, 1)]), v(&[(22, 1), (42, 1)])),
        (
            v(&[(22, 1)]),
            v(&[(22, 1), (42, 1)]),
            v(&[(22, 1), (42, 1)]),
        ),
        // Insert
        (
            v(&[(22, 1), (42, 1)]),
            v(&[(22, 1), (23, 2), (42, 1)]),
            v(&[(22, 1), (23, 2), (42, 1)]),
        ),
        (v(&[(42, 1)]), v(&[(22, 1)]), v(&[(22, 1), (42, 1)])),
        // Update
        (
            v(&[(22, 1), (42, 2)]),
            v(&[(22, 2), (42, 1)]),
            v(&[(22, 2), (42, 2)]),
        ),
        // All of the above
        (
            v(&[(10, 1), (20, 2), (30, 1)]),
            v(&[(5, 1), (10, 2), (15, 1), (20, 1), (25, 1), (35, 1)]),
            v(&[(5, 1), (10, 2), (15, 1), (20, 2), (25, 1), (30, 1), (35, 1)]),
        ),
    ];

    for (i, (a, b, m0)) in testcases.into_iter().enumerate() {
        let m = a.clone().merge(&b);
        assert_eq!(
            m.compare(&m0),
            Equal,
            "{i}: {a:?}.Merge({b:?}) == {m:?} (expected {m0:?})"
        );
    }
}

#[test]
fn test_counter_value() {
    let v0 = v(&[(42, 1), (64, 5)]);
    assert_eq!(v0.counter(ShortID(42)), 1, "Counter error");
    assert_eq!(v0.counter(ShortID(64)), 5, "Counter error");
    assert_eq!(v0.counter(ShortID(72)), 0, "Counter error");
}

#[test]
fn test_compare() {
    let testcases: Vec<(Vector, Vector, Ordering)> = vec![
        // Empty vectors are identical
        (v(&[]), v(&[]), Equal),
        (v(&[]), v(&[(42, 0)]), Equal),
        (v(&[(42, 0)]), v(&[]), Equal),
        // Zero is the implied value for a missing Counter
        (v(&[(42, 0)]), v(&[(77, 0)]), Equal),
        // Equal vectors are equal
        (v(&[(42, 33)]), v(&[(42, 33)]), Equal),
        (v(&[(42, 33), (77, 24)]), v(&[(42, 33), (77, 24)]), Equal),
        // These a-vectors are all greater than the b-vector
        (v(&[(42, 1)]), v(&[]), Greater),
        (v(&[(0, 1)]), v(&[(0, 0)]), Greater),
        (v(&[(42, 1)]), v(&[(42, 0)]), Greater),
        (v(&[(u64::MAX, 1)]), v(&[(u64::MAX, 0)]), Greater),
        (v(&[(0, u64::MAX)]), v(&[(0, 0)]), Greater),
        (v(&[(42, u64::MAX)]), v(&[(42, 0)]), Greater),
        (v(&[(u64::MAX, u64::MAX)]), v(&[(u64::MAX, 0)]), Greater),
        (v(&[(0, u64::MAX)]), v(&[(0, u64::MAX - 1)]), Greater),
        (v(&[(42, u64::MAX)]), v(&[(42, u64::MAX - 1)]), Greater),
        (
            v(&[(u64::MAX, u64::MAX)]),
            v(&[(u64::MAX, u64::MAX - 1)]),
            Greater,
        ),
        (v(&[(42, 2)]), v(&[(42, 1)]), Greater),
        (v(&[(22, 22), (42, 2)]), v(&[(22, 22), (42, 1)]), Greater),
        (v(&[(42, 2), (77, 3)]), v(&[(42, 1), (77, 3)]), Greater),
        (
            v(&[(22, 22), (42, 2), (77, 3)]),
            v(&[(22, 22), (42, 1), (77, 3)]),
            Greater,
        ),
        (
            v(&[(22, 23), (42, 2), (77, 4)]),
            v(&[(22, 22), (42, 1), (77, 3)]),
            Greater,
        ),
        // These a-vectors are all lesser than the b-vector
        (v(&[]), v(&[(42, 1)]), Lesser),
        (v(&[(42, 0)]), v(&[(42, 1)]), Lesser),
        (v(&[(42, 1)]), v(&[(42, 2)]), Lesser),
        (v(&[(22, 22), (42, 1)]), v(&[(22, 22), (42, 2)]), Lesser),
        (v(&[(42, 1), (77, 3)]), v(&[(42, 2), (77, 3)]), Lesser),
        (
            v(&[(22, 22), (42, 1), (77, 3)]),
            v(&[(22, 22), (42, 2), (77, 3)]),
            Lesser,
        ),
        (
            v(&[(22, 22), (42, 1), (77, 3)]),
            v(&[(22, 23), (42, 2), (77, 4)]),
            Lesser,
        ),
        // These are all in conflict
        (v(&[(42, 2)]), v(&[(43, 1)]), ConcurrentGreater),
        (v(&[(43, 1)]), v(&[(42, 2)]), ConcurrentLesser),
        (
            v(&[(22, 23), (42, 1)]),
            v(&[(22, 22), (42, 2)]),
            ConcurrentGreater,
        ),
        (
            v(&[(22, 21), (42, 2)]),
            v(&[(22, 22), (42, 1)]),
            ConcurrentLesser,
        ),
        (
            v(&[(22, 21), (42, 2), (43, 1)]),
            v(&[(20, 1), (22, 22), (42, 1)]),
            ConcurrentLesser,
        ),
    ];

    for (i, (a, b, r0)) in testcases.iter().enumerate() {
        // Test real Compare
        let r = a.compare(b);
        assert_eq!(
            r, *r0,
            "{i}: {a:?}.Compare({b:?}) == {r:?} (expected {r0:?})"
        );

        // Test convenience functions
        match r0 {
            Greater => {
                assert!(!a.equal(b), "{a:?} == {b:?}");
                assert!(!a.concurrent(b), "{a:?} concurrent {b:?}");
                assert!(a.greater_equal(b), "{a:?} not >= {b:?}");
                assert!(!a.lesser_equal(b), "{a:?} <= {b:?}");
            }
            Lesser => {
                assert!(!a.concurrent(b), "{a:?} concurrent {b:?}");
                assert!(!a.equal(b), "{a:?} == {b:?}");
                assert!(!a.greater_equal(b), "{a:?} >= {b:?}");
                assert!(a.lesser_equal(b), "{a:?} not <= {b:?}");
            }
            Equal => {
                assert!(!a.concurrent(b), "{a:?} concurrent {b:?}");
                assert!(a.equal(b), "{a:?} not == {b:?}");
                assert!(a.greater_equal(b), "{a:?} not <= {b:?}");
                assert!(a.lesser_equal(b), "{a:?} not <= {b:?}");
            }
            ConcurrentLesser | ConcurrentGreater => {
                assert!(a.concurrent(b), "{a:?} not concurrent {b:?}");
                assert!(!a.equal(b), "{a:?} == {b:?}");
                assert!(!a.greater_equal(b), "{a:?} >= {b:?}");
                assert!(!a.lesser_equal(b), "{a:?} <= {b:?}");
            }
        }
    }
}
