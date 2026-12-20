// Conversion of lib/sliceutil/sliceutil_test.go.

use std::rc::Rc;

use crate::remove_and_zero;

#[test]
fn test_remove_and_zero() {
    let a: Vec<Rc<i64>> = [1, 2, 3, 4, 5].into_iter().map(Rc::new).collect();
    let three = Rc::downgrade(&a[2]);
    let b = remove_and_zero(a, 2);
    let got: Vec<i64> = b.iter().map(|v| **v).collect();
    let exp = vec![1, 2, 4, 5];
    assert_eq!(got, exp, "got {got:?}, expected {exp:?}");
    // Go checks that the backing array no longer holds 3; in Rust the
    // removed element must have been dropped.
    assert!(three.upgrade().is_none(), "element should have been zeroed");
}
