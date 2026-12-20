// Conversion of internal/db/sqlite/db_mtimes_test.go.

use std::time::Duration;

use crate::db_test::open_temp;

#[test]
fn test_mtime_pairs() {
    let db = open_temp();

    let t0 = go::time::now().truncate(Duration::from_secs(1));
    let t1 = t0.add(Duration::from_nanos(1234567890));

    // Set a pair
    db.put_mtime("foo", "bar", t0, t1).unwrap();

    // Check it
    let (gt0, gt1) = db.get_mtime("foo", "bar");
    if !gt0.equal(&t0) || !gt1.equal(&t1) {
        // Go logs and does not fail here.
        eprintln!("{t0} {gt0}");
        eprintln!("{t1} {gt1}");
        eprintln!("bad times");
    }

    // Delete it
    db.delete_mtime("foo", "bar").unwrap();

    // Check it
    let (gt0, gt1) = db.get_mtime("foo", "bar");
    if !gt0.is_zero() || !gt1.is_zero() {
        eprintln!("{gt0} {gt1}");
        eprintln!("bad times");
    }
}
