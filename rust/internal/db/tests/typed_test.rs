// Conversion of internal/db/typed_test.go (package db_test, so an
// integration test: it uses the sqlite database, which depends on this
// crate).

use std::sync::Arc;

use attnsync_db as db;

#[test]
fn test_namespaced_int() {
    let dir = tempfile::tempdir().unwrap();
    let ldb = sqlite::open(dir.path().to_str().unwrap(), &[]).unwrap();

    let n1 = db::new_typed(ldb.clone() as Arc<dyn db::KV>, "foo");
    let n2 = db::new_typed(ldb.clone() as Arc<dyn db::KV>, "bar");

    std::thread::scope(|s| {
        // Int
        s.spawn(|| {
            // Key is missing to start with

            let v = n1.int64("testint").expect("Unexpected error");
            assert_eq!(v, None, "Incorrect return");

            n1.put_int64("testint", 42).unwrap();

            // It should now exist in n1

            let v = n1.int64("testint").expect("Unexpected error");
            assert_eq!(v, Some(42), "Incorrect return");

            // ... but not in n2, which is in a different namespace

            let v = n2.int64("testint").expect("Unexpected error");
            assert_eq!(v, None, "Incorrect return");

            n1.delete("testint").unwrap();

            // It should no longer exist

            let v = n1.int64("testint").expect("Unexpected error");
            assert_eq!(v, None, "Incorrect return");
        });

        // Time
        s.spawn(|| {
            let v = n1.time("testtime").expect("Unexpected error");
            assert!(v.is_none(), "Incorrect return {v:?}");

            let now = go::time::now();
            n1.put_time("testtime", now).unwrap();

            let v = n1.time("testtime").expect("Unexpected error");
            assert!(
                v.as_ref().is_some_and(|v| v.equal(&now)),
                "Incorrect return {v:?} != {now}"
            );
        });

        // String
        s.spawn(|| {
            let v = n1.string("teststring").expect("Unexpected error");
            assert_eq!(v, None, "Incorrect return");

            n1.put_string("teststring", "yo").unwrap();

            let v = n1.string("teststring").expect("Unexpected error");
            assert_eq!(v.as_deref(), Some("yo"), "Incorrect return");
        });
    });

    let _ = ldb.close();
}
