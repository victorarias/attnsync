// Conversion of internal/db/sqlite/util_test.go.

use protocol::{Counter, ShortID, Vector};

use crate::util::DbVector;

#[test]
fn test_dbvector() {
    let vec = Vector {
        counters: vec![
            Counter {
                id: ShortID(42),
                value: 7,
            },
            Counter {
                id: ShortID(123456789),
                value: 42424242,
            },
        ],
    };
    let db_vec = DbVector(vec.clone());
    let val = db_vec.value();

    let db_vec2 = DbVector::scan(Some(&val)).unwrap();

    assert!(
        db_vec2.0.equal(&vec),
        "should match: {} vs {}",
        vec,
        db_vec2.0
    );
}
