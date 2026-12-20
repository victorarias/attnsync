// Conversion of internal/db/sqlite/db_indexid_test.go.

use protocol::LOCAL_DEVICE_ID;

use crate::db_test::{dev, open_temp};

#[test]
fn test_index_ids() {
    let db = open_temp();

    std::thread::scope(|s| {
        // LocalDeviceID
        s.spawn(|| {
            let local_id = db.get_index_id("foo", LOCAL_DEVICE_ID).unwrap();
            assert_ne!(local_id.0, 0, "should have been generated");

            let again = db.get_index_id("foo", LOCAL_DEVICE_ID).unwrap();
            assert_eq!(again, local_id, "should get same again");

            let other = db.get_index_id("bar", LOCAL_DEVICE_ID).unwrap();
            assert_ne!(other, local_id, "should not get same for other folder");
        });

        // OtherDeviceID
        s.spawn(|| {
            let local_id = db.get_index_id("foo", dev(42)).unwrap();
            assert_eq!(local_id.0, 0, "should have been zero");

            let new_id = protocol::new_index_id();
            db.set_index_id("foo", dev(42), new_id).unwrap();

            let again = db.get_index_id("foo", dev(42)).unwrap();
            assert_eq!(again, new_id, "should get the ID we set");
        });
    });
}
