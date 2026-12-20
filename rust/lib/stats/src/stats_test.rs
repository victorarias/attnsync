// Conversion of lib/stats/stats_test.go.

// The existence of this file means we get 0% test coverage rather than no
// test coverage at all. Remove when implementing an actual test.

use std::sync::Arc;
use std::time::Duration;

use crate::new_device_statistics_reference;

#[test]
fn test_device_stat() {
    let dir = tempfile::tempdir().unwrap();
    let sdb = sqlite::open(dir.path().to_str().unwrap(), &[]).unwrap();

    let sr = new_device_statistics_reference(db::new_typed(
        sdb.clone() as Arc<dyn db::KV>,
        "devstatref",
    ));
    sr.was_seen().unwrap();
    sr.last_connection_duration(Duration::from_secs(42))
        .unwrap();

    let stat = sr.get_statistics().unwrap();

    let d = go::time::now().sub_nanos(&stat.last_seen);
    assert!(d <= 5_000_000_000, "Last seen far in the past: {d}");
    let d = stat.last_connection_duration_s;
    assert_eq!(d, 42.0, "Bad last duration: {d}");

    let _ = sdb.close();
}
