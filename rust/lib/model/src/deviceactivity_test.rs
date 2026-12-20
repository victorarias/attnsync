// Conversion of lib/model/deviceactivity_test.go.

use protocol::DeviceID;

use crate::{Availability, new_device_activity};

fn device_id(prefix: [u8; 4]) -> DeviceID {
    let mut id = [0u8; 32];
    id[..4].copy_from_slice(&prefix);
    DeviceID(id)
}

#[test]
fn test_device_activity() {
    let n0 = Availability {
        id: device_id([1, 2, 3, 4]),
        from_temporary: false,
    };
    let n1 = Availability {
        id: device_id([5, 6, 7, 8]),
        from_temporary: true,
    };
    let n2 = Availability {
        id: device_id([9, 10, 11, 12]),
        from_temporary: false,
    };
    let devices = vec![n0, n1, n2];
    let na = new_device_activity();

    let lb = na.least_busy(&devices);
    assert_eq!(lb, 0, "Least busy device should be n0 ({n0:?}) not {lb}");
    let lb = na.least_busy(&devices);
    assert_eq!(
        lb, 0,
        "Least busy device should still be n0 ({n0:?}) not {lb}"
    );

    let lb = na.least_busy(&devices);
    na.using(&devices[lb as usize]);
    let lb = na.least_busy(&devices);
    assert_eq!(lb, 1, "Least busy device should be n1 ({n1:?}) not {lb}");
    let lb = na.least_busy(&devices);
    na.using(&devices[lb as usize]);
    let lb = na.least_busy(&devices);
    assert_eq!(lb, 2, "Least busy device should be n2 ({n2:?}) not {lb}");

    let lb = na.least_busy(&devices);
    na.using(&devices[lb as usize]);
    let lb = na.least_busy(&devices);
    assert_eq!(lb, 0, "Least busy device should be n0 ({n0:?}) not {lb}");

    na.done(&n1);
    let lb = na.least_busy(&devices);
    assert_eq!(lb, 1, "Least busy device should be n1 ({n1:?}) not {lb}");

    na.done(&n2);
    let lb = na.least_busy(&devices);
    assert_eq!(
        lb, 1,
        "Least busy device should still be n1 ({n1:?}) not {lb}"
    );

    na.done(&n0);
    let lb = na.least_busy(&devices);
    assert_eq!(lb, 0, "Least busy device should be n0 ({n0:?}) not {lb}");
}
