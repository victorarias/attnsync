// Conversion of lib/model/deviceactivity.go.

use std::collections::HashMap;

use parking_lot::Mutex;
use protocol::DeviceID;

use crate::Availability;

/// deviceActivity tracks the number of outstanding requests per device and can
/// answer which device is least busy. It is safe for use from multiple
/// goroutines.
pub(crate) struct DeviceActivity {
    pub(crate) act: Mutex<HashMap<DeviceID, i64>>,
}

pub(crate) fn new_device_activity() -> DeviceActivity {
    DeviceActivity {
        act: Mutex::new(HashMap::new()),
    }
}

impl DeviceActivity {
    /// Returns the index of the least busy device, or -1 if all are too busy.
    pub(crate) fn least_busy(&self, availability: &[Availability]) -> i64 {
        let act = self.act.lock();
        let mut low: i64 = (2 << 30) - 1;
        let mut best: i64 = -1;
        for (i, a) in availability.iter().enumerate() {
            let usage = act.get(&a.id).copied().unwrap_or(0);
            if usage < low {
                low = usage;
                best = i as i64;
            }
        }
        best
    }

    pub(crate) fn using(&self, availability: &Availability) {
        *self.act.lock().entry(availability.id).or_insert(0) += 1;
    }

    pub(crate) fn done(&self, availability: &Availability) {
        *self.act.lock().entry(availability.id).or_insert(0) -= 1;
    }
}
