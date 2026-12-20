// Conversion of lib/stats/device.go.

use std::time::Duration;

use db::Typed;
use go::errors::Error;
use go::time::Time;
use serde::{Deserialize, Serialize};

const LAST_SEEN_KEY: &str = "lastSeen";
const CONN_DURATION_KEY: &str = "lastConnDuration";

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct DeviceStatistics {
    #[serde(rename = "lastSeen")]
    pub last_seen: Time,
    #[serde(rename = "lastConnectionDurationS")]
    pub last_connection_duration_s: f64,
}

pub struct DeviceStatisticsReference {
    kv: Typed,
}

pub fn new_device_statistics_reference(kv: Typed) -> DeviceStatisticsReference {
    DeviceStatisticsReference { kv }
}

impl DeviceStatisticsReference {
    pub fn get_last_seen(&self) -> Result<Time, Error> {
        match self.kv.time(LAST_SEEN_KEY)? {
            Some(t) => Ok(t),
            // The default here is 1970-01-01 as opposed to the default
            // time.Time{} from s.ns
            None => Ok(go::time::unix(0, 0)),
        }
    }

    pub fn get_last_connection_duration(&self) -> Result<Duration, Error> {
        match self.kv.int64(CONN_DURATION_KEY)? {
            // Only ever written from a connection's duration, which is not
            // negative; std's Duration cannot hold a negative value.
            Some(d) => Ok(Duration::from_nanos(d.max(0) as u64)),
            None => Ok(Duration::ZERO),
        }
    }

    pub fn was_seen(&self) -> Result<(), Error> {
        self.kv.put_time(
            LAST_SEEN_KEY,
            go::time::now().truncate(Duration::from_secs(1)),
        )
    }

    pub fn last_connection_duration(&self, d: Duration) -> Result<(), Error> {
        self.kv.put_int64(CONN_DURATION_KEY, d.as_nanos() as i64)
    }

    pub fn get_statistics(&self) -> Result<DeviceStatistics, Error> {
        let last_seen = self.get_last_seen()?;
        let last_conn_duration = self.get_last_connection_duration()?;
        Ok(DeviceStatistics {
            last_seen,
            last_connection_duration_s: last_conn_duration.as_secs_f64(),
        })
    }
}
