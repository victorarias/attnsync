// Conversion of lib/stats/folder.go.

use std::time::Duration;

use db::Typed;
use go::errors::Error;
use go::time::Time;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct FolderStatistics {
    #[serde(rename = "lastFile")]
    pub last_file: LastFile,
    #[serde(rename = "lastScan")]
    pub last_scan: Time,
}

pub struct FolderStatisticsReference {
    kv: Typed,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct LastFile {
    pub at: Time,
    pub filename: String,
    pub deleted: bool,
}

pub fn new_folder_statistics_reference(kv: Typed) -> FolderStatisticsReference {
    FolderStatisticsReference { kv }
}

impl FolderStatisticsReference {
    pub fn get_last_file(&self) -> Result<LastFile, Error> {
        let Some(at) = self.kv.time("lastFileAt")? else {
            return Ok(LastFile::default());
        };
        let Some(file) = self.kv.string("lastFileName")? else {
            return Ok(LastFile::default());
        };
        let deleted = self.kv.bool("lastFileDeleted")?.unwrap_or_default();
        Ok(LastFile {
            at,
            filename: file,
            deleted,
        })
    }

    pub fn received_file(&self, file: &str, deleted: bool) -> Result<(), Error> {
        self.kv.put_time(
            "lastFileAt",
            go::time::now().truncate(Duration::from_secs(1)),
        )?;
        self.kv.put_string("lastFileName", file)?;
        self.kv.put_bool("lastFileDeleted", deleted)?;
        Ok(())
    }

    pub fn scan_completed(&self) -> Result<(), Error> {
        self.kv
            .put_time("lastScan", go::time::now().truncate(Duration::from_secs(1)))
    }

    pub fn get_last_scan_time(&self) -> Result<Time, Error> {
        Ok(self.kv.time("lastScan")?.unwrap_or_default())
    }

    pub fn get_statistics(&self) -> Result<FolderStatistics, Error> {
        let last_file = self.get_last_file()?;
        let last_scan_time = self.get_last_scan_time()?;
        Ok(FolderStatistics {
            last_file,
            last_scan: last_scan_time,
        })
    }
}
