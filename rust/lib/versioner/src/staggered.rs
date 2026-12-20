// Conversion of lib/versioner/staggered.go.

use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;

use fs::Filesystem;
use go::context::Context;
use go::errors::Error;
use go::time::{self, Time};

use crate::simple::fs_desc;
use crate::util::{
    archive_file, clean, clean_versions, extract_tag, find_all_versions, restore_file,
    retrieve_versions, tag_filename, versioner_fs_from_folder_cfg,
};
use crate::versioner::{FileVersion, TIME_FORMAT, Versioner};

// Go's init registers newStaggered as "staggered"; see FACTORIES in versioner.rs.

#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub(crate) struct Interval {
    pub(crate) step: i64,
    pub(crate) end: i64,
}

pub(crate) struct Staggered {
    pub(crate) folder_fs: Arc<dyn Filesystem>,
    pub(crate) versions_fs: Arc<dyn Filesystem>,
    pub(crate) interval: [Interval; 4],
    pub(crate) copy_range_method: fs::CopyRangeMethod,
}

pub(crate) fn new_staggered(cfg: &config::FolderConfiguration) -> Staggered {
    let params = &cfg.versioning.params;
    let max_age = params
        .get("maxAge")
        .map_or("", String::as_str)
        .parse::<i64>()
        .unwrap_or(31536000); // Default: ~1 year

    let versions_fs = versioner_fs_from_folder_cfg(cfg);

    let s = Staggered {
        folder_fs: cfg.filesystem(&[]),
        versions_fs,
        interval: [
            Interval {
                step: 30,
                end: 60 * 60,
            }, // first hour -> 30 sec between versions
            Interval {
                step: 60 * 60,
                end: 24 * 60 * 60,
            }, // next day -> 1 h between versions
            Interval {
                step: 24 * 60 * 60,
                end: 30 * 24 * 60 * 60,
            }, // next 30 days -> 1 day between versions
            Interval {
                step: 7 * 24 * 60 * 60,
                end: max_age,
            }, // next year -> 1 week between versions
        ],
        copy_range_method: cfg.copy_range_method.to_fs(),
    };

    slogutil::adapter(Some(&cfg.logger())).debugf(format_args!("instantiated {s:?}"));
    s
}

impl Staggered {
    pub(crate) fn to_remove(&self, mut versions: Vec<String>, now: Time) -> Vec<String> {
        let mut prev_age: i64 = 0;
        let mut first_file = true;
        let mut remove = Vec::new();

        // The list of versions may or may not be properly sorted.
        versions.sort();

        for version in versions {
            let version_time =
                match time::parse_in_location(TIME_FORMAT, &extract_tag(&version), time::LOCAL) {
                    Ok(t) => t,
                    Err(err) => {
                        slogutil::adapter(Some(&fs::logger(&*self.folder_fs))).debugf(
                            format_args!(
                                "Versioner: file name {} is invalid: {}",
                                go::strconv::quote(&version),
                                err
                            ),
                        );
                        continue;
                    }
                };
            // Go's int64(now.Sub(versionTime).Seconds()).
            let age = (now.sub_nanos(&version_time) as f64 / 1e9) as i64;

            // If the file is older than the max age of the last interval, remove it
            let last_intv = self.interval[self.interval.len() - 1];
            if last_intv.end > 0 && age > last_intv.end {
                slogutil::adapter(Some(&fs::logger(&*self.folder_fs)))
                    .debugln(&[&"Versioner: File over maximum age -> delete ", &version]);
                remove.push(version);
                continue;
            }

            // If it's the first (oldest) file in the list we can skip the interval checks
            if first_file {
                prev_age = age;
                first_file = false;
                continue;
            }

            // Find the interval the file fits in
            let mut used_interval = Interval::default();
            for intv in self.interval {
                used_interval = intv;
                if age < used_interval.end {
                    break;
                }
            }

            if prev_age - age < used_interval.step {
                slogutil::adapter(Some(&fs::logger(&*self.folder_fs)))
                    .debugln(&[&"too many files in step -> delete", &version]);
                remove.push(version);
                continue;
            }

            prev_age = age;
        }

        remove
    }
}

impl Versioner for Staggered {
    fn clean(&self, ctx: &Context) -> Result<(), Error> {
        clean(ctx, &*self.versions_fs, &|versions, now| {
            self.to_remove(versions, now)
        })
    }

    /// Archive moves the named file away to a version archive. If this function
    /// returns nil, the named file does not exist any more (has been archived).
    fn archive(&self, file_path: &str) -> Result<(), Error> {
        archive_file(
            self.copy_range_method,
            &*self.folder_fs,
            &*self.versions_fs,
            file_path,
            &tag_filename,
        )?;

        clean_versions(
            &*self.versions_fs,
            find_all_versions(&*self.versions_fs, file_path),
            &|versions, now| self.to_remove(versions, now),
        );

        Ok(())
    }

    fn get_versions(&self) -> Result<HashMap<String, Vec<FileVersion>>, Error> {
        retrieve_versions(&*self.versions_fs)
    }

    fn restore(&self, filepath: &str, version_time: Time) -> Result<(), Error> {
        restore_file(
            self.copy_range_method,
            &*self.versions_fs,
            &*self.folder_fs,
            filepath,
            version_time,
            &tag_filename,
        )
    }
}

impl fmt::Display for Staggered {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Staggered/@{:p}", self)
    }
}

/// Stands in for Go's `%#v` in the "instantiated" debug line.
impl fmt::Debug for Staggered {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("versioner.staggered")
            .field("folderFs", &fs_desc(&*self.folder_fs))
            .field("versionsFs", &fs_desc(&*self.versions_fs))
            .field("interval", &self.interval)
            .field("copyRangeMethod", &self.copy_range_method)
            .finish()
    }
}
