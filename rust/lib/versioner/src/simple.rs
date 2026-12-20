// Conversion of lib/versioner/simple.go.

use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;

use fs::Filesystem;
use go::context::Context;
use go::errors::Error;
use go::time::{self, Time};

use crate::util::{
    archive_file, clean, clean_versions, extract_tag, find_all_versions, restore_file,
    retrieve_versions, tag_filename, versioner_fs_from_folder_cfg,
};
use crate::versioner::{FileVersion, TIME_FORMAT, Versioner};

// Go's init registers newSimple as "simple"; see FACTORIES in versioner.rs.

pub(crate) struct Simple {
    pub(crate) keep: i64,
    pub(crate) cleanout_days: i64,
    pub(crate) folder_fs: Arc<dyn Filesystem>,
    pub(crate) versions_fs: Arc<dyn Filesystem>,
    pub(crate) copy_range_method: fs::CopyRangeMethod,
}

pub(crate) fn new_simple(cfg: &config::FolderConfiguration) -> Simple {
    let param = |key: &str| cfg.versioning.params.get(key).map_or("", String::as_str);
    let keep = go::strconv::atoi(param("keep"));
    let cleanout_days = go::strconv::atoi(param("cleanoutDays")).unwrap_or(0);
    // On error we default to 0, "do not clean out the versioned items"

    let keep = keep.unwrap_or(5); // A reasonable default

    let s = Simple {
        keep,
        cleanout_days,
        folder_fs: cfg.filesystem(&[]),
        versions_fs: versioner_fs_from_folder_cfg(cfg),
        copy_range_method: cfg.copy_range_method.to_fs(),
    };

    slogutil::adapter(Some(&cfg.logger())).debugf(format_args!("instantiated {s:?}"));
    s
}

impl Versioner for Simple {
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

    fn clean(&self, ctx: &Context) -> Result<(), Error> {
        clean(ctx, &*self.versions_fs, &|versions, now| {
            self.to_remove(versions, now)
        })
    }
}

impl Simple {
    pub(crate) fn to_remove(&self, mut versions: Vec<String>, now: Time) -> Vec<String> {
        let mut remove = Vec::new();

        // The list of versions may or may not be properly sorted.
        versions.sort();

        // If the amount of elements exceeds the limit: the oldest elements are to be removed.
        if versions.len() as i64 > self.keep {
            let kept = versions.split_off(versions.len() - self.keep as usize);
            remove = versions;
            versions = kept;
        }

        // If cleanoutDays is not a positive value then don't remove based on age.
        if self.cleanout_days <= 0 {
            return remove;
        }

        // Go's time.Duration arithmetic wraps on overflow.
        let max_age = self.cleanout_days.wrapping_mul(24 * 3600 * 1_000_000_000);

        // For the rest of the versions, elements which are too old are to be removed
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

            if now.sub_nanos(&version_time) > max_age {
                remove.push(version);
            }
        }

        remove
    }
}

/// Stands in for Go's `%#v` in the "instantiated" debug line; filesystems
/// print as their type and URI.
impl fmt::Debug for Simple {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("versioner.simple")
            .field("keep", &self.keep)
            .field("cleanoutDays", &self.cleanout_days)
            .field("folderFs", &fs_desc(&*self.folder_fs))
            .field("versionsFs", &fs_desc(&*self.versions_fs))
            .field("copyRangeMethod", &self.copy_range_method)
            .finish()
    }
}

/// A filesystem in a debug line: its type and URI.
pub(crate) fn fs_desc(f: &dyn Filesystem) -> String {
    format!("{} {}", f.type_(), f.uri())
}
