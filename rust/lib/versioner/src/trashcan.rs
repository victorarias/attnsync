// Conversion of lib/versioner/trashcan.go.

use std::cell::RefCell;
use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;

use fs::{FileInfo, Filesystem};
use go::context::Context;
use go::errors::Error;
use go::time::{self, Time};

use crate::empty_dir_tracker::EmptyDirTracker;
use crate::simple::fs_desc;
use crate::util::{archive_file, restore_file, retrieve_versions, versioner_fs_from_folder_cfg};
use crate::versioner::{FileVersion, Versioner};

// Go's init registers newTrashcan as "trashcan"; see FACTORIES in versioner.rs.

pub(crate) struct Trashcan {
    pub(crate) folder_fs: Arc<dyn Filesystem>,
    pub(crate) versions_fs: Arc<dyn Filesystem>,
    pub(crate) cleanout_days: i64,
    pub(crate) copy_range_method: fs::CopyRangeMethod,
}

pub(crate) fn new_trashcan(cfg: &config::FolderConfiguration) -> Trashcan {
    let cleanout_days = go::strconv::atoi(
        cfg.versioning
            .params
            .get("cleanoutDays")
            .map_or("", String::as_str),
    )
    .unwrap_or(0);
    // On error we default to 0, "do not clean out the trash can"

    let s = Trashcan {
        folder_fs: cfg.filesystem(&[]),
        versions_fs: versioner_fs_from_folder_cfg(cfg),
        cleanout_days,
        copy_range_method: cfg.copy_range_method.to_fs(),
    };

    slogutil::adapter(Some(&cfg.logger())).debugf(format_args!("instantiated {s:?}"));
    s
}

impl Versioner for Trashcan {
    /// Archive moves the named file away to a version archive. If this function
    /// returns nil, the named file does not exist any more (has been archived).
    fn archive(&self, file_path: &str) -> Result<(), Error> {
        archive_file(
            self.copy_range_method,
            &*self.folder_fs,
            &*self.versions_fs,
            file_path,
            &|name: &str, _tag: &str| name.to_string(),
        )
    }

    fn clean(&self, ctx: &Context) -> Result<(), Error> {
        if self.cleanout_days <= 0 {
            return Ok(());
        }

        if let Err(err) = self.versions_fs.lstat(".")
            && fs::is_not_exist(&err)
        {
            return Ok(());
        }

        // Go's time.Duration arithmetic wraps on overflow.
        let cutoff =
            time::now().add_nanos((-24 * self.cleanout_days).wrapping_mul(3_600_000_000_000));
        let mut dir_tracker = EmptyDirTracker::default();

        let mut walk_fn = |path: &str, info: Option<Arc<dyn FileInfo>>, err: Option<Error>| {
            if let Some(err) = err {
                return Err(err);
            }

            if let Some(err) = ctx.err() {
                return Err(err);
            }
            let info = info.expect("walk passes a FileInfo when there is no error");

            if info.is_dir() && !info.is_symlink() {
                dir_tracker.add_dir(path);
                return Ok(());
            }

            if info.mod_time().before(&cutoff) {
                // The file is too old; remove it.
                self.versions_fs.remove(path)
            } else {
                // Keep this file, and remember it so we don't unnecessarily try
                // to remove this directory.
                dir_tracker.add_file(path);
                Ok(())
            }
        };

        self.versions_fs.walk(".", &mut walk_fn)?;

        dir_tracker.delete_empty_dirs(&*self.versions_fs);

        Ok(())
    }

    fn get_versions(&self) -> Result<HashMap<String, Vec<FileVersion>>, Error> {
        retrieve_versions(&*self.versions_fs)
    }

    fn restore(&self, filepath: &str, version_time: Time) -> Result<(), Error> {
        // If we have an untagged file A and want to restore it on top of existing file A, we can't first archive the
        // existing A as we'd overwrite the old A version, therefore when we archive existing file, we archive it with a
        // tag but when the restoration is finished, we rename it (untag it). This is only important if when restoring A,
        // there already exists a file at the same location

        // If we restore a deleted file, there won't be a conflict and archiving won't happen thus there won't be anything
        // in the archive to rename afterwards. Log whether the file exists prior to restoring.
        let dst_path_err = self.folder_fs.lstat(filepath).err();

        let tagged_name = RefCell::new(String::new());
        let tagger = |name: &str, _tag: &str| -> String {
            // We also abuse the fact that tagger gets called twice, once for tagging the restoration version, which
            // should just return the plain name, and second time by archive which archives existing file in the folder.
            // We can't use TagFilename here, as restoreFile would discover that as a valid version and restore that instead.
            let mut tagged_name = tagged_name.borrow_mut();
            if !tagged_name.is_empty() {
                return tagged_name.clone();
            }

            *tagged_name = fs::temp_name(name);
            name.to_string()
        };

        let err = restore_file(
            self.copy_range_method,
            &*self.versions_fs,
            &*self.folder_fs,
            filepath,
            version_time,
            &tagger,
        );
        let tagged_name = tagged_name.take();
        if tagged_name.is_empty() {
            return err;
        }

        // If a deleted file was restored, even though the RenameOrCopy method is robust, check if the file exists and
        // skip the renaming function if this is the case.
        if let Some(dst_path_err) = &dst_path_err
            && fs::is_not_exist(dst_path_err)
        {
            self.folder_fs.lstat(filepath)?;

            return Ok(());
        }

        self.versions_fs.rename(&tagged_name, filepath)
    }
}

impl fmt::Display for Trashcan {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "trashcan@{:p}", self)
    }
}

/// Stands in for Go's `%#v` in the "instantiated" debug line.
impl fmt::Debug for Trashcan {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("versioner.trashcan")
            .field("folderFs", &fs_desc(&*self.folder_fs))
            .field("versionsFs", &fs_desc(&*self.versions_fs))
            .field("cleanoutDays", &self.cleanout_days)
            .field("copyRangeMethod", &self.copy_range_method)
            .finish()
    }
}
