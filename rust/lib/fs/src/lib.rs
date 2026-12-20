//! Conversion of `lib/fs`: the filesystem abstraction (basic, fake, case-checking, mtime, walk and log layers), watching, copy ranges and path helpers.

mod basicfs;
mod basicfs_copy_range;
#[cfg(target_os = "linux")]
mod basicfs_copy_range_copyfilerange;
#[cfg(target_os = "linux")]
mod basicfs_copy_range_ioctl;
#[cfg(target_os = "linux")]
mod basicfs_copy_range_sendfile;
mod basicfs_fileinfo_unix;
#[cfg(target_os = "linux")]
mod basicfs_lstat_broken;
#[cfg(not(target_os = "linux"))]
mod basicfs_lstat_regular;
mod basicfs_platformdata_unix;
#[cfg(test)]
mod basicfs_test;
mod basicfs_unix;
mod basicfs_watch;
#[cfg(target_os = "linux")]
#[path = "basicfs_watch_errors_linux.rs"]
mod basicfs_watch_errors;
#[cfg(not(target_os = "linux"))]
#[path = "basicfs_watch_errors_others.rs"]
mod basicfs_watch_errors;
#[cfg(target_os = "macos")]
#[path = "basicfs_watch_eventtypes_darwin.rs"]
mod basicfs_watch_eventtypes;
#[cfg(target_os = "linux")]
#[path = "basicfs_watch_eventtypes_inotify.rs"]
mod basicfs_watch_eventtypes;
mod basicfs_watch_notkqueue;
#[cfg(test)]
mod basicfs_watch_test;
mod basicfs_xattr_linuxish;
mod basicfs_xattr_unix;
mod casefs;
#[cfg(test)]
mod casefs_test;
mod copyrangemethod;
mod debug;
mod errorfs;
mod fakefs;
#[cfg(test)]
mod fakefs_test;
mod filesystem;
mod filesystem_copy_range;
mod filesystem_copy_range_allwithfallback;
mod filesystem_copy_range_standard;
#[cfg(test)]
mod filesystem_copy_range_test;
#[cfg(test)]
mod filesystem_test;
mod folding;
#[cfg(test)]
mod folding_test;
mod logfs;
mod logger;
mod mathrand;
mod mtimefs;
#[cfg(test)]
mod mtimefs_test;
mod os;
mod platform_common;
mod tempname;
#[cfg(test)]
mod tempname_test;
mod types;
mod util;
#[cfg(test)]
mod util_test;
mod walkfs;
#[cfg(test)]
mod walkfs_test;

pub use basicfs::{
    BasicFilesystem, FILESYSTEM_TYPE_BASIC, OptionJunctionsAsDirs, WatchEventOutsideRootError,
};
pub use basicfs_watch_notkqueue::WATCH_KQUEUE;
pub use casefs::{CaseConflictError, OptionDetectCaseConflicts, is_err_case_conflict};
pub use copyrangemethod::{
    COPY_RANGE_METHOD_ALL_WITH_FALLBACK, COPY_RANGE_METHOD_COPY_FILE_RANGE,
    COPY_RANGE_METHOD_DUPLICATE_EXTENTS, COPY_RANGE_METHOD_IOCTL, COPY_RANGE_METHOD_SEND_FILE,
    COPY_RANGE_METHOD_STANDARD, CopyRangeMethod,
};
pub use fakefs::{FILESYSTEM_TYPE_FAKE, release_fake_watch};
pub use filesystem::{
    ERR_EXIST, ERR_NOT_EXIST, ERR_WATCH_NOT_SUPPORTED, ERR_XATTRS_NOT_SUPPORTED, Event, EventType,
    File, FileInfo, FileMode, Filesystem, MIXED, MODE_PERM, MODE_SETGID, MODE_SETUID, MODE_STICKY,
    MODE_SYMLINK, MODE_TYPE, Matcher, NON_REMOVE, OPT_APPEND, OPT_CREATE, OPT_EXCLUSIVE,
    OPT_FOLLOW, OPT_READ_ONLY, OPT_READ_WRITE, OPT_SYNC, OPT_TRUNCATE, OPT_WRITE_ONLY,
    PATH_SEPARATOR, REMOVE, SKIP_DIR, Usage, XattrFilter, canonicalize, is_exist, is_internal,
    is_not_exist, is_path_separator, is_permission, new_filesystem, write_file,
};
pub use filesystem_copy_range::copy_range;
pub use folding::unicode_lowercase_normalized;
pub use logger::{OptionLogger, logger};
pub use mtimefs::{
    Database, MtimeFSOption, get_mtime_mapping, new_mtime_option, with_case_insensitivity,
};
pub use tempname::{
    UNIX_TEMP_PREFIX, WINDOWS_TEMP_PREFIX, is_temporary, temp_name, temp_name_with_prefix,
};
pub use types::{FilesystemFactory, FilesystemType, Option, register_filesystem_type};
pub use util::{
    common_prefix, expand_tilde, is_parent, path_components, sanitize_path,
    windows_invalid_filename,
};
pub use walkfs::{ERR_INFINITE_RECURSION, WalkFunc, new_walk_filesystem};
