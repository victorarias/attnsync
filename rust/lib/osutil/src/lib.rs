//! Conversion of `lib/osutil`: atomic file writes, rename-or-copy, symlink traversal checks and small OS helpers.

mod atomic;
#[cfg(test)]
mod atomic_test;
#[cfg(test)]
mod atomic_unix_test;
#[cfg(target_os = "macos")]
mod filenames_darwin;
#[cfg(not(target_os = "macos"))]
mod filenames_unix;
mod hidden_unix;
#[cfg(target_os = "linux")]
mod lowprio_linux;
#[cfg(not(target_os = "linux"))]
mod lowprio_unix;
mod multiwriter;
#[cfg(test)]
mod multiwriter_test;
mod net;
mod osutil;
#[cfg(test)]
mod osutil_test;
mod replacingwriter;
#[cfg(test)]
mod replacingwriter_test;
mod rlimit_unix;
mod tempfile;
mod traversessymlink;
#[cfg(test)]
mod traversessymlink_test;

pub use atomic::{AtomicWriter, ERR_CLOSED, TEMP_PREFIX, create_atomic, create_atomic_filesystem};
#[cfg(target_os = "macos")]
pub use filenames_darwin::{native_filename, normalized_filename};
#[cfg(not(target_os = "macos"))]
pub use filenames_unix::{native_filename, normalized_filename};
pub use hidden_unix::hide_console;
#[cfg(target_os = "linux")]
pub use lowprio_linux::set_low_priority;
#[cfg(not(target_os = "linux"))]
pub use lowprio_unix::set_low_priority;
pub use multiwriter::TolerantMultiWriter;
pub use net::{get_interface_addrs, ip_from_addr, ip_from_string};
pub use osutil::{copy, dir_size, is_deleted, rename_or_copy};
pub use replacingwriter::{ReplacingWriter, line_endings_writer};
pub use rlimit_unix::maximize_open_file_limit;
pub use tempfile::temp_file;
pub use traversessymlink::{NotADirectoryError, TraversesSymlinkError, traverses_symlink};
