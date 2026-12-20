// Conversion of lib/fs/filesystem_copy_range.go.

use std::collections::HashMap;
use std::sync::{Arc, LazyLock, Mutex};

use go::errors::{Errno, Error};

use crate::copyrangemethod::{
    COPY_RANGE_METHOD_ALL_WITH_FALLBACK, COPY_RANGE_METHOD_STANDARD, CopyRangeMethod,
};
use crate::filesystem::File;

pub(crate) type CopyRangeImplementation =
    Arc<dyn Fn(&dyn File, &dyn File, i64, i64, i64) -> Result<(), Error> + Send + Sync>;

// Go registers each method from an init function in its own file.
pub(crate) static COPY_RANGE_METHODS: LazyLock<
    Mutex<HashMap<CopyRangeMethod, CopyRangeImplementation>>,
> = LazyLock::new(|| {
    let mut m = HashMap::new();
    register_copy_range_implementation(
        &mut m,
        COPY_RANGE_METHOD_STANDARD,
        Arc::new(crate::filesystem_copy_range_standard::copy_range_standard),
    );
    register_copy_range_implementation(
        &mut m,
        COPY_RANGE_METHOD_ALL_WITH_FALLBACK,
        Arc::new(crate::filesystem_copy_range_allwithfallback::copy_range_all_with_fallback),
    );
    #[cfg(target_os = "linux")]
    {
        use crate::basicfs_copy_range::copy_range_implementation_for_basic_file;
        use crate::copyrangemethod::{
            COPY_RANGE_METHOD_COPY_FILE_RANGE, COPY_RANGE_METHOD_IOCTL, COPY_RANGE_METHOD_SEND_FILE,
        };
        register_copy_range_implementation(
            &mut m,
            COPY_RANGE_METHOD_COPY_FILE_RANGE,
            copy_range_implementation_for_basic_file(
                crate::basicfs_copy_range_copyfilerange::copy_range_copy_file_range,
            ),
        );
        register_copy_range_implementation(
            &mut m,
            COPY_RANGE_METHOD_IOCTL,
            copy_range_implementation_for_basic_file(
                crate::basicfs_copy_range_ioctl::copy_range_ioctl,
            ),
        );
        register_copy_range_implementation(
            &mut m,
            COPY_RANGE_METHOD_SEND_FILE,
            copy_range_implementation_for_basic_file(
                crate::basicfs_copy_range_sendfile::copy_range_send_file,
            ),
        );
    }
    Mutex::new(m)
});

fn register_copy_range_implementation(
    m: &mut HashMap<CopyRangeMethod, CopyRangeImplementation>,
    copy_method: CopyRangeMethod,
    imp: CopyRangeImplementation,
) {
    slogutil::adapter(Some(&slogutil::logger(None)))
        .debugln(&[&format!("Registering {copy_method} copyRange method")]);

    m.insert(copy_method, imp);
}

/// CopyRange tries to use the specified method to copy data between two files.
/// Takes size bytes at offset srcOffset from the source file, and copies the data to destination file at offset
/// dstOffset. If required, adjusts the size of the destination file to fit that much data.
///
/// On Linux/BSD you can ask it to use ioctl and copy_file_range system calls, which if the underlying filesystem supports
/// it tries referencing existing data in the source file, instead of making a copy and taking up additional space.
///
/// CopyRange does its best to have no effect on src and dst file offsets (copy operation should not affect it).
pub fn copy_range(
    copy_method: CopyRangeMethod,
    src: &dyn File,
    dst: &dyn File,
    src_offset: i64,
    dst_offset: i64,
    size: i64,
) -> Result<(), Error> {
    let imp = COPY_RANGE_METHODS
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(&copy_method)
        .cloned();
    if let Some(imp) = imp {
        return imp(src, dst, src_offset, dst_offset, size);
    }

    Err(Error::from_value(Errno(libc::ENOTSUP)))
}
