// Conversion of lib/fs/basicfs_platformdata_unix.go.

use go::errors::Error;
use protocol::PlatformData;

use crate::basicfs::BasicFilesystem;
use crate::filesystem::XattrFilter;
use crate::platform_common::unix_platform_data;

impl BasicFilesystem {
    pub(crate) fn platform_data(
        &self,
        name: &str,
        scan_ownership: bool,
        scan_xattrs: bool,
        xattr_filter: &dyn XattrFilter,
    ) -> Result<PlatformData, Error> {
        unix_platform_data(
            self,
            name,
            &self.user_cache,
            &self.group_cache,
            scan_ownership,
            scan_xattrs,
            xattr_filter,
        )
    }
}
