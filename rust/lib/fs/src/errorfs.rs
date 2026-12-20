// Conversion of lib/fs/errorfs.go.

use std::sync::Arc;

use go::chan::Receiver;
use go::context::Context;
use go::errors::Error;
use go::time::Time;
use protocol::{PlatformData, Xattr};

use crate::filesystem::{Event, File, FileInfo, FileMode, Filesystem, Matcher, Usage, XattrFilter};
use crate::types::FilesystemType;
use crate::walkfs::WalkFunc;

pub(crate) struct ErrorFilesystem {
    pub(crate) err: Error,
    pub(crate) fs_type: FilesystemType,
    pub(crate) uri: String,
}

impl Filesystem for ErrorFilesystem {
    fn chmod(&self, _: &str, _: FileMode) -> Result<(), Error> {
        Err(self.err.clone())
    }
    fn lchown(&self, _: &str, _: &str, _: &str) -> Result<(), Error> {
        Err(self.err.clone())
    }
    fn chtimes(&self, _: &str, _: Time, _: Time) -> Result<(), Error> {
        Err(self.err.clone())
    }
    fn create(&self, _: &str) -> Result<Arc<dyn File>, Error> {
        Err(self.err.clone())
    }
    fn create_symlink(&self, _: &str, _: &str) -> Result<(), Error> {
        Err(self.err.clone())
    }
    fn dir_names(&self, _: &str) -> Result<Vec<String>, Error> {
        Err(self.err.clone())
    }
    fn get_xattr(&self, _: &str, _: &dyn XattrFilter) -> Result<Vec<Xattr>, Error> {
        Err(self.err.clone())
    }
    fn set_xattr(&self, _: &str, _: &[Xattr], _: &dyn XattrFilter) -> Result<(), Error> {
        Err(self.err.clone())
    }
    fn lstat(&self, _: &str) -> Result<Arc<dyn FileInfo>, Error> {
        Err(self.err.clone())
    }
    fn mkdir(&self, _: &str, _: FileMode) -> Result<(), Error> {
        Err(self.err.clone())
    }
    fn mkdir_all(&self, _: &str, _: FileMode) -> Result<(), Error> {
        Err(self.err.clone())
    }
    fn open(&self, _: &str) -> Result<Arc<dyn File>, Error> {
        Err(self.err.clone())
    }
    fn open_file(&self, _: &str, _: i64, _: FileMode) -> Result<Arc<dyn File>, Error> {
        Err(self.err.clone())
    }
    fn read_symlink(&self, _: &str) -> Result<String, Error> {
        Err(self.err.clone())
    }
    fn remove(&self, _: &str) -> Result<(), Error> {
        Err(self.err.clone())
    }
    fn remove_all(&self, _: &str) -> Result<(), Error> {
        Err(self.err.clone())
    }
    fn rename(&self, _: &str, _: &str) -> Result<(), Error> {
        Err(self.err.clone())
    }
    fn stat(&self, _: &str) -> Result<Arc<dyn FileInfo>, Error> {
        Err(self.err.clone())
    }
    fn walk(&self, _: &str, _: &mut WalkFunc<'_>) -> Result<(), Error> {
        Err(self.err.clone())
    }
    fn unhide(&self, _: &str) -> Result<(), Error> {
        Err(self.err.clone())
    }
    fn hide(&self, _: &str) -> Result<(), Error> {
        Err(self.err.clone())
    }
    fn glob(&self, _: &str) -> Result<Vec<String>, Error> {
        Err(self.err.clone())
    }
    fn roots(&self) -> Result<Vec<String>, Error> {
        Err(self.err.clone())
    }
    fn usage(&self, _: &str) -> Result<Usage, Error> {
        Err(self.err.clone())
    }
    fn type_(&self) -> FilesystemType {
        self.fs_type.clone()
    }
    fn uri(&self) -> String {
        self.uri.clone()
    }
    fn options(&self) -> Vec<Arc<dyn crate::Option>> {
        Vec::new()
    }
    fn same_file(&self, _: &dyn FileInfo, _: &dyn FileInfo) -> bool {
        false
    }
    fn watch(
        &self,
        _: &str,
        _: Arc<dyn Matcher>,
        _: &Context,
        _: bool,
    ) -> Result<(Receiver<Event>, Receiver<Error>), Error> {
        Err(self.err.clone())
    }
    fn platform_data(
        &self,
        _: &str,
        _: bool,
        _: bool,
        _: &dyn XattrFilter,
    ) -> Result<PlatformData, Error> {
        Err(self.err.clone())
    }
}
