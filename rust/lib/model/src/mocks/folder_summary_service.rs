// Conversion of lib/model/mocks/folderSummaryService.go (counterfeiter).
//
// Skeleton: the fillers add counterfeiter's accessors as in model.rs.

use go::context::Context;
use go::errors::Error;
use protocol::mocks::FakeMethod;

use crate::FolderSummary;

#[derive(Default)]
pub struct FolderSummaryService {
    pub(crate) serve: FakeMethod<(Context,), Result<(), Error>>,
    pub(crate) summary: FakeMethod<(String,), Result<FolderSummary, Error>>,
}

impl crate::FolderSummaryService for FolderSummaryService {
    fn summary(&self, folder: &str) -> Result<FolderSummary, Error> {
        let _ = folder;
        todo!("mocks/folderSummaryService.go:FolderSummaryService.Summary")
    }
}

impl suture::Service for FolderSummaryService {
    fn serve(&self, ctx: Context) -> Result<(), Error> {
        let _ = ctx;
        todo!("mocks/folderSummaryService.go:FolderSummaryService.Serve")
    }
}
