//! Conversion of `lib/model/mocks`: counterfeiter fakes of Model and FolderSummaryService.

mod fake;
mod folder_summary_service;
mod model;

pub use fake::{Ret, ZeroValue};
pub use folder_summary_service::FolderSummaryService;
pub use model::Model;
