use crate::bep_clusterconfig::wire_enum;
use crate::vector::{Vector, vector_from_wire};

wire_enum!(
    FileDownloadProgressUpdateType,
    bep::FileDownloadProgressUpdateType
);

pub const FILE_DOWNLOAD_PROGRESS_UPDATE_TYPE_APPEND: FileDownloadProgressUpdateType =
    FileDownloadProgressUpdateType(bep::FileDownloadProgressUpdateType::Append as i32);
pub const FILE_DOWNLOAD_PROGRESS_UPDATE_TYPE_FORGET: FileDownloadProgressUpdateType =
    FileDownloadProgressUpdateType(bep::FileDownloadProgressUpdateType::Forget as i32);

#[derive(Clone, Debug, Default, PartialEq)]
pub struct DownloadProgress {
    pub folder: String,
    pub updates: Vec<FileDownloadProgressUpdate>,
}

impl DownloadProgress {
    pub(crate) fn to_wire(&self) -> bep::DownloadProgress {
        bep::DownloadProgress {
            folder: self.folder.clone(),
            updates: self
                .updates
                .iter()
                .map(FileDownloadProgressUpdate::to_wire)
                .collect(),
        }
    }
}

pub(crate) fn download_progress_from_wire(w: &bep::DownloadProgress) -> DownloadProgress {
    DownloadProgress {
        folder: w.folder.clone(),
        updates: w
            .updates
            .iter()
            .map(file_download_progress_update_from_wire)
            .collect(),
    }
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct FileDownloadProgressUpdate {
    pub update_type: FileDownloadProgressUpdateType,
    pub name: String,
    pub version: Vector,
    pub block_indexes: Vec<i64>,
    pub block_size: i64,
}

impl FileDownloadProgressUpdate {
    fn to_wire(&self) -> bep::FileDownloadProgressUpdate {
        bep::FileDownloadProgressUpdate {
            update_type: self.update_type.0,
            name: self.name.clone(),
            version: Some(self.version.to_wire()),
            block_indexes: self.block_indexes.iter().map(|&b| b as i32).collect(),
            block_size: self.block_size as i32,
        }
    }
}

fn file_download_progress_update_from_wire(
    w: &bep::FileDownloadProgressUpdate,
) -> FileDownloadProgressUpdate {
    FileDownloadProgressUpdate {
        update_type: FileDownloadProgressUpdateType(w.update_type),
        name: w.name.clone(),
        version: vector_from_wire(w.version.as_ref()),
        block_indexes: w.block_indexes.iter().map(|&b| b as i64).collect(),
        block_size: w.block_size as i64,
    }
}
