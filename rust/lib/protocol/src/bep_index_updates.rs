use crate::bep_fileinfo::{FileInfo, file_info_from_wire};

#[derive(Clone, Debug, Default, PartialEq)]
pub struct Index {
    pub folder: String,
    pub files: Vec<FileInfo>,
    pub last_sequence: i64,
}

impl Index {
    pub(crate) fn to_wire(&self) -> bep::Index {
        bep::Index {
            folder: self.folder.clone(),
            files: self.files.iter().map(|f| f.to_wire(false)).collect(),
            last_sequence: self.last_sequence,
        }
    }
}

pub(crate) fn index_from_wire(w: &bep::Index) -> Index {
    Index {
        folder: w.folder.clone(),
        last_sequence: w.last_sequence,
        files: w.files.iter().map(file_info_from_wire).collect(),
    }
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct IndexUpdate {
    pub folder: String,
    pub files: Vec<FileInfo>,
    pub last_sequence: i64,
    pub prev_sequence: i64,
}

impl IndexUpdate {
    pub(crate) fn to_wire(&self) -> bep::IndexUpdate {
        bep::IndexUpdate {
            folder: self.folder.clone(),
            files: self.files.iter().map(|f| f.to_wire(false)).collect(),
            last_sequence: self.last_sequence,
            prev_sequence: self.prev_sequence,
        }
    }
}

pub(crate) fn index_update_from_wire(w: &bep::IndexUpdate) -> IndexUpdate {
    IndexUpdate {
        folder: w.folder.clone(),
        last_sequence: w.last_sequence,
        prev_sequence: w.prev_sequence,
        files: w.files.iter().map(file_info_from_wire).collect(),
    }
}
