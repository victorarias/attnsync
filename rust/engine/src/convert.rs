//! The table, the comparison and the stream each have their own type for a path and
//! for what is there.

use attnsync_kernel::{Hash, Kind, RelPath};
use attnsync_store::{EntryKind, NfcPath};

pub fn kind_of(entry: &EntryKind) -> Kind {
    match entry {
        EntryKind::File { hash, exec } => Kind::File {
            hash: Hash(hash.0),
            exec: *exec,
        },
        EntryKind::Folder => Kind::Folder,
        EntryKind::Symlink { target } => Kind::Symlink {
            target: target.clone(),
        },
    }
}

pub fn entry_kind(kind: &Kind) -> EntryKind {
    match kind {
        Kind::File { hash, exec } => EntryKind::File {
            hash: attnsync_store::Hash(hash.0),
            exec: *exec,
        },
        Kind::Folder => EntryKind::Folder,
        Kind::Symlink { target } => EntryKind::Symlink {
            target: target.clone(),
        },
    }
}

pub fn rel_path(path: &NfcPath) -> RelPath {
    RelPath::parse(path.as_str()).expect("a path that the table took")
}

/// An error if a peer names a path that no table can hold.
pub fn nfc_path(path: &RelPath) -> Result<NfcPath, String> {
    NfcPath::parse(path.as_str()).map_err(|e| format!("{}: {e}", path.as_str()))
}
