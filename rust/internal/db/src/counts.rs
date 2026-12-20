// Conversion of internal/db/counts.go.

use std::fmt;

use protocol::{
    DeviceID, EMPTY_DEVICE_ID, FLAG_LOCAL_IGNORED, FLAG_LOCAL_MUST_RESCAN, FLAG_LOCAL_NEEDED,
    FLAG_LOCAL_RECEIVE_ONLY, FLAG_LOCAL_UNSUPPORTED, FlagLocal,
};

#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Counts {
    pub files: i64,
    pub directories: i64,
    pub symlinks: i64,
    pub deleted: i64,
    pub bytes: i64,
    pub sequence: i64,          // zero for the global state
    pub device_id: DeviceID,    // device ID for remote devices, or special values for local/global
    pub local_flags: FlagLocal, // the local flag for this count bucket
}

impl Counts {
    pub fn add(&self, other: &Counts) -> Counts {
        Counts {
            files: self.files + other.files,
            directories: self.directories + other.directories,
            symlinks: self.symlinks + other.symlinks,
            deleted: self.deleted + other.deleted,
            bytes: self.bytes + other.bytes,
            sequence: self.sequence + other.sequence,
            device_id: EMPTY_DEVICE_ID,
            local_flags: self.local_flags | other.local_flags,
        }
    }

    pub fn total_items(&self) -> i64 {
        self.files + self.directories + self.symlinks + self.deleted
    }
}

impl fmt::Display for Counts {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut flags = String::new();
        if self.local_flags & FLAG_LOCAL_NEEDED != FlagLocal(0) {
            flags.push_str("Need");
        }
        if self.local_flags & FLAG_LOCAL_IGNORED != FlagLocal(0) {
            flags.push_str("Ignored");
        }
        if self.local_flags & FLAG_LOCAL_MUST_RESCAN != FlagLocal(0) {
            flags.push_str("Rescan");
        }
        if self.local_flags & FLAG_LOCAL_RECEIVE_ONLY != FlagLocal(0) {
            flags.push_str("Recvonly");
        }
        if self.local_flags & FLAG_LOCAL_UNSUPPORTED != FlagLocal(0) {
            flags.push_str("Unsupported");
        }
        if self.local_flags != FlagLocal(0) {
            flags.push_str(&format!("({:x})", self.local_flags.0));
        }
        if flags.is_empty() {
            flags.push_str("---");
        }
        write!(
            f,
            "{{Device:{}, Files:{}, Dirs:{}, Symlinks:{}, Del:{}, Bytes:{}, Seq:{}, Flags:{}}}",
            self.device_id,
            self.files,
            self.directories,
            self.symlinks,
            self.deleted,
            self.bytes,
            self.sequence,
            flags
        )
    }
}

impl Counts {
    /// Equal compares the numbers only, not sequence/dev/flags.
    pub fn equal(&self, o: &Counts) -> bool {
        self.files == o.files
            && self.directories == o.directories
            && self.symlinks == o.symlinks
            && self.deleted == o.deleted
            && self.bytes == o.bytes
    }
}
