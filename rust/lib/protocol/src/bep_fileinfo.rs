use std::fmt;
use std::ops::{BitAnd, BitAndAssign, BitOr, BitOrAssign, Not};
use std::sync::LazyLock;
use std::time::Duration;

use go::slog;
use go::strconv::{quote, quote_bytes};
use go::time::Time;
use sha2::{Digest, Sha256};

use crate::bep_clusterconfig::wire_enum;
use crate::deviceid::ShortID;
use crate::protocol::{DESIRED_PER_FILE_BLOCKS, KIB, MAX_BLOCK_SIZE, MIB, MIN_BLOCK_SIZE};
use crate::vector::{Ordering, Vector, vector_from_wire};

#[derive(Clone, Copy, Default, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct FlagLocal(pub u32);

// FileInfo.LocalFlags flags
pub const FLAG_LOCAL_UNSUPPORTED: FlagLocal = FlagLocal(1 << 0); // 1: The kind is unsupported, e.g. symlinks on Windows
pub const FLAG_LOCAL_IGNORED: FlagLocal = FlagLocal(1 << 1); // 2: Matches local ignore patterns
pub const FLAG_LOCAL_MUST_RESCAN: FlagLocal = FlagLocal(1 << 2); // 4: Doesn't match content on disk, must be rechecked fully
pub const FLAG_LOCAL_RECEIVE_ONLY: FlagLocal = FlagLocal(1 << 3); // 8: Change detected on receive only folder
pub const FLAG_LOCAL_GLOBAL: FlagLocal = FlagLocal(1 << 4); // 16: This is the global file version
pub const FLAG_LOCAL_NEEDED: FlagLocal = FlagLocal(1 << 5); // 32: We need this file
pub const FLAG_LOCAL_REMOTE_INVALID: FlagLocal = FlagLocal(1 << 6); // 64: The remote marked this as invalid

// Flags that should result in the Invalid bit on outgoing updates (or had it on ingoing ones)
pub const LOCAL_INVALID_FLAGS: FlagLocal = FlagLocal(
    FLAG_LOCAL_UNSUPPORTED.0
        | FLAG_LOCAL_IGNORED.0
        | FLAG_LOCAL_MUST_RESCAN.0
        | FLAG_LOCAL_RECEIVE_ONLY.0
        | FLAG_LOCAL_REMOTE_INVALID.0,
);

// Flags that should result in a file being in conflict with its
// successor, due to us not having an up to date picture of its state on
// disk.
pub const LOCAL_CONFLICT_FLAGS: FlagLocal =
    FlagLocal(FLAG_LOCAL_UNSUPPORTED.0 | FLAG_LOCAL_IGNORED.0 | FLAG_LOCAL_RECEIVE_ONLY.0);

pub const LOCAL_ALL_FLAGS: FlagLocal = FlagLocal(
    FLAG_LOCAL_UNSUPPORTED.0
        | FLAG_LOCAL_IGNORED.0
        | FLAG_LOCAL_MUST_RESCAN.0
        | FLAG_LOCAL_RECEIVE_ONLY.0
        | FLAG_LOCAL_GLOBAL.0
        | FLAG_LOCAL_NEEDED.0
        | FLAG_LOCAL_REMOTE_INVALID.0,
);

// localFlagBitNames maps flag values to characters which can be used to
// build a permission-like bit string for easier reading.
const LOCAL_FLAG_BIT_NAMES: [(FlagLocal, &str); 7] = [
    (FLAG_LOCAL_UNSUPPORTED, "u"),
    (FLAG_LOCAL_IGNORED, "i"),
    (FLAG_LOCAL_MUST_RESCAN, "r"),
    (FLAG_LOCAL_RECEIVE_ONLY, "e"),
    (FLAG_LOCAL_GLOBAL, "G"),
    (FLAG_LOCAL_NEEDED, "n"),
    (FLAG_LOCAL_REMOTE_INVALID, "v"),
];

impl BitOr for FlagLocal {
    type Output = FlagLocal;
    fn bitor(self, rhs: FlagLocal) -> FlagLocal {
        FlagLocal(self.0 | rhs.0)
    }
}

impl BitOrAssign for FlagLocal {
    fn bitor_assign(&mut self, rhs: FlagLocal) {
        self.0 |= rhs.0;
    }
}

impl BitAnd for FlagLocal {
    type Output = FlagLocal;
    fn bitand(self, rhs: FlagLocal) -> FlagLocal {
        FlagLocal(self.0 & rhs.0)
    }
}

impl BitAndAssign for FlagLocal {
    fn bitand_assign(&mut self, rhs: FlagLocal) {
        self.0 &= rhs.0;
    }
}

impl Not for FlagLocal {
    type Output = FlagLocal;
    fn not(self) -> FlagLocal {
        FlagLocal(!self.0)
    }
}

/// Go prints a `FlagLocal` as its number.
impl fmt::Debug for FlagLocal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl FlagLocal {
    pub fn is_invalid(&self) -> bool {
        self.0 & LOCAL_INVALID_FLAGS.0 != 0
    }

    /// HumanString returns a permission-like string representation of the flag bits
    pub fn human_string(&self) -> String {
        if self.0 == 0 {
            return "-".repeat(LOCAL_FLAG_BIT_NAMES.len());
        }

        let mut f = self.0;
        let mut bit: u32 = 1;
        let mut res = Vec::new();
        let mut extra = String::new();
        while f != 0 {
            if f & bit != 0 {
                match LOCAL_FLAG_BIT_NAMES.iter().find(|(b, _)| b.0 == bit) {
                    Some((_, name)) => res.extend_from_slice(name.as_bytes()),
                    None => extra.push_str(&format!("+0x{bit:x}")),
                }
            } else {
                res.push(b'-');
            }
            f &= !bit;
            bit = bit.wrapping_shl(1);
        }
        if res.len() < LOCAL_FLAG_BIT_NAMES.len() {
            res.resize(LOCAL_FLAG_BIT_NAMES.len(), b'-');
        }
        res.reverse();
        String::from_utf8(res).expect("ASCII") + &extra
    }
}

/// BlockSizes is the list of valid block sizes, from min to max
pub static BLOCK_SIZES: LazyLock<Vec<i64>> = LazyLock::new(|| {
    let mut sizes = Vec::new();
    let mut block_size = MIN_BLOCK_SIZE;
    while block_size <= MAX_BLOCK_SIZE {
        sizes.push(block_size);
        if sha256_of_empty_block(block_size).is_none() {
            panic!("missing hard coded value for sha256 of empty block");
        }
        block_size *= 2;
    }
    sizes
});

wire_enum!(FileInfoType, bep::FileInfoType);

pub const FILE_INFO_TYPE_FILE: FileInfoType = FileInfoType(bep::FileInfoType::File as i32);
pub const FILE_INFO_TYPE_DIRECTORY: FileInfoType =
    FileInfoType(bep::FileInfoType::Directory as i32);
#[allow(deprecated)]
pub const FILE_INFO_TYPE_SYMLINK_FILE: FileInfoType =
    FileInfoType(bep::FileInfoType::SymlinkFile as i32);
#[allow(deprecated)]
pub const FILE_INFO_TYPE_SYMLINK_DIRECTORY: FileInfoType =
    FileInfoType(bep::FileInfoType::SymlinkDirectory as i32);
pub const FILE_INFO_TYPE_SYMLINK: FileInfoType = FileInfoType(bep::FileInfoType::Symlink as i32);

#[derive(Clone, Debug, Default, PartialEq)]
pub struct FileInfo {
    pub name: String,
    pub size: i64,
    pub modified_s: i64,
    pub modified_by: ShortID,
    pub version: Vector,
    pub sequence: i64,
    pub blocks: Vec<BlockInfo>,
    pub symlink_target: Vec<u8>,
    pub blocks_hash: Vec<u8>,
    pub previous_blocks_hash: Vec<u8>,
    pub encrypted: Vec<u8>,
    pub platform: PlatformData,

    pub r#type: FileInfoType,
    pub permissions: u32,
    pub modified_ns: i32,
    pub raw_block_size: i32,

    // The local_flags fields stores flags that are relevant to the local
    // host only. It is not part of the protocol, doesn't get sent or
    // received (we make sure to zero it), nonetheless we need it on our
    // struct and to be able to serialize it to/from the database.
    // It does carry the info to decide if the file is invalid, which is part of
    // the protocol.
    pub local_flags: FlagLocal,

    // The size of the data appended to the encrypted file on disk. This is
    // host-local, not sent over the wire.
    pub encryption_trailer_size: i64,

    pub deleted: bool,
    pub no_permissions: bool,

    pub new: bool, // set by the scanner when the file newly appeared on disk; no db / wire representation

    /// Was created from a truncated file info without blocks. Go's field is
    /// unexported; it is public here so that other crates can build a
    /// `FileInfo` with `..Default::default()`. Only
    /// [file_info_from_db_truncated] sets it.
    pub truncated: bool,
}

impl FileInfo {
    pub fn to_wire(&self, with_internal_fields: bool) -> bep::FileInfo {
        if self.truncated && !(self.is_deleted() || self.is_invalid() || self.is_ignored()) {
            panic!("bug: must not serialize truncated file info");
        }
        let mut w = bep::FileInfo {
            name: self.name.clone(),
            size: self.size,
            modified_s: self.modified_s,
            modified_by: self.modified_by.0,
            version: Some(self.version.to_wire()),
            sequence: self.sequence,
            blocks: self.blocks.iter().map(BlockInfo::to_wire).collect(),
            symlink_target: self.symlink_target.clone(),
            blocks_hash: self.blocks_hash.clone(),
            previous_blocks_hash: self.previous_blocks_hash.clone(),
            encrypted: self.encrypted.clone(),
            r#type: self.r#type.0,
            permissions: self.permissions,
            modified_ns: self.modified_ns,
            block_size: self.raw_block_size,
            platform: Some(self.platform.to_wire()),
            deleted: self.deleted,
            invalid: self.is_invalid(),
            no_permissions: self.no_permissions,
            ..Default::default()
        };
        if with_internal_fields {
            w.local_flags = self.local_flags.0;
            w.encryption_trailer_size = self.encryption_trailer_size as i32;
        }
        w
    }

    pub fn in_conflict_with(&self, previous: &FileInfo) -> bool {
        if self.version.greater_equal(&previous.version) {
            // If the new file is strictly greater in the ordering than the
            // existing file, it is not a conflict. If any counter has moved
            // backwards, or different counters have increased independently,
            // then the file is not greater but concurrent and we don't take
            // this branch.
            return false;
        }

        if self.previous_blocks_hash.is_empty() || self.blocks_hash.is_empty() {
            // Don't have data to make a content determination, or the type has
            // changed (file to directory, etc). Consider it a conflict.
            return true;
        }
        // If the new file is based on the old contents we have, it's not really
        // a conflict.
        self.previous_blocks_hash != previous.blocks_hash
    }

    /// WinsConflict returns true if "f" is the one to choose when it is in
    /// conflict with "other".
    pub fn wins_conflict(&self, other: &FileInfo) -> bool {
        // If only one of the files is invalid, that one loses.
        if self.is_invalid() != other.is_invalid() {
            return !self.is_invalid();
        }

        // The one with the newer modification time wins.
        if self.mod_time().after(&other.mod_time()) {
            return true;
        }
        if self.mod_time().before(&other.mod_time()) {
            return false;
        }

        // The modification times were equal. Use the device ID in the version
        // vector as tie breaker.
        self.file_version().compare(&other.file_version()) == Ordering::ConcurrentGreater
    }

    pub fn log_attr(&self) -> slog::Attr {
        let mut attrs = vec![slog::Attr::new("name", &self.name)];
        let kind = match self.r#type {
            FILE_INFO_TYPE_FILE => {
                if !self.deleted {
                    attrs.push(slog::Attr::new("modified", self.mod_time()));
                    attrs.push(slog::Attr::new(
                        "permissions",
                        format!("0{:03o}", self.permissions),
                    ));
                    attrs.push(slog::Attr::new("size", self.size));
                    attrs.push(slog::Attr::new("blocksize", self.block_size()));
                }
                "file"
            }
            FILE_INFO_TYPE_DIRECTORY => {
                attrs.push(slog::Attr::new(
                    "permissions",
                    format!("0{:03o}", self.permissions),
                ));
                "dir"
            }
            FILE_INFO_TYPE_SYMLINK => {
                attrs.push(slog::Attr::new(
                    "target",
                    String::from_utf8_lossy(&self.symlink_target).into_owned(),
                ));
                "symlink"
            }
            _ => "",
        };
        slog::group(kind, attrs)
    }
}

pub fn file_info_from_wire(w: &bep::FileInfo) -> FileInfo {
    let blocks = w.blocks.iter().map(block_info_from_wire).collect();
    file_info_from_wire_with_blocks(w, blocks)
}

/// The getters of a wire FileInfo, without its blocks.
pub trait FileInfoWithoutBlocks {
    fn get_name(&self) -> &str;
    fn get_size(&self) -> i64;
    fn get_modified_s(&self) -> i64;
    fn get_modified_by(&self) -> u64;
    fn get_version(&self) -> Option<&bep::Vector>;
    fn get_sequence(&self) -> i64;
    // fn get_blocks(&self) -> &[bep::BlockInfo]; // not included
    fn get_symlink_target(&self) -> &[u8];
    fn get_blocks_hash(&self) -> &[u8];
    fn get_previous_blocks_hash(&self) -> &[u8];
    fn get_encrypted(&self) -> &[u8];
    fn get_type(&self) -> FileInfoType;
    fn get_permissions(&self) -> u32;
    fn get_modified_ns(&self) -> i32;
    fn get_block_size(&self) -> i32;
    fn get_platform(&self) -> Option<&bep::PlatformData>;
    fn get_local_flags(&self) -> u32;
    fn get_encryption_trailer_size(&self) -> i32;
    fn get_deleted(&self) -> bool;
    fn get_invalid(&self) -> bool;
    fn get_no_permissions(&self) -> bool;
}

impl FileInfoWithoutBlocks for bep::FileInfo {
    fn get_name(&self) -> &str {
        &self.name
    }
    fn get_size(&self) -> i64 {
        self.size
    }
    fn get_modified_s(&self) -> i64 {
        self.modified_s
    }
    fn get_modified_by(&self) -> u64 {
        self.modified_by
    }
    fn get_version(&self) -> Option<&bep::Vector> {
        self.version.as_ref()
    }
    fn get_sequence(&self) -> i64 {
        self.sequence
    }
    fn get_symlink_target(&self) -> &[u8] {
        &self.symlink_target
    }
    fn get_blocks_hash(&self) -> &[u8] {
        &self.blocks_hash
    }
    fn get_previous_blocks_hash(&self) -> &[u8] {
        &self.previous_blocks_hash
    }
    fn get_encrypted(&self) -> &[u8] {
        &self.encrypted
    }
    fn get_type(&self) -> FileInfoType {
        FileInfoType(self.r#type)
    }
    fn get_permissions(&self) -> u32 {
        self.permissions
    }
    fn get_modified_ns(&self) -> i32 {
        self.modified_ns
    }
    fn get_block_size(&self) -> i32 {
        self.block_size
    }
    fn get_platform(&self) -> Option<&bep::PlatformData> {
        self.platform.as_ref()
    }
    fn get_local_flags(&self) -> u32 {
        self.local_flags
    }
    fn get_encryption_trailer_size(&self) -> i32 {
        self.encryption_trailer_size
    }
    fn get_deleted(&self) -> bool {
        self.deleted
    }
    fn get_invalid(&self) -> bool {
        self.invalid
    }
    fn get_no_permissions(&self) -> bool {
        self.no_permissions
    }
}

fn file_info_from_wire_with_blocks(
    w: &(impl FileInfoWithoutBlocks + ?Sized),
    blocks: Vec<BlockInfo>,
) -> FileInfo {
    let local_flags = if w.get_invalid() {
        FLAG_LOCAL_REMOTE_INVALID
    } else {
        FlagLocal(0)
    };
    FileInfo {
        name: w.get_name().to_string(),
        size: w.get_size(),
        modified_s: w.get_modified_s(),
        modified_by: ShortID(w.get_modified_by()),
        version: vector_from_wire(w.get_version()),
        sequence: w.get_sequence(),
        blocks,
        symlink_target: w.get_symlink_target().to_vec(),
        blocks_hash: w.get_blocks_hash().to_vec(),
        previous_blocks_hash: w.get_previous_blocks_hash().to_vec(),
        encrypted: w.get_encrypted().to_vec(),
        r#type: w.get_type(),
        permissions: w.get_permissions(),
        modified_ns: w.get_modified_ns(),
        raw_block_size: w.get_block_size(),
        platform: platform_data_from_wire(w.get_platform()),
        deleted: w.get_deleted(),
        local_flags,
        no_permissions: w.get_no_permissions(),
        ..Default::default()
    }
}

pub fn file_info_from_db(w: &bep::FileInfo) -> FileInfo {
    let mut f = file_info_from_wire(w);
    f.local_flags = FlagLocal(w.local_flags);
    f.encryption_trailer_size = w.encryption_trailer_size as i64;
    f
}

pub fn file_info_from_db_truncated(w: &(impl FileInfoWithoutBlocks + ?Sized)) -> FileInfo {
    let mut f = file_info_from_wire_with_blocks(w, Vec::new());
    f.local_flags = FlagLocal(w.get_local_flags());
    f.encryption_trailer_size = w.get_encryption_trailer_size() as i64;
    f.truncated = true;
    f
}

/// Go's `%v` of a `Vector` value inside a struct: its fields, since
/// `String` has a pointer receiver.
fn vector_value_string(v: &Vector) -> String {
    let counters: Vec<String> = v
        .counters
        .iter()
        .map(|c| format!("{{{} {}}}", c.id, c.value))
        .collect();
    format!("{{[{}]}}", counters.join(" "))
}

/// Go's `%v` of a `PlatformData`: a struct of pointers, shown here as
/// `<nil>` or `set` (Go prints the address).
fn platform_value_string(p: &PlatformData) -> String {
    fn ptr<T>(o: &Option<T>) -> &'static str {
        if o.is_some() { "set" } else { "<nil>" }
    }
    format!(
        "{{{} {} {} {} {} {}}}",
        ptr(&p.unix),
        ptr(&p.windows),
        ptr(&p.linux),
        ptr(&p.darwin),
        ptr(&p.free_bsd),
        ptr(&p.net_bsd)
    )
}

impl fmt::Display for FileInfo {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.r#type {
            FILE_INFO_TYPE_DIRECTORY => write!(
                f,
                "Directory{{Name:{}, Sequence:{}, Permissions:0{:o}, ModTime:{}, Version:{}, Deleted:{}, Invalid:{}, LocalFlags:0x{:x}, NoPermissions:{}, Platform:{}}}",
                quote(&self.name),
                self.sequence,
                self.permissions,
                self.mod_time(),
                vector_value_string(&self.version),
                self.deleted,
                self.is_invalid(),
                self.local_flags.0,
                self.no_permissions,
                platform_value_string(&self.platform)
            ),
            FILE_INFO_TYPE_FILE => write!(
                f,
                "File{{Name:{}, Sequence:{}, Permissions:0{:o}, ModTime:{}, Version:{}, Length:{}, Deleted:{}, Invalid:{}, LocalFlags:0x{:x}, NoPermissions:{}, BlockSize:{}, NumBlocks:{}, BlocksHash:{}, Platform:{}}}",
                quote(&self.name),
                self.sequence,
                self.permissions,
                self.mod_time(),
                vector_value_string(&self.version),
                self.size,
                self.deleted,
                self.is_invalid(),
                self.local_flags.0,
                self.no_permissions,
                self.raw_block_size,
                self.blocks.len(),
                hex(&self.blocks_hash),
                platform_value_string(&self.platform)
            ),
            FILE_INFO_TYPE_SYMLINK
            | FILE_INFO_TYPE_SYMLINK_DIRECTORY
            | FILE_INFO_TYPE_SYMLINK_FILE => write!(
                f,
                "Symlink{{Name:{}, Type:{}, Sequence:{}, Version:{}, Deleted:{}, Invalid:{}, LocalFlags:0x{:x}, NoPermissions:{}, SymlinkTarget:{}, Platform:{}}}",
                quote(&self.name),
                self.r#type,
                self.sequence,
                vector_value_string(&self.version),
                self.deleted,
                self.is_invalid(),
                self.local_flags.0,
                self.no_permissions,
                quote_bytes(&self.symlink_target),
                platform_value_string(&self.platform)
            ),
            _ => panic!("mystery file type detected"),
        }
    }
}

fn hex(bs: &[u8]) -> String {
    data_encoding::HEXLOWER.encode(bs)
}

impl FileInfo {
    pub fn is_deleted(&self) -> bool {
        self.deleted
    }

    pub fn is_invalid(&self) -> bool {
        self.local_flags.is_invalid()
    }

    pub fn is_unsupported(&self) -> bool {
        self.local_flags.0 & FLAG_LOCAL_UNSUPPORTED.0 != 0
    }

    pub fn is_ignored(&self) -> bool {
        self.local_flags.0 & FLAG_LOCAL_IGNORED.0 != 0
    }

    pub fn must_rescan(&self) -> bool {
        self.local_flags.0 & FLAG_LOCAL_MUST_RESCAN.0 != 0
    }

    pub fn is_receive_only_changed(&self) -> bool {
        self.local_flags.0 & FLAG_LOCAL_RECEIVE_ONLY.0 != 0
    }

    pub fn is_directory(&self) -> bool {
        self.r#type == FILE_INFO_TYPE_DIRECTORY
    }

    pub fn should_conflict(&self) -> bool {
        self.local_flags.0 & LOCAL_CONFLICT_FLAGS.0 != 0
    }

    pub fn is_symlink(&self) -> bool {
        matches!(
            self.r#type,
            FILE_INFO_TYPE_SYMLINK | FILE_INFO_TYPE_SYMLINK_DIRECTORY | FILE_INFO_TYPE_SYMLINK_FILE
        )
    }

    pub fn has_permission_bits(&self) -> bool {
        !self.no_permissions
    }

    pub fn block_size(&self) -> i64 {
        if (self.raw_block_size as i64) < MIN_BLOCK_SIZE {
            return MIN_BLOCK_SIZE;
        }
        self.raw_block_size as i64
    }
}

/// BlockSize returns the block size to use for the given file size
pub fn block_size(file_size: i64) -> i64 {
    let mut block_size = 0;
    for &bs in BLOCK_SIZES.iter() {
        block_size = bs;
        if file_size < DESIRED_PER_FILE_BLOCKS * bs {
            break;
        }
    }

    block_size
}

impl FileInfo {
    pub fn file_name(&self) -> &str {
        &self.name
    }

    pub fn file_local_flags(&self) -> FlagLocal {
        self.local_flags
    }

    pub fn mod_time(&self) -> Time {
        go::time::unix(self.modified_s, self.modified_ns as i64)
    }

    pub fn sequence_no(&self) -> i64 {
        self.sequence
    }

    pub fn file_version(&self) -> Vector {
        self.version.clone()
    }

    pub fn file_type(&self) -> FileInfoType {
        self.r#type
    }

    pub fn file_permissions(&self) -> u32 {
        self.permissions
    }

    pub fn file_modified_by(&self) -> ShortID {
        self.modified_by
    }

    pub fn platform_data(&self) -> PlatformData {
        self.platform.clone()
    }

    pub fn file_blocks_hash(&self) -> &[u8] {
        &self.blocks_hash
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct FileInfoComparison {
    pub mod_time_window: Duration,
    pub ignore_perms: bool,
    pub ignore_blocks: bool,
    pub ignore_flags: FlagLocal,
    pub ignore_ownership: bool,
    pub ignore_xattrs: bool,
}

impl FileInfo {
    pub fn is_equivalent(&self, other: &FileInfo, mod_time_window: Duration) -> bool {
        self.is_equivalent_comp(
            other,
            FileInfoComparison {
                mod_time_window,
                ..Default::default()
            },
        )
    }

    pub fn is_equivalent_optional(&self, other: &FileInfo, comp: FileInfoComparison) -> bool {
        self.is_equivalent_comp(other, comp)
    }

    /// isEquivalent checks that the two file infos represent the same actual file content,
    /// i.e. it does purposely not check only selected (see below) struct members.
    /// Permissions (config) and blocks (scanning) can be excluded from the comparison.
    /// Any file info is not "equivalent", if it has different
    ///   - type
    ///   - deleted flag
    ///   - invalid flag
    ///   - permissions, unless they are ignored
    ///
    /// A file is not "equivalent", if it has different
    ///   - modification time (difference bigger than modTimeWindow)
    ///   - size
    ///   - blocks, unless there are no blocks to compare (scanning)
    ///   - os data
    ///
    /// A symlink is not "equivalent", if it has different
    ///   - target
    ///
    /// A directory does not have anything specific to check.
    ///
    /// (Go's `isEquivalent`; renamed, as Rust has one namespace for both.)
    pub(crate) fn is_equivalent_comp(&self, other: &FileInfo, comp: FileInfoComparison) -> bool {
        if self.must_rescan() || other.must_rescan() {
            // These are per definition not equivalent because they don't
            // represent a valid state, even if both happen to have the
            // MustRescan bit set.
            return false;
        }

        // Mask out the ignored local flags before checking IsInvalid() below
        let f_flags = self.local_flags & !comp.ignore_flags;
        let other_flags = other.local_flags & !comp.ignore_flags;

        if self.name != other.name
            || self.r#type != other.r#type
            || self.deleted != other.deleted
            || f_flags.is_invalid() != other_flags.is_invalid()
        {
            return false;
        }

        if !comp.ignore_ownership && self.platform != other.platform {
            if !unix_ownership_equal(self.platform.unix.as_ref(), other.platform.unix.as_ref()) {
                return false;
            }
            if !windows_ownership_equal(
                self.platform.windows.as_ref(),
                other.platform.windows.as_ref(),
            ) {
                return false;
            }
        }
        if !comp.ignore_xattrs && self.platform != other.platform {
            if !xattrs_equal(self.platform.linux.as_ref(), other.platform.linux.as_ref()) {
                return false;
            }
            if !xattrs_equal(
                self.platform.darwin.as_ref(),
                other.platform.darwin.as_ref(),
            ) {
                return false;
            }
            if !xattrs_equal(
                self.platform.free_bsd.as_ref(),
                other.platform.free_bsd.as_ref(),
            ) {
                return false;
            }
            if !xattrs_equal(
                self.platform.net_bsd.as_ref(),
                other.platform.net_bsd.as_ref(),
            ) {
                return false;
            }
        }

        if !comp.ignore_perms
            && !self.no_permissions
            && !other.no_permissions
            && !perms_equal(self.permissions, other.permissions)
        {
            return false;
        }

        match self.r#type {
            FILE_INFO_TYPE_FILE => {
                self.size == other.size
                    && mod_time_equal(self.mod_time(), other.mod_time(), comp.mod_time_window)
                    && (comp.ignore_blocks || self.blocks_equal(other))
            }
            FILE_INFO_TYPE_SYMLINK => self.symlink_target == other.symlink_target,
            FILE_INFO_TYPE_DIRECTORY => true,
            _ => false,
        }
    }
}

pub fn mod_time_equal(a: Time, b: Time, mod_time_window: Duration) -> bool {
    if a.equal(&b) {
        return true;
    }
    let diff = (a.sub_nanos(&b) as i128).abs();
    diff < mod_time_window.as_nanos() as i128
}

pub fn perms_equal(a: u32, b: u32) -> bool {
    if build::IS_WINDOWS {
        // There is only writeable and read only, represented for user, group
        // and other equally. We only compare against user.
        return a & 0o600 == b & 0o600;
    }
    // All bits count
    a & 0o777 == b & 0o777
}

impl FileInfo {
    /// BlocksEqual returns true when the two files have identical block lists.
    pub fn blocks_equal(&self, other: &FileInfo) -> bool {
        // If both sides have blocks hashes and they match, we are good. If they
        // don't match still check individual block hashes to catch differences
        // in weak hashes only (e.g. after switching weak hash algo).
        if !self.blocks_hash.is_empty()
            && !other.blocks_hash.is_empty()
            && self.blocks_hash == other.blocks_hash
        {
            return true;
        }

        // Actually compare the block lists in full.
        blocks_equal(&self.blocks, &other.blocks)
    }

    pub fn set_must_rescan(&mut self) {
        self.set_local_flags(FLAG_LOCAL_MUST_RESCAN);
    }

    pub fn set_ignored(&mut self) {
        self.set_local_flags(FLAG_LOCAL_IGNORED);
    }

    pub fn set_unsupported(&mut self) {
        self.set_local_flags(FLAG_LOCAL_UNSUPPORTED);
    }

    pub fn set_deleted(&mut self, by: ShortID) {
        self.modified_by = by;
        self.deleted = true;
        self.version = std::mem::take(&mut self.version).update(by);
        self.modified_s = go::time::now().unix();
        self.set_no_content();
    }

    fn set_local_flags(&mut self, flags: FlagLocal) {
        self.local_flags = flags;
        self.set_no_content();
    }

    fn set_no_content(&mut self) {
        self.blocks = Vec::new();
        self.blocks_hash = Vec::new();
        self.size = 0;
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub struct BlockInfo {
    pub hash: Vec<u8>,
    pub offset: i64,
    pub size: i64,
}

impl BlockInfo {
    pub fn to_wire(&self) -> bep::BlockInfo {
        bep::BlockInfo {
            hash: self.hash.clone(),
            offset: self.offset,
            size: self.size as i32,
        }
    }
}

pub fn block_info_from_wire(w: &bep::BlockInfo) -> BlockInfo {
    BlockInfo {
        hash: w.hash.clone(),
        offset: w.offset,
        size: w.size as i64,
    }
}

impl fmt::Display for BlockInfo {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "Block{{{}/{}/{}}}",
            self.offset,
            self.size,
            hex(&self.hash)
        )
    }
}

// For each block size, the hash of a block of all zeroes
const SHA256_OF_EMPTY_BLOCK: [(i64, [u8; 32]); 8] = [
    (
        128 << KIB,
        [
            0xfa, 0x43, 0x23, 0x9b, 0xce, 0xe7, 0xb9, 0x7c, 0xa6, 0x2f, 0x0, 0x7c, 0xc6, 0x84,
            0x87, 0x56, 0xa, 0x39, 0xe1, 0x9f, 0x74, 0xf3, 0xdd, 0xe7, 0x48, 0x6d, 0xb3, 0xf9,
            0x8d, 0xf8, 0xe4, 0x71,
        ],
    ),
    (
        256 << KIB,
        [
            0x8a, 0x39, 0xd2, 0xab, 0xd3, 0x99, 0x9a, 0xb7, 0x3c, 0x34, 0xdb, 0x24, 0x76, 0x84,
            0x9c, 0xdd, 0xf3, 0x3, 0xce, 0x38, 0x9b, 0x35, 0x82, 0x68, 0x50, 0xf9, 0xa7, 0x0, 0x58,
            0x9b, 0x4a, 0x90,
        ],
    ),
    (
        512 << KIB,
        [
            0x7, 0x85, 0x4d, 0x2f, 0xef, 0x29, 0x7a, 0x6, 0xba, 0x81, 0x68, 0x5e, 0x66, 0xc, 0x33,
            0x2d, 0xe3, 0x6d, 0x5d, 0x18, 0xd5, 0x46, 0x92, 0x7d, 0x30, 0xda, 0xad, 0x6d, 0x7f,
            0xda, 0x15, 0x41,
        ],
    ),
    (
        1 << MIB,
        [
            0x30, 0xe1, 0x49, 0x55, 0xeb, 0xf1, 0x35, 0x22, 0x66, 0xdc, 0x2f, 0xf8, 0x6, 0x7e,
            0x68, 0x10, 0x46, 0x7, 0xe7, 0x50, 0xab, 0xb9, 0xd3, 0xb3, 0x65, 0x82, 0xb8, 0xaf,
            0x90, 0x9f, 0xcb, 0x58,
        ],
    ),
    (
        2 << MIB,
        [
            0x56, 0x47, 0xf0, 0x5e, 0xc1, 0x89, 0x58, 0x94, 0x7d, 0x32, 0x87, 0x4e, 0xeb, 0x78,
            0x8f, 0xa3, 0x96, 0xa0, 0x5d, 0xb, 0xab, 0x7c, 0x1b, 0x71, 0xf1, 0x12, 0xce, 0xb7,
            0xe9, 0xb3, 0x1e, 0xee,
        ],
    ),
    (
        4 << MIB,
        [
            0xbb, 0x9f, 0x8d, 0xf6, 0x14, 0x74, 0xd2, 0x5e, 0x71, 0xfa, 0x0, 0x72, 0x23, 0x18,
            0xcd, 0x38, 0x73, 0x96, 0xca, 0x17, 0x36, 0x60, 0x5e, 0x12, 0x48, 0x82, 0x1c, 0xc0,
            0xde, 0x3d, 0x3a, 0xf8,
        ],
    ),
    (
        8 << MIB,
        [
            0x2d, 0xae, 0xb1, 0xf3, 0x60, 0x95, 0xb4, 0x4b, 0x31, 0x84, 0x10, 0xb3, 0xf4, 0xe8,
            0xb5, 0xd9, 0x89, 0xdc, 0xc7, 0xbb, 0x2, 0x3d, 0x14, 0x26, 0xc4, 0x92, 0xda, 0xb0,
            0xa3, 0x5, 0x3e, 0x74,
        ],
    ),
    (
        16 << MIB,
        [
            0x8, 0xa, 0xcf, 0x35, 0xa5, 0x7, 0xac, 0x98, 0x49, 0xcf, 0xcb, 0xa4, 0x7d, 0xc2, 0xad,
            0x83, 0xe0, 0x1b, 0x75, 0x66, 0x3a, 0x51, 0x62, 0x79, 0xc8, 0xb9, 0xd2, 0x43, 0xb7,
            0x19, 0x64, 0x3e,
        ],
    ),
];

pub(crate) fn sha256_of_empty_block(size: i64) -> Option<&'static [u8; 32]> {
    SHA256_OF_EMPTY_BLOCK
        .iter()
        .find(|(s, _)| *s == size)
        .map(|(_, h)| h)
}

impl BlockInfo {
    /// IsEmpty returns true if the block is a full block of zeroes.
    pub fn is_empty(&self) -> bool {
        match sha256_of_empty_block(self.size) {
            Some(v) => self.hash == v[..],
            None => false,
        }
    }
}

pub fn blocks_hash(bs: &[BlockInfo]) -> Vec<u8> {
    let mut h = Sha256::new();
    for b in bs {
        h.update(&b.hash);
    }
    h.finalize().to_vec()
}

pub fn vector_hash(v: &Vector) -> Vec<u8> {
    let mut h = Sha256::new();
    for c in &v.counters {
        h.update(c.id.0.to_be_bytes());
        h.update(c.value.to_be_bytes());
    }
    h.finalize().to_vec()
}

impl PlatformData {
    /// Xattrs is a convenience method to return the extended attributes of the
    /// file for the current platform.
    pub fn xattrs(&self) -> &[Xattr] {
        if build::IS_LINUX
            && let Some(d) = &self.linux
        {
            return &d.xattrs;
        }
        if build::IS_DARWIN
            && let Some(d) = &self.darwin
        {
            return &d.xattrs;
        }
        if build::IS_FREE_BSD
            && let Some(d) = &self.free_bsd
        {
            return &d.xattrs;
        }
        if build::IS_NET_BSD
            && let Some(d) = &self.net_bsd
        {
            return &d.xattrs;
        }
        &[]
    }

    /// SetXattrs is a convenience method to set the extended attributes of the
    /// file for the current platform.
    pub fn set_xattrs(&mut self, xattrs: Vec<Xattr>) {
        let slot = if build::IS_LINUX {
            &mut self.linux
        } else if build::IS_DARWIN {
            &mut self.darwin
        } else if build::IS_FREE_BSD {
            &mut self.free_bsd
        } else if build::IS_NET_BSD {
            &mut self.net_bsd
        } else {
            return;
        };
        slot.get_or_insert_with(XattrData::default).xattrs = xattrs;
    }

    /// MergeWith copies platform data from other, for platforms where it's not
    /// already set on p.
    pub fn merge_with(&mut self, other: &PlatformData) {
        if self.unix.is_none() {
            self.unix = other.unix.clone();
        }
        if self.windows.is_none() {
            self.windows = other.windows.clone();
        }
        if self.linux.is_none() {
            self.linux = other.linux.clone();
        }
        if self.darwin.is_none() {
            self.darwin = other.darwin.clone();
        }
        if self.free_bsd.is_none() {
            self.free_bsd = other.free_bsd.clone();
        }
        if self.net_bsd.is_none() {
            self.net_bsd = other.net_bsd.clone();
        }
    }
}

/// blocksEqual returns whether two slices of blocks are exactly the same hash
/// and index pair wise.
fn blocks_equal(a: &[BlockInfo], b: &[BlockInfo]) -> bool {
    if b.len() != a.len() {
        return false;
    }

    for (i, sblk) in a.iter().enumerate() {
        if sblk.hash != b[i].hash {
            return false;
        }
    }

    true
}

/// Go's pointers to the platform structs are `Option`s.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct PlatformData {
    pub unix: Option<UnixData>,
    pub windows: Option<WindowsData>,
    pub linux: Option<XattrData>,
    pub darwin: Option<XattrData>,
    pub free_bsd: Option<XattrData>,
    pub net_bsd: Option<XattrData>,
}

impl PlatformData {
    fn to_wire(&self) -> bep::PlatformData {
        bep::PlatformData {
            unix: self.unix.as_ref().map(UnixData::to_wire),
            windows: self.windows.clone(),
            linux: self.linux.as_ref().map(XattrData::to_wire),
            darwin: self.darwin.as_ref().map(XattrData::to_wire),
            freebsd: self.free_bsd.as_ref().map(XattrData::to_wire),
            netbsd: self.net_bsd.as_ref().map(XattrData::to_wire),
        }
    }
}

fn platform_data_from_wire(w: Option<&bep::PlatformData>) -> PlatformData {
    let Some(w) = w else {
        return PlatformData::default();
    };
    PlatformData {
        unix: w.unix.as_ref().map(unix_data_from_wire),
        windows: w.windows.clone(),
        linux: w.linux.as_ref().map(xattr_data_from_wire),
        darwin: w.darwin.as_ref().map(xattr_data_from_wire),
        free_bsd: w.freebsd.as_ref().map(xattr_data_from_wire),
        net_bsd: w.netbsd.as_ref().map(xattr_data_from_wire),
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub struct UnixData {
    // The owner name and group name are set when known (i.e., could be
    // resolved on the source device), while the UID and GID are always set
    // as they come directly from the stat() call.
    pub owner_name: String,
    pub group_name: String,
    pub uid: i64,
    pub gid: i64,
}

impl UnixData {
    fn to_wire(&self) -> bep::UnixData {
        bep::UnixData {
            owner_name: self.owner_name.clone(),
            group_name: self.group_name.clone(),
            uid: self.uid as i32,
            gid: self.gid as i32,
        }
    }
}

fn unix_data_from_wire(w: &bep::UnixData) -> UnixData {
    UnixData {
        owner_name: w.owner_name.clone(),
        group_name: w.group_name.clone(),
        uid: w.uid as i64,
        gid: w.gid as i64,
    }
}

pub type WindowsData = bep::WindowsData;

#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub struct XattrData {
    pub xattrs: Vec<Xattr>,
}

impl XattrData {
    fn to_wire(&self) -> bep::XattrData {
        bep::XattrData {
            xattrs: self.xattrs.iter().map(Xattr::to_wire).collect(),
        }
    }
}

fn xattr_data_from_wire(w: &bep::XattrData) -> XattrData {
    XattrData {
        xattrs: w.xattrs.iter().map(xattr_from_wire).collect(),
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub struct Xattr {
    pub name: String,
    pub value: Vec<u8>,
}

impl Xattr {
    fn to_wire(&self) -> bep::Xattr {
        bep::Xattr {
            name: self.name.clone(),
            value: self.value.clone(),
        }
    }
}

fn xattr_from_wire(w: &bep::Xattr) -> Xattr {
    Xattr {
        name: w.name.clone(),
        value: w.value.clone(),
    }
}

fn xattrs_equal(a: Option<&XattrData>, b: Option<&XattrData>) -> bool {
    let a_empty = a.is_none_or(|a| a.xattrs.is_empty());
    let b_empty = b.is_none_or(|b| b.xattrs.is_empty());
    if a_empty && b_empty {
        return true;
    }
    let (Some(a), Some(b)) = (a, b) else {
        // Only one side is empty, so they can't be equal.
        return false;
    };
    if a_empty || b_empty {
        // Only one side is empty, so they can't be equal.
        return false;
    }
    if a.xattrs.len() != b.xattrs.len() {
        return false;
    }
    for i in 0..a.xattrs.len() {
        if a.xattrs[i].name != b.xattrs[i].name {
            return false;
        }
        if a.xattrs[i].value != b.xattrs[i].value {
            return false;
        }
    }
    true
}

fn unix_ownership_equal(a: Option<&UnixData>, b: Option<&UnixData>) -> bool {
    match (a, b) {
        (None, None) => true,
        (Some(a), Some(b)) => {
            if a.uid == b.uid && a.gid == b.gid {
                return true;
            }
            a.owner_name == b.owner_name && a.group_name == b.group_name
        }
        _ => false,
    }
}

fn windows_ownership_equal(a: Option<&WindowsData>, b: Option<&WindowsData>) -> bool {
    match (a, b) {
        (None, None) => true,
        (Some(a), Some(b)) => a.owner_name == b.owner_name && a.owner_is_group == b.owner_is_group,
        _ => false,
    }
}
