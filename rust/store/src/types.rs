use std::fmt;
use std::io;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use unicode_normalization::{IsNormalized, UnicodeNormalization, is_nfc_quick};

/// Maximum UTF-8 byte length of a single path segment (POSIX `NAME_MAX`,
/// matching `attnsync_kernel::MAX_SEGMENT_BYTES`).
pub const MAX_SEGMENT_BYTES: usize = 255;

/// 32-byte BLAKE3 content hash.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Hash(pub [u8; 32]);

impl Hash {
    pub const ZERO: Self = Self([0u8; 32]);

    pub fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }

    pub fn from_slice(bytes: &[u8]) -> Result<Self, StoreError> {
        let arr: [u8; 32] = bytes.try_into().map_err(|_| {
            StoreError::InvalidArgument(format!("expected 32-byte hash, got {} bytes", bytes.len()))
        })?;
        Ok(Self(arr))
    }

    pub fn to_hex(&self) -> String {
        const HEX: &[u8; 16] = b"0123456789abcdef";
        let mut out = String::with_capacity(64);
        for &b in &self.0 {
            out.push(HEX[(b >> 4) as usize] as char);
            out.push(HEX[(b & 0x0f) as usize] as char);
        }
        out
    }
}

impl fmt::Debug for Hash {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Hash({})", &self.to_hex()[..16])
    }
}

impl fmt::Display for Hash {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.to_hex())
    }
}

/// Validated NFC-normalized relative path using forward slashes.
///
/// Guarantees: non-empty, no NUL bytes, no leading or trailing `/`, no empty
/// segments (`//`), no `.` or `..` segments, and strictly Unicode NFC.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct NfcPath(String);

impl NfcPath {
    /// Parses a path that must already be strictly NFC-normalized.
    pub fn parse(raw: impl Into<String>) -> Result<Self, StoreError> {
        let s = raw.into();
        validate_relative_segments(&s)?;
        if !is_str_nfc(&s) {
            return Err(StoreError::InvalidArgument(format!(
                "path is not NFC-normalized: {s:?}"
            )));
        }
        Ok(Self(s))
    }

    /// Normalizes a relative path to NFC and validates its segments.
    pub fn normalize(raw: &str) -> Result<Self, StoreError> {
        let normalized: String = if is_str_nfc(raw) {
            raw.to_owned()
        } else {
            raw.nfc().collect()
        };
        validate_relative_segments(&normalized)?;
        Ok(Self(normalized))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub fn into_string(self) -> String {
        self.0
    }

    /// Returns `true` if `self` is strictly inside directory `dir` (i.e. starts
    /// with `"{dir}/"`).
    pub fn starts_with_dir(&self, dir: &NfcPath) -> bool {
        self.0
            .strip_prefix(&dir.0)
            .is_some_and(|rest| rest.starts_with('/'))
    }

    /// Returns the final path component.
    pub fn file_name(&self) -> &str {
        match self.0.rfind('/') {
            Some(idx) => &self.0[idx + 1..],
            None => &self.0,
        }
    }

    /// Returns the parent directory path, or `None` for top-level entries.
    pub fn parent(&self) -> Option<NfcPath> {
        let idx = self.0.rfind('/')?;
        Some(NfcPath(self.0[..idx].to_owned()))
    }
}

impl fmt::Debug for NfcPath {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&self.0, f)
    }
}

impl fmt::Display for NfcPath {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl AsRef<str> for NfcPath {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

fn validate_relative_segments(s: &str) -> Result<(), StoreError> {
    if s.is_empty() {
        return Err(StoreError::InvalidArgument("path must not be empty".into()));
    }
    if s.contains('\0') {
        return Err(StoreError::InvalidArgument(
            "path must not contain NUL".into(),
        ));
    }
    if s.starts_with('/') || s.ends_with('/') {
        return Err(StoreError::InvalidArgument(format!(
            "path must be relative with no leading/trailing slash: {s:?}"
        )));
    }
    for seg in s.split('/') {
        if seg.is_empty() || seg == "." || seg == ".." {
            return Err(StoreError::InvalidArgument(format!(
                "invalid path segment {seg:?} in {s:?}"
            )));
        }
        if seg.len() > MAX_SEGMENT_BYTES {
            return Err(StoreError::InvalidArgument(format!(
                "path segment exceeds {MAX_SEGMENT_BYTES} bytes ({} bytes): {seg:?}",
                seg.len()
            )));
        }
    }
    Ok(())
}

fn is_str_nfc(s: &str) -> bool {
    if s.is_ascii() {
        return true;
    }
    match is_nfc_quick(s.chars()) {
        IsNormalized::Yes => true,
        IsNormalized::No => false,
        IsNormalized::Maybe => s.chars().eq(s.nfc()),
    }
}

/// Persisted entry payload (file, folder, or symlink).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EntryKind {
    File { hash: Hash, exec: bool },
    Folder,
    Symlink { target: String },
}

/// Row in the `paths` table (what this machine has on disk).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PathRow {
    pub path: NfcPath,
    pub kind: EntryKind,
    pub size: u64,
    pub mtime: SystemTime,
    pub ctime: SystemTime,
    /// `true` when `mtime` or `ctime` was within the racy window at hash time,
    /// forcing the next scan to re-hash until the timestamp settles.
    pub racy: bool,
    pub inode: u64,
    pub device: u64,
    pub is_conflict: bool,
    pub original: Option<NfcPath>,
}

/// Row in the `agreed` table (last state agreed with Home, for three-way
/// conflict detection on an Outpost and frozen during Home Move).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AgreedRow {
    pub path: NfcPath,
    pub kind: EntryKind,
}

/// Home `(term, counter)` pair stamping an `agreed` update.
///
/// An agreed row always has the row of its folder: every write that would leave
/// one without it is refused, and deleting a folder's row deletes those below it.
///
/// Every mutation of `agreed` rows requires `stamp.term == current.agreed_term`
/// (changing term uses [`crate::Store::switch_agreed_term`] first) and updates
/// `meta.agreed_counter = MAX(agreed_counter, stamp.counter)`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AgreedStamp {
    pub term: String,
    pub counter: u64,
}

/// How [`crate::Store::switch_agreed_term`] handles existing `agreed` rows.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AgreedTermMode {
    /// Keep existing `agreed` rows (when the new Home term follows the old
    /// term in `follows`, e.g. normal Home Move).
    KeepRows,
    /// Discard all existing `agreed` rows in the same SQLite transaction (when
    /// Home does not trust the Outpost's old agreed list and falls back to
    /// content comparison). Prevents an interrupted content comparison from
    /// leaving stale unreached rows trusted under the new term.
    DiscardRows,
}

/// Batch of `agreed` row mutations paired with its required [`AgreedStamp`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AgreedBatch {
    pub upserts: Vec<AgreedRow>,
    pub deletes: Vec<NfcPath>,
    pub stamp: AgreedStamp,
}

/// Atomic completion payload applied by [`crate::Store::complete_intent`].
///
/// Metadata recorded on the intent itself (`agreed_stamp`, `accepted`,
/// `bump_counter`, `path`, `new_entry`) is read directly from the stored
/// `intents` row so the caller and the persisted intent can never disagree.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct IntentCompletion {
    pub path_upserts: Vec<PathRow>,
    pub path_deletes: Vec<NfcPath>,
    /// Row mutations to apply to `agreed` under the stored intent's
    /// `agreed_stamp`. Conflict copies belong only in `path_upserts`, never in
    /// `agreed`. Must be empty when the stored intent has `agreed_stamp == None`.
    pub agreed_upserts: Vec<AgreedRow>,
    pub agreed_deletes: Vec<NfcPath>,
    /// Per-outpost retention limit when recording the stored intent's
    /// `accepted` op (ignored when the stored intent has `accepted == None`).
    pub accepted_keep_last: usize,
}

/// Folder role in attnsync's Home/Outpost model.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Role {
    Home,
    Outpost,
    /// It was the home, and has frozen for the next one ([`crate::Store::freeze`]). It opens
    /// as an outpost. Until it has met the next home, it can go on as the home itself.
    Frozen,
}

impl Role {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Role::Home => "home",
            Role::Outpost => "outpost",
            Role::Frozen => "frozen",
        }
    }

    pub(crate) fn from_str(s: &str) -> Result<Self, StoreError> {
        match s {
            "home" => Ok(Role::Home),
            "outpost" => Ok(Role::Outpost),
            "frozen" => Ok(Role::Frozen),
            other => Err(StoreError::Sqlite(format!("invalid role {other:?}"))),
        }
    }
}

impl fmt::Display for Role {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Role::Home => "a home",
            Role::Outpost => "an outpost",
            Role::Frozen => "a home that has frozen for the next one",
        })
    }
}

/// What the next home has to know of the last one.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Frozen {
    /// Its terms that have ended, each with the counter it ended at. The last one is that of
    /// the freeze.
    pub follows: Vec<(String, u64)>,
    /// So that an outpost that lost an answer can ask the next home.
    pub accepted: Vec<AcceptedOp>,
    /// By which the next home can tell that it has what the last one had. The store does not
    /// read it.
    pub proof: Vec<u8>,
}

/// Folder metadata (the `meta` table).
///
/// `counter` is owned strictly by [`crate::Store`] and only advances
/// monotonically; callers cannot write or decrease it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FolderMeta {
    pub role: Role,
    pub term: String,
    pub counter: u64,
    pub agreed_term: String,
    pub agreed_counter: u64,
}

/// Kind of in-flight swap recorded in `intents`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IntentOp {
    Replace,
    Create,
    Delete,
    Rename,
    /// Moves an entry aside, to the name of a conflict copy.
    ConflictCopy,
}

impl IntentOp {
    /// Whether the entry stays on the disk under another name.
    pub fn moves(self) -> bool {
        matches!(self, IntentOp::Rename | IntentOp::ConflictCopy)
    }

    pub(crate) fn as_str(self) -> &'static str {
        match self {
            IntentOp::Replace => "replace",
            IntentOp::Create => "create",
            IntentOp::Delete => "delete",
            IntentOp::Rename => "rename",
            IntentOp::ConflictCopy => "conflict_copy",
        }
    }

    pub(crate) fn from_str(s: &str) -> Result<Self, StoreError> {
        match s {
            "replace" => Ok(IntentOp::Replace),
            "create" => Ok(IntentOp::Create),
            "delete" => Ok(IntentOp::Delete),
            "rename" => Ok(IntentOp::Rename),
            "conflict_copy" => Ok(IntentOp::ConflictCopy),
            other => Err(StoreError::Sqlite(format!("invalid intent op {other:?}"))),
        }
    }
}

/// What a stat says of new content in the stage.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Written {
    pub size: u64,
    pub mtime: SystemTime,
}

/// Intent payload written before a disk swap or rename starts.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NewIntent {
    pub op: IntentOp,
    pub path: NfcPath,
    /// Target path when [`IntentOp::moves`]; must be `None` otherwise.
    pub to_path: Option<NfcPath>,
    /// Stage filename relative to `.attn/stage/`; empty when [`IntentOp::moves`]
    /// or for unstaged ops (such as `Create` of a folder/symlink).
    pub stage_path: String,
    /// Stage file inode (or source `from` inode when [`IntentOp::moves`]).
    pub stage_inode: u64,
    pub parent_was_ro: bool,
    pub target_was_ro: bool,
    pub expected: Option<EntryKind>,
    pub new_entry: Option<EntryKind>,
    /// Of the new content, if it was staged. A person can move it on before anyone
    /// looks at it under its name.
    pub written: Option<Written>,
    /// For a conflict copy: the path that it is a copy of.
    pub original: Option<NfcPath>,
    /// Source prefix in `agreed` when `op == IntentOp::Rename` and `agreed`
    /// held a third spelling (`Action::RenameCase { agreed_from }`).
    pub agreed_from: Option<NfcPath>,
    pub agreed_stamp: Option<AgreedStamp>,
    pub accepted: Option<(String, u64)>,
    pub bump_counter: bool,
}

/// Persisted intent row returned by [`crate::Store::list_intents`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Intent {
    pub id: i64,
    pub op: IntentOp,
    pub path: NfcPath,
    pub to_path: Option<NfcPath>,
    pub stage_path: String,
    pub stage_inode: u64,
    pub parent_was_ro: bool,
    pub target_was_ro: bool,
    pub expected: Option<EntryKind>,
    pub new_entry: Option<EntryKind>,
    /// Of the new content, if it was staged. A person can move it on before anyone
    /// looks at it under its name.
    pub written: Option<Written>,
    pub original: Option<NfcPath>,
    pub agreed_from: Option<NfcPath>,
    pub agreed_stamp: Option<AgreedStamp>,
    pub accepted: Option<(String, u64)>,
    pub bump_counter: bool,
}

/// What an outpost has offered to its home and has no answer for yet
/// (`offers` table). It says only what the two agree on if the home accepted.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NotedOffer {
    pub op_id: u64,
    pub change: OfferedChange,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum OfferedChange {
    Put(AgreedRow),
    Delete(NfcPath),
    RenameCase { from: NfcPath, to: NfcPath },
}

/// Idempotency record of an accepted outpost operation (`accepted` table).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AcceptedOp {
    pub outpost: String,
    pub op_id: u64,
    pub path: NfcPath,
    pub kind: Option<EntryKind>,
}

/// Errors returned by [`crate::Store`].
#[derive(Debug)]
pub enum StoreError {
    /// Underlying filesystem or disk error (including `StorageFull` or a failed
    /// post-commit WAL checkpoint).
    ///
    /// **Outcome unknown:** a write that returns `Io` may already be durable in
    /// `-wal` (for example, when a post-commit checkpoint fails). Because `Io`
    /// poisons the store, callers must reopen a fresh [`crate::Store`] and read
    /// back the committed state.
    Io(io::Error),
    /// Another connection already holds the exclusive database lock.
    Locked,
    /// SQLite error or corrupted row data.
    Sqlite(String),
    /// Database `user_version` is newer than this binary supports.
    UnsupportedSchema(u32),
    /// Caller supplied an invalid argument (e.g., overlapping rename prefix).
    InvalidArgument(String),
    /// Operation was cancelled via `CancellationToken` (`SQLITE_INTERRUPT`).
    Cancelled,
    /// Store was already closed.
    Closed,
    /// Store was poisoned after an earlier I/O or write error; reopen fresh.
    Poisoned,
}

impl fmt::Display for StoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            StoreError::Io(e) => write!(f, "store I/O error: {e}"),
            StoreError::Locked => f.write_str("store database is locked (already open)"),
            StoreError::Sqlite(s) => write!(f, "sqlite error: {s}"),
            StoreError::UnsupportedSchema(v) => {
                write!(f, "unsupported database schema version {v}")
            }
            StoreError::InvalidArgument(s) => write!(f, "invalid argument: {s}"),
            StoreError::Cancelled => f.write_str("store operation cancelled"),
            StoreError::Closed => f.write_str("store is closed"),
            StoreError::Poisoned => f.write_str("store is poisoned after an earlier error"),
        }
    }
}

impl std::error::Error for StoreError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            StoreError::Io(e) => Some(e),
            _ => None,
        }
    }
}

pub(crate) fn u64_to_ordered_i64(value: u64, field: &str) -> Result<i64, StoreError> {
    i64::try_from(value)
        .map_err(|_| StoreError::InvalidArgument(format!("{field} exceeds i64::MAX: {value}")))
}

pub(crate) fn ordered_i64_to_u64(value: i64, field: &str) -> Result<u64, StoreError> {
    u64::try_from(value)
        .map_err(|_| StoreError::Sqlite(format!("negative {field} in database: {value}")))
}

pub(crate) fn system_time_to_parts(t: SystemTime, field: &str) -> Result<(i64, i64), StoreError> {
    match t.duration_since(UNIX_EPOCH) {
        Ok(d) => {
            let sec = i64::try_from(d.as_secs()).map_err(|_| {
                StoreError::InvalidArgument(format!("{field} seconds overflow i64"))
            })?;
            Ok((sec, i64::from(d.subsec_nanos())))
        }
        Err(err) => {
            let d = err.duration();
            let secs = i64::try_from(d.as_secs()).map_err(|_| {
                StoreError::InvalidArgument(format!("pre-1970 {field} overflow i64"))
            })?;
            let nsec = d.subsec_nanos();
            if nsec == 0 {
                Ok((-secs, 0))
            } else {
                let sec = (-secs).checked_sub(1).ok_or_else(|| {
                    StoreError::InvalidArgument(format!("pre-1970 {field} underflow"))
                })?;
                Ok((sec, i64::from(1_000_000_000 - nsec)))
            }
        }
    }
}

pub(crate) fn parts_to_system_time(
    sec: i64,
    nsec: i64,
    field: &str,
) -> Result<SystemTime, StoreError> {
    if !(0..1_000_000_000).contains(&nsec) {
        return Err(StoreError::Sqlite(format!(
            "invalid {field}_nsec in database: {nsec}"
        )));
    }
    let nsec_u32 = nsec as u32;
    if sec >= 0 {
        UNIX_EPOCH
            .checked_add(Duration::new(sec as u64, nsec_u32))
            .ok_or_else(|| StoreError::Sqlite(format!("{field} overflow: {sec}.{nsec}")))
    } else if nsec_u32 == 0 {
        UNIX_EPOCH
            .checked_sub(Duration::new(sec.unsigned_abs(), 0))
            .ok_or_else(|| StoreError::Sqlite(format!("pre-1970 {field} underflow: {sec}.{nsec}")))
    } else {
        UNIX_EPOCH
            .checked_sub(Duration::new(
                sec.unsigned_abs() - 1,
                1_000_000_000 - nsec_u32,
            ))
            .ok_or_else(|| StoreError::Sqlite(format!("pre-1970 {field} underflow: {sec}.{nsec}")))
    }
}
