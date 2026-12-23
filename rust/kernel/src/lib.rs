//! Pure, synchronous three-way comparison kernel for attnsync.
//!
//! No I/O, no clock, no randomness. Given an outpost's `agreed` tree, its
//! current `outpost` tree, the `home` tree, whether `agreed` is trusted under
//! the home's term chain ([`Trust`]), and the outpost's [`MachineTag`],
//! [`compare`] returns a [`Plan`] holding:
//!
//! - `actions`: a batch of mutually independent, immediately executable
//!   [`Action`]s. Applying any permutation of `actions` to `(agreed, outpost,
//!   home)` preserves tree validity and progresses toward convergence; once no
//!   actions remain, a second call returns empty `actions`.
//! - `name_errors`: persistent [`NameError`] diagnostics for paths that differ
//!   only by case or Unicode form or are not in NFC. Other paths keep syncing,
//!   while the folder is not "in sync" until `actions.is_empty() &&
//!   name_errors.is_empty()`. A [`NameError`] inside a folder that disagrees on
//!   type with the other side (folder-vs-file or folder delete) blocks that
//!   subtree until resolved; nothing is lost and the error is reported.
//!
//! ## ABA edits (design rule 3)
//!
//! Comparing against the agreed list follows rule 3 of the design ("the home
//! changes a path for an outpost only if the home's path is still what the
//! outpost started from"): if an offline outpost deletes or edits `x` while `x`
//! is edited on Home and later reverted back to the exact agreed content, Home
//! still holds what the outpost started from, so the outpost's delete or edit
//! applies and Home's copy goes to the trash (matching Unison and Mutagen).

mod compare;
mod conflict;
mod path;
mod tree;

use std::fmt;

use serde::{Deserialize, Serialize};

pub use compare::compare;
pub use conflict::{CONFLICT_MARKER, conflict_copy_path, conflict_original_path, is_conflict_path};
pub use path::{MAX_SEGMENT_BYTES, PathError, RelPath, Segment, fold_key};
pub use tree::{Tree, TreeError};

/// Maximum length of a [`MachineTag`] in bytes.
///
/// Combined with `.sync-conflict-`, `-`, 8 hex chars, and a `u64` collision
/// counter (`-18446744073709551615`), the total conflict tag is at most
/// `15 + 64 + 1 + 8 + 21 = 109` bytes, leaving at least 146 bytes within
/// [`MAX_SEGMENT_BYTES`] (255) for stem and extension.
pub const MAX_MACHINE_TAG_BYTES: usize = 64;

/// 32-byte content hash of a regular file.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Hash(pub [u8; 32]);

impl Hash {
    /// First four bytes of the hash, used for `<hash8>` in conflict copy names.
    pub fn short_bytes(&self) -> [u8; 4] {
        [self.0[0], self.0[1], self.0[2], self.0[3]]
    }

    /// First four bytes formatted as 8 lowercase hex characters.
    pub fn short_hex(&self) -> String {
        format_short_hex(self.short_bytes())
    }
}

pub(crate) fn format_short_hex(bytes: [u8; 4]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(8);
    for b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

impl fmt::Display for Hash {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for b in self.0 {
            write!(f, "{b:02x}")?;
        }
        Ok(())
    }
}

impl fmt::Debug for Hash {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Hash({self})")
    }
}

/// Validated machine identifier embedded in conflict copy names:
/// `<stem>.sync-conflict-<machine>-<hash8><ext>`.
///
/// Allowed characters are ASCII `[A-Za-z0-9_-]` (no `.` and no `/`), non-empty,
/// and at most [`MAX_MACHINE_TAG_BYTES`] (64) bytes, so attn's
/// `notebookConflictOriginal` (which splits at `.sync-conflict-` and the next
/// `.`) always recovers the original path.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct MachineTag(String);

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MachineTagError {
    Empty,
    TooLong { bytes: usize },
    InvalidChar(char),
}

impl fmt::Display for MachineTagError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Empty => write!(f, "machine tag is empty"),
            Self::TooLong { bytes } => {
                write!(
                    f,
                    "machine tag is {bytes} bytes (max {MAX_MACHINE_TAG_BYTES})"
                )
            }
            Self::InvalidChar(c) => write!(f, "invalid character {c:?} in machine tag"),
        }
    }
}

impl std::error::Error for MachineTagError {}

impl MachineTag {
    pub fn parse(s: &str) -> Result<Self, MachineTagError> {
        if s.is_empty() {
            return Err(MachineTagError::Empty);
        }
        if s.len() > MAX_MACHINE_TAG_BYTES {
            return Err(MachineTagError::TooLong { bytes: s.len() });
        }
        for c in s.chars() {
            if !(c.is_ascii_alphanumeric() || c == '-' || c == '_') {
                return Err(MachineTagError::InvalidChar(c));
            }
        }
        Ok(Self(s.to_owned()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for MachineTag {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// The synced state of one path.
///
/// Only the executable bit of regular files is compared. Folder and symlink
/// modes and modification times are never compared.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum Kind {
    File { hash: Hash, exec: bool },
    Folder,
    Symlink { target: String },
}

/// Whether the outpost's `agreed` tree is trusted against the home's current
/// term.
///
/// Only `Hello` handling (after verifying `agreed_term` and `agreed_counter`
/// against the home's `follows` chain) may pass [`Trust::Agreed`]. Under
/// [`Trust::ContentOnly`], `agreed` is never consulted for merge decisions; it
/// is updated only via [`Action::RecordAgreed`] as paths converge.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Trust {
    Agreed,
    ContentOnly,
}

/// One executable step emitted by [`compare`].
///
/// Every action in a single [`Plan::actions`] batch operates on a disjoint path
/// or subtree and is immediately executable against the current trees, so any
/// permutation of `actions` is valid.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Action {
    /// Install the home's entry on the outpost.
    ///
    /// - `expected: None`: create `path` (via `rename_noreplace`, `make_dir`,
    ///   or `make_symlink`), refusing if any sibling in the same parent already
    ///   has the same [`fold_key`].
    /// - `expected: Some(old)`: atomically swap-replace `old` (always a `File`
    ///   or `Symlink`, never a `Folder`) with `kind` and trash what came out if
    ///   it still matches `old`.
    ///
    /// On success, records `agreed[path] = Some(kind)`.
    Fetch {
        path: RelPath,
        kind: Kind,
        expected: Option<Kind>,
    },
    /// Remove an entry on the outpost (a file/symlink moved to trash, or an
    /// empty folder removed via `remove_empty_dir`).
    ///
    /// Never emitted for a non-empty folder or a folder that still has
    /// descendants in `agreed`. On success, clears `agreed[path]`.
    RemoveLocal { path: RelPath, expected: Kind },
    /// Offer a create, replace, or delete to the home.
    ///
    /// - Never emitted with `new == base` (and thus never both `None`).
    /// - For `new: None, base: Some(Kind::Folder)`, the folder is empty in both
    ///   `home` and `agreed`.
    /// - Home accepts only if its disk currently holds `base`, is empty for
    ///   folder deletes, and — for creates (`base: None, new: Some(_)`) — no
    ///   sibling in the same parent has the same [`fold_key`] (so concurrent
    ///   outposts creating case-colliding names from one snapshot cannot put a
    ///   case collision on Home). On acceptance, outpost sets `agreed[path] = new`.
    Offer {
        path: RelPath,
        new: Option<Kind>,
        base: Option<Kind>,
    },
    /// Move a conflicting local `File`, `Symlink`, or already-pruned `Folder`
    /// of edited entries from `from` to a free conflict-copy path `to`.
    ///
    /// `expected` is the local precondition at `from`: for a `File` or
    /// `Symlink`, it proves the disk still holds that exact `Kind` (hash and
    /// exec bit, or symlink target) before moving it aside; for a `Folder`, it
    /// proves only that `from` is still a `Folder`. If the precondition fails
    /// (e.g. a local edit landed after `compare`), the executor refuses and
    /// re-compares.
    ///
    /// Atomically removes `from` (and any descendants of `from`) from `agreed`
    /// so a later home revert cannot turn the vacated path into a false delete.
    ConflictCopy {
        from: RelPath,
        to: RelPath,
        expected: Kind,
    },
    /// Apply a case-only rename on the outpost, moving `from` (and its
    /// descendants if a folder) to `to`.
    ///
    /// `expected` is the local precondition at `from`: for a `File` or
    /// `Symlink`, it proves the disk still holds that exact `Kind`; for a
    /// `Folder`, it proves only that `from` is still a `Folder`. If it fails,
    /// the executor refuses and re-compares.
    ///
    /// If `agreed_from` is `Some(a)`, `a != to` and the executor re-prefixes
    /// the entire `agreed` subtree at `a` to `to`. When `None`, `agreed` is
    /// already at `to` and needs no move.
    RenameCase {
        from: RelPath,
        to: RelPath,
        expected: Kind,
        agreed_from: Option<RelPath>,
    },
    /// Offer a case-only rename to the home.
    ///
    /// Home checks `from` still holds `base` (exact `Kind` for a leaf; folder
    /// presence for `Kind::Folder`) and that no sibling other than `from` in
    /// the same parent has the same [`fold_key`], then renames `from` -> `to`
    /// in one step (moving descendants if a folder). On acceptance, outpost
    /// re-prefixes the entire `agreed` subtree at `from` to `to`.
    ///
    /// Spelling and content are separate facts: when only the outpost changed
    /// the spelling, `base` is Home's current `Kind` at `from`, and the next
    /// pass settles any content difference. Never emitted when the outpost
    /// replaced a folder with a leaf while Home still holds that folder (if
    /// both replaced the folder with a leaf, `base` is Home's leaf `Kind`).
    OfferRenameCase {
        from: RelPath,
        to: RelPath,
        base: Kind,
    },
    /// Record an already-matching state (or clear a stale agreed entry) in the
    /// outpost's agreed list, with no disk or wire I/O.
    RecordAgreed { path: RelPath, kind: Option<Kind> },
}

/// Persistent name diagnostic: two or more paths in a folder differ only by
/// case or Unicode form, or a path is not in NFC.
///
/// Other paths keep syncing; the folder is not "in sync" while any `NameError`
/// remains.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NameError {
    /// Sorted, deduplicated colliding or non-NFC paths.
    pub paths: Vec<RelPath>,
}

/// The output of [`compare`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Plan {
    pub actions: Vec<Action>,
    pub name_errors: Vec<NameError>,
}
