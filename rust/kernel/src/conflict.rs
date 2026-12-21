use unicode_normalization::UnicodeNormalization;

use crate::path::{MAX_SEGMENT_BYTES, is_str_nfc};
use crate::tree::{DirMap, Node};
use crate::{Kind, MachineTag, RelPath, Segment, format_short_hex};

/// Marker embedded in conflict copy names, matching `attnsync.IsConflict` and
/// attn's `notebookConflictOriginal`.
pub const CONFLICT_MARKER: &str = ".sync-conflict-";

/// Returns whether a path's basename contains `.sync-conflict-`.
///
/// Checks only the last segment, matching `attnsync.IsConflict`, so a
/// conflict-copy folder `"dir.sync-conflict-…"` is flagged once without
/// flagging every child inside it.
pub fn is_conflict_path(path: &RelPath) -> bool {
    path.file_name().contains(CONFLICT_MARKER)
}

/// Recovers the original path of a conflict copy, matching attn's
/// `notebookConflictOriginal` (`internal/daemon/notebook_sync.go`).
///
/// Strips every `.sync-conflict-<tag>` segment (up to the next `.` or end of
/// name). Returns `None` if `path` is not a conflict copy or if stripping the
/// tag(s) leaves an invalid segment (such as an empty name or `.`/`..`).
///
/// Note: when [`conflict_copy_path`] had to shorten the stem or extension to
/// stay within 255 bytes, stripping the tag returns the shortened name rather
/// than the full original path; the store/wire layer must record the full
/// original path separately if needed for truncated conflict copies.
pub fn conflict_original_path(path: &RelPath) -> Option<RelPath> {
    let name = path.file_name();
    if !name.contains(CONFLICT_MARKER) {
        return None;
    }
    let orig = strip_all_conflict_tags(name);
    let seg = Segment::parse(&orig).ok()?;
    Some(RelPath::join_opt(path.parent().as_ref(), &seg))
}

/// Tripwire for conflict-name disambiguation attempts.
///
/// Receipt: the entire real Notebook holds ~35,000 files (`attnsync-design-v6.md`);
/// 100,000 attempts is ~3x the entire Notebook colliding on one single file's
/// `(stem, machine, hash8)` tuple. Only a broken `is_taken` predicate can reach it.
const MAX_CONFLICT_ATTEMPTS: u64 = 100_000;

/// Computes a deterministic, free conflict-copy path in the same parent folder
/// as `from`: `<stem>.sync-conflict-<machine>-<hash8><ext>` (with `-2`, `-3`, …
/// inside the tag on collision).
///
/// Guarantees:
/// - No dot inside the conflict tag, so `notebookConflictOriginal` parses it.
/// - Never nests `.sync-conflict-`: every existing `.sync-conflict-<tag>`
///   (adjacent or separated, as from pre-existing legacy conflict copies) is
///   stripped before inserting the fresh tag.
/// - The generated basename segment is `<= MAX_SEGMENT_BYTES` (255) UTF-8 bytes
///   and in NFC.
/// - Returns the first candidate for which `is_taken(&candidate)` is `false`.
pub fn conflict_copy_path(
    from: &RelPath,
    machine: &MachineTag,
    short_hash: [u8; 4],
    is_taken: impl Fn(&RelPath) -> bool,
) -> RelPath {
    let parent = from.parent();
    let nfc_name: String = if is_str_nfc(from.file_name()) {
        from.file_name().to_owned()
    } else {
        from.file_name().nfc().collect()
    };
    let clean_name = if nfc_name.contains(CONFLICT_MARKER) {
        strip_all_conflict_tags(&nfc_name)
    } else {
        nfc_name
    };
    let (stem, ext) = split_clean_stem_ext(&clean_name);
    let hash8 = format_short_hex(short_hash);

    for attempt in 1..=MAX_CONFLICT_ATTEMPTS {
        let tag = if attempt == 1 {
            format!("{CONFLICT_MARKER}{machine}-{hash8}")
        } else {
            format!("{CONFLICT_MARKER}{machine}-{hash8}-{attempt}")
        };
        let candidate_name = build_bounded_name(stem, &tag, ext);
        let seg = Segment::parse(&candidate_name)
            .expect("conflict copy segment is non-empty, <= 255 bytes, and has no '/' or NUL");
        let cand = RelPath::join_opt(parent.as_ref(), &seg);
        if !is_taken(&cand) {
            return cand;
        }
    }
    panic!("conflict_copy_path exhausted {MAX_CONFLICT_ATTEMPTS} attempts for {from}")
}

/// Removes every `.sync-conflict-<tag>` occurrence (up to the next `.` or end
/// of string), ensuring neither adjacent nor separated nested markers survive.
fn strip_all_conflict_tags(name: &str) -> String {
    let mut out = String::with_capacity(name.len());
    let mut rest = name;
    while let Some((before, after)) = rest.split_once(CONFLICT_MARKER) {
        out.push_str(before);
        match after.find('.') {
            Some(dot) => rest = &after[dot..],
            None => {
                rest = "";
                break;
            }
        }
    }
    out.push_str(rest);
    out
}

/// Splits a conflict-marker-free basename into `(stem, ext)` where `ext` is
/// either empty or starts with `.`, splitting at the last `.` at byte index
/// `> 0` (so `.gitignore` keeps `stem = ".gitignore", ext = ""` and
/// `archive.tar.gz` keeps `stem = "archive.tar", ext = ".gz"`).
fn split_clean_stem_ext(name: &str) -> (&str, &str) {
    match name.rfind('.') {
        Some(idx) if idx > 0 => (&name[..idx], &name[idx..]),
        _ => (name, ""),
    }
}

/// Builds `trunc(stem) + tag + trunc(ext)` with total UTF-8 length
/// `<= MAX_SEGMENT_BYTES` (255) in NFC form.
fn build_bounded_name(stem: &str, tag: &str, ext: &str) -> String {
    debug_assert!(tag.len() < MAX_SEGMENT_BYTES);
    let budget = MAX_SEGMENT_BYTES - tag.len();

    let min_stem = stem.chars().next().map_or(0, char::len_utf8);
    let (kept_stem, kept_ext) = if ext.len() + min_stem <= budget {
        let stem_budget = budget - ext.len();
        (truncate_nfc(stem, stem_budget), ext)
    } else {
        // Extension leaves no room for even the first character of `stem`:
        // preserve up to half the budget for `stem` so a non-dotfile never
        // turns into a hidden dotfile.
        let kept_stem = truncate_nfc(stem, budget / 2);
        let kept_ext = truncate_nfc(ext, budget - kept_stem.len());
        (kept_stem, kept_ext)
    };

    // Every char-boundary prefix of an NFC string is NFC, and ASCII `tag`
    // cannot combine across boundaries, so `kept_stem + tag + kept_ext` is
    // already NFC and `<= MAX_SEGMENT_BYTES`.
    let mut out = String::with_capacity(kept_stem.len() + tag.len() + kept_ext.len());
    out.push_str(kept_stem);
    out.push_str(tag);
    out.push_str(kept_ext);
    debug_assert!(out.len() <= MAX_SEGMENT_BYTES);
    debug_assert!(is_str_nfc(&out));
    out
}

/// Truncates an NFC string `s` to a UTF-8 char-boundary prefix of at most
/// `max_bytes` bytes (every char-boundary prefix of an NFC string is NFC).
fn truncate_nfc(s: &str, max_bytes: usize) -> &str {
    debug_assert!(is_str_nfc(s));
    &s[..s.floor_char_boundary(s.len().min(max_bytes))]
}

/// Deterministic 4-byte short hash for a non-folder leaf (`File` or `Symlink`).
pub(crate) fn short_hash_for_leaf(kind: &Kind) -> [u8; 4] {
    match kind {
        Kind::File { hash, .. } => hash.short_bytes(),
        Kind::Symlink { target } => {
            let mut h = Fnv64::new();
            h.write(b"symlink\0");
            h.write_len_bytes(target.as_bytes());
            h.short_bytes()
        }
        Kind::Folder => unreachable!("short_hash_for_leaf called on Folder"),
    }
}

/// Deterministic 4-byte short hash for a conflict-copy folder's contents,
/// covering every file hash, exec bit, symlink target, and empty subfolder.
pub(crate) fn short_hash_for_folder(dir: &DirMap) -> [u8; 4] {
    let mut h = Fnv64::new();
    h.write(b"folder\0");
    hash_dir(dir, &mut h);
    h.short_bytes()
}

fn hash_dir(dir: &DirMap, h: &mut Fnv64) {
    h.write(&(dir.len() as u64).to_le_bytes());
    for (seg, node) in dir {
        h.write_len_bytes(seg.as_str().as_bytes());
        match node {
            Node::File { hash, exec } => {
                h.write(&[1, u8::from(*exec)]);
                h.write(&hash.0);
            }
            Node::Symlink { target } => {
                h.write(&[2]);
                h.write_len_bytes(target.as_bytes());
            }
            Node::Folder(ch) => {
                h.write(&[3]);
                hash_dir(ch, h);
            }
        }
    }
}

/// Deterministic FNV-1a 64-bit hash (no `RandomState` per `rust/clippy.toml`).
struct Fnv64(u64);

impl Fnv64 {
    fn new() -> Self {
        Self(0xcbf2_9ce4_8422_2325)
    }

    fn write(&mut self, bytes: &[u8]) {
        for &b in bytes {
            self.0 ^= u64::from(b);
            self.0 = self.0.wrapping_mul(0x0100_0000_01b3);
        }
    }

    fn write_len_bytes(&mut self, bytes: &[u8]) {
        self.write(&(bytes.len() as u64).to_le_bytes());
        self.write(bytes);
    }

    fn short_bytes(&self) -> [u8; 4] {
        let bytes = self.0.to_be_bytes();
        [bytes[0], bytes[1], bytes[2], bytes[3]]
    }
}
