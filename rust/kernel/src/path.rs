use std::fmt;

use caseless::Caseless;
use serde::{Deserialize, Serialize};
use unicode_normalization::{IsNormalized, UnicodeNormalization, is_nfc_quick};

/// Maximum length of a single path segment in UTF-8 bytes (POSIX `NAME_MAX`).
pub const MAX_SEGMENT_BYTES: usize = 255;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PathError {
    Empty,
    LeadingOrTrailingSlash,
    EmptySegment,
    DotSegment,
    NulByte,
    SegmentTooLong { segment: String, bytes: usize },
}

impl fmt::Display for PathError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Empty => write!(f, "path is empty"),
            Self::LeadingOrTrailingSlash => write!(f, "path has leading or trailing '/'"),
            Self::EmptySegment => write!(f, "path contains an empty segment"),
            Self::DotSegment => write!(f, "path contains '.' or '..'"),
            Self::NulByte => write!(f, "path contains a NUL byte"),
            Self::SegmentTooLong { segment, bytes } => write!(
                f,
                "path segment {segment:?} is {bytes} bytes (max {MAX_SEGMENT_BYTES})"
            ),
        }
    }
}

impl std::error::Error for PathError {}

/// One validated path segment (no `/`, no NUL, not empty, not `.` or `..`,
/// `<= MAX_SEGMENT_BYTES` UTF-8 bytes).
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Segment(String);

impl Segment {
    pub fn parse(s: &str) -> Result<Self, PathError> {
        validate_segment(s)?;
        Ok(Self(s.to_owned()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub fn is_nfc(&self) -> bool {
        is_str_nfc(&self.0)
    }

    /// Canonical caseless key per Unicode Standard 3.13.
    pub fn fold_key(&self) -> String {
        fold_key(&self.0)
    }
}

impl fmt::Display for Segment {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Validated relative POSIX-style UTF-8 path (e.g. `"seeds/s-1/report.pdf"`).
///
/// Invariants guaranteed on construction:
/// - non-empty, no leading or trailing `/`, no empty segments (`//`)
/// - no `.` or `..` segments, no NUL (`\0`)
/// - every segment is `<= MAX_SEGMENT_BYTES` (255) UTF-8 bytes
///
/// Preserves exact spelling (case and Unicode form) so [`crate::compare`] can
/// detect both case-only and Unicode-form (NFC/NFD) pairs.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String")]
pub struct RelPath(String);

impl TryFrom<String> for RelPath {
    type Error = PathError;

    fn try_from(s: String) -> Result<Self, PathError> {
        Self::parse(&s)
    }
}

impl RelPath {
    pub fn parse(s: &str) -> Result<Self, PathError> {
        if s.is_empty() {
            return Err(PathError::Empty);
        }
        if s.starts_with('/') || s.ends_with('/') {
            return Err(PathError::LeadingOrTrailingSlash);
        }
        for seg in s.split('/') {
            if seg.is_empty() {
                return Err(PathError::EmptySegment);
            }
            validate_segment(seg)?;
        }
        Ok(Self(s.to_owned()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub fn segments(&self) -> impl Iterator<Item = &str> {
        self.0.split('/')
    }

    pub fn parent(&self) -> Option<Self> {
        let idx = self.0.rfind('/')?;
        Some(Self(self.0[..idx].to_owned()))
    }

    pub fn file_name(&self) -> &str {
        match self.0.rfind('/') {
            Some(idx) => &self.0[idx + 1..],
            None => &self.0,
        }
    }

    pub fn join_segment(&self, seg: &Segment) -> Self {
        let mut s = String::with_capacity(self.0.len() + 1 + seg.0.len());
        s.push_str(&self.0);
        s.push('/');
        s.push_str(&seg.0);
        Self(s)
    }

    pub fn from_segment(seg: &Segment) -> Self {
        Self(seg.0.clone())
    }

    pub(crate) fn join_opt(parent: Option<&Self>, seg: &Segment) -> Self {
        match parent {
            Some(p) => p.join_segment(seg),
            None => Self::from_segment(seg),
        }
    }

    pub fn is_nfc(&self) -> bool {
        is_str_nfc(&self.0)
    }
}

impl fmt::Display for RelPath {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

fn validate_segment(s: &str) -> Result<(), PathError> {
    if s.is_empty() {
        return Err(PathError::Empty);
    }
    if s.contains('/') {
        return Err(PathError::LeadingOrTrailingSlash);
    }
    if s.contains('\0') {
        return Err(PathError::NulByte);
    }
    if s == "." || s == ".." {
        return Err(PathError::DotSegment);
    }
    if s.len() > MAX_SEGMENT_BYTES {
        return Err(PathError::SegmentTooLong {
            segment: s.to_owned(),
            bytes: s.len(),
        });
    }
    Ok(())
}

pub(crate) fn is_str_nfc(s: &str) -> bool {
    if s.is_ascii() {
        return true;
    }
    match is_nfc_quick(s.chars()) {
        IsNormalized::Yes => true,
        IsNormalized::No => false,
        IsNormalized::Maybe => s.chars().eq(s.nfc()),
    }
}

/// Canonical caseless key per Unicode Standard 3.13 (`NFC(CaseFold(NFD(s)))`).
///
/// Shared by `attnsync-kernel`, `attnsync-disk`, and `attnsync-sim` so name
/// collision checks, `Disk::rename_case`, and macOS APFS agree on one rule
/// (ASCII case, Greek final/medial sigma `ΟΔΟΣ`/`οδος`/`οδοσ`, German `ß`/`ss`,
/// `µ`/`μ`, `ſ`/`s`, combining-mark canonical order, and NFC/NFD).
pub fn fold_key(s: &str) -> String {
    if s.is_ascii() {
        return s.to_ascii_lowercase();
    }
    s.nfd().default_case_fold().nfc().collect()
}
