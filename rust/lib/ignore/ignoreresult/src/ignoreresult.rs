// Conversion of lib/ignore/ignoreresult/ignoreresult.go.

//! Package result provides the result type for ignore matching. This is a
//! separate package in order to break import cycles.

use std::fmt;

#[cfg(target_os = "macos")]
pub use crate::ignoreresult_foldcase::IGNORED;
#[cfg(not(target_os = "macos"))]
pub use crate::ignoreresult_nofoldcase::IGNORED;

pub const NOT_IGNORED: R = R(0);
// `Ignored` is defined in platform specific files
pub const IGNORED_DELETABLE: R = R(IGNORED.0 | DELETABLE_BIT.0);
pub const IGNORE_AND_SKIP: R = R(IGNORED.0 | CAN_SKIP_DIR_BIT.0);

// Private definitions of the bits that make up the result value
pub(crate) const IGNORE_BIT: R = R(1 << 0);
const DELETABLE_BIT: R = R(1 << 1);
pub(crate) const FOLD_CASE_BIT: R = R(1 << 2);
const CAN_SKIP_DIR_BIT: R = R(1 << 3);

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct R(pub u8);

impl R {
    /// IsIgnored returns true if the result is ignored.
    pub fn is_ignored(self) -> bool {
        self.0 & IGNORE_BIT.0 != 0
    }

    /// IsDeletable returns true if the result is ignored and deletable.
    pub fn is_deletable(self) -> bool {
        self.is_ignored() && self.0 & DELETABLE_BIT.0 != 0
    }

    /// IsCaseFolded returns true if the result was a case-insensitive match.
    pub fn is_case_folded(self) -> bool {
        self.0 & FOLD_CASE_BIT.0 != 0
    }

    /// CanSkipDir returns true if the result is ignored and the directory can be
    /// skipped (no need to recurse deeper). Note that ignore matches are textual
    /// and based on the name only -- this being true does not mean that the
    /// matched item is a directory, merely that *if* it is a directory, it can
    /// be skipped.
    pub fn can_skip_dir(self) -> bool {
        self.is_ignored() && self.0 & CAN_SKIP_DIR_BIT.0 != 0
    }

    /// ToggleIgnored returns a copy of the result with the ignored bit toggled.
    pub fn toggle_ignored(self) -> R {
        R(self.0 ^ IGNORE_BIT.0)
    }

    /// WithDeletable returns a copy of the result with the deletable bit set.
    pub fn with_deletable(self) -> R {
        R(self.0 | DELETABLE_BIT.0)
    }

    /// WithFoldCase returns a copy of the result with the fold case bit set.
    pub fn with_fold_case(self) -> R {
        R(self.0 | FOLD_CASE_BIT.0)
    }

    /// WithSkipDir returns a copy of the result with the skip dir bit set.
    pub fn with_skip_dir(self) -> R {
        R(self.0 | CAN_SKIP_DIR_BIT.0)
    }
}

/// String returns a human readable representation of the result flags.
impl fmt::Display for R {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut s = String::new();
        s.push(if self.0 & IGNORE_BIT.0 != 0 { 'i' } else { '-' });
        s.push(if self.0 & DELETABLE_BIT.0 != 0 {
            'd'
        } else {
            '-'
        });
        s.push(if self.0 & FOLD_CASE_BIT.0 != 0 {
            'f'
        } else {
            '-'
        });
        s.push(if self.0 & CAN_SKIP_DIR_BIT.0 != 0 {
            's'
        } else {
            '-'
        });
        f.write_str(&s)
    }
}
