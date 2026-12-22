//! Ignore rules and `(?d)` deletable-junk matching for a synced folder.
//!
//! The engine itself hardcodes only root-anchored `.attn` (always ignored,
//! never deletable junk). All other ignore patterns (such as attn's
//! `.DS_Store`, `.seed-transfer-*`, and `.*.tmp.*`) come from the caller's
//! [`IgnoreList`], each with an explicit `deletable_junk` flag.

use std::borrow::Cow;

use unicode_normalization::UnicodeNormalization;

use crate::FsBehavior;

/// A single caller-supplied ignore rule.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IgnoreRule {
    /// Glob pattern:
    /// - Leading `/` anchors the pattern to the folder root.
    /// - A pattern without `/` (other than optional leading `/`) matches a
    ///   single path component (at depth 0 if anchored, or at any depth if
    ///   unanchored).
    /// - A pattern containing `/` matches a relative path prefix from the
    ///   folder root.
    /// - `*` matches zero or more characters within a single path segment.
    pub pattern: String,
    /// When `true` (`(?d)`), matching entries inside an otherwise empty
    /// directory may be deleted so the directory itself can be removed.
    /// Applies to unanchored single-component patterns (e.g. `.DS_Store`,
    /// `.seed-transfer-*`, `.*.tmp.*`).
    pub deletable_junk: bool,
}

impl IgnoreRule {
    pub fn new(pattern: impl Into<String>, deletable_junk: bool) -> Self {
        Self {
            pattern: pattern.into(),
            deletable_junk,
        }
    }
}

/// Pre-folded forms of a single pattern segment so matching does zero pattern
/// allocations on the hot scan path.
#[derive(Clone, Debug, PartialEq, Eq)]
struct CompiledSeg {
    raw: String,
    nfc: String,
    folded: String,
}

impl CompiledSeg {
    fn new(seg: &str) -> Self {
        Self {
            raw: seg.to_owned(),
            nfc: if seg.is_ascii() {
                seg.to_owned()
            } else {
                seg.nfc().collect()
            },
            folded: attnsync_kernel::fold_key(seg),
        }
    }

    fn for_fs(&self, beh: FsBehavior) -> &str {
        match (beh.case_sensitive, beh.normalization_sensitive) {
            (true, true) => &self.raw,
            (true, false) => &self.nfc,
            (false, _) => &self.folded,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum ParsedKind {
    /// Matches a single component at any depth.
    AnyComponent(CompiledSeg),
    /// Matches a single component at depth 0 only (leading `/`).
    RootComponent(CompiledSeg),
    /// Matches a multi-segment path prefix anchored at the folder root.
    PathPrefix(Vec<CompiledSeg>),
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct ParsedRule {
    kind: ParsedKind,
    deletable_junk: bool,
}

/// Compiled ignore list for one folder.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct IgnoreList {
    rules: Vec<ParsedRule>,
    has_path_prefix: bool,
}

impl IgnoreList {
    pub fn empty() -> Self {
        Self {
            rules: Vec::new(),
            has_path_prefix: false,
        }
    }

    pub fn new(rules: Vec<IgnoreRule>) -> Self {
        let mut parsed = Vec::with_capacity(rules.len());
        let mut has_path_prefix = false;
        for rule in rules {
            let pat = rule.pattern.trim_end_matches('/');
            if pat.is_empty() {
                continue;
            }
            let anchored = pat.starts_with('/');
            let body = pat.trim_start_matches('/');
            if body.is_empty() {
                continue;
            }
            let kind = if body.contains('/') {
                let segs: Vec<CompiledSeg> = body
                    .split('/')
                    .filter(|s| !s.is_empty())
                    .map(CompiledSeg::new)
                    .collect();
                if segs.is_empty() {
                    continue;
                }
                has_path_prefix = true;
                ParsedKind::PathPrefix(segs)
            } else if anchored {
                ParsedKind::RootComponent(CompiledSeg::new(body))
            } else {
                ParsedKind::AnyComponent(CompiledSeg::new(body))
            };
            parsed.push(ParsedRule {
                kind,
                deletable_junk: rule.deletable_junk,
            });
        }
        Self {
            rules: parsed,
            has_path_prefix,
        }
    }

    /// Returns `true` if `name` at directory `depth` (`0` = direct child of the
    /// folder root) is ignored.
    ///
    /// Root-anchored `.attn` (`depth == 0`) is always ignored regardless of
    /// caller-supplied rules.
    pub fn is_ignored_component(&self, name: &str, depth: usize, beh: FsBehavior) -> bool {
        let folded_name = fold_for_fs(name, beh);
        if depth == 0 && folded_name == ".attn" {
            return true;
        }
        let name_bytes = folded_name.as_bytes();
        for rule in &self.rules {
            match &rule.kind {
                ParsedKind::AnyComponent(pat) => {
                    if glob_match_bytes(pat.for_fs(beh).as_bytes(), name_bytes) {
                        return true;
                    }
                }
                ParsedKind::RootComponent(pat) if depth == 0 => {
                    if glob_match_bytes(pat.for_fs(beh).as_bytes(), name_bytes) {
                        return true;
                    }
                }
                ParsedKind::RootComponent(_) | ParsedKind::PathPrefix(_) => {}
            }
        }
        false
    }

    /// Checks only multi-segment `PathPrefix` rules against `rel_path` (fast
    /// path for `walk_dir`, which already checked every component via
    /// [`Self::is_ignored_component`]).
    pub(crate) fn is_ignored_path_prefix(&self, rel_path: &str, beh: FsBehavior) -> bool {
        if !self.has_path_prefix {
            return false;
        }
        for rule in &self.rules {
            if let ParsedKind::PathPrefix(pat_segs) = &rule.kind {
                let mut segs = rel_path.split('/').filter(|s| !s.is_empty());
                let mut matched = true;
                for p in pat_segs {
                    let Some(s) = segs.next() else {
                        matched = false;
                        break;
                    };
                    if !glob_match_bytes(p.for_fs(beh).as_bytes(), fold_for_fs(s, beh).as_bytes()) {
                        matched = false;
                        break;
                    }
                }
                if matched {
                    return true;
                }
            }
        }
        false
    }

    /// Returns `true` if a relative forward-slash path (or any of its ancestor
    /// components / prefixes) is ignored.
    pub fn is_ignored_path(&self, rel_path: &str, beh: FsBehavior) -> bool {
        let mut any = false;
        for (depth, seg) in rel_path.split('/').filter(|s| !s.is_empty()).enumerate() {
            any = true;
            if self.is_ignored_component(seg, depth, beh) {
                return true;
            }
        }
        if !any {
            return false;
        }
        self.is_ignored_path_prefix(rel_path, beh)
    }

    /// Returns `true` if an entry named `name` inside a directory being deleted
    /// is marked as `(?d)` deletable junk (unanchored single-component rule).
    ///
    /// `.attn` is NEVER deletable junk.
    pub fn is_deletable_junk(&self, name: &str, beh: FsBehavior) -> bool {
        let folded_name = fold_for_fs(name, beh);
        if folded_name == ".attn" {
            return false;
        }
        let name_bytes = folded_name.as_bytes();
        for rule in &self.rules {
            if !rule.deletable_junk {
                continue;
            }
            if let ParsedKind::AnyComponent(pat) = &rule.kind
                && glob_match_bytes(pat.for_fs(beh).as_bytes(), name_bytes)
            {
                return true;
            }
        }
        false
    }
}

/// Folds a single component name according to the hosting filesystem's
/// case and Unicode-normalization sensitivity, sharing `attnsync_kernel::fold_key`
/// for case-insensitive matching with a zero-allocation ASCII lowercase fast path.
fn fold_for_fs(s: &str, beh: FsBehavior) -> Cow<'_, str> {
    match (beh.case_sensitive, beh.normalization_sensitive) {
        (true, true) => Cow::Borrowed(s),
        (true, false) => {
            if s.is_ascii() {
                Cow::Borrowed(s)
            } else {
                Cow::Owned(s.nfc().collect())
            }
        }
        (false, _) => {
            if s.is_ascii() && !s.bytes().any(|b| b.is_ascii_uppercase()) {
                Cow::Borrowed(s)
            } else {
                Cow::Owned(attnsync_kernel::fold_key(s))
            }
        }
    }
}

/// Zero-allocation single-segment glob matcher (`*` matches 0+ bytes).
///
/// UTF-8 is self-synchronizing and `*` (`0x2A`) is ASCII, so byte-level
/// matching is identical to char-level matching for `*`-only globs.
fn glob_match_bytes(p: &[u8], t: &[u8]) -> bool {
    let (mut pi, mut ti) = (0usize, 0usize);
    let mut star_pi: Option<usize> = None;
    let mut star_ti: usize = 0;

    while ti < t.len() {
        if pi < p.len() && p[pi] == b'*' {
            star_pi = Some(pi);
            star_ti = ti;
            pi += 1;
        } else if pi < p.len() && p[pi] == t[ti] {
            pi += 1;
            ti += 1;
        } else if let Some(sp) = star_pi {
            star_ti += 1;
            ti = star_ti;
            pi = sp + 1;
        } else {
            return false;
        }
    }
    while pi < p.len() && p[pi] == b'*' {
        pi += 1;
    }
    pi == p.len()
}

#[cfg(test)]
mod tests {
    use super::*;

    const LINUX: FsBehavior = FsBehavior {
        case_sensitive: true,
        normalization_sensitive: true,
    };
    const APFS: FsBehavior = FsBehavior {
        case_sensitive: false,
        normalization_sensitive: false,
    };

    #[test]
    fn attn_is_always_root_ignored_and_never_deletable_junk() {
        let empty = IgnoreList::empty();
        assert!(empty.is_ignored_component(".attn", 0, LINUX));
        assert!(empty.is_ignored_path(".attn/index.sqlite", LINUX));
        assert!(!empty.is_ignored_component(".attn", 1, LINUX));
        assert!(!empty.is_ignored_path("sub/.attn", LINUX));
        assert!(empty.is_ignored_component(".ATTN", 0, APFS));
        assert!(!empty.is_ignored_component(".ATTN", 0, LINUX));

        let hostile = IgnoreList::new(vec![IgnoreRule::new(".*", true)]);
        assert!(!hostile.is_deletable_junk(".attn", LINUX));
        assert!(!hostile.is_deletable_junk(".ATTN", APFS));
    }

    #[test]
    fn caller_supplied_rules_and_deletable_junk_match_expected_patterns() {
        let rules = IgnoreList::new(vec![
            IgnoreRule::new(".DS_Store", true),
            IgnoreRule::new(".seed-transfer-*", true),
            IgnoreRule::new(".*.tmp.*", true),
            IgnoreRule::new("/build/out", false),
            IgnoreRule::new("//double-slash", false),
        ]);

        assert!(rules.is_ignored_path("a/b/.DS_Store", LINUX));
        assert!(rules.is_ignored_path("a/b/.ds_store", APFS));
        assert!(!rules.is_ignored_path("a/b/.ds_store", LINUX));
        assert!(rules.is_deletable_junk(".DS_Store", LINUX));
        assert!(rules.is_deletable_junk(".ds_store", APFS));

        assert!(rules.is_ignored_path("dir/.seed-transfer-abc", LINUX));
        assert!(rules.is_deletable_junk(".seed-transfer-abc", LINUX));

        assert!(rules.is_ignored_path("dir/.note.tmp.1234", LINUX));
        assert!(rules.is_deletable_junk(".note.tmp.1234", LINUX));
        assert!(!rules.is_ignored_path("dir/.tmp.foo", LINUX));
        assert!(!rules.is_deletable_junk(".tmp.foo", LINUX));

        assert!(rules.is_ignored_path("build/out/file.o", LINUX));
        assert!(!rules.is_ignored_path("other/build/out/file.o", LINUX));
        assert!(!rules.is_deletable_junk("build", LINUX));

        assert!(rules.is_ignored_component("double-slash", 0, LINUX));
        assert!(!rules.is_ignored_component("double-slash", 1, LINUX));
        assert!(rules.is_ignored_path("double-slash/child", LINUX));
    }
}
