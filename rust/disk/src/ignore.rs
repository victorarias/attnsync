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
    /// - A leading `/` anchors the pattern to the folder root.
    /// - A pattern without `/` (other than an optional leading `/`) matches a
    ///   single path component (at depth 0 if anchored, or at any depth if
    ///   unanchored).
    /// - A pattern containing `/` matches a relative path prefix from the
    ///   folder root.
    /// - `*` matches zero or more characters within a single path segment.
    pub pattern: String,
    /// When `true` (`(?d)`), matching entries inside an otherwise empty
    /// directory may be deleted so the directory itself can be removed.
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

#[derive(Clone, Debug, PartialEq, Eq)]
enum ParsedKind {
    /// Matches a single component at any depth.
    AnyComponent(String),
    /// Matches a single component at depth 0 only (leading `/`).
    RootComponent(String),
    /// Matches a multi-segment path prefix anchored at the folder root.
    PathPrefix(Vec<String>),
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
}

impl IgnoreList {
    pub fn empty() -> Self {
        Self { rules: Vec::new() }
    }

    pub fn new(rules: Vec<IgnoreRule>) -> Self {
        let mut parsed = Vec::with_capacity(rules.len());
        for rule in rules {
            let pat = rule.pattern.trim_end_matches('/');
            if pat.is_empty() {
                continue;
            }
            let (anchored, body) = match pat.strip_prefix('/') {
                Some(rest) => (true, rest),
                None => (false, pat),
            };
            if body.is_empty() {
                continue;
            }
            let kind = if body.contains('/') {
                let segs: Vec<String> = body
                    .split('/')
                    .filter(|s| !s.is_empty())
                    .map(ToOwned::to_owned)
                    .collect();
                if segs.is_empty() {
                    continue;
                }
                ParsedKind::PathPrefix(segs)
            } else if anchored {
                ParsedKind::RootComponent(body.to_owned())
            } else {
                ParsedKind::AnyComponent(body.to_owned())
            };
            parsed.push(ParsedRule {
                kind,
                deletable_junk: rule.deletable_junk,
            });
        }
        Self { rules: parsed }
    }

    /// Returns `true` if `name` at directory `depth` (`0` = direct child of the
    /// folder root) is ignored.
    ///
    /// Root-anchored `.attn` (`depth == 0`) is always ignored regardless of
    /// caller-supplied rules.
    pub fn is_ignored_component(&self, name: &str, depth: usize, beh: FsBehavior) -> bool {
        if depth == 0 && is_attn_dir(name, beh) {
            return true;
        }
        let folded_name = fold_for_fs(name, beh);
        for rule in &self.rules {
            match &rule.kind {
                ParsedKind::AnyComponent(pat) => {
                    if glob_match(&fold_for_fs(pat, beh), &folded_name) {
                        return true;
                    }
                }
                ParsedKind::RootComponent(pat) if depth == 0 => {
                    if glob_match(&fold_for_fs(pat, beh), &folded_name) {
                        return true;
                    }
                }
                ParsedKind::RootComponent(_) | ParsedKind::PathPrefix(_) => {}
            }
        }
        false
    }

    /// Returns `true` if a relative forward-slash path (or any of its ancestor
    /// components / prefixes) is ignored.
    pub fn is_ignored_path(&self, rel_path: &str, beh: FsBehavior) -> bool {
        let segs: Vec<&str> = rel_path.split('/').filter(|s| !s.is_empty()).collect();
        if segs.is_empty() {
            return false;
        }
        for (depth, seg) in segs.iter().enumerate() {
            if self.is_ignored_component(seg, depth, beh) {
                return true;
            }
        }
        for rule in &self.rules {
            if let ParsedKind::PathPrefix(pat_segs) = &rule.kind
                && segs.len() >= pat_segs.len()
                && pat_segs
                    .iter()
                    .zip(segs.iter())
                    .all(|(p, s)| glob_match(&fold_for_fs(p, beh), &fold_for_fs(s, beh)))
            {
                return true;
            }
        }
        false
    }

    /// Returns `true` if an entry named `name` inside a directory being deleted
    /// is marked as `(?d)` deletable junk.
    ///
    /// `.attn` is NEVER deletable junk.
    pub fn is_deletable_junk(&self, name: &str, beh: FsBehavior) -> bool {
        if is_attn_dir(name, beh) {
            return false;
        }
        let folded_name = fold_for_fs(name, beh);
        for rule in &self.rules {
            if !rule.deletable_junk {
                continue;
            }
            if let ParsedKind::AnyComponent(pat) = &rule.kind
                && glob_match(&fold_for_fs(pat, beh), &folded_name)
            {
                return true;
            }
        }
        false
    }
}

pub(crate) fn is_attn_dir(name: &str, beh: FsBehavior) -> bool {
    fold_for_fs(name, beh) == ".attn"
}

/// Folds a single component name according to the hosting filesystem's
/// case and Unicode-normalization sensitivity, sharing `attnsync_kernel::fold_key`
/// for case-insensitive matching.
pub(crate) fn fold_for_fs(s: &str, beh: FsBehavior) -> Cow<'_, str> {
    match (beh.case_sensitive, beh.normalization_sensitive) {
        (true, true) => Cow::Borrowed(s),
        (true, false) => {
            if s.is_ascii() {
                Cow::Borrowed(s)
            } else {
                Cow::Owned(s.nfc().collect())
            }
        }
        (false, _) => Cow::Owned(attnsync_kernel::fold_key(s)),
    }
}

/// Matches a single-segment glob pattern where `*` matches zero or more
/// characters (`O(n * m)` worst-case, zero regex allocations).
fn glob_match(pattern: &str, text: &str) -> bool {
    let p: Vec<char> = pattern.chars().collect();
    let t: Vec<char> = text.chars().collect();
    let (mut pi, mut ti) = (0usize, 0usize);
    let mut star_pi: Option<usize> = None;
    let mut star_ti: usize = 0;

    while ti < t.len() {
        if pi < p.len() && p[pi] == '*' {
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
    while pi < p.len() && p[pi] == '*' {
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

        // Even if a caller passed a deletable rule matching `.attn`, it is never deletable junk.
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
        // `.tmp.foo` has only one leading dot, so it must NOT match `.*.tmp.*`.
        assert!(!rules.is_ignored_path("dir/.tmp.foo", LINUX));
        assert!(!rules.is_deletable_junk(".tmp.foo", LINUX));

        assert!(rules.is_ignored_path("build/out/file.o", LINUX));
        assert!(!rules.is_ignored_path("other/build/out/file.o", LINUX));
        assert!(!rules.is_deletable_junk("build", LINUX));
    }
}
