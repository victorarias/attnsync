use std::collections::{BTreeMap, BTreeSet};

use attnsync_kernel::{
    Action, CONFLICT_MARKER, Hash, Kind, MAX_SEGMENT_BYTES, MachineTag, NameError, PathError, Plan,
    RelPath, Segment, Tree, TreeError, Trust, compare, conflict_copy_path, conflict_original_path,
    fold_key, is_conflict_path,
};
use proptest::prelude::*;

// ---------------------------------------------------------------------------
// Helpers & deterministic PRNG for shuffling actions in tests
// ---------------------------------------------------------------------------

struct XorShift64(u64);

impl XorShift64 {
    fn new(seed: u64) -> Self {
        Self(if seed == 0 {
            0x9e37_79b9_7f4a_7c15
        } else {
            seed
        })
    }

    fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }

    fn shuffle<T>(&mut self, slice: &mut [T]) {
        for i in (1..slice.len()).rev() {
            let j = (self.next_u64() as usize) % (i + 1);
            slice.swap(i, j);
        }
    }
}

fn hash_from(tag: u8) -> Hash {
    let mut bytes = [0u8; 32];
    bytes[0] = tag;
    bytes[1] = tag.wrapping_mul(31).wrapping_add(7);
    bytes[2] = tag.wrapping_mul(73).wrapping_add(13);
    bytes[3] = tag.wrapping_mul(131).wrapping_add(29);
    for (i, b) in bytes.iter_mut().enumerate().skip(4) {
        *b = tag.wrapping_add(i as u8);
    }
    Hash(bytes)
}

fn p(s: &str) -> RelPath {
    RelPath::parse(s).expect("valid test path")
}

fn tag(s: &str) -> MachineTag {
    MachineTag::parse(s).expect("valid machine tag")
}

fn file(id: u8, exec: bool) -> Kind {
    Kind::File {
        hash: hash_from(id),
        exec,
    }
}

fn symlink(target: &str) -> Kind {
    Kind::Symlink {
        target: target.to_owned(),
    }
}

// ---------------------------------------------------------------------------
// Strict Action executor modeling the Home + 2 Outposts contract
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
struct Cluster {
    home: Tree,
    outposts: [Outpost; 2],
    conflict_copies: Vec<(usize, RelPath, RelPath)>,
}

#[derive(Clone, Debug)]
struct Outpost {
    tag: MachineTag,
    tree: Tree,
    agreed: Tree,
    trust: Trust,
}

impl Cluster {
    fn from_synced(initial: Tree, trust: Trust) -> Self {
        Self::from_synced_trusts(initial, trust, trust)
    }

    fn from_synced_trusts(initial: Tree, t0: Trust, t1: Trust) -> Self {
        Self {
            home: initial.clone(),
            outposts: [
                Outpost {
                    tag: tag("o1"),
                    tree: initial.clone(),
                    agreed: initial.clone(),
                    trust: t0,
                },
                Outpost {
                    tag: tag("o2"),
                    tree: initial.clone(),
                    agreed: initial,
                    trust: t1,
                },
            ],
            conflict_copies: Vec::new(),
        }
    }

    /// Runs at most `max_rounds` of shuffled (and optionally partial-prefix or
    /// concurrent same-snapshot) sync rounds. Returns `Some(errors)` if
    /// converged, `None` if work remains.
    fn step_rounds(
        &mut self,
        rng: &mut XorShift64,
        max_rounds: usize,
        allow_partial_batch: bool,
        allow_concurrent_snapshots: bool,
    ) -> Option<[Vec<NameError>; 2]> {
        for _round in 0..max_rounds {
            let order = if rng.next_u64() & 1 == 0 {
                [0, 1]
            } else {
                [1, 0]
            };
            let mut any_action = false;
            if allow_concurrent_snapshots && (rng.next_u64() & 1 == 0) {
                // Compute both outposts' plans against the SAME `home` snapshot
                // to exercise Home CAS refusal paths (`Offer` / `OfferRenameCase`).
                let mut plans = [
                    (0usize, self.compare_outpost(0).actions),
                    (1usize, self.compare_outpost(1).actions),
                ];
                if order[0] == 1 {
                    plans.swap(0, 1);
                }
                for (idx, mut actions) in plans {
                    if !actions.is_empty() {
                        any_action = true;
                        rng.shuffle(&mut actions);
                        let take = if allow_partial_batch && actions.len() > 1 {
                            1 + (rng.next_u64() as usize % actions.len())
                        } else {
                            actions.len()
                        };
                        for action in actions.into_iter().take(take) {
                            self.apply_action(idx, action);
                        }
                    }
                }
            } else {
                for idx in order {
                    let plan = self.compare_outpost(idx);
                    if !plan.actions.is_empty() {
                        any_action = true;
                        let mut actions = plan.actions;
                        rng.shuffle(&mut actions);
                        let take = if allow_partial_batch && actions.len() > 1 {
                            1 + (rng.next_u64() as usize % actions.len())
                        } else {
                            actions.len()
                        };
                        for action in actions.into_iter().take(take) {
                            self.apply_action(idx, action);
                        }
                    }
                }
            }
            if !any_action {
                // C410: a second run produces no action.
                let p0 = self.compare_outpost(0);
                let p1 = self.compare_outpost(1);
                assert!(
                    p0.actions.is_empty(),
                    "second compare for outpost 0 produced actions: {:?}",
                    p0.actions
                );
                assert!(
                    p1.actions.is_empty(),
                    "second compare for outpost 1 produced actions: {:?}",
                    p1.actions
                );
                return Some([p0.name_errors, p1.name_errors]);
            }
        }
        None
    }

    /// Runs `compare` for both outposts and applies shuffled batches until no
    /// actions remain on either outpost. Asserts every action precondition,
    /// convergence within a tight bound, and empty actions on a second run.
    fn converge(&mut self, shuffle_seed: u64) -> [Vec<NameError>; 2] {
        let mut rng = XorShift64::new(shuffle_seed);
        // Tripwire: generated trees have depth <= 3 and <= 15 paths, so clean
        // convergence completes in <= 12 rounds; 40 is >3x headroom.
        const MAX_ROUNDS: usize = 40;
        if let Some(errs) = self.step_rounds(&mut rng, MAX_ROUNDS, false, false) {
            return errs;
        }
        panic!(
            "cluster failed to converge in {MAX_ROUNDS} rounds!\nhome: {:?}\no0: {:?}\no1: {:?}",
            self.home.entries(),
            self.outposts[0].tree.entries(),
            self.outposts[1].tree.entries()
        );
    }

    fn compare_outpost(&self, idx: usize) -> Plan {
        let o = &self.outposts[idx];
        compare(&o.agreed, &o.tree, &self.home, o.trust, &o.tag)
    }

    fn apply_action(&mut self, idx: usize, action: Action) {
        let o = &mut self.outposts[idx];
        match action {
            Action::Fetch {
                path,
                kind,
                expected,
            } => {
                assert!(path.is_nfc(), "Fetch path must be NFC: {path}");
                assert_ne!(
                    expected,
                    Some(Kind::Folder),
                    "Fetch.expected must never be Folder ({path})"
                );
                assert_eq!(
                    o.tree.get(&path),
                    expected,
                    "Fetch expected mismatch at {path}"
                );
                o.tree
                    .set(&path, kind.clone())
                    .expect("Fetch must preserve outpost tree prefix-closure");
                o.agreed
                    .set(&path, kind)
                    .expect("Fetch must preserve agreed tree prefix-closure");
            }
            Action::RemoveLocal { path, expected } => {
                assert_eq!(
                    o.tree.get(&path),
                    Some(expected),
                    "RemoveLocal expected mismatch at {path}"
                );
                o.tree
                    .remove(&path)
                    .expect("RemoveLocal must only remove leaves or empty folders");
                o.agreed
                    .remove(&path)
                    .expect("RemoveLocal must not leave orphaned children in agreed");
            }
            Action::Offer { path, new, base } => {
                assert!(path.is_nfc(), "Offer path must be NFC: {path}");
                assert_ne!(new, base, "Offer must never have new == base at {path}");
                // Home accepts only if its current state matches `base`, parent
                // exists as a folder (for creates), no case/normalization-folded
                // sibling already exists on Home (for creates), and folder is
                // empty (for folder deletes). Otherwise Home refuses and `agreed`
                // is unchanged.
                if self.home.get(&path) == base {
                    match new {
                        Some(kind) => {
                            if base.is_none() && has_folded_sibling(&self.home, &path, None) {
                                return;
                            }
                            if self.home.set(&path, kind.clone()).is_ok() {
                                o.agreed
                                    .set(&path, kind)
                                    .expect("Offer accepted must preserve agreed prefix-closure");
                            }
                        }
                        None => {
                            if self.home.remove(&path).is_ok() {
                                o.agreed
                                    .remove(&path)
                                    .expect("Offer delete must not orphan children in agreed");
                            }
                        }
                    }
                }
            }
            Action::ConflictCopy { from, to, expected } => {
                assert_eq!(
                    o.tree.get(&from),
                    Some(expected),
                    "ConflictCopy expected mismatch at {from}"
                );
                assert!(
                    is_conflict_path(&to),
                    "ConflictCopy target not flagged: {to}"
                );
                assert!(to.is_nfc(), "ConflictCopy target must be NFC: {to}");
                assert!(
                    to.file_name().len() <= MAX_SEGMENT_BYTES,
                    "ConflictCopy target exceeds 255 bytes: {} ({})",
                    to,
                    to.file_name().len()
                );
                assert_eq!(
                    to.file_name().matches(CONFLICT_MARKER).count(),
                    1,
                    "ConflictCopy target must never nest marker: {to}"
                );
                assert_eq!(
                    from.parent(),
                    to.parent(),
                    "ConflictCopy must stay in same parent: {from} -> {to}"
                );
                // Ensure `to` is free across outpost, home, and agreed (case-folded).
                let to_key = fold_key(to.file_name());
                for (label, tree) in [
                    ("outpost", &o.tree),
                    ("home", &self.home),
                    ("agreed", &o.agreed),
                ] {
                    for (ep, _) in tree.entries() {
                        if ep.parent() == to.parent() {
                            assert_ne!(
                                fold_key(ep.file_name()),
                                to_key,
                                "ConflictCopy target {to} collides with {label} entry {ep}"
                            );
                        }
                    }
                }
                o.tree
                    .move_subtree(&from, &to)
                    .expect("ConflictCopy move_subtree on outpost must succeed");
                o.agreed.remove_subtree(&from);
                self.conflict_copies.push((idx, from, to));
                assert!(
                    self.conflict_copies.len() <= 64,
                    "runaway conflict copy loop (>64 copies in one test)"
                );
            }
            Action::RenameCase {
                from,
                to,
                expected,
                agreed_from,
            } => {
                assert_eq!(
                    o.tree.get(&from),
                    Some(expected),
                    "RenameCase expected mismatch at {from}"
                );
                assert_ne!(from, to, "RenameCase must change spelling");
                assert!(to.is_nfc(), "RenameCase target must be NFC: {to}");
                assert_eq!(from.parent(), to.parent(), "RenameCase must stay in parent");
                assert_eq!(
                    fold_key(from.file_name()),
                    fold_key(to.file_name()),
                    "RenameCase must preserve folded key: {from} -> {to}"
                );
                o.tree
                    .move_subtree(&from, &to)
                    .expect("RenameCase on outpost must succeed");
                if let Some(af) = agreed_from {
                    assert_ne!(
                        af, to,
                        "RenameCase.agreed_from must be None when agreed is already at to"
                    );
                    o.agreed
                        .move_subtree(&af, &to)
                        .expect("RenameCase on agreed must succeed");
                }
            }
            Action::OfferRenameCase { from, to, base } => {
                assert_ne!(from, to, "OfferRenameCase must change spelling");
                assert!(to.is_nfc(), "OfferRenameCase target must be NFC: {to}");
                assert_eq!(
                    from.parent(),
                    to.parent(),
                    "OfferRenameCase must stay in parent"
                );
                assert_eq!(
                    fold_key(from.file_name()),
                    fold_key(to.file_name()),
                    "OfferRenameCase must preserve folded key: {from} -> {to}"
                );
                if self.home.get(&from) == Some(base)
                    && !has_folded_sibling(&self.home, &to, Some(&from))
                {
                    self.home
                        .move_subtree(&from, &to)
                        .expect("OfferRenameCase on home must succeed");
                    o.agreed
                        .move_subtree(&from, &to)
                        .expect("OfferRenameCase on agreed must succeed");
                }
            }
            Action::RecordAgreed { path, kind } => {
                if kind.is_some() {
                    assert!(path.is_nfc(), "RecordAgreed(Some) path must be NFC: {path}");
                }
                match kind {
                    Some(k) => {
                        o.agreed
                            .set(&path, k)
                            .expect("RecordAgreed set must preserve agreed prefix-closure");
                    }
                    None => {
                        o.agreed
                            .remove(&path)
                            .expect("RecordAgreed remove must not orphan children");
                    }
                }
            }
        }
    }

    /// Real-engine race executor: checks every action precondition (`expected`,
    /// `base`, folded sibling uniqueness) and refuses stale actions instead of
    /// panicking, modeling local and Home edits landing between `compare` and
    /// `apply`.
    fn apply_checked(&mut self, idx: usize, action: Action) {
        let o = &mut self.outposts[idx];
        match action {
            Action::Fetch {
                path,
                kind,
                expected,
            } => {
                if o.tree.get(&path) != expected {
                    return;
                }
                if expected.is_none() && has_folded_sibling(&o.tree, &path, None) {
                    return;
                }
                if o.tree.set(&path, kind.clone()).is_ok() {
                    o.agreed
                        .set(&path, kind)
                        .expect("checked Fetch must preserve agreed prefix-closure");
                }
            }
            Action::RemoveLocal { path, expected } => {
                if o.tree.get(&path) != Some(expected) {
                    return;
                }
                if o.tree.remove(&path).is_ok() {
                    o.agreed
                        .remove(&path)
                        .expect("checked RemoveLocal must not orphan agreed children");
                }
            }
            Action::Offer { path, new, base } => {
                if self.home.get(&path) != base {
                    return;
                }
                match new {
                    Some(kind) => {
                        if base.is_none() && has_folded_sibling(&self.home, &path, None) {
                            return;
                        }
                        if self.home.set(&path, kind.clone()).is_ok() {
                            o.agreed
                                .set(&path, kind)
                                .expect("checked Offer must preserve agreed prefix-closure");
                        }
                    }
                    None => {
                        if self.home.remove(&path).is_ok() {
                            o.agreed
                                .remove(&path)
                                .expect("checked Offer delete must not orphan agreed children");
                        }
                    }
                }
            }
            Action::ConflictCopy { from, to, expected } => {
                if o.tree.get(&from) != Some(expected) || has_folded_sibling(&o.tree, &to, None) {
                    return;
                }
                if o.tree.move_subtree(&from, &to).is_ok() {
                    o.agreed.remove_subtree(&from);
                    self.conflict_copies.push((idx, from, to));
                    assert!(
                        self.conflict_copies.len() <= 64,
                        "runaway conflict copy loop (>64 copies in one test)"
                    );
                }
            }
            Action::RenameCase {
                from,
                to,
                expected,
                agreed_from,
            } => {
                if o.tree.get(&from) != Some(expected)
                    || has_folded_sibling(&o.tree, &to, Some(&from))
                {
                    return;
                }
                if o.tree.move_subtree(&from, &to).is_ok()
                    && let Some(af) = agreed_from
                {
                    o.agreed
                        .move_subtree(&af, &to)
                        .expect("checked RenameCase on agreed must succeed");
                }
            }
            Action::OfferRenameCase { from, to, base } => {
                if self.home.get(&from) != Some(base)
                    || has_folded_sibling(&self.home, &to, Some(&from))
                {
                    return;
                }
                if self.home.move_subtree(&from, &to).is_ok() {
                    o.agreed
                        .move_subtree(&from, &to)
                        .expect("checked OfferRenameCase on agreed must succeed");
                }
            }
            Action::RecordAgreed { path, kind } => match kind {
                Some(k) => {
                    o.agreed
                        .set(&path, k)
                        .expect("checked RecordAgreed set must preserve agreed prefix-closure");
                }
                None => {
                    o.agreed
                        .remove(&path)
                        .expect("checked RecordAgreed remove must not orphan agreed children");
                }
            },
        }
    }

    fn run_checked(
        &mut self,
        rng: &mut XorShift64,
        max_rounds: usize,
    ) -> Option<[Vec<NameError>; 2]> {
        for _ in 0..max_rounds {
            let mut plans = [
                (0usize, self.compare_outpost(0).actions),
                (1usize, self.compare_outpost(1).actions),
            ];
            if plans.iter().all(|(_, a)| a.is_empty()) {
                let p0 = self.compare_outpost(0);
                let p1 = self.compare_outpost(1);
                assert!(p0.actions.is_empty() && p1.actions.is_empty());
                return Some([p0.name_errors, p1.name_errors]);
            }
            if rng.next_u64() & 1 == 1 {
                plans.swap(0, 1);
            }
            for (idx, mut actions) in plans {
                if actions.is_empty() {
                    continue;
                }
                rng.shuffle(&mut actions);
                let take = 1 + (rng.next_u64() as usize % actions.len());
                for action in actions.into_iter().take(take) {
                    self.apply_checked(idx, action);
                }
            }
        }
        None
    }
}

fn has_folded_sibling(tree: &Tree, path: &RelPath, except: Option<&RelPath>) -> bool {
    let key = fold_key(path.file_name());
    let parent = path.parent();
    tree.entries().into_iter().any(|(ep, _)| {
        ep.parent() == parent && except != Some(&ep) && fold_key(ep.file_name()) == key
    })
}

// ---------------------------------------------------------------------------
// Generated edit operations for proptest
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
enum Edit {
    /// Create or replace a path with a file (creating parent folders if needed,
    /// replacing a folder by clearing it first).
    WriteFile { path: RelPath, id: u8, exec: bool },
    /// Create or replace a path with a symlink.
    WriteSymlink { path: RelPath, target: String },
    /// Create a folder (replacing a leaf at path if needed).
    MakeDir { path: RelPath },
    /// Delete a path (and its entire subtree if it is a folder).
    Delete { path: RelPath },
    /// Case-only rename of an existing entry using a 3-bit ASCII case mask
    /// (producing 3+ distinct spellings for multi-letter names, e.g. `a.md`,
    /// `A.md`, `a.Md`, `A.MD`).
    CaseRename { path: RelPath, mask: u8 },
}

fn find_folded_path(tree: &Tree, target: &RelPath) -> Option<RelPath> {
    if tree.contains(target) {
        return Some(target.clone());
    }
    let want: Vec<String> = target.segments().map(fold_key).collect();
    tree.entries().into_iter().map(|(ep, _)| ep).find(|ep| {
        ep.segments().count() == want.len()
            && ep
                .segments()
                .zip(want.iter())
                .all(|(s, w)| fold_key(s) == *w)
    })
}

fn apply_edit(tree: &mut Tree, edit: &Edit) {
    match edit {
        Edit::WriteFile { path, id, exec } => {
            ensure_parents_are_folders(tree, path);
            tree.remove_subtree(path);
            tree.insert(path, file(*id, *exec)).unwrap();
        }
        Edit::WriteSymlink { path, target } => {
            ensure_parents_are_folders(tree, path);
            tree.remove_subtree(path);
            tree.insert(path, symlink(target)).unwrap();
        }
        Edit::MakeDir { path } => {
            ensure_parents_are_folders(tree, path);
            if !matches!(tree.get(path), Some(Kind::Folder)) {
                tree.remove_subtree(path);
                tree.insert(path, Kind::Folder).unwrap();
            }
        }
        Edit::Delete { path } => {
            tree.remove_subtree(path);
        }
        Edit::CaseRename { path, mask } => {
            let Some(cur) = find_folded_path(tree, path) else {
                return;
            };
            let respelled = apply_case_mask(cur.file_name(), *mask);
            if respelled == cur.file_name() {
                return;
            }
            let seg = Segment::parse(&respelled).unwrap();
            let to = match cur.parent() {
                Some(par) => par.join_segment(&seg),
                None => RelPath::from_segment(&seg),
            };
            // Only rename if `to` doesn't already exist on this machine.
            if !tree.contains(&to) {
                let _ = tree.move_subtree(&cur, &to);
            }
        }
    }
}

fn apply_edit_no_self_clash(tree: &mut Tree, edit: &Edit) {
    match edit {
        Edit::WriteFile { path, .. } | Edit::WriteSymlink { path, .. } | Edit::MakeDir { path }
            if would_self_clash(tree, path) =>
        {
            return;
        }
        _ => {}
    }
    apply_edit(tree, edit);
}

fn would_self_clash(tree: &Tree, path: &RelPath) -> bool {
    let mut cur = Some(path.clone());
    while let Some(c) = cur {
        let key = fold_key(c.file_name());
        let parent = c.parent();
        for (ep, _) in tree.entries() {
            if ep.parent() == parent && ep != c && fold_key(ep.file_name()) == key {
                return true;
            }
        }
        cur = parent;
    }
    false
}

fn ensure_parents_are_folders(tree: &mut Tree, path: &RelPath) {
    let mut ancestors = Vec::new();
    let mut cur = path.parent();
    while let Some(par) = cur {
        ancestors.push(par.clone());
        cur = par.parent();
    }
    ancestors.reverse();
    for anc in ancestors {
        if !matches!(tree.get(&anc), Some(Kind::Folder)) {
            tree.remove_subtree(&anc);
            tree.insert(&anc, Kind::Folder).unwrap();
        }
    }
}

fn apply_case_mask(s: &str, mask: u8) -> String {
    let mut out = String::with_capacity(s.len());
    let mut idx = 0usize;
    for c in s.chars() {
        if c.is_ascii_alphabetic() {
            let upper = (mask >> (idx % 3)) & 1 == 1;
            out.push(if upper {
                c.to_ascii_uppercase()
            } else {
                c.to_ascii_lowercase()
            });
            idx += 1;
        } else {
            out.push(c);
        }
    }
    out
}

/// Strategy for clean NFC paths drawn from a small alphabet so collisions,
/// folder-vs-file, conflict-on-conflict, and 255-byte names occur frequently.
fn clean_path_strategy() -> impl Strategy<Value = RelPath> {
    let long_255 = format!("{}.md", "x".repeat(252)); // 255 bytes
    let long_utf8_255 = format!("{}.txt", "é".repeat(125)); // 250 + 4 = 254 bytes
    let pool: Vec<String> = vec![
        "a".into(),
        "b".into(),
        "a.md".into(),
        "a/x".into(),
        "a/y.md".into(),
        "a/sub".into(),
        "a/sub/z.txt".into(),
        "b/k".into(),
        "b/k/m".into(),
        ".hidden".into(),
        "a.sync-conflict-old-deadbeef.md".into(),
        long_255,
        long_utf8_255,
    ];
    prop::sample::select(pool).prop_map(|s| RelPath::parse(&s).unwrap())
}

fn edit_strategy(allow_case_rename: bool) -> impl Strategy<Value = Edit> {
    if allow_case_rename {
        prop_oneof![
            4 => (clean_path_strategy(), 1u8..=8, any::<bool>())
                .prop_map(|(path, id, exec)| Edit::WriteFile { path, id, exec }),
            2 => (clean_path_strategy(), prop::sample::select(vec!["t1", "t2", "../rel"]))
                .prop_map(|(path, t)| Edit::WriteSymlink { path, target: t.to_owned() }),
            2 => clean_path_strategy().prop_map(|path| Edit::MakeDir { path }),
            3 => clean_path_strategy().prop_map(|path| Edit::Delete { path }),
            2 => (clean_path_strategy(), 1u8..8)
                .prop_map(|(path, mask)| Edit::CaseRename { path, mask }),
        ]
        .boxed()
    } else {
        prop_oneof![
            4 => (clean_path_strategy(), 1u8..=8, any::<bool>())
                .prop_map(|(path, id, exec)| Edit::WriteFile { path, id, exec }),
            2 => (clean_path_strategy(), prop::sample::select(vec!["t1", "t2", "../rel"]))
                .prop_map(|(path, t)| Edit::WriteSymlink { path, target: t.to_owned() }),
            2 => clean_path_strategy().prop_map(|path| Edit::MakeDir { path }),
            3 => clean_path_strategy().prop_map(|path| Edit::Delete { path }),
        ]
        .boxed()
    }
}

/// Path pool for case-and-Unicode property tests: compact multi-letter names
/// so every segment has 4-8 distinct case spellings (hitting 3+ spellings
/// across agreed, Home, and outposts routinely even at gate's 64 cases), plus
/// a conflict-copy name and a 255-byte name.
fn case_path_strategy() -> impl Strategy<Value = RelPath> {
    let long_255 = format!("{}.md", "x".repeat(252));
    let pool: Vec<String> = vec![
        "readme.md".into(),
        "dir".into(),
        "dir/note.md".into(),
        "dir/sub".into(),
        "dir/sub/item.txt".into(),
        "a.sync-conflict-old-deadbeef.md".into(),
        long_255,
    ];
    prop::sample::select(pool).prop_map(|s| RelPath::parse(&s).unwrap())
}

fn case_edit_strategy() -> impl Strategy<Value = Edit> {
    prop_oneof![
        4 => (case_path_strategy(), 1u8..=8, any::<bool>())
            .prop_map(|(path, id, exec)| Edit::WriteFile { path, id, exec }),
        2 => (case_path_strategy(), prop::sample::select(vec!["t1", "t2"]))
            .prop_map(|(path, t)| Edit::WriteSymlink { path, target: t.to_owned() }),
        1 => case_path_strategy().prop_map(|path| Edit::MakeDir { path }),
        2 => case_path_strategy().prop_map(|path| Edit::Delete { path }),
        5 => (case_path_strategy(), 1u8..8)
            .prop_map(|(path, mask)| Edit::CaseRename { path, mask }),
    ]
}

fn case_tree_strategy() -> impl Strategy<Value = Tree> {
    prop::collection::vec(
        prop_oneof![
            4 => (case_path_strategy(), 1u8..=8, any::<bool>())
                .prop_map(|(path, id, exec)| Edit::WriteFile { path, id, exec }),
            2 => (case_path_strategy(), prop::sample::select(vec!["t1", "t2"]))
                .prop_map(|(path, t)| Edit::WriteSymlink { path, target: t.to_owned() }),
            1 => case_path_strategy().prop_map(|path| Edit::MakeDir { path }),
            2 => case_path_strategy().prop_map(|path| Edit::Delete { path }),
        ],
        1..=6,
    )
    .prop_map(|edits| {
        let mut t = Tree::new();
        for e in &edits {
            apply_edit(&mut t, e);
        }
        t
    })
}

/// Applies `edit` on `tree`, resolving each path segment against any existing
/// folded-equivalent entry on `tree` so `CaseRename` followed by `WriteFile`
/// edits the renamed entry in place (producing 3+ spellings with content edits
/// without accidental self-clashes).
fn apply_edit_folded(tree: &mut Tree, edit: &Edit) {
    fn resolve(tree: &Tree, target: &RelPath) -> RelPath {
        let mut cur: Option<RelPath> = None;
        for seg_str in target.segments() {
            let key = fold_key(seg_str);
            let existing = tree
                .entries()
                .into_iter()
                .map(|(ep, _)| ep)
                .find(|ep| ep.parent() == cur && fold_key(ep.file_name()) == key);
            cur = Some(match existing {
                Some(ep) => ep,
                None => {
                    let seg = Segment::parse(seg_str).unwrap();
                    match &cur {
                        Some(p) => p.join_segment(&seg),
                        None => RelPath::from_segment(&seg),
                    }
                }
            });
        }
        cur.unwrap()
    }
    match edit {
        Edit::WriteFile { path, id, exec } => {
            let path = resolve(tree, path);
            apply_edit(
                tree,
                &Edit::WriteFile {
                    path,
                    id: *id,
                    exec: *exec,
                },
            );
        }
        Edit::WriteSymlink { path, target } => {
            let path = resolve(tree, path);
            apply_edit(
                tree,
                &Edit::WriteSymlink {
                    path,
                    target: target.clone(),
                },
            );
        }
        Edit::MakeDir { path } => {
            let path = resolve(tree, path);
            apply_edit(tree, &Edit::MakeDir { path });
        }
        Edit::Delete { path } => {
            let path = resolve(tree, path);
            apply_edit(tree, &Edit::Delete { path });
        }
        Edit::CaseRename { .. } => apply_edit(tree, edit),
    }
}

fn tree_strategy() -> impl Strategy<Value = Tree> {
    prop::collection::vec(edit_strategy(false), 0..=8).prop_map(|edits| {
        let mut t = Tree::new();
        for e in &edits {
            apply_edit(&mut t, e);
        }
        t
    })
}

fn trust_strategy() -> impl Strategy<Value = Trust> {
    prop_oneof![Just(Trust::Agreed), Just(Trust::ContentOnly)]
}

/// Strips every `.sync-conflict-<tag>` occurrence from one segment (test oracle).
fn strip_conflict_tags_seg(seg: &str) -> String {
    let mut out = String::with_capacity(seg.len());
    let mut rest = seg;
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

/// Returns whether `cand_seg` is either equal to `orig_seg` (optionally modulo
/// case when `allow_case_fold` is set) or a conflict copy derived from `orig_seg`
/// (allowing stem/ext truncation when `orig_seg` was close to 255 bytes).
fn segment_matches_lineage(orig_seg: &str, cand_seg: &str, allow_case_fold: bool) -> bool {
    if cand_seg == orig_seg || (allow_case_fold && fold_key(cand_seg) == fold_key(orig_seg)) {
        return true;
    }
    if !cand_seg.contains(CONFLICT_MARKER) {
        return false;
    }
    let orig_clean = strip_conflict_tags_seg(orig_seg);
    let cand_clean = strip_conflict_tags_seg(cand_seg);
    if cand_clean == orig_clean
        || (allow_case_fold
            && (fold_key(&cand_clean) == fold_key(&orig_clean)
                || fold_key(&cand_clean) == fold_key(orig_seg)))
    {
        return true;
    }
    // Truncated 255-byte name: the conflict copy's stripped (stem, ext) must be
    // prefixes of the original's (stem, ext) AND the conflict copy must be near 255 bytes.
    if orig_clean.len() + CONFLICT_MARKER.len() + 10 > MAX_SEGMENT_BYTES {
        fn split(s: &str) -> (&str, &str) {
            match s.rfind('.') {
                Some(i) if i > 0 => (&s[..i], &s[i..]),
                _ => (s, ""),
            }
        }
        let (os, oe) = split(&orig_clean);
        let (cs, ce) = split(&cand_clean);
        return if allow_case_fold {
            fold_key(os).starts_with(&fold_key(cs)) && fold_key(oe).starts_with(&fold_key(ce))
        } else {
            os.starts_with(cs) && oe.starts_with(ce)
        };
    }
    false
}

/// Returns whether two leaf `Kind`s hold the same content: for regular files,
/// equal BLAKE3 hashes (when two sides hold identical bytes with different
/// `exec` bits, Home's `exec` bit wins with no conflict copy); for symlinks,
/// exact target match.
fn leaf_content_matches(actual: &Kind, expected: &Kind) -> bool {
    match (actual, expected) {
        (Kind::File { hash: a, .. }, Kind::File { hash: b, .. }) => a == b,
        (a, b) => a == b,
    }
}

/// Checks if leaf content `expected` appears in `tree` at `orig_path` or at a
/// conflict copy with strict segment-by-segment lineage from `orig_path`
/// (either a direct conflict-copy file in the same folder or inside a
/// conflict-copy ancestor folder).
fn leaf_present_at_or_in_conflict(
    tree: &Tree,
    orig_path: &RelPath,
    expected: &Kind,
    allow_case_fold: bool,
) -> bool {
    if tree
        .get(orig_path)
        .as_ref()
        .is_some_and(|k| leaf_content_matches(k, expected))
    {
        return true;
    }
    let orig_segs: Vec<&str> = orig_path.segments().collect();
    for (cand, kind) in tree.entries() {
        if !leaf_content_matches(&kind, expected) {
            continue;
        }
        let cand_segs: Vec<&str> = cand.segments().collect();
        if cand_segs.len() != orig_segs.len() {
            continue;
        }
        let all_match = orig_segs
            .iter()
            .zip(cand_segs.iter())
            .all(|(o, c)| segment_matches_lineage(o, c, allow_case_fold));
        if all_match && (allow_case_fold || cand_segs.iter().any(|s| s.contains(CONFLICT_MARKER))) {
            return true;
        }
    }
    false
}

/// Checks whether leaf content `expected` survives on at least one machine in
/// `cluster` (at a folded-equivalent or conflict-copy lineage path). Used when
/// a `NameError` keeps an entry local to one machine instead of syncing it.
fn leaf_survives_anywhere(
    cluster: &Cluster,
    orig_path: &RelPath,
    expected: &Kind,
    allow_case_fold: bool,
) -> bool {
    [
        &cluster.home,
        &cluster.outposts[0].tree,
        &cluster.outposts[1].tree,
    ]
    .into_iter()
    .any(|t| leaf_present_at_or_in_conflict(t, orig_path, expected, allow_case_fold))
}

fn leaf_in_tree_folded(tree: &Tree, path: &RelPath, expected: &Kind) -> bool {
    tree.entries().into_iter().any(|(ep, ek)| {
        ek == *expected
            && ep.segments().count() == path.segments().count()
            && ep
                .segments()
                .zip(path.segments())
                .all(|(a, b)| fold_key(a) == fold_key(b))
    })
}

/// Filters a tree to exclude paths blocked by a reported `NameError`:
/// - any path in `errors` or its descendants,
/// - any strict ancestor folder of an error path (which cannot be deleted or
///   replaced with a leaf while holding an unresolved error), and
/// - descendants of such an ancestor ONLY when `home` and `outpost` disagree on
///   that ancestor (e.g. Folder vs Leaf or Folder vs Absent), because the
///   ancestor transition itself is blocked. When both sides have Folder at the
///   ancestor, unaffected siblings inside that folder MUST still converge!
fn tree_without_errors(
    target: &Tree,
    home: &Tree,
    outpost: &Tree,
    errors: &[NameError],
) -> BTreeMap<RelPath, Kind> {
    let bad: BTreeSet<(Option<RelPath>, String)> = errors
        .iter()
        .flat_map(|e| e.paths.iter())
        .map(|p| (p.parent(), fold_key(p.file_name())))
        .collect();
    let mut blocked_ancestors: BTreeSet<RelPath> = BTreeSet::new();
    let mut all_ancestors: BTreeSet<RelPath> = BTreeSet::new();
    for b in errors.iter().flat_map(|e| e.paths.iter()) {
        let mut cur = b.parent();
        while let Some(par) = cur {
            if home.get(&par) != outpost.get(&par) {
                blocked_ancestors.insert(par.clone());
            }
            all_ancestors.insert(par.clone());
            cur = par.parent();
        }
    }
    target
        .entries()
        .into_iter()
        .filter(|(path, _)| !is_blocked(path, &bad, &all_ancestors, &blocked_ancestors))
        .collect()
}

fn is_blocked(
    path: &RelPath,
    bad: &BTreeSet<(Option<RelPath>, String)>,
    all_ancestors: &BTreeSet<RelPath>,
    blocked_ancestors: &BTreeSet<RelPath>,
) -> bool {
    let key = (path.parent(), fold_key(path.file_name()));
    if bad.contains(&key) || all_ancestors.contains(path) {
        return true;
    }
    let mut cur = path.parent();
    while let Some(par) = cur {
        let par_key = (par.parent(), fold_key(par.file_name()));
        if bad.contains(&par_key) || blocked_ancestors.contains(&par) {
            return true;
        }
        cur = par.parent();
    }
    false
}

// ---------------------------------------------------------------------------
// C410 Core Properties (proptest)
// ---------------------------------------------------------------------------

proptest! {
    #![proptest_config(ProptestConfig {
        max_shrink_time: 1_000,
        .. ProptestConfig::default()
    })]

    /// Core C410 property: arbitrary initial tree + independent edits on Home,
    /// Outpost 1, and Outpost 2 under both `Trust::Agreed` and `Trust::ContentOnly`,
    /// with shuffled action application.
    ///
    /// Asserts:
    /// 1. Finishes (reaches fixed point).
    /// 2. All three trees end equal (and both `agreed` trees match `home`).
    /// 3. Every leaf content that two sides changed (and under `ContentOnly`,
    ///    every leaf content on any side) survives at its path or in a conflict copy.
    /// 4. In every leaf-vs-leaf or leaf-vs-folder conflict where Home changed a
    ///    path, Home's version remains at the original path.
    /// 5. A second run produces no action.
    #[test]
    fn c410_three_machine_convergence_and_invariants(
        initial in tree_strategy(),
        t0 in trust_strategy(),
        t1 in trust_strategy(),
        home_edits in prop::collection::vec(edit_strategy(false), 0..=6),
        o1_edits in prop::collection::vec(edit_strategy(false), 0..=6),
        o2_edits in prop::collection::vec(edit_strategy(false), 0..=6),
        shuffle_seed in any::<u64>(),
    ) {
        let mut cluster = Cluster::from_synced_trusts(initial.clone(), t0, t1);
        for e in &home_edits {
            apply_edit(&mut cluster.home, e);
        }
        for e in &o1_edits {
            apply_edit(&mut cluster.outposts[0].tree, e);
        }
        for e in &o2_edits {
            apply_edit(&mut cluster.outposts[1].tree, e);
        }

        let home_before = cluster.home.clone();
        let o1_before = cluster.outposts[0].tree.clone();
        let o2_before = cluster.outposts[1].tree.clone();

        let mut rng = XorShift64::new(shuffle_seed);
        let errs = cluster
            .step_rounds(&mut rng, 80, false, true)
            .expect("cluster failed to converge");
        prop_assert!(errs[0].is_empty() && errs[1].is_empty(), "unexpected NameErrors: {errs:?}");

        // All three trees end equal, and both agreed lists match.
        prop_assert_eq!(&cluster.home, &cluster.outposts[0].tree);
        prop_assert_eq!(&cluster.home, &cluster.outposts[1].tree);
        prop_assert_eq!(&cluster.home, &cluster.outposts[0].agreed);
        prop_assert_eq!(&cluster.home, &cluster.outposts[1].agreed);

        // Check content preservation & Home-keeps-name on every path touched.
        let mut all_paths: BTreeSet<RelPath> = BTreeSet::new();
        for t in [&initial, &home_before, &o1_before, &o2_before] {
            for (path, _) in t.entries() {
                all_paths.insert(path);
            }
        }

        for path in &all_paths {
            let a = initial.get(path);
            let h = home_before.get(path);
            let o1 = o1_before.get(path);
            let o2 = o2_before.get(path);

            let h_changed = h != a || (t0 == Trust::ContentOnly && t1 == Trust::ContentOnly);
            let o1_changed = t0 == Trust::ContentOnly || o1 != a;
            let o2_changed = t1 == Trust::ContentOnly || o2 != a;

            // Every changed leaf (non-folder) must survive at its path or in a conflict copy.
            for (changed, val) in [(h_changed, &h), (o1_changed, &o1), (o2_changed, &o2)] {
                if changed
                    && let Some(k) = val
                    && !matches!(k, Kind::Folder)
                {
                    prop_assert!(
                        leaf_present_at_or_in_conflict(&cluster.home, path, k, false),
                        "lost changed leaf {k:?} at {path}\nhome_before={:?}\no1_before={:?}\no2_before={:?}\nfinal={:?}",
                        home_before.entries(),
                        o1_before.entries(),
                        o2_before.entries(),
                        cluster.home.entries(),
                    );
                }
            }

            // In every conflict where Home changed `path` to a leaf (or both
            // outposts run under ContentOnly), Home's content keeps the
            // original path. Its exact `exec` bit also stays unless an
            // `Agreed` outpost wrote the exact same new bytes while flipping
            // `exec` alone from `initial`'s agreed File bit.
            if h_changed
                && let Some(hk) = &h
                && !matches!(hk, Kind::Folder)
            {
                let actual = cluster.home.get(path);
                let single_side_outpost_exec_flip = matches!(
                    (&a, hk),
                    (
                        Some(Kind::File { exec: ae, .. }),
                        Kind::File { hash: hh, exec: he }
                    ) if ae == he
                        && ((t0 == Trust::Agreed
                            && matches!(&o1, Some(Kind::File { hash: oh, exec: oe }) if oh == hh && oe != he))
                            || (t1 == Trust::Agreed
                                && matches!(&o2, Some(Kind::File { hash: oh, exec: oe }) if oh == hh && oe != he)))
                );
                if single_side_outpost_exec_flip {
                    if let Kind::File { hash: hh, exec: he } = hk {
                        prop_assert_eq!(
                            actual,
                            Some(Kind::File {
                                hash: *hh,
                                exec: !he,
                            }),
                            "single-side outpost exec flip on same new bytes did not land at {}",
                            path
                        );
                    }
                } else {
                    prop_assert_eq!(
                        actual.as_ref(),
                        Some(hk),
                        "Home did not keep original path {} in conflict",
                        path
                    );
                }
            }
        }
    }

    /// C410 single-side property: edits and deletes on ONE machine alone
    /// (Home, Outpost 1, or Outpost 2) under `Trust::Agreed` are applied across
    /// all three machines with ZERO conflict copies, and all three end equal to
    /// the edited machine's tree (including case-only renames!).
    #[test]
    fn c410_single_side_change_has_no_conflict_copy(
        initial in tree_strategy(),
        actor in 0usize..=2,
        edits in prop::collection::vec(edit_strategy(true), 1..=8),
        shuffle_seed in any::<u64>(),
    ) {
        let mut cluster = Cluster::from_synced(initial, Trust::Agreed);
        let target = match actor {
            0 => &mut cluster.home,
            1 => &mut cluster.outposts[0].tree,
            _ => &mut cluster.outposts[1].tree,
        };
        for e in &edits {
            apply_edit_no_self_clash(target, e);
        }
        let expected = match actor {
            0 => cluster.home.clone(),
            1 => cluster.outposts[0].tree.clone(),
            _ => cluster.outposts[1].tree.clone(),
        };

        let errs = cluster.converge(shuffle_seed);
        prop_assert!(errs[0].is_empty() && errs[1].is_empty(), "unexpected NameErrors: {errs:?}");
        prop_assert!(
            cluster.conflict_copies.is_empty(),
            "single-side change produced conflict copies: {:?}",
            cluster.conflict_copies
        );
        prop_assert_eq!(&cluster.home, &expected);
        prop_assert_eq!(&cluster.outposts[0].tree, &expected);
        prop_assert_eq!(&cluster.outposts[1].tree, &expected);
        prop_assert_eq!(&cluster.outposts[0].agreed, &expected);
        prop_assert_eq!(&cluster.outposts[1].agreed, &expected);
    }

    /// C410 single-side property under `Trust::ContentOnly`: deleting paths on
    /// one side alone brings them back with zero conflict copies, and adding
    /// fresh paths (not present on the other sides) propagates them to all
    /// three machines with zero conflict copies.
    #[test]
    fn c410_content_only_single_side_delete_or_add_no_conflict_copy(
        initial in tree_strategy(),
        actor in 0usize..=2,
        delete_paths in prop::collection::vec(clean_path_strategy(), 1..=4),
        add_new_file in any::<bool>(),
        add_id in 1u8..=8,
        add_exec in any::<bool>(),
        shuffle_seed in any::<u64>(),
    ) {
        let mut cluster = Cluster::from_synced(initial.clone(), Trust::ContentOnly);
        let target = match actor {
            0 => &mut cluster.home,
            1 => &mut cluster.outposts[0].tree,
            _ => &mut cluster.outposts[1].tree,
        };
        for path in &delete_paths {
            target.remove_subtree(path);
        }
        let mut expected = initial;
        if add_new_file {
            let fresh = p("fresh-content-only-add.md");
            target.insert(&fresh, file(add_id, add_exec)).unwrap();
            expected.insert(&fresh, file(add_id, add_exec)).unwrap();
        }

        let errs = cluster.converge(shuffle_seed);
        prop_assert!(errs[0].is_empty() && errs[1].is_empty());
        prop_assert!(
            cluster.conflict_copies.is_empty(),
            "ContentOnly single-side delete/add produced conflict copies: {:?}",
            cluster.conflict_copies
        );
        prop_assert_eq!(&cluster.home, &expected);
        prop_assert_eq!(&cluster.outposts[0].tree, &expected);
        prop_assert_eq!(&cluster.outposts[1].tree, &expected);
        prop_assert_eq!(&cluster.outposts[0].agreed, &expected);
        prop_assert_eq!(&cluster.outposts[1].agreed, &expected);
    }

    /// C410 case-only & Unicode-form pairs: mixes normal edits, case-only
    /// renames, case collisions, and NFC/NFD pairs across Home and two Outposts
    /// under both `Trust::Agreed` and `Trust::ContentOnly`.
    #[test]
    fn c410_case_and_unicode_pairs_preserve_all_valid_siblings(
        initial in case_tree_strategy(),
        t0 in trust_strategy(),
        t1 in trust_strategy(),
        home_edits in prop::collection::vec(case_edit_strategy(), 0..=5),
        o1_edits in prop::collection::vec(case_edit_strategy(), 0..=5),
        o2_edits in prop::collection::vec(case_edit_strategy(), 0..=5),
        inject_unicode_nfd in any::<bool>(),
        inject_case_clash in any::<bool>(),
        shuffle_seed in any::<u64>(),
    ) {
        let mut cluster = Cluster::from_synced_trusts(initial.clone(), t0, t1);
        for e in &home_edits {
            apply_edit_folded(&mut cluster.home, e);
        }
        for e in &o1_edits {
            apply_edit_folded(&mut cluster.outposts[0].tree, e);
        }
        for e in &o2_edits {
            apply_edit_folded(&mut cluster.outposts[1].tree, e);
        }

        // Inject Unicode NFC/NFD pair and/or same-tree case clash beside normal files.
        if inject_unicode_nfd {
            cluster.home.insert(&p("caf\u{00e9}.txt"), file(91, false)).unwrap();
            cluster.outposts[0].tree.insert(&p("cafe\u{0301}.txt"), file(92, false)).unwrap();
        }
        if inject_case_clash {
            cluster.outposts[1].tree.insert(&p("Clash.md"), file(93, false)).unwrap();
            cluster.outposts[1].tree.insert(&p("clash.md"), file(94, false)).unwrap();
        }
        // Always include a clean sibling that MUST converge regardless of errors.
        cluster.home.insert(&p("sibling-ok.md"), file(99, true)).unwrap();

        let home_before = cluster.home.clone();
        let o1_before = cluster.outposts[0].tree.clone();
        let o2_before = cluster.outposts[1].tree.clone();
        let mut rng = XorShift64::new(shuffle_seed);
        let errs = cluster
            .step_rounds(&mut rng, 120, false, true)
            .expect("case/unicode cluster failed to converge");

        // Clean sibling always converges on all three machines.
        prop_assert_eq!(cluster.home.get(&p("sibling-ok.md")), Some(file(99, true)));
        prop_assert_eq!(cluster.outposts[0].tree.get(&p("sibling-ok.md")), Some(file(99, true)));
        prop_assert_eq!(cluster.outposts[1].tree.get(&p("sibling-ok.md")), Some(file(99, true)));

        if inject_unicode_nfd {
            prop_assert!(
                errs[0].iter().any(|e| e.paths.contains(&p("cafe\u{0301}.txt"))),
                "expected NameError for NFD pair on outpost 0: {:?}",
                errs[0]
            );
            // Outpost 1 has NO NFD collision and must receive Home's NFC `café.txt`!
            prop_assert_eq!(
                cluster.outposts[1].tree.get(&p("caf\u{00e9}.txt")),
                Some(file(91, false))
            );
        }
        if inject_case_clash {
            prop_assert!(
                errs[1].iter().any(|e| e.paths.contains(&p("Clash.md")) && e.paths.contains(&p("clash.md"))),
                "expected NameError for case clash on outpost 1: {:?}",
                errs[1]
            );
        }

        // Filter EACH outpost strictly by its own `errs[i]` (never merging the
        // other outpost's errors, which would mask divergence on unaffected outposts).
        for (outpost, err_list) in cluster.outposts.iter().zip(errs.iter()) {
            prop_assert_eq!(
                tree_without_errors(&cluster.home, &cluster.home, &outpost.tree, err_list),
                tree_without_errors(&outpost.tree, &cluster.home, &outpost.tree, err_list),
            );
            prop_assert_eq!(
                tree_without_errors(&cluster.home, &cluster.home, &outpost.tree, err_list),
                tree_without_errors(&outpost.agreed, &cluster.home, &outpost.tree, err_list),
            );
        }

        // Every genuinely changed leaf on ALL THREE machines (Home, Outpost 1,
        // and Outpost 2) must survive — either synced into Home (or a conflict
        // copy) or preserved locally on its machine when blocked by a NameError.
        for (path, hk) in home_before.entries() {
            if matches!(hk, Kind::Folder) {
                continue;
            }
            let changed = !leaf_in_tree_folded(&initial, &path, &hk)
                || (t0 == Trust::ContentOnly && t1 == Trust::ContentOnly);
            if changed {
                prop_assert!(
                    leaf_survives_anywhere(&cluster, &path, &hk, true),
                    "lost Home-changed leaf {hk:?} at {path}"
                );
            }
        }
        for (label, before, trust_i) in [
            ("outpost 0", &o1_before, t0),
            ("outpost 1", &o2_before, t1),
        ] {
            for (path, k) in before.entries() {
                if matches!(k, Kind::Folder) {
                    continue;
                }
                let changed = trust_i == Trust::ContentOnly
                    || !leaf_in_tree_folded(&initial, &path, &k);
                if changed {
                    prop_assert!(
                        leaf_survives_anywhere(&cluster, &path, &k, true),
                        "lost {label} changed leaf {k:?} at {path}\nhome_before={:?}\no1_before={:?}\no2_before={:?}\nhome={:?}\no1={:?}\no2={:?}",
                        home_before.entries(),
                        o1_before.entries(),
                        o2_before.entries(),
                        cluster.home.entries(),
                        cluster.outposts[0].tree.entries(),
                        cluster.outposts[1].tree.entries(),
                    );
                }
            }
        }

        // Unblocked Home-changed leaves must specifically survive on Home.
        let mut all_errs = errs[0].clone();
        all_errs.extend(errs[1].iter().cloned());
        let clean_home_before =
            tree_without_errors(&home_before, &home_before, &cluster.home, &all_errs);
        for (path, hk) in clean_home_before {
            if matches!(hk, Kind::Folder) {
                continue;
            }
            let changed = !leaf_in_tree_folded(&initial, &path, &hk)
                || (t0 == Trust::ContentOnly && t1 == Trust::ContentOnly);
            if changed {
                prop_assert!(
                    leaf_present_at_or_in_conflict(&cluster.home, &path, &hk, true),
                    "lost unblocked Home-changed leaf {:?} at {}",
                    hk,
                    path
                );
            }
        }
    }

    /// Property for `conflict_copy_path`: always <= 255 UTF-8 bytes, basename
    /// always NFC, never nests `.sync-conflict-`, exact tag format with no dots
    /// inside tag, avoids all taken case-folded names, never turns a non-dotfile
    /// into a dotfile even on huge extensions, and `conflict_original_path`
    /// recovers the clean original path whenever no truncation occurred.
    #[test]
    fn c410_conflict_copy_path_bounds_and_roundtrip(
        parent in prop::sample::select(vec!["", "dir", "a/b"]),
        stem in "[a-zA-Z0-9._\\-éΩ]{1,260}",
        ext_kind in 0u8..=6,
        machine in "[a-zA-Z0-9_-]{1,64}",
        short_hash in any::<[u8; 4]>(),
        existing_conflicts in 0usize..=5,
        nested_mode in 0u8..=3,
    ) {
        let long_ext = format!(".{}", "e".repeat(230));
        let ext: &str = match ext_kind {
            0 => "",
            1 => ".md",
            2 => ".tar.gz",
            3 => ".txt",
            4 => ".very-long-ext",
            5 => &long_ext,
            _ => ".cafe\u{0301}",
        };
        let mut raw_leaf = match nested_mode {
            0 => format!("{stem}{ext}"),
            1 => format!("{stem}.sync-conflict-old1-11223344.sync-conflict-old2-55667788{ext}"),
            2 => format!("{stem}.sync-conflict-old1-11223344.tar.sync-conflict-old2-55667788.gz"),
            _ => format!("{stem}e\u{0301}{ext}"),
        };
        while raw_leaf.len() > MAX_SEGMENT_BYTES {
            raw_leaf.pop();
        }
        prop_assume!(!raw_leaf.is_empty() && raw_leaf != "." && raw_leaf != "..");
        let full = if parent.is_empty() {
            raw_leaf.clone()
        } else {
            format!("{parent}/{raw_leaf}")
        };
        let from = RelPath::parse(&full).unwrap();
        let m = MachineTag::parse(&machine).unwrap();
        let mut raw_h = [0u8; 32];
        raw_h[..4].copy_from_slice(&short_hash);
        let hash8 = Hash(raw_h).short_hex();
        let expected_tag_prefix = format!("{machine}-{hash8}");

        let mut taken: BTreeSet<String> = BTreeSet::new();
        taken.insert(fold_key(from.file_name()));

        let mut prev = from.clone();
        for _ in 0..=existing_conflicts {
            let prev_clean = strip_conflict_tags_seg(prev.file_name());
            let prev_expected_orig = Segment::parse(&prev_clean)
                .ok()
                .filter(|s| s.is_nfc())
                .map(|s| match prev.parent() {
                    Some(par) => par.join_segment(&s),
                    None => RelPath::from_segment(&s),
                });

            let cand = conflict_copy_path(&prev, &m, short_hash, |c| {
                taken.contains(&fold_key(c.file_name()))
            });
            let leaf = cand.file_name();
            prop_assert_eq!(cand.parent(), from.parent());
            prop_assert!(Segment::parse(leaf).unwrap().is_nfc(), "basename not NFC: {cand}");
            prop_assert!(leaf.len() <= MAX_SEGMENT_BYTES, "too long: {}", leaf.len());
            prop_assert!(is_conflict_path(&cand), "not marked conflict: {cand}");
            prop_assert_eq!(
                leaf.matches(CONFLICT_MARKER).count(),
                1,
                "nested conflict marker: {}",
                cand
            );
            prop_assert!(!taken.contains(&fold_key(leaf)), "picked taken name: {cand}");

            // Non-tautological exact tag check: between `.sync-conflict-` and
            // the next `.` (or end) MUST be `<machine>-<hash8>` or `<machine>-<hash8>-<N>`.
            let (_, after) = leaf.split_once(CONFLICT_MARKER).unwrap();
            let tag_body = match after.find('.') {
                Some(dot) => &after[..dot],
                None => after,
            };
            prop_assert!(
                tag_body == expected_tag_prefix
                    || tag_body
                        .strip_prefix(&format!("{expected_tag_prefix}-"))
                        .is_some_and(|n| n.parse::<u64>().is_ok_and(|v| v >= 2)),
                "unexpected conflict tag body {:?} in {}",
                tag_body,
                cand
            );

            // Roundtrip check when no 255-byte truncation occurred on this step.
            let tag_len = CONFLICT_MARKER.len() + tag_body.len();
            if let Some(ref exp_orig) = prev_expected_orig
                && exp_orig.file_name().len() + tag_len <= MAX_SEGMENT_BYTES
            {
                let got_orig = conflict_original_path(&cand);
                prop_assert_eq!(
                    got_orig.as_ref(),
                    Some(exp_orig),
                    "conflict_original_path roundtrip mismatch for {}",
                    cand
                );
            }

            // Never turn a non-dotfile stem into a hidden dotfile.
            if !prev_clean.is_empty() && !prev_clean.starts_with('.') {
                prop_assert!(
                    !leaf.starts_with('.'),
                    "non-dotfile {} turned into dotfile {}",
                    prev,
                    cand
                );
            }

            taken.insert(fold_key(leaf));
            prev = cand;
        }
    }

    /// An engine whose agreed list is not trusted empties it and then compares
    /// with `Trust::Agreed`, so what is agreed from then on counts at once.
    #[test]
    fn an_empty_agreed_list_compares_as_content_only(
        home in prop_oneof![tree_strategy(), case_tree_strategy()],
        outpost in prop_oneof![tree_strategy(), case_tree_strategy()],
    ) {
        let compare = |trust| compare(&Tree::new(), &outpost, &home, trust, &tag("o1"));
        prop_assert_eq!(compare(Trust::Agreed), compare(Trust::ContentOnly));
    }

    /// C410 `Trust::ContentOnly` with arbitrary stale/divergent `agreed` trees
    /// (models rollback / split / changeover fallback where `agreed` holds
    /// outdated files, folders, and conflict copies).
    #[test]
    fn c410_content_only_with_arbitrary_stale_agreed_trees(
        home in tree_strategy(),
        o1 in tree_strategy(),
        o2 in tree_strategy(),
        stale_a1 in tree_strategy(),
        stale_a2 in tree_strategy(),
        shuffle_seed in any::<u64>(),
    ) {
        let home_before = home.clone();
        let o1_before = o1.clone();
        let o2_before = o2.clone();

        let mut cluster = Cluster {
            home,
            outposts: [
                Outpost {
                    tag: tag("o1"),
                    tree: o1,
                    agreed: stale_a1,
                    trust: Trust::ContentOnly,
                },
                Outpost {
                    tag: tag("o2"),
                    tree: o2,
                    agreed: stale_a2,
                    trust: Trust::ContentOnly,
                },
            ],
            conflict_copies: Vec::new(),
        };

        let errs = cluster.converge(shuffle_seed);
        prop_assert!(errs[0].is_empty() && errs[1].is_empty());
        prop_assert_eq!(&cluster.home, &cluster.outposts[0].tree);
        prop_assert_eq!(&cluster.home, &cluster.outposts[1].tree);
        prop_assert_eq!(&cluster.home, &cluster.outposts[0].agreed);
        prop_assert_eq!(&cluster.home, &cluster.outposts[1].agreed);

        // Under ContentOnly, every leaf that existed on any of the three
        // machines must survive at its path or in a conflict copy, and Home's
        // leaves always keep their original paths!
        for (path, hk) in home_before.entries() {
            if !matches!(hk, Kind::Folder) {
                prop_assert_eq!(cluster.home.get(&path), Some(hk));
            }
        }
        for t in [&o1_before, &o2_before] {
            for (path, k) in t.entries() {
                if !matches!(k, Kind::Folder) {
                    prop_assert!(
                        leaf_present_at_or_in_conflict(&cluster.home, &path, &k, false),
                        "ContentOnly lost leaf {:?} at {}",
                        k,
                        path
                    );
                }
            }
        }
    }

    /// C410 multi-wave edit histories with partial-batch sync AND concurrent
    /// same-snapshot compare interleaved between waves (exercises crashes/
    /// disconnects mid-sync, Home CAS refusals, mixed trust, and mid-flight new edits).
    #[test]
    fn c410_multi_wave_edit_histories_with_partial_sync(
        initial in tree_strategy(),
        t0 in trust_strategy(),
        t1 in trust_strategy(),
        w1_h in prop::collection::vec(edit_strategy(false), 0..=4),
        w1_o1 in prop::collection::vec(edit_strategy(false), 0..=4),
        w1_o2 in prop::collection::vec(edit_strategy(false), 0..=4),
        mid_rounds in 1usize..=4,
        w2_h in prop::collection::vec(edit_strategy(false), 0..=4),
        w2_o1 in prop::collection::vec(edit_strategy(false), 0..=4),
        w2_o2 in prop::collection::vec(edit_strategy(false), 0..=4),
        shuffle_seed in any::<u64>(),
    ) {
        let mut cluster = Cluster::from_synced_trusts(initial, t0, t1);
        for e in &w1_h {
            apply_edit(&mut cluster.home, e);
        }
        for e in &w1_o1 {
            apply_edit(&mut cluster.outposts[0].tree, e);
        }
        for e in &w1_o2 {
            apply_edit(&mut cluster.outposts[1].tree, e);
        }

        let mut rng = XorShift64::new(shuffle_seed);
        let _ = cluster.step_rounds(&mut rng, mid_rounds, true, true);

        // Snapshot each machine right before wave 2 edits, then apply wave 2.
        let o1_agreed_w2 = cluster.outposts[0].agreed.clone();
        let o2_agreed_w2 = cluster.outposts[1].agreed.clone();
        for e in &w2_h {
            apply_edit(&mut cluster.home, e);
        }
        for e in &w2_o1 {
            apply_edit(&mut cluster.outposts[0].tree, e);
        }
        for e in &w2_o2 {
            apply_edit(&mut cluster.outposts[1].tree, e);
        }
        let home_w2 = cluster.home.clone();
        let o1_w2 = cluster.outposts[0].tree.clone();
        let o2_w2 = cluster.outposts[1].tree.clone();

        // Converge with partial batches AND concurrent snapshots enabled.
        // Tripwire: 256 partial-batch rounds covers even 1-action-per-round
        // convergence across 2 outposts and 13 pool paths (~50 actions max).
        let errs = cluster
            .step_rounds(&mut rng, 256, true, true)
            .expect("multi-wave cluster failed to converge");
        prop_assert!(errs[0].is_empty() && errs[1].is_empty());
        prop_assert_eq!(&cluster.home, &cluster.outposts[0].tree);
        prop_assert_eq!(&cluster.home, &cluster.outposts[1].tree);
        prop_assert_eq!(&cluster.home, &cluster.outposts[0].agreed);
        prop_assert_eq!(&cluster.home, &cluster.outposts[1].agreed);

        // Data preservation after wave 2:
        // Note on ABA (design rule 3, matching Unison and Mutagen):
        // Three-way comparison stores only content hashes, not version vectors.
        // If an outpost running under `Trust::Agreed` has `agreed[p] == A` and
        // deleted `p` offline, while Home moved `A -> B -> A` in wave 1+2, that
        // outpost legitimately sees `home[p] == agreed[p] == A` and applies its
        // delete. Therefore under `Trust::Agreed` we require preservation for
        // leaves that differ from any `Trust::Agreed` outpost's `agreed_w2`.
        for (tree_w2, trust_i) in [(&o1_w2, t0), (&o2_w2, t1)] {
            for (path, k) in tree_w2.entries() {
                if matches!(k, Kind::Folder) {
                    continue;
                }
                let matches_o1_agreed = o1_agreed_w2
                    .get(&path)
                    .as_ref()
                    .is_some_and(|ak| leaf_content_matches(ak, &k));
                let matches_o2_agreed = o2_agreed_w2
                    .get(&path)
                    .as_ref()
                    .is_some_and(|ak| leaf_content_matches(ak, &k));
                let must_survive = trust_i == Trust::ContentOnly
                    || ((t0 == Trust::ContentOnly || !matches_o1_agreed)
                        && (t1 == Trust::ContentOnly || !matches_o2_agreed));
                if must_survive {
                    prop_assert!(
                        leaf_present_at_or_in_conflict(&cluster.home, &path, &k, false),
                        "multi-wave lost outpost leaf {:?} at {}",
                        k,
                        path
                    );
                }
            }
        }
        for (path, hk) in home_w2.entries() {
            if matches!(hk, Kind::Folder) {
                continue;
            }
            let protected_from_o1 =
                t0 == Trust::ContentOnly || o1_agreed_w2.get(&path).as_ref() != Some(&hk);
            let protected_from_o2 =
                t1 == Trust::ContentOnly || o2_agreed_w2.get(&path).as_ref() != Some(&hk);
            if protected_from_o1 && protected_from_o2 {
                let actual = cluster.home.get(&path);
                prop_assert!(
                    actual
                        .as_ref()
                        .is_some_and(|ak| leaf_content_matches(ak, &hk)),
                    "multi-wave lost Home leaf content at {} (got {:?}, expected {:?})",
                    path,
                    actual,
                    hk
                );
            }
        }
    }

    /// C410 local + Home races between `compare` and `apply`: runs partial
    /// sync, computes a plan on Outpost 0, injects fresh edits on BOTH Home
    /// and Outpost 0 before applying the stale shuffled plan through the
    /// precondition-checking executor (`apply_checked`), then converges.
    /// Verifies that every stale `ConflictCopy`/`RenameCase` whose `expected`
    /// precondition was invalidated by a local race is refused rather than
    /// moving the raced entry, and that every injected write survives.
    #[test]
    fn c410_local_and_home_races_between_compare_and_apply(
        initial in tree_strategy(),
        t0 in trust_strategy(),
        t1 in trust_strategy(),
        pre_rounds in 0usize..=3,
        he in prop::collection::vec(edit_strategy(true), 0..=4),
        e0 in prop::collection::vec(edit_strategy(true), 0..=4),
        e1 in prop::collection::vec(edit_strategy(false), 0..=3),
        race_h in prop::collection::vec(edit_strategy(true), 0..=2),
        race_0 in prop::collection::vec(edit_strategy(true), 0..=3),
        shuffle_seed in any::<u64>(),
    ) {
        let mut cluster = Cluster::from_synced_trusts(initial, t0, t1);
        for e in &he {
            apply_edit_no_self_clash(&mut cluster.home, e);
        }
        for e in &e0 {
            apply_edit_no_self_clash(&mut cluster.outposts[0].tree, e);
        }
        for e in &e1 {
            apply_edit_no_self_clash(&mut cluster.outposts[1].tree, e);
        }

        let mut rng = XorShift64::new(shuffle_seed);
        let _ = cluster.run_checked(&mut rng, pre_rounds);

        // Compute Outpost 0's plan, then race local + Home writes before apply.
        let mut stale_actions = cluster.compare_outpost(0).actions;
        rng.shuffle(&mut stale_actions);

        let bump = |e: &Edit| match e {
            Edit::WriteFile { path, id, exec } => Edit::WriteFile {
                path: path.clone(),
                id: id + 100,
                exec: *exec,
            },
            other => other.clone(),
        };
        for e in &race_h {
            apply_edit_no_self_clash(&mut cluster.home, &bump(e));
        }
        for e in &race_0 {
            apply_edit_no_self_clash(&mut cluster.outposts[0].tree, &bump(e));
        }

        // Snapshot any stale ConflictCopy / RenameCase whose `expected` no
        // longer matches Outpost 0's disk after the local race. Because all
        // actions in one plan act on disjoint subtrees, none of these raced
        // entries may be moved by applying `stale_actions`.
        let mut invalidated_moves: Vec<(RelPath, RelPath, Option<Kind>, bool)> = Vec::new();
        for act in &stale_actions {
            match act {
                Action::ConflictCopy { from, to, expected }
                    if cluster.outposts[0].tree.get(from).as_ref() != Some(expected) =>
                {
                    invalidated_moves.push((
                        from.clone(),
                        to.clone(),
                        cluster.outposts[0].tree.get(from),
                        true,
                    ));
                }
                Action::RenameCase {
                    from, to, expected, ..
                } if cluster.outposts[0].tree.get(from).as_ref() != Some(expected) => {
                    invalidated_moves.push((
                        from.clone(),
                        to.clone(),
                        cluster.outposts[0].tree.get(from),
                        false,
                    ));
                }
                _ => {}
            }
        }
        let copies_before_stale = cluster.conflict_copies.len();

        // Track every injected write (unique ids > 100, never in any `agreed`).
        let injected: Vec<(RelPath, Kind)> = cluster
            .home
            .entries()
            .into_iter()
            .chain(cluster.outposts[0].tree.entries())
            .filter(|(_, k)| matches!(k, Kind::File { hash, .. } if hash.0[0] > 100))
            .collect();

        for action in stale_actions {
            cluster.apply_checked(0, action);
        }

        for (from, to, post_race_kind, is_copy) in &invalidated_moves {
            prop_assert_eq!(
                cluster.outposts[0].tree.get(from),
                post_race_kind.clone(),
                "stale move at {} must be refused when expected precondition changed",
                from
            );
            if *is_copy {
                prop_assert!(
                    !cluster.conflict_copies[copies_before_stale..]
                        .iter()
                        .any(|(i, f, t)| *i == 0 && f == from && t == to),
                    "stale ConflictCopy {} -> {} ran despite mismatched expected",
                    from,
                    to
                );
            }
        }

        let errs = cluster
            .run_checked(&mut rng, 400)
            .expect("race cluster failed to converge");

        for (path, kind) in &injected {
            prop_assert!(
                leaf_survives_anywhere(&cluster, path, kind, true),
                "lost raced write {kind:?} at {path}\nhome={:?}\no0={:?}\no1={:?}",
                cluster.home.entries(),
                cluster.outposts[0].tree.entries(),
                cluster.outposts[1].tree.entries(),
            );
        }
        // Both agreed trees remain valid prefix-closed trees.
        prop_assert!(Tree::from_entries(cluster.outposts[0].agreed.entries()).is_ok());
        prop_assert!(Tree::from_entries(cluster.outposts[1].agreed.entries()).is_ok());
        if errs[0].is_empty() && errs[1].is_empty() {
            prop_assert_eq!(&cluster.home, &cluster.outposts[0].tree);
            prop_assert_eq!(&cluster.home, &cluster.outposts[1].tree);
        }
    }

    /// C410 per-path single-side change inside mixed multi-machine edits:
    /// under `Trust::Agreed`, even when all three machines edit different parts
    /// of the tree, any initial leaf changed on exactly one machine (not turned
    /// into a folder) must be applied at its path with zero conflict copies
    /// created from that path.
    #[test]
    fn c410_single_path_change_in_mixed_edits(
        initial in tree_strategy(),
        he in prop::collection::vec(edit_strategy(false), 0..=4),
        e0 in prop::collection::vec(edit_strategy(false), 0..=4),
        e1 in prop::collection::vec(edit_strategy(false), 0..=4),
        shuffle_seed in any::<u64>(),
    ) {
        let mut cluster = Cluster::from_synced(initial.clone(), Trust::Agreed);
        for e in &he {
            apply_edit(&mut cluster.home, e);
        }
        for e in &e0 {
            apply_edit(&mut cluster.outposts[0].tree, e);
        }
        for e in &e1 {
            apply_edit(&mut cluster.outposts[1].tree, e);
        }
        let before = [
            cluster.home.clone(),
            cluster.outposts[0].tree.clone(),
            cluster.outposts[1].tree.clone(),
        ];

        let mut rng = XorShift64::new(shuffle_seed);
        let errs = cluster
            .step_rounds(&mut rng, 256, true, true)
            .expect("mixed-edits cluster failed to converge");
        prop_assert!(errs[0].is_empty() && errs[1].is_empty());
        prop_assert_eq!(&cluster.home, &cluster.outposts[0].tree);
        prop_assert_eq!(&cluster.home, &cluster.outposts[1].tree);

        for (q, k) in initial.entries() {
            if matches!(k, Kind::Folder) {
                continue;
            }
            let vals: Vec<Option<Kind>> = before.iter().map(|t| t.get(&q)).collect();
            let changed: Vec<&Option<Kind>> =
                vals.iter().filter(|x| x.as_ref() != Some(&k)).collect();
            if changed.len() == 1 && !matches!(changed[0], Some(Kind::Folder)) {
                prop_assert_eq!(
                    &cluster.home.get(&q),
                    changed[0],
                    "single-side change not applied at {}",
                    q
                );
                prop_assert!(
                    !cluster.conflict_copies.iter().any(|(_, from, _)| from == &q),
                    "single-side change produced conflict copy for {}",
                    q
                );
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Targeted regression & edge-case tests (each guards a named design promise)
// ---------------------------------------------------------------------------

#[test]
fn folder_deleted_on_home_with_edit_inside_on_outpost_keeps_only_edit() {
    let mut initial = Tree::new();
    initial
        .insert(&p("d/unchanged.txt"), file(1, false))
        .unwrap();
    initial.insert(&p("d/edited.txt"), file(2, false)).unwrap();
    initial
        .insert(&p("d/sub/also_unchanged.txt"), file(3, false))
        .unwrap();

    let mut cluster = Cluster::from_synced(initial, Trust::Agreed);
    // Home deletes the entire folder `d`.
    cluster.home.remove_subtree(&p("d"));
    // Outpost 1 edits `d/edited.txt` and creates `d/new.txt`.
    cluster.outposts[0]
        .tree
        .insert(&p("d/edited.txt"), file(20, true))
        .unwrap();
    cluster.outposts[0]
        .tree
        .insert(&p("d/new.txt"), file(21, false))
        .unwrap();

    let errs = cluster.converge(42);
    assert!(errs[0].is_empty() && errs[1].is_empty());
    assert!(cluster.conflict_copies.is_empty());

    let mut expected = Tree::new();
    expected.insert(&p("d/edited.txt"), file(20, true)).unwrap();
    expected.insert(&p("d/new.txt"), file(21, false)).unwrap();
    assert_eq!(cluster.home, expected);
    assert_eq!(cluster.outposts[0].tree, expected);
    assert_eq!(cluster.outposts[1].tree, expected);
}

#[test]
fn folder_deleted_on_outpost_with_edit_inside_on_home_keeps_only_edit() {
    let mut initial = Tree::new();
    initial
        .insert(&p("d/unchanged.txt"), file(1, false))
        .unwrap();
    initial.insert(&p("d/edited.txt"), file(2, false)).unwrap();

    let mut cluster = Cluster::from_synced(initial, Trust::Agreed);
    // Outpost 1 deletes `d`.
    cluster.outposts[0].tree.remove_subtree(&p("d"));
    // Home edits `d/edited.txt`.
    cluster
        .home
        .insert(&p("d/edited.txt"), file(22, false))
        .unwrap();

    let errs = cluster.converge(99);
    assert!(errs[0].is_empty() && errs[1].is_empty());
    assert!(cluster.conflict_copies.is_empty());

    let mut expected = Tree::new();
    expected
        .insert(&p("d/edited.txt"), file(22, false))
        .unwrap();
    assert_eq!(cluster.home, expected);
    assert_eq!(cluster.outposts[0].tree, expected);
    assert_eq!(cluster.outposts[1].tree, expected);
}

#[test]
fn folder_on_outpost_against_file_on_home_moves_only_edits_to_one_conflict_folder() {
    let mut initial = Tree::new();
    initial
        .insert(&p("notes/unchanged.md"), file(1, false))
        .unwrap();
    initial
        .insert(&p("notes/sub/old.md"), file(2, false))
        .unwrap();
    initial
        .insert(&p("notes/edited.md"), file(3, false))
        .unwrap();

    let mut cluster = Cluster::from_synced(initial, Trust::Agreed);
    // Home replaces folder `notes` with a file `notes`.
    cluster.home.remove_subtree(&p("notes"));
    cluster.home.insert(&p("notes"), file(99, false)).unwrap();
    // Outpost 1 edits `notes/edited.md` and adds `notes/added.md`.
    cluster.outposts[0]
        .tree
        .insert(&p("notes/edited.md"), file(30, true))
        .unwrap();
    cluster.outposts[0]
        .tree
        .insert(&p("notes/added.md"), file(31, false))
        .unwrap();

    let errs = cluster.converge(7);
    assert!(errs[0].is_empty() && errs[1].is_empty());
    assert_eq!(cluster.conflict_copies.len(), 1);

    // Home's file keeps `notes`.
    assert_eq!(cluster.home.get(&p("notes")), Some(file(99, false)));
    assert_eq!(cluster.home, cluster.outposts[0].tree);
    assert_eq!(cluster.home, cluster.outposts[1].tree);

    // Exactly one conflict-copy folder holds ONLY the edited/added files.
    let (_, _, conflict_dir) = &cluster.conflict_copies[0];
    assert!(is_conflict_path(conflict_dir));
    assert_eq!(conflict_original_path(conflict_dir), Some(p("notes")));
    assert_eq!(
        cluster
            .home
            .get(&conflict_dir.join_segment(&Segment::parse("edited.md").unwrap())),
        Some(file(30, true))
    );
    assert_eq!(
        cluster
            .home
            .get(&conflict_dir.join_segment(&Segment::parse("added.md").unwrap())),
        Some(file(31, false))
    );
    assert_eq!(
        cluster
            .home
            .get(&conflict_dir.join_segment(&Segment::parse("unchanged.md").unwrap())),
        None
    );
    assert_eq!(
        cluster
            .home
            .get(&conflict_dir.join_segment(&Segment::parse("sub").unwrap())),
        None
    );
}

#[test]
fn file_on_outpost_against_folder_on_home_prunes_unchanged_and_keeps_home_folder() {
    let mut initial = Tree::new();
    initial
        .insert(&p("notes/unchanged.md"), file(1, false))
        .unwrap();
    initial
        .insert(&p("notes/edited.md"), file(2, false))
        .unwrap();

    let mut cluster = Cluster::from_synced(initial, Trust::Agreed);
    // Outpost 1 replaces folder `notes` with a file `notes`.
    cluster.outposts[0].tree.remove_subtree(&p("notes"));
    cluster.outposts[0]
        .tree
        .insert(&p("notes"), file(50, false))
        .unwrap();
    // Home edits `notes/edited.md`.
    cluster
        .home
        .insert(&p("notes/edited.md"), file(20, false))
        .unwrap();

    let errs = cluster.converge(13);
    assert!(errs[0].is_empty() && errs[1].is_empty());
    assert_eq!(cluster.conflict_copies.len(), 1);
    assert_eq!(cluster.home, cluster.outposts[0].tree);
    assert_eq!(cluster.home, cluster.outposts[1].tree);

    // Home keeps folder `notes` with its edit; unchanged file is deleted.
    assert_eq!(cluster.home.get(&p("notes")), Some(Kind::Folder));
    assert_eq!(
        cluster.home.get(&p("notes/edited.md")),
        Some(file(20, false))
    );
    assert_eq!(cluster.home.get(&p("notes/unchanged.md")), None);
    // Outpost's file is in a conflict copy beside `notes`.
    let (_, _, copy) = &cluster.conflict_copies[0];
    assert_eq!(conflict_original_path(copy), Some(p("notes")));
    assert_eq!(cluster.home.get(copy), Some(file(50, false)));
}

#[test]
fn mid_conflict_home_revert_does_not_delete_file() {
    // Regression for Neon Finding #1: after Pass 1 moves Outpost's file to a
    // conflict copy, Home reverts back to the old agreed content before Pass 2.
    let mut agreed = Tree::new();
    agreed.insert(&p("a.md"), file(1, false)).unwrap();
    let mut outpost = Tree::new();
    outpost.insert(&p("a.md"), file(2, false)).unwrap();
    let mut home = Tree::new();
    home.insert(&p("a.md"), file(3, false)).unwrap();

    let mut cluster = Cluster {
        home,
        outposts: [
            Outpost {
                tag: tag("o1"),
                tree: outpost,
                agreed,
                trust: Trust::Agreed,
            },
            Outpost {
                tag: tag("o2"),
                tree: Tree::new(),
                agreed: Tree::new(),
                trust: Trust::Agreed,
            },
        ],
        conflict_copies: Vec::new(),
    };

    // Pass 1 on outpost 0 emits ConflictCopy.
    let plan1 = cluster.compare_outpost(0);
    assert_eq!(plan1.actions.len(), 1);
    assert!(matches!(plan1.actions[0], Action::ConflictCopy { .. }));
    cluster.apply_action(0, plan1.actions[0].clone());

    // Home reverts `a.md` back to original `file(1, false)` before Pass 2!
    cluster.home.insert(&p("a.md"), file(1, false)).unwrap();

    let errs = cluster.converge(5);
    assert!(errs[0].is_empty() && errs[1].is_empty());
    // Home's reverted `a.md` MUST survive at `a.md` (not be deleted!).
    assert_eq!(cluster.home.get(&p("a.md")), Some(file(1, false)));
    assert_eq!(
        cluster.outposts[0].tree.get(&p("a.md")),
        Some(file(1, false))
    );
}

#[test]
fn conflict_copy_avoids_stale_agreed_entry() {
    // Regression for Neon Finding #2: a conflict copy path that previously
    // existed in `agreed` (and was deleted on both sides) must not be reused.
    let h1 = hash_from(7);
    let collision_name = format!("foo.sync-conflict-o1-{}.txt", h1.short_hex());
    let mut agreed = Tree::new();
    agreed.insert(&p("foo.txt"), file(1, false)).unwrap();
    agreed.insert(&p(&collision_name), file(7, false)).unwrap();

    let mut outpost = Tree::new();
    outpost.insert(&p("foo.txt"), file(7, false)).unwrap();
    let mut home = Tree::new();
    home.insert(&p("foo.txt"), file(8, false)).unwrap();

    let plan = compare(&agreed, &outpost, &home, Trust::Agreed, &tag("o1"));
    assert!(plan.name_errors.is_empty());
    let copy_to = plan.actions.iter().find_map(|a| match a {
        Action::ConflictCopy { to, .. } => Some(to.clone()),
        _ => None,
    });
    let to = copy_to.expect("expected ConflictCopy");
    assert_ne!(to, p(&collision_name), "reused stale agreed conflict path");
    assert!(to.file_name().ends_with("-2.txt"));
}

#[test]
fn unicode_case_folding_matches_disk_contract() {
    // Pairs that fold identically under Unicode 3.13 full canonical caseless
    // folding (`NFC(CaseFold(NFD(s)))`, shared by `attnsync-kernel`,
    // `RealDisk`, and `MemDisk`, and verified against real APFS in
    // `rust/disk/tests/kernel_calls.rs`): ASCII case, Greek final sigma,
    // German ß/ss, micro sign µ/μ, long s ſ/s, canonical reordering across
    // case fold, accented Latin, and NFC/NFD pairs.
    for (a, b) in [
        ("Notes.md", "notes.md"),
        ("ΟΔΟΣ.md", "οδος.md"),
        ("ΟΔΟΣ.md", "οδοσ.md"),
        ("stra\u{00df}e.txt", "strasse.txt"),
        ("\u{00b5}.txt", "\u{03bc}.txt"),
        ("\u{017f}.txt", "s.txt"),
        ("\u{0130}\u{0323}.txt", "\u{1ecb}\u{0307}.txt"),
        ("Caf\u{00e9}.txt", "caf\u{00e9}.txt"),
        ("caf\u{00e9}.txt", "cafe\u{0301}.txt"),
        ("\u{00dc}ber.md", "\u{00fc}ber.md"),
        (
            "\u{0391}\u{03bb}\u{03c6}\u{03b1}.txt",
            "\u{03b1}\u{03bb}\u{03c6}\u{03b1}.txt",
        ),
    ] {
        assert_eq!(fold_key(a), fold_key(b), "failed to fold {a:?} == {b:?}");
        let mut home = Tree::new();
        home.insert(&p(a), file(1, false)).unwrap();
        let mut outpost = Tree::new();
        outpost.insert(&p(b), file(2, false)).unwrap();
        let plan = compare(&Tree::new(), &outpost, &home, Trust::Agreed, &tag("o1"));
        assert_eq!(
            plan.name_errors.len(),
            1,
            "expected NameError for {a:?} vs {b:?}"
        );
        assert!(plan.actions.is_empty());
    }
    assert_ne!(fold_key("alpha.txt"), fold_key("beta.txt"));
}

#[test]
fn conflict_on_conflict_copy_same_hash_different_exec_and_255_bytes() {
    let long_base = format!("{}.md", "a".repeat(252)); // 255 bytes
    let mut initial = Tree::new();
    initial.insert(&p(&long_base), file(1, false)).unwrap();

    let mut cluster = Cluster::from_synced(initial, Trust::Agreed);
    cluster.home.insert(&p(&long_base), file(2, false)).unwrap();
    cluster.outposts[0]
        .tree
        .insert(&p(&long_base), file(3, false))
        .unwrap();
    cluster.converge(1);
    assert_eq!(cluster.conflict_copies.len(), 1);
    let copy1 = cluster.conflict_copies[0].2.clone();
    assert!(copy1.file_name().len() <= MAX_SEGMENT_BYTES);

    // Now cause a conflict ON that conflict copy with the SAME hash but different exec bit!
    cluster.home.insert(&copy1, file(4, false)).unwrap();
    cluster.outposts[0]
        .tree
        .insert(&copy1, file(3, true))
        .unwrap();
    cluster.converge(2);

    assert_eq!(cluster.conflict_copies.len(), 2);
    let copy2 = &cluster.conflict_copies[1].2;
    assert!(copy2.file_name().len() <= MAX_SEGMENT_BYTES);
    assert_eq!(copy2.file_name().matches(CONFLICT_MARKER).count(), 1);
    assert_ne!(copy2, &copy1);
    assert_eq!(cluster.home.get(&copy1), Some(file(4, false)));
    assert_eq!(cluster.home.get(copy2), Some(file(3, true)));
}

#[test]
fn case_rename_folder_with_home_edit_keeps_home_spelling() {
    // Regression for Neon Finding #5: Home edited inside `dir/`, Outpost
    // replaced `dir` with file `Dir` -> Home keeps `dir/`!
    let mut initial = Tree::new();
    initial.insert(&p("dir/a.md"), file(1, false)).unwrap();

    let mut cluster = Cluster::from_synced(initial, Trust::Agreed);
    cluster.home.insert(&p("dir/a.md"), file(2, false)).unwrap();
    cluster.outposts[0].tree.remove_subtree(&p("dir"));
    cluster.outposts[0]
        .tree
        .insert(&p("Dir"), file(3, false))
        .unwrap();

    // First pass must emit RenameCase with `agreed_from: None` (agreed is already `dir`).
    let plan = cluster.compare_outpost(0);
    assert_eq!(
        plan.actions,
        vec![Action::RenameCase {
            from: p("Dir"),
            to: p("dir"),
            expected: file(3, false),
            agreed_from: None,
        }]
    );

    let errs = cluster.converge(11);
    assert!(errs[0].is_empty() && errs[1].is_empty());
    assert_eq!(cluster.home.get(&p("dir")), Some(Kind::Folder));
    assert_eq!(cluster.home.get(&p("dir/a.md")), Some(file(2, false)));
    assert_eq!(cluster.home.get(&p("Dir")), None);
    assert_eq!(cluster.home, cluster.outposts[0].tree);
    assert_eq!(cluster.home, cluster.outposts[1].tree);
}

#[test]
fn outpost_replacing_folder_with_differently_cased_leaf_uses_leaf_cas_not_offer_rename_case() {
    // Regression for Neon code-review P1 #3: Outpost replaces untouched folder
    // `dir/a.md` with leaf `Dir`. Must emit leaf-level delete Offers (NOT
    // OfferRenameCase on `dir`), so a concurrent Home edit inside `dir/` is
    // refused by CAS and Home keeps `dir/`.
    let mut agreed = Tree::new();
    agreed.insert(&p("dir/a.md"), file(1, false)).unwrap();
    let home = agreed.clone();
    let mut outpost = Tree::new();
    outpost.insert(&p("Dir"), file(99, false)).unwrap();

    let plan = compare(&agreed, &outpost, &home, Trust::Agreed, &tag("o1"));
    assert!(plan.name_errors.is_empty());
    assert_eq!(
        plan.actions,
        vec![Action::Offer {
            path: p("dir/a.md"),
            new: None,
            base: Some(file(1, false)),
        }]
    );

    // If Home is untouched, all three converge cleanly to `Dir = file(99)` with 0 conflicts.
    let mut c_clean = Cluster::from_synced(agreed.clone(), Trust::Agreed);
    c_clean.outposts[0].tree = outpost.clone();
    let errs = c_clean.converge(17);
    assert!(errs[0].is_empty() && errs[1].is_empty());
    assert!(c_clean.conflict_copies.is_empty());
    assert_eq!(c_clean.home.get(&p("Dir")), Some(file(99, false)));
    assert_eq!(c_clean.home.get(&p("dir")), None);

    // If Home concurrently edited `dir/a.md`, Pass 1's leaf Offer is refused by
    // CAS and Home keeps `dir/a.md = file(2)` while `Dir` becomes a conflict copy.
    let mut c_race = Cluster::from_synced(agreed, Trust::Agreed);
    c_race.outposts[0].tree = outpost;
    let stale_plan = c_race.compare_outpost(0);
    c_race.home.insert(&p("dir/a.md"), file(2, false)).unwrap();
    for act in stale_plan.actions {
        c_race.apply_action(0, act);
    }
    let errs_r = c_race.converge(19);
    assert!(errs_r[0].is_empty() && errs_r[1].is_empty());
    assert_eq!(c_race.home.get(&p("dir")), Some(Kind::Folder));
    assert_eq!(c_race.home.get(&p("dir/a.md")), Some(file(2, false)));
    assert_eq!(c_race.home.get(&p("Dir")), None);
    assert_eq!(c_race.conflict_copies.len(), 1);
}

#[test]
fn separated_nested_conflict_tags_and_long_extension_are_cleanly_normalized() {
    let m = MachineTag::parse("o1").unwrap();
    let nested = p("report.sync-conflict-old1-11111111.tar.sync-conflict-old2-22222222.gz");
    assert_eq!(conflict_original_path(&nested), Some(p("report.tar.gz")));
    let copy = conflict_copy_path(&nested, &m, [0x01, 0x02, 0x03, 0x04], |_| false);
    assert_eq!(copy, p("report.tar.sync-conflict-o1-01020304.gz"));
    assert_eq!(copy.file_name().matches(CONFLICT_MARKER).count(), 1);

    let double_dot = p("a.sync-conflict-old1-11111111..sync-conflict-old2-22222222.md");
    let copy_dd = conflict_copy_path(&double_dot, &m, [0x01, 0x02, 0x03, 0x04], |_| false);
    assert_eq!(copy_dd.file_name().matches(CONFLICT_MARKER).count(), 1);

    // Long extension exceeding remaining budget preserves non-dotfile stem!
    let huge_ext_name = format!("note.{}", "x".repeat(250));
    let copy_long = conflict_copy_path(&p(&huge_ext_name), &m, [0xaa, 0xbb, 0xcc, 0xdd], |_| false);
    assert!(copy_long.file_name().len() <= MAX_SEGMENT_BYTES);
    assert!(
        copy_long
            .file_name()
            .starts_with("note.sync-conflict-o1-aabbccdd.")
    );

    // Boundary: `ext.len() == budget` with 1-byte `min_stem` triggers the
    // stem-preserving split rather than dropping the stem to empty.
    // Tag `.sync-conflict-o1-aabbccdd` is 26 bytes -> budget = 229 bytes.
    let exact_budget_ext = format!("ab.{}", "x".repeat(228));
    let copy_exact =
        conflict_copy_path(&p(&exact_budget_ext), &m, [0xaa, 0xbb, 0xcc, 0xdd], |_| {
            false
        });
    assert_eq!(copy_exact.file_name().len(), MAX_SEGMENT_BYTES);
    assert!(
        copy_exact
            .file_name()
            .starts_with("ab.sync-conflict-o1-aabbccdd.")
    );

    // Both stem and ext long with a 64-byte machine tag (tag = 88 bytes, budget = 167):
    // stem gets `budget / 2 = 83` bytes and ext gets `budget - 83 = 84` bytes.
    let m64 = MachineTag::parse(&"m".repeat(64)).unwrap();
    let long_both = format!("{}.{}", "s".repeat(85), "e".repeat(169));
    let copy_both = conflict_copy_path(&p(&long_both), &m64, [0x11, 0x22, 0x33, 0x44], |_| false);
    let leaf = copy_both.file_name();
    assert_eq!(leaf.len(), MAX_SEGMENT_BYTES);
    let (got_stem, after) = leaf.split_once(CONFLICT_MARKER).unwrap();
    let dot = after.find('.').unwrap();
    let got_ext = &after[dot..];
    assert_eq!(got_stem.len(), 83);
    assert_eq!(got_ext.len(), 84);
}

#[test]
fn shared_folder_with_name_error_still_syncs_valid_siblings_inside() {
    let mut initial = Tree::new();
    initial.insert(&p("a/x.md"), file(1, false)).unwrap();
    let mut cluster = Cluster::from_synced(initial, Trust::Agreed);
    cluster.home.insert(&p("a/x.md"), file(2, false)).unwrap();
    cluster.outposts[0]
        .tree
        .insert(&p("a/Y.md"), file(3, false))
        .unwrap();
    cluster.outposts[0]
        .tree
        .insert(&p("a/y.md"), file(4, false))
        .unwrap();

    let errs = cluster.converge(23);
    assert_eq!(errs[0].len(), 1);
    assert!(errs[1].is_empty());
    assert_eq!(
        cluster.outposts[0].tree.get(&p("a/x.md")),
        Some(file(2, false))
    );
    assert_eq!(
        cluster.outposts[1].tree.get(&p("a/x.md")),
        Some(file(2, false))
    );
}

#[test]
fn single_side_file_to_folder_and_folder_to_file_have_no_conflict_copies() {
    // Outpost replaces file -> folder (single-side).
    let mut init1 = Tree::new();
    init1.insert(&p("x"), file(1, false)).unwrap();
    let mut c1 = Cluster::from_synced(init1, Trust::Agreed);
    c1.outposts[0].tree.remove_subtree(&p("x"));
    c1.outposts[0]
        .tree
        .insert(&p("x/child.txt"), file(2, false))
        .unwrap();
    let errs = c1.converge(3);
    assert!(errs[0].is_empty() && errs[1].is_empty());
    assert!(c1.conflict_copies.is_empty());
    assert_eq!(c1.home.get(&p("x/child.txt")), Some(file(2, false)));

    // Home replaces file -> folder (single-side).
    let mut init2 = Tree::new();
    init2.insert(&p("x"), file(1, false)).unwrap();
    let mut c2 = Cluster::from_synced(init2, Trust::Agreed);
    c2.home.remove_subtree(&p("x"));
    c2.home.insert(&p("x/child.txt"), file(2, false)).unwrap();
    let errs = c2.converge(4);
    assert!(errs[0].is_empty() && errs[1].is_empty());
    assert!(c2.conflict_copies.is_empty());
    assert_eq!(
        c2.outposts[0].tree.get(&p("x/child.txt")),
        Some(file(2, false))
    );

    // Outpost replaces folder -> file (single-side).
    let mut init3 = Tree::new();
    init3.insert(&p("x/child.txt"), file(1, false)).unwrap();
    let mut c3 = Cluster::from_synced(init3, Trust::Agreed);
    c3.outposts[0].tree.remove_subtree(&p("x"));
    c3.outposts[0].tree.insert(&p("x"), file(9, true)).unwrap();
    let errs = c3.converge(5);
    assert!(errs[0].is_empty() && errs[1].is_empty());
    assert!(c3.conflict_copies.is_empty());
    assert_eq!(c3.home.get(&p("x")), Some(file(9, true)));

    // Home replaces folder -> file (single-side).
    let mut init4 = Tree::new();
    init4.insert(&p("x/child.txt"), file(1, false)).unwrap();
    let mut c4 = Cluster::from_synced(init4, Trust::Agreed);
    c4.home.remove_subtree(&p("x"));
    c4.home.insert(&p("x"), file(9, true)).unwrap();
    let errs = c4.converge(6);
    assert!(errs[0].is_empty() && errs[1].is_empty());
    assert!(c4.conflict_copies.is_empty());
    assert_eq!(c4.outposts[0].tree.get(&p("x")), Some(file(9, true)));
}

#[test]
fn non_nfc_path_in_either_tree_always_yields_name_error_and_never_syncs() {
    // Same non-NFC path on both sides must STILL be a NameError, never recorded in agreed.
    let mut home = Tree::new();
    home.insert(&p("cafe\u{0301}.txt"), file(1, false)).unwrap();
    let mut outpost = Tree::new();
    outpost
        .insert(&p("cafe\u{0301}.txt"), file(1, false))
        .unwrap();
    let plan = compare(&Tree::new(), &outpost, &home, Trust::Agreed, &tag("o1"));
    assert!(plan.actions.is_empty());
    assert_eq!(plan.name_errors.len(), 1);
    assert_eq!(plan.name_errors[0].paths, vec![p("cafe\u{0301}.txt")]);

    // Cross-tree case + NFD pair must NOT emit OfferRenameCase or RenameCase to NFD.
    let mut agreed = Tree::new();
    agreed
        .insert(&p("caf\u{00e9}.txt"), file(1, false))
        .unwrap();
    let mut home2 = Tree::new();
    home2.insert(&p("caf\u{00e9}.txt"), file(1, false)).unwrap();
    let mut outpost2 = Tree::new();
    outpost2
        .insert(&p("Cafe\u{0301}.txt"), file(1, false))
        .unwrap();
    let plan2 = compare(&agreed, &outpost2, &home2, Trust::Agreed, &tag("o1"));
    assert!(plan2.actions.is_empty());
    assert_eq!(plan2.name_errors.len(), 1);

    // Lone non-NFC path ONLY on Home (absent on Outpost) must also be a NameError.
    let plan3 = compare(&Tree::new(), &Tree::new(), &home, Trust::Agreed, &tag("o1"));
    assert!(plan3.actions.is_empty());
    assert_eq!(plan3.name_errors.len(), 1);
    assert_eq!(plan3.name_errors[0].paths, vec![p("cafe\u{0301}.txt")]);
}

#[test]
fn folder_delete_with_stale_agreed_children_cleans_agreed_before_removing_dir() {
    // Outpost deleted `d` completely; Home deleted `d/f` and `d/sub/g` leaving
    // empty `d` and empty `d/sub`. `compare` must clean stale `agreed` leaves
    // first (NOT resurrect `d` with Fetch, and NOT emit Offer(delete) on a
    // folder that still has children in `agreed`).
    let mut agreed = Tree::new();
    agreed.insert(&p("d/f"), file(1, false)).unwrap();
    agreed.insert(&p("d/sub/g"), file(2, false)).unwrap();

    let mut home = Tree::new();
    home.insert(&p("d/sub"), Kind::Folder).unwrap();
    let outpost = Tree::new();

    let plan = compare(&agreed, &outpost, &home, Trust::Agreed, &tag("o1"));
    assert!(plan.name_errors.is_empty());
    assert!(
        !plan
            .actions
            .iter()
            .any(|a| matches!(a, Action::Fetch { .. })),
        "must not resurrect folder when Home only deleted files inside: {:?}",
        plan.actions
    );
    assert!(plan.actions.contains(&Action::RecordAgreed {
        path: p("d/f"),
        kind: None
    }));
    assert!(plan.actions.contains(&Action::RecordAgreed {
        path: p("d/sub/g"),
        kind: None
    }));

    // Same for a single-level empty folder `d` on Home with stale `agreed["d/f"]`.
    let mut agreed1 = Tree::new();
    agreed1.insert(&p("d/f"), file(1, false)).unwrap();
    let mut home1 = Tree::new();
    home1.insert(&p("d"), Kind::Folder).unwrap();
    let plan1 = compare(&agreed1, &Tree::new(), &home1, Trust::Agreed, &tag("o1"));
    assert_eq!(
        plan1.actions,
        vec![Action::RecordAgreed {
            path: p("d/f"),
            kind: None
        }]
    );

    // Mirror: Home deleted `d` completely; Outpost deleted `d/f` and `d/sub/g`
    // leaving empty `d` and `d/sub`.
    let plan_m = compare(&agreed, &home, &Tree::new(), Trust::Agreed, &tag("o1"));
    assert!(plan_m.name_errors.is_empty());
    assert!(plan_m.actions.contains(&Action::RecordAgreed {
        path: p("d/f"),
        kind: None
    }));
    assert!(plan_m.actions.contains(&Action::RecordAgreed {
        path: p("d/sub/g"),
        kind: None
    }));

    let plan_m1 = compare(&agreed1, &home1, &Tree::new(), Trust::Agreed, &tag("o1"));
    assert_eq!(
        plan_m1.actions,
        vec![Action::RecordAgreed {
            path: p("d/f"),
            kind: None
        }]
    );
}

#[test]
fn subtree_name_errors_block_folder_conflict_copy_and_folder_delete() {
    // 1. Folder on Outpost (containing a case collision) vs Leaf on Home.
    let mut outpost = Tree::new();
    outpost.insert(&p("d/sub/A.md"), file(1, false)).unwrap();
    outpost.insert(&p("d/sub/a.md"), file(2, false)).unwrap();
    let mut home = Tree::new();
    home.insert(&p("d"), file(9, false)).unwrap();
    let plan = compare(&Tree::new(), &outpost, &home, Trust::Agreed, &tag("o1"));
    assert!(
        plan.actions.is_empty(),
        "must not ConflictCopy folder with NameError"
    );
    assert_eq!(plan.name_errors.len(), 1);
    assert_eq!(
        plan.name_errors[0].paths,
        vec![p("d/sub/A.md"), p("d/sub/a.md")]
    );

    // 2. Folder on Outpost (containing a lone non-NFC file) vs Leaf on Home.
    let mut outpost_nfd = Tree::new();
    outpost_nfd
        .insert(&p("d/cafe\u{0301}.md"), file(1, false))
        .unwrap();
    let plan_nfd = compare(&Tree::new(), &outpost_nfd, &home, Trust::Agreed, &tag("o1"));
    assert!(plan_nfd.actions.is_empty());
    assert_eq!(plan_nfd.name_errors.len(), 1);
    assert_eq!(plan_nfd.name_errors[0].paths, vec![p("d/cafe\u{0301}.md")]);

    // 3. Leaf on Outpost vs Folder on Home (with agreed Folder and NameError inside Home).
    let mut agreed_f = Tree::new();
    agreed_f.insert(&p("d"), Kind::Folder).unwrap();
    let mut outpost_l = Tree::new();
    outpost_l.insert(&p("d"), file(9, false)).unwrap();
    let plan_h = compare(&agreed_f, &outpost_l, &outpost, Trust::Agreed, &tag("o1"));
    assert!(plan_h.actions.is_empty());
    assert_eq!(plan_h.name_errors.len(), 1);

    // 4. Folder deleted on one side when the other side's folder matches `agreed`
    //    yet contains a NameError (synthetic corrupt `agreed`).
    let plan_del_h = compare(&outpost, &Tree::new(), &outpost, Trust::Agreed, &tag("o1"));
    assert!(plan_del_h.actions.is_empty());
    assert_eq!(plan_del_h.name_errors.len(), 1);

    let plan_del_o = compare(&outpost, &outpost, &Tree::new(), Trust::Agreed, &tag("o1"));
    assert!(plan_del_o.actions.is_empty());
    assert_eq!(plan_del_o.name_errors.len(), 1);
}

#[test]
fn hash_machine_tag_tree_and_conflict_name_exact_contracts() {
    // Hash exact hex formatting & short_bytes / short_hex.
    let mut raw = [0u8; 32];
    raw[0] = 0x01;
    raw[1] = 0xab;
    raw[2] = 0xcd;
    raw[3] = 0xef;
    let h = Hash(raw);
    assert_eq!(h.short_bytes(), [0x01, 0xab, 0xcd, 0xef]);
    assert_eq!(h.short_hex(), "01abcdef");
    assert_eq!(
        format!("{h}"),
        "01abcdef00000000000000000000000000000000000000000000000000000000"
    );
    assert_eq!(
        format!("{h:?}"),
        "Hash(01abcdef00000000000000000000000000000000000000000000000000000000)"
    );

    // Exact conflict copy name uses `<stem>.sync-conflict-<machine>-<hash8><ext>`.
    let m = MachineTag::parse("mac-air_1").unwrap();
    assert_eq!(m.as_str(), "mac-air_1");
    let c = conflict_copy_path(&p("notes/report.md"), &m, h.short_bytes(), |_| false);
    assert_eq!(c, p("notes/report.sync-conflict-mac-air_1-01abcdef.md"));
    assert_eq!(conflict_original_path(&c), Some(p("notes/report.md")));
    assert!(is_conflict_path(&c));
    assert!(!is_conflict_path(&p("notes/report.md")));
    // Basename-only: a child inside a conflict-copy folder is NOT itself flagged.
    assert!(!is_conflict_path(&p(
        "dir.sync-conflict-mac-air_1-01abcdef/child.md"
    )));
    assert_eq!(conflict_original_path(&p("notes/report.md")), None);

    // Dotfile without secondary extension keeps the whole name as stem.
    let dot = conflict_copy_path(&p(".gitignore"), &m, h.short_bytes(), |_| false);
    assert_eq!(dot, p(".gitignore.sync-conflict-mac-air_1-01abcdef"));
    assert_eq!(conflict_original_path(&dot), Some(p(".gitignore")));

    // MachineTag boundary checks: 64 bytes ok, 65 bytes rejected, empty/dot rejected.
    let ok64 = "a".repeat(64);
    assert_eq!(MachineTag::parse(&ok64).unwrap().as_str(), ok64);
    let err65 = MachineTag::parse(&"a".repeat(65)).unwrap_err();
    assert!(err65.to_string().contains("65"));
    let err_empty = MachineTag::parse("").unwrap_err();
    assert!(err_empty.to_string().contains("empty"));
    let err_dot = MachineTag::parse("a.b").unwrap_err();
    assert!(err_dot.to_string().contains("invalid"));

    // Tree::contains returns true for present entries and false for absent ones.
    let mut t = Tree::new();
    t.insert(
        &p("a/b.txt"),
        Kind::File {
            hash: h,
            exec: false,
        },
    )
    .unwrap();
    assert!(t.contains(&p("a")));
    assert!(t.contains(&p("a/b.txt")));
    assert!(!t.contains(&p("missing")));
    assert!(!t.contains(&p("a/missing")));
}

#[test]
fn empty_agreed_folder_replaced_by_matching_leaves_records_agreed_leaf() {
    let mut agreed = Tree::new();
    agreed.insert(&p("d"), Kind::Folder).unwrap();
    let mut outpost = Tree::new();
    outpost.insert(&p("d"), file(5, false)).unwrap();
    let mut home = Tree::new();
    home.insert(&p("d"), file(5, false)).unwrap();

    let plan = compare(&agreed, &outpost, &home, Trust::Agreed, &tag("o1"));
    assert!(plan.name_errors.is_empty());
    assert_eq!(
        plan.actions,
        vec![Action::RecordAgreed {
            path: p("d"),
            kind: Some(file(5, false)),
        }]
    );
}

#[test]
fn symlink_and_folder_conflict_hashes_depend_on_contents() {
    let conflict_name = |outpost: &Tree, home: &Tree| -> String {
        let plan = compare(&Tree::new(), outpost, home, Trust::Agreed, &tag("o1"));
        plan.actions
            .iter()
            .find_map(|a| match a {
                Action::ConflictCopy { to, .. } => Some(to.file_name().to_owned()),
                _ => None,
            })
            .expect("expected ConflictCopy")
    };

    let mut home_f = Tree::new();
    home_f.insert(&p("x"), file(99, false)).unwrap();

    // Symlink targets produce distinct non-zero hashes.
    let mut o_sym1 = Tree::new();
    o_sym1.insert(&p("x"), symlink("target-alpha")).unwrap();
    let mut o_sym2 = Tree::new();
    o_sym2.insert(&p("x"), symlink("target-beta")).unwrap();
    let n_sym1 = conflict_name(&o_sym1, &home_f);
    let n_sym2 = conflict_name(&o_sym2, &home_f);
    assert_ne!(n_sym1, n_sym2);
    assert!(!n_sym1.contains("-00000000"));
    assert!(!n_sym2.contains("-00000000"));

    // Folder contents (files, exec bit, symlinks, empty subdirs) produce distinct non-zero hashes.
    let mut o_dir1 = Tree::new();
    o_dir1.insert(&p("x/a.txt"), file(1, false)).unwrap();
    let mut o_dir2 = Tree::new();
    o_dir2.insert(&p("x/a.txt"), file(1, true)).unwrap();
    let mut o_dir3 = Tree::new();
    o_dir3.insert(&p("x/a.txt"), file(1, false)).unwrap();
    o_dir3.insert(&p("x/empty"), Kind::Folder).unwrap();
    let mut o_dir4 = Tree::new();
    o_dir4.insert(&p("x/link"), symlink("dest")).unwrap();

    let n1 = conflict_name(&o_dir1, &home_f);
    let n2 = conflict_name(&o_dir2, &home_f);
    let n3 = conflict_name(&o_dir3, &home_f);
    let n4 = conflict_name(&o_dir4, &home_f);
    let distinct: BTreeSet<&str> = [n1.as_str(), n2.as_str(), n3.as_str(), n4.as_str()]
        .into_iter()
        .collect();
    assert_eq!(
        distinct.len(),
        4,
        "expected 4 distinct folder conflict names: {distinct:?}"
    );
    for name in distinct {
        assert!(
            !name.contains("-00000000"),
            "unexpected zero hash in {name}"
        );
    }
}

#[test]
fn path_and_tree_boundary_contracts() {
    // Segment & RelPath parsing, formatting, and NFC check.
    let seg = Segment::parse("notes.md").unwrap();
    assert_eq!(seg.as_str(), "notes.md");
    assert_eq!(format!("{seg}"), "notes.md");

    let rp = RelPath::parse("dir/caf\u{00e9}.md").unwrap();
    assert_eq!(rp.as_str(), "dir/caf\u{00e9}.md");
    assert_eq!(format!("{rp}"), "dir/caf\u{00e9}.md");
    assert!(rp.is_nfc());

    let nfd = RelPath::parse("dir/cafe\u{0301}.md").unwrap();
    assert!(!nfd.is_nfc());

    // Every invalid path error variant is rejected with a non-empty Display.
    for (bad, expected_variant) in [
        ("", PathError::Empty),
        ("/a", PathError::LeadingOrTrailingSlash),
        ("a/", PathError::LeadingOrTrailingSlash),
        ("a//b", PathError::EmptySegment),
        (".", PathError::DotSegment),
        ("..", PathError::DotSegment),
        ("a/./b", PathError::DotSegment),
        ("a/../b", PathError::DotSegment),
        ("a\0b", PathError::NulByte),
    ] {
        let err = RelPath::parse(bad).unwrap_err();
        assert_eq!(err, expected_variant, "wrong error for {bad:?}");
        assert!(!err.to_string().is_empty());
    }
    let long256 = "z".repeat(256);
    let err256 = RelPath::parse(&long256).unwrap_err();
    assert!(matches!(
        err256,
        PathError::SegmentTooLong { bytes: 256, .. }
    ));
    assert!(err256.to_string().contains("256"));

    // Tree::from_entries, is_empty, insert/set guards, and move_subtree into descendant.
    let empty_tree = Tree::new();
    assert!(empty_tree.is_empty());

    let built = Tree::from_entries([
        (p("d"), Kind::Folder),
        (p("d/sub"), Kind::Folder),
        (p("d/f"), file(1, false)),
    ])
    .unwrap();
    assert!(!built.is_empty());

    // Missing parent fails from_entries.
    assert!(matches!(
        Tree::from_entries([(p("missing/f"), file(1, false))]),
        Err(TreeError::MissingParent { .. })
    ));

    // Tree::move_subtree into its own descendant fails AND leaves tree intact!
    let mut t = built;
    let snapshot = t.clone();
    let err_desc = t.move_subtree(&p("d"), &p("d/sub/x")).unwrap_err();
    assert!(matches!(err_desc, TreeError::MoveIntoDescendant { .. }));
    assert!(!err_desc.to_string().is_empty());
    assert_eq!(t, snapshot, "failed move_subtree must not mutate tree");

    // Tree::insert / set guards: re-inserting Folder preserves children; replacing
    // non-empty Folder with File fails; replacing empty Folder with File succeeds;
    // replacing File with File updates content.
    t.insert(&p("d"), Kind::Folder).unwrap();
    assert_eq!(t.get(&p("d/f")), Some(file(1, false)));
    let err_ins = t.insert(&p("d"), file(2, false)).unwrap_err();
    assert!(matches!(err_ins, TreeError::HasChildren { .. }));
    assert!(!err_ins.to_string().is_empty());
    let err_set = t.set(&p("d"), file(2, false)).unwrap_err();
    assert!(matches!(err_set, TreeError::HasChildren { .. }));
    assert!(!err_set.to_string().is_empty());
    t.insert(&p("d/sub"), file(3, false)).unwrap();
    assert_eq!(t.get(&p("d/sub")), Some(file(3, false)));
    t.insert(&p("d/f"), file(4, true)).unwrap();
    assert_eq!(t.get(&p("d/f")), Some(file(4, true)));
}

#[test]
fn concurrent_case_siblings_from_same_snapshot_refused_by_home_never_lost() {
    // Regression for Orchestrator Review Item 2: two outposts create `Note.md`
    // and `note.md` against the same empty Home snapshot. Home MUST refuse the
    // second create (folded sibling already exists), never hold both, and keep
    // Outpost 0 cleanly syncable while Outpost 1 sees a NameError.
    let mut c = Cluster::from_synced(Tree::new(), Trust::Agreed);
    c.outposts[0]
        .tree
        .insert(&p("Note.md"), file(1, false))
        .unwrap();
    c.outposts[1]
        .tree
        .insert(&p("note.md"), file(2, false))
        .unwrap();

    let a0 = c.compare_outpost(0).actions;
    let a1 = c.compare_outpost(1).actions;
    for act in a0 {
        c.apply_action(0, act);
    }
    for act in a1 {
        c.apply_action(1, act);
    }

    let errs = c.converge(1);
    assert_eq!(c.home.get(&p("Note.md")), Some(file(1, false)));
    assert_eq!(c.home.get(&p("note.md")), None);
    assert!(errs[0].is_empty(), "o1 must stay clean: {:?}", errs[0]);
    assert_eq!(errs[1].len(), 1);
    assert_eq!(errs[1][0].paths, vec![p("Note.md"), p("note.md")]);
    assert_eq!(c.outposts[1].tree.get(&p("note.md")), Some(file(2, false)));

    // Subsequent edit on Outpost 0 still syncs cleanly to Home.
    c.outposts[0]
        .tree
        .set(&p("Note.md"), file(3, false))
        .unwrap();
    let errs2 = c.converge(2);
    assert!(errs2[0].is_empty());
    assert_eq!(c.home.get(&p("Note.md")), Some(file(3, false)));
}

#[test]
fn outpost_case_rename_with_home_edit_wins_spelling_and_keeps_edit() {
    // Regression for Orchestrator Review Item 3: spelling and content are
    // settled independently when only Outpost changed spelling.
    // 1. Folder case rename on Outpost + file edit inside on Home -> Outpost's
    //    spelling `dir` wins, Home's edit `dir/y = file(3)` is preserved, 0 conflicts.
    let mut init_dir = Tree::new();
    init_dir.insert(&p("Dir/x"), file(1, false)).unwrap();
    init_dir.insert(&p("Dir/y"), file(2, false)).unwrap();
    let mut c = Cluster::from_synced(init_dir, Trust::Agreed);
    c.outposts[0]
        .tree
        .move_subtree(&p("Dir"), &p("dir"))
        .unwrap();
    c.home.set(&p("Dir/y"), file(3, false)).unwrap();

    let plan = c.compare_outpost(0);
    assert_eq!(
        plan.actions,
        vec![Action::OfferRenameCase {
            from: p("Dir"),
            to: p("dir"),
            base: Kind::Folder,
        }]
    );
    let errs = c.converge(1);
    assert!(errs[0].is_empty() && errs[1].is_empty());
    assert!(c.conflict_copies.is_empty());
    assert_eq!(c.home.get(&p("Dir")), None);
    assert_eq!(c.home.get(&p("dir/x")), Some(file(1, false)));
    assert_eq!(c.home.get(&p("dir/y")), Some(file(3, false)));
    assert_eq!(c.home, c.outposts[0].tree);
    assert_eq!(c.home, c.outposts[1].tree);

    // 2. File case rename on Outpost + file edit on Home -> Outpost's spelling
    //    `notes.md` wins, Home's edit `file(3)` is fetched, 0 conflicts.
    let mut init_file = Tree::new();
    init_file.insert(&p("Notes.md"), file(1, false)).unwrap();
    let mut c2 = Cluster::from_synced(init_file.clone(), Trust::Agreed);
    c2.outposts[0]
        .tree
        .move_subtree(&p("Notes.md"), &p("notes.md"))
        .unwrap();
    c2.home.set(&p("Notes.md"), file(3, false)).unwrap();
    let plan2 = c2.compare_outpost(0);
    assert_eq!(
        plan2.actions,
        vec![Action::OfferRenameCase {
            from: p("Notes.md"),
            to: p("notes.md"),
            base: file(3, false),
        }]
    );
    let errs2 = c2.converge(2);
    assert!(errs2[0].is_empty() && errs2[1].is_empty());
    assert!(c2.conflict_copies.is_empty());
    assert_eq!(c2.home.get(&p("notes.md")), Some(file(3, false)));
    assert_eq!(c2.home, c2.outposts[0].tree);
    assert_eq!(c2.home, c2.outposts[1].tree);

    // 3. File case rename + edit on Outpost AND edit on Home -> Outpost's
    //    spelling `notes.md` wins, Home's content stays at `notes.md`, and
    //    Outpost's content moves to a conflict copy beside `notes.md`.
    let mut c3 = Cluster::from_synced(init_file, Trust::Agreed);
    c3.outposts[0]
        .tree
        .move_subtree(&p("Notes.md"), &p("notes.md"))
        .unwrap();
    c3.outposts[0]
        .tree
        .set(&p("notes.md"), file(2, false))
        .unwrap();
    c3.home.set(&p("Notes.md"), file(3, false)).unwrap();
    let errs3 = c3.converge(3);
    assert!(errs3[0].is_empty() && errs3[1].is_empty());
    assert_eq!(c3.conflict_copies.len(), 1);
    assert_eq!(c3.home.get(&p("notes.md")), Some(file(3, false)));
    assert!(leaf_present_at_or_in_conflict(
        &c3.home,
        &p("notes.md"),
        &file(2, false),
        false
    ));
    assert_eq!(c3.home, c3.outposts[0].tree);
    assert_eq!(c3.home, c3.outposts[1].tree);
}

#[test]
fn same_hash_different_exec_lets_home_win_without_conflict_copy() {
    // Regression for Orchestrator Review Item 4: identical content hash with
    // differing exec bit under ContentOnly (or when neither matches agreed)
    // settles by Fetching Home's exec bit with zero conflict copies.
    let mut init = Tree::new();
    init.insert(&p("run.sh"), file(1, true)).unwrap();

    // 1. ContentOnly: Home has exec=false, Outpost has exec=true.
    let mut c1 = Cluster::from_synced(init.clone(), Trust::ContentOnly);
    c1.home.set(&p("run.sh"), file(1, false)).unwrap();
    let plan1 = c1.compare_outpost(0);
    assert_eq!(
        plan1.actions,
        vec![Action::Fetch {
            path: p("run.sh"),
            kind: file(1, false),
            expected: Some(file(1, true)),
        }]
    );
    let errs1 = c1.converge(1);
    assert!(errs1[0].is_empty() && errs1[1].is_empty());
    assert!(c1.conflict_copies.is_empty());
    assert_eq!(c1.home.get(&p("run.sh")), Some(file(1, false)));
    assert_eq!(c1.outposts[0].tree.get(&p("run.sh")), Some(file(1, false)));

    // 2. Agreed File where both wrote the same new bytes `file(1)`, Home kept
    //    agreed's `exec=false`, and only Outpost flipped `exec=true` -> Outpost's
    //    exec flip wins via Offer with zero conflict copies.
    let mut agreed2 = Tree::new();
    agreed2.insert(&p("run.sh"), file(9, false)).unwrap();
    let mut home2 = Tree::new();
    home2.insert(&p("run.sh"), file(1, false)).unwrap();
    let mut outpost2 = Tree::new();
    outpost2.insert(&p("run.sh"), file(1, true)).unwrap();
    let plan2 = compare(&agreed2, &outpost2, &home2, Trust::Agreed, &tag("o1"));
    assert!(plan2.name_errors.is_empty());
    assert_eq!(
        plan2.actions,
        vec![Action::Offer {
            path: p("run.sh"),
            new: Some(file(1, true)),
            base: Some(file(1, false)),
        }]
    );

    // 2b. Agreed File where Home changed `exec` (`true -> false`) while both
    //     wrote `file(1)` -> Home's bit wins via Fetch with zero conflict copies.
    let mut agreed2b = Tree::new();
    agreed2b.insert(&p("run.sh"), file(9, true)).unwrap();
    let plan2b = compare(&agreed2b, &outpost2, &home2, Trust::Agreed, &tag("o1"));
    assert!(plan2b.name_errors.is_empty());
    assert_eq!(
        plan2b.actions,
        vec![Action::Fetch {
            path: p("run.sh"),
            kind: file(1, false),
            expected: Some(file(1, true)),
        }]
    );

    // 2c. No trusted agreed File (`agreed` empty) -> Home's bit wins via Fetch.
    let plan2c = compare(&Tree::new(), &outpost2, &home2, Trust::Agreed, &tag("o1"));
    assert_eq!(
        plan2c.actions,
        vec![Action::Fetch {
            path: p("run.sh"),
            kind: file(1, false),
            expected: Some(file(1, true)),
        }]
    );

    // 3. Agreed single-side exec flip on Outpost MUST still Offer (not Fetch!).
    let mut agreed3 = Tree::new();
    agreed3.insert(&p("run.sh"), file(1, false)).unwrap();
    let plan3 = compare(&agreed3, &outpost2, &home2, Trust::Agreed, &tag("o1"));
    assert_eq!(
        plan3.actions,
        vec![Action::Offer {
            path: p("run.sh"),
            new: Some(file(1, true)),
            base: Some(file(1, false)),
        }]
    );

    // 4. Both sides replaced an agreed folder `b/k` (holding `b/k/m`) with the
    //    same file hash and differing exec bits -> Pass 1 clears `agreed["b/k/m"]`
    //    so Pass 2's `Fetch` keeps `agreed` prefix-closed.
    let mut init4 = Tree::new();
    init4.insert(&p("b/k/m"), file(9, false)).unwrap();
    let mut c4 = Cluster::from_synced(init4, Trust::Agreed);
    c4.home.remove_subtree(&p("b/k"));
    c4.home.insert(&p("b/k"), file(8, false)).unwrap();
    c4.outposts[0].tree.remove_subtree(&p("b/k"));
    c4.outposts[0]
        .tree
        .insert(&p("b/k"), file(8, true))
        .unwrap();
    let p4 = c4.compare_outpost(0);
    assert_eq!(
        p4.actions,
        vec![Action::RecordAgreed {
            path: p("b/k/m"),
            kind: None,
        }]
    );
    let errs4 = c4.converge(4);
    assert!(errs4[0].is_empty() && errs4[1].is_empty());
    assert!(c4.conflict_copies.is_empty());
    assert_eq!(c4.home.get(&p("b/k")), Some(file(8, false)));
    assert_eq!(c4.outposts[0].tree.get(&p("b/k")), Some(file(8, false)));
}

#[test]
fn conflict_copy_and_rename_case_expected_guards_local_race() {
    // Regression for Orchestrator Review Item 5:
    // 1. ConflictCopy carries `expected`, so if the user on Outpost already
    //    edited `x.md` to match Home before apply, the stale ConflictCopy is
    //    refused and zero bogus conflict copies are created.
    let mut init = Tree::new();
    init.insert(&p("x.md"), file(1, false)).unwrap();
    let mut c = Cluster::from_synced(init, Trust::Agreed);
    c.home.set(&p("x.md"), file(3, false)).unwrap();
    c.outposts[0].tree.set(&p("x.md"), file(2, false)).unwrap();

    let stale = c.compare_outpost(0).actions;
    assert_eq!(stale.len(), 1);
    assert!(matches!(
        &stale[0],
        Action::ConflictCopy { from, expected, .. }
            if *from == p("x.md") && *expected == file(2, false)
    ));
    // User resolves locally before stale plan runs.
    c.outposts[0].tree.set(&p("x.md"), file(3, false)).unwrap();
    for act in stale {
        c.apply_checked(0, act);
    }
    let mut rng = XorShift64::new(1);
    let errs = c.run_checked(&mut rng, 20).expect("converge");
    assert!(errs[0].is_empty() && errs[1].is_empty());
    assert!(c.conflict_copies.is_empty());
    assert_eq!(c.home.get(&p("x.md")), Some(file(3, false)));
    assert_eq!(c.outposts[0].tree.get(&p("x.md")), Some(file(3, false)));

    // 2. RenameCase carries `expected`, so a concurrent local edit on `Dir`
    //    causes the stale RenameCase to be refused and re-compared cleanly.
    let mut init2 = Tree::new();
    init2.insert(&p("dir/a.md"), file(1, false)).unwrap();
    let mut c2 = Cluster::from_synced(init2, Trust::Agreed);
    c2.home.set(&p("dir/a.md"), file(2, false)).unwrap();
    c2.outposts[0].tree.remove_subtree(&p("dir"));
    c2.outposts[0]
        .tree
        .insert(&p("Dir"), file(3, false))
        .unwrap();

    let stale2 = c2.compare_outpost(0).actions;
    assert_eq!(
        stale2,
        vec![Action::RenameCase {
            from: p("Dir"),
            to: p("dir"),
            expected: file(3, false),
            agreed_from: None,
        }]
    );
    // User edits `Dir` before RenameCase runs.
    c2.outposts[0].tree.set(&p("Dir"), file(4, false)).unwrap();
    for act in stale2 {
        c2.apply_checked(0, act);
    }
    // Stale RenameCase was refused (`Dir` is still at `Dir` with file(4)).
    assert_eq!(c2.outposts[0].tree.get(&p("Dir")), Some(file(4, false)));
    let errs2 = c2.run_checked(&mut rng, 40).expect("converge");
    assert!(errs2[0].is_empty() && errs2[1].is_empty());
    assert_eq!(c2.home.get(&p("dir/a.md")), Some(file(2, false)));
    assert!(leaf_present_at_or_in_conflict(
        &c2.home,
        &p("dir"),
        &file(4, false),
        false
    ));
}

#[test]
fn three_distinct_case_spellings_preserve_outpost_edits() {
    // Regression for Round-2 Review Item 1 (seedD): agreed `readme.md`, Home
    // renamed to `Readme.md`, Outpost renamed to `README.md` AND edited its
    // content. Home's spelling wins, and Outpost's edited content MUST survive
    // (applied if Home did not edit content, or conflict-copied if Home also edited).
    for home_edited in [false, true] {
        let mut init = Tree::new();
        init.insert(&p("readme.md"), file(1, false)).unwrap();
        let mut c = Cluster::from_synced(init, Trust::Agreed);
        c.home
            .move_subtree(&p("readme.md"), &p("Readme.md"))
            .unwrap();
        if home_edited {
            c.home.set(&p("Readme.md"), file(5, false)).unwrap();
        }
        c.outposts[0]
            .tree
            .move_subtree(&p("readme.md"), &p("README.md"))
            .unwrap();
        c.outposts[0]
            .tree
            .set(&p("README.md"), file(6, false))
            .unwrap();

        let errs = c.converge(7);
        assert!(errs[0].is_empty() && errs[1].is_empty());
        assert_eq!(c.home, c.outposts[0].tree);
        assert_eq!(c.home, c.outposts[1].tree);
        assert_eq!(c.home.get(&p("readme.md")), None);
        assert_eq!(c.home.get(&p("README.md")), None);
        if home_edited {
            assert_eq!(c.home.get(&p("Readme.md")), Some(file(5, false)));
            assert!(leaf_present_at_or_in_conflict(
                &c.home,
                &p("Readme.md"),
                &file(6, false),
                false
            ));
        } else {
            assert!(c.conflict_copies.is_empty());
            assert_eq!(c.home.get(&p("Readme.md")), Some(file(6, false)));
        }
    }
}
