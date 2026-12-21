use std::collections::{BTreeMap, BTreeSet};

use crate::conflict::{conflict_copy_path, short_hash_for_folder, short_hash_for_leaf};
use crate::path::fold_key;
use crate::tree::{DirMap, Node};
use crate::{Action, Kind, MachineTag, NameError, Plan, RelPath, Segment, Tree, Trust};

/// Compares the outpost's `agreed` list, its current `outpost` tree, and the
/// `home` tree, returning a [`Plan`] of mutually independent actions and any
/// persistent [`NameError`]s.
pub fn compare(
    agreed: &Tree,
    outpost: &Tree,
    home: &Tree,
    trust: Trust,
    machine: &MachineTag,
) -> Plan {
    let mut ctx = Ctx {
        trust,
        machine,
        plan: Plan::default(),
    };
    ctx.compare_dir(
        None,
        Some(&agreed.root),
        Some(&outpost.root),
        Some(&home.root),
    );
    ctx.plan
}

struct Ctx<'a> {
    trust: Trust,
    machine: &'a MachineTag,
    plan: Plan,
}

#[derive(Clone, Copy)]
enum DeleteSide {
    Local,
    Home,
}

#[derive(Default)]
struct Group<'a> {
    agreed: Vec<(&'a Segment, &'a Node)>,
    outpost: Vec<(&'a Segment, &'a Node)>,
    home: Vec<(&'a Segment, &'a Node)>,
}

impl<'a> Ctx<'a> {
    fn compare_dir(
        &mut self,
        parent: Option<&RelPath>,
        a_dir: Option<&'a DirMap>,
        o_dir: Option<&'a DirMap>,
        h_dir: Option<&'a DirMap>,
    ) {
        let mut groups: BTreeMap<String, Group<'a>> = BTreeMap::new();
        if let Some(d) = a_dir {
            for (seg, node) in d {
                groups
                    .entry(seg.fold_key())
                    .or_default()
                    .agreed
                    .push((seg, node));
            }
        }
        if let Some(d) = o_dir {
            for (seg, node) in d {
                groups
                    .entry(seg.fold_key())
                    .or_default()
                    .outpost
                    .push((seg, node));
            }
        }
        if let Some(d) = h_dir {
            for (seg, node) in d {
                groups
                    .entry(seg.fold_key())
                    .or_default()
                    .home
                    .push((seg, node));
            }
        }

        // Folded keys of every sibling in `agreed ∪ outpost ∪ home` (plus any
        // conflict targets reserved in this directory during this pass).
        let mut taken_keys: BTreeSet<String> = groups.keys().cloned().collect();

        for group in groups.values() {
            self.compare_group(parent, group, &mut taken_keys);
        }
    }

    fn compare_group(
        &mut self,
        parent: Option<&RelPath>,
        group: &Group<'a>,
        taken_keys: &mut BTreeSet<String>,
    ) {
        // 1. Same-tree case/form collisions or any non-NFC name in `outpost` or `home`.
        let outpost_bad = group.outpost.len() > 1 || group.outpost.iter().any(|(s, _)| !s.is_nfc());
        let home_bad = group.home.len() > 1 || group.home.iter().any(|(s, _)| !s.is_nfc());
        if outpost_bad || home_bad {
            self.push_name_error(parent, &group.outpost, &group.home);
            return;
        }

        // 2. Both absent in `outpost` and `home`: clean any stale `agreed` entries.
        if group.outpost.is_empty() && group.home.is_empty() {
            for (seg_a, node_a) in &group.agreed {
                let path = RelPath::join_opt(parent, seg_a);
                self.clear_agreed_entry(&path, node_a);
            }
            return;
        }

        // 3. Cross-tree case-different pair (both NFC, each tree has 1 entry, different spelling).
        if let ([(seg_o, node_o)], [(seg_h, node_h)]) =
            (group.outpost.as_slice(), group.home.as_slice())
            && seg_o != seg_h
        {
            self.compare_case_pair(parent, group, seg_o, node_o, seg_h, node_h);
            return;
        }

        // 4. At most one active spelling `seg` across `outpost` and `home`.
        let active_seg = group
            .outpost
            .first()
            .or_else(|| group.home.first())
            .expect("at least one of outpost or home is non-empty")
            .0;

        // Clean any differently-spelled stale `agreed` entries in this group before
        // acting on `active_seg`, so `agreed` never holds two colliding spellings.
        let mut had_stale_other_spelling = false;
        for (seg_a, node_a) in &group.agreed {
            if *seg_a != active_seg {
                had_stale_other_spelling = true;
                let path = RelPath::join_opt(parent, seg_a);
                self.clear_agreed_entry(&path, node_a);
            }
        }
        if had_stale_other_spelling {
            return;
        }

        let path = RelPath::join_opt(parent, active_seg);
        let a_node = group
            .agreed
            .iter()
            .find(|(s, _)| *s == active_seg)
            .map(|(_, n)| *n);
        let o_node = group.outpost.first().map(|(_, n)| *n);
        let h_node = group.home.first().map(|(_, n)| *n);

        self.compare_path(&path, a_node, o_node, h_node, taken_keys);
    }

    fn compare_case_pair(
        &mut self,
        parent: Option<&RelPath>,
        group: &Group<'a>,
        seg_o: &'a Segment,
        node_o: &'a Node,
        seg_h: &'a Segment,
        node_h: &'a Node,
    ) {
        let path_o = RelPath::join_opt(parent, seg_o);
        let path_h = RelPath::join_opt(parent, seg_h);

        // Under Trust::Agreed with a unique NFC agreed entry, this is a case-only rename.
        if self.trust == Trust::Agreed
            && let [(seg_a, node_a)] = group.agreed.as_slice()
            && seg_a.is_nfc()
        {
            if *seg_a == seg_h {
                // Only the outpost changed the spelling. Spelling and content
                // are separate facts — except when the outpost replaced a
                // folder with a leaf, where Home's folder must either be
                // deleted bottom-up via leaf-level CAS (if untouched) or keep
                // its spelling in a conflict (if Home edited inside it).
                if let (Node::Folder(h_ch), Node::Folder(a_ch)) = (node_h, *node_a)
                    && !matches!(node_o, Node::Folder(_))
                {
                    if node_h == *node_a {
                        if self.collect_subtree_name_errors(&path_h, h_ch) {
                            return;
                        }
                        if !h_ch.is_empty() {
                            self.delete_unchanged_dir_children(
                                DeleteSide::Home,
                                &path_h,
                                h_ch,
                                a_ch,
                            );
                        } else {
                            self.emit_delete(DeleteSide::Home, path_h, Kind::Folder);
                        }
                    } else {
                        self.plan.actions.push(Action::RenameCase {
                            from: path_o,
                            to: path_h,
                            expected: node_o.kind(),
                            agreed_from: None,
                        });
                    }
                    return;
                }
                // Outpost's spelling wins; the next pass settles any content
                // difference between outpost and home.
                self.plan.actions.push(Action::OfferRenameCase {
                    from: path_h,
                    to: path_o,
                    base: node_h.kind(),
                });
            } else {
                // Home changed the spelling (or both changed to different
                // spellings): Home's spelling wins.
                let path_a = RelPath::join_opt(parent, seg_a);
                self.plan.actions.push(Action::RenameCase {
                    from: path_o,
                    to: path_h,
                    expected: node_o.kind(),
                    agreed_from: Some(path_a),
                });
            }
            return;
        }

        // Otherwise (no unique agreed baseline, or Trust::ContentOnly): two
        // distinct names differing only by case.
        self.push_name_error(parent, &group.outpost, &group.home);
    }

    fn compare_path(
        &mut self,
        path: &RelPath,
        a_node: Option<&'a Node>,
        o_node: Option<&'a Node>,
        h_node: Option<&'a Node>,
        taken_keys: &mut BTreeSet<String>,
    ) {
        let eff_a = match self.trust {
            Trust::Agreed => a_node,
            Trust::ContentOnly => None,
        };

        match (o_node, h_node) {
            (None, None) => unreachable!("handled in compare_group"),

            // Folder on both sides
            (Some(Node::Folder(o_ch)), Some(Node::Folder(h_ch))) => {
                if let Some(Node::Folder(a_ch)) = a_node {
                    self.compare_dir(Some(path), Some(a_ch), Some(o_ch), Some(h_ch));
                } else {
                    // Record agreed Folder before recursing so children can safely
                    // insert into `agreed` under any shuffled action order.
                    self.plan.actions.push(Action::RecordAgreed {
                        path: path.clone(),
                        kind: Some(Kind::Folder),
                    });
                }
            }

            // Absent on outpost, Folder on home
            (None, Some(Node::Folder(h_ch))) => {
                if let Some(Node::Folder(a_ch)) = eff_a {
                    // Outpost deleted folder `path`, Home still has it.
                    if dir_has_edits_vs_agreed(h_ch, a_ch) {
                        // Home edited/added something inside: bring folder back;
                        // Pass 2 deletes unchanged files and fetches the edits.
                        self.plan.actions.push(Action::Fetch {
                            path: path.clone(),
                            kind: Kind::Folder,
                            expected: None,
                        });
                    } else if self.collect_subtree_name_errors(path, h_ch) {
                        // Unresolved NameErrors inside Home's folder block deletion.
                    } else if !h_ch.is_empty() || !a_ch.is_empty() {
                        self.delete_unchanged_dir_children(DeleteSide::Home, path, h_ch, a_ch);
                    } else {
                        self.emit_delete(DeleteSide::Home, path.clone(), Kind::Folder);
                    }
                } else {
                    self.plan.actions.push(Action::Fetch {
                        path: path.clone(),
                        kind: Kind::Folder,
                        expected: None,
                    });
                }
            }

            // Folder on outpost, Absent on home
            (Some(Node::Folder(o_ch)), None) => {
                if let Some(Node::Folder(a_ch)) = eff_a {
                    // Home deleted folder `path`, Outpost still has it.
                    if dir_has_edits_vs_agreed(o_ch, a_ch) {
                        // Outpost edited/added something inside: recreate folder on Home;
                        // Pass 2 trashes unchanged files and offers the edits.
                        self.plan.actions.push(Action::Offer {
                            path: path.clone(),
                            new: Some(Kind::Folder),
                            base: None,
                        });
                    } else if self.collect_subtree_name_errors(path, o_ch) {
                        // Unresolved NameErrors inside Outpost's folder block deletion.
                    } else if !o_ch.is_empty() || !a_ch.is_empty() {
                        self.delete_unchanged_dir_children(DeleteSide::Local, path, o_ch, a_ch);
                    } else {
                        self.emit_delete(DeleteSide::Local, path.clone(), Kind::Folder);
                    }
                } else {
                    self.plan.actions.push(Action::Offer {
                        path: path.clone(),
                        new: Some(Kind::Folder),
                        base: None,
                    });
                }
            }

            // Folder on outpost vs Leaf on home
            (Some(Node::Folder(o_ch)), Some(h)) => {
                let hk = h.kind();
                // Single-side change: Outpost replaced unchanged Leaf `h` with Folder `path`.
                if eff_a.map(Node::kind).as_ref() == Some(&hk) {
                    self.plan.actions.push(Action::Offer {
                        path: path.clone(),
                        new: Some(Kind::Folder),
                        base: Some(hk),
                    });
                    return;
                }
                if self.collect_subtree_name_errors(path, o_ch) {
                    return;
                }
                if let Some(Node::Folder(a_ch)) = eff_a {
                    if self.prune_unchanged_subtree(DeleteSide::Local, path, o_ch, a_ch) {
                        return;
                    }
                    if o_ch.is_empty() {
                        // Outpost made no edits inside `path`: remove empty folder,
                        // no conflict copy.
                        if !a_ch.is_empty() {
                            self.clear_agreed_dir_children(path, a_ch);
                        } else {
                            self.emit_delete(DeleteSide::Local, path.clone(), Kind::Folder);
                        }
                        return;
                    }
                }
                // Conflict: move pruned folder of outpost edits into one conflict-copy folder.
                self.emit_conflict_copy(
                    path,
                    Kind::Folder,
                    short_hash_for_folder(o_ch),
                    taken_keys,
                );
            }

            // Leaf on outpost vs Folder on home
            (Some(o), Some(Node::Folder(h_ch))) => {
                let ok = o.kind();
                // Single-side change: Home replaced unchanged Leaf `o` with Folder `path`.
                if eff_a.map(Node::kind).as_ref() == Some(&ok) {
                    self.plan.actions.push(Action::Fetch {
                        path: path.clone(),
                        kind: Kind::Folder,
                        expected: Some(ok),
                    });
                    return;
                }
                if let Some(Node::Folder(a_ch)) = eff_a {
                    if self.collect_subtree_name_errors(path, h_ch) {
                        return;
                    }
                    if self.prune_unchanged_subtree(DeleteSide::Home, path, h_ch, a_ch) {
                        return;
                    }
                    if h_ch.is_empty() {
                        // Home made no edits inside `path`: delete empty folder on Home,
                        // no conflict copy; Pass 2 offers Leaf `o`.
                        if !a_ch.is_empty() {
                            self.clear_agreed_dir_children(path, a_ch);
                        } else {
                            self.emit_delete(DeleteSide::Home, path.clone(), Kind::Folder);
                        }
                        return;
                    }
                }
                // Conflict: Home's folder keeps `path`, Outpost's leaf becomes a conflict copy.
                let short = short_hash_for_leaf(&ok);
                self.emit_conflict_copy(path, ok, short, taken_keys);
            }

            // Leaf vs Leaf
            (Some(o), Some(h)) => {
                let ok = o.kind();
                let hk = h.kind();
                if ok == hk {
                    if let Some(Node::Folder(a_ch)) = a_node
                        && !a_ch.is_empty()
                    {
                        self.clear_agreed_dir_children(path, a_ch);
                    } else if a_node.map(Node::kind).as_ref() != Some(&ok) {
                        self.plan.actions.push(Action::RecordAgreed {
                            path: path.clone(),
                            kind: Some(ok),
                        });
                    }
                } else if eff_a.map(Node::kind).as_ref() == Some(&ok) {
                    self.plan.actions.push(Action::Fetch {
                        path: path.clone(),
                        kind: hk,
                        expected: Some(ok),
                    });
                } else if eff_a.map(Node::kind).as_ref() == Some(&hk) {
                    self.plan.actions.push(Action::Offer {
                        path: path.clone(),
                        new: Some(ok),
                        base: Some(hk),
                    });
                } else if let (
                    Kind::File {
                        hash: oh,
                        exec: _oe,
                    },
                    Kind::File { hash: hh, exec: he },
                ) = (&ok, &hk)
                    && oh == hh
                {
                    // Same file content, only exec bit differs, and neither side
                    // matches `eff_a`. With a trusted agreed File entry, treat
                    // the exec bit as its own fact: if Home's bit still matches
                    // `agreed`, only the outpost changed it (Offer); otherwise
                    // Home's bit wins (Fetch). Without a trusted agreed File
                    // (including Trust::ContentOnly), Home's bit wins (Fetch),
                    // clearing any stale agreed folder children first.
                    if let Some(Node::File { exec: ae, .. }) = eff_a
                        && he == ae
                    {
                        self.plan.actions.push(Action::Offer {
                            path: path.clone(),
                            new: Some(ok),
                            base: Some(hk),
                        });
                    } else if let Some(Node::Folder(a_ch)) = a_node
                        && !a_ch.is_empty()
                    {
                        self.clear_agreed_dir_children(path, a_ch);
                    } else {
                        self.plan.actions.push(Action::Fetch {
                            path: path.clone(),
                            kind: hk,
                            expected: Some(ok),
                        });
                    }
                } else {
                    let short = short_hash_for_leaf(&ok);
                    self.emit_conflict_copy(path, ok, short, taken_keys);
                }
            }

            // Absent on outpost, Leaf on home
            (None, Some(h)) => {
                let hk = h.kind();
                if eff_a.map(Node::kind).as_ref() == Some(&hk) {
                    self.plan.actions.push(Action::Offer {
                        path: path.clone(),
                        new: None,
                        base: Some(hk),
                    });
                } else if let Some(Node::Folder(a_ch)) = a_node
                    && !a_ch.is_empty()
                {
                    self.clear_agreed_dir_children(path, a_ch);
                } else {
                    self.plan.actions.push(Action::Fetch {
                        path: path.clone(),
                        kind: hk,
                        expected: None,
                    });
                }
            }

            // Leaf on outpost, Absent on home
            (Some(o), None) => {
                let ok = o.kind();
                if eff_a.map(Node::kind).as_ref() == Some(&ok) {
                    self.plan.actions.push(Action::RemoveLocal {
                        path: path.clone(),
                        expected: ok,
                    });
                } else if let Some(Node::Folder(a_ch)) = a_node
                    && !a_ch.is_empty()
                {
                    self.clear_agreed_dir_children(path, a_ch);
                } else {
                    self.plan.actions.push(Action::Offer {
                        path: path.clone(),
                        new: Some(ok),
                        base: None,
                    });
                }
            }
        }
    }

    fn emit_conflict_copy(
        &mut self,
        from: &RelPath,
        expected: Kind,
        short_hash: [u8; 4],
        taken_keys: &mut BTreeSet<String>,
    ) {
        let to = conflict_copy_path(from, self.machine, short_hash, |cand| {
            taken_keys.contains(&fold_key(cand.file_name()))
        });
        taken_keys.insert(fold_key(to.file_name()));
        self.plan.actions.push(Action::ConflictCopy {
            from: from.clone(),
            to,
            expected,
        });
    }

    fn push_name_error(
        &mut self,
        parent: Option<&RelPath>,
        outpost: &[(&Segment, &Node)],
        home: &[(&Segment, &Node)],
    ) {
        let mut set: BTreeSet<RelPath> = BTreeSet::new();
        for (s, _) in outpost {
            set.insert(RelPath::join_opt(parent, s));
        }
        for (s, _) in home {
            set.insert(RelPath::join_opt(parent, s));
        }
        self.plan.name_errors.push(NameError {
            paths: set.into_iter().collect(),
        });
    }

    /// Emits `RecordAgreed { path, kind: None }` for the deepest entries of
    /// `node` (bottom-up so `agreed` stays prefix-closed under any shuffle).
    fn clear_agreed_entry(&mut self, path: &RelPath, node: &Node) {
        match node {
            Node::Folder(ch) if !ch.is_empty() => {
                self.clear_agreed_dir_children(path, ch);
            }
            _ => {
                self.plan.actions.push(Action::RecordAgreed {
                    path: path.clone(),
                    kind: None,
                });
            }
        }
    }

    fn clear_agreed_dir_children(&mut self, parent: &RelPath, dir: &DirMap) {
        for (seg, node) in dir {
            let child = parent.join_segment(seg);
            self.clear_agreed_entry(&child, node);
        }
    }

    fn emit_delete(&mut self, side: DeleteSide, path: RelPath, expected: Kind) {
        match side {
            DeleteSide::Local => self
                .plan
                .actions
                .push(Action::RemoveLocal { path, expected }),
            DeleteSide::Home => self.plan.actions.push(Action::Offer {
                path,
                new: None,
                base: Some(expected),
            }),
        }
    }

    /// Bottom-up removal of unchanged children in `dir` (plus stale `a_dir`
    /// entries absent from `dir`) when the opposite side deleted the enclosing
    /// folder.
    fn delete_unchanged_dir_children(
        &mut self,
        side: DeleteSide,
        parent: &RelPath,
        dir: &DirMap,
        a_dir: &DirMap,
    ) {
        for (seg, a_node) in a_dir {
            let child = parent.join_segment(seg);
            match dir.get(seg) {
                None => self.clear_agreed_entry(&child, a_node),
                Some(Node::Folder(ch)) => {
                    let a_ch = match a_node {
                        Node::Folder(ch) => ch,
                        _ => unreachable!("unchanged dir matches agreed"),
                    };
                    if !ch.is_empty() || !a_ch.is_empty() {
                        self.delete_unchanged_dir_children(side, &child, ch, a_ch);
                    } else {
                        self.emit_delete(side, child, Kind::Folder);
                    }
                }
                Some(leaf) => self.emit_delete(side, child, leaf.kind()),
            }
        }
    }

    /// Prunes unchanged leaves and unchanged empty subfolders from a folder on
    /// `side` that conflicts with a leaf on the opposite side. Returns `true`
    /// if any pruning action was emitted.
    fn prune_unchanged_subtree(
        &mut self,
        side: DeleteSide,
        parent: &RelPath,
        dir: &DirMap,
        a_dir: &DirMap,
    ) -> bool {
        let before = self.plan.actions.len();
        for (seg, node) in dir {
            let Some(a_node) = a_dir.get(seg) else {
                continue;
            };
            let child = parent.join_segment(seg);
            match (node, a_node) {
                (Node::Folder(ch), Node::Folder(a_ch)) => {
                    if ch.is_empty() {
                        if !a_ch.is_empty() {
                            self.clear_agreed_dir_children(&child, a_ch);
                        } else {
                            self.emit_delete(side, child, Kind::Folder);
                        }
                    } else {
                        self.prune_unchanged_subtree(side, &child, ch, a_ch);
                    }
                }
                (leaf, a_leaf) if leaf == a_leaf => {
                    self.emit_delete(side, child, leaf.kind());
                }
                _ => {}
            }
        }
        self.plan.actions.len() > before
    }

    /// Collects all same-tree `NameError`s anywhere inside `dir`. Returns
    /// `true` if at least one `NameError` was found.
    fn collect_subtree_name_errors(&mut self, parent: &RelPath, dir: &DirMap) -> bool {
        let before = self.plan.name_errors.len();
        let mut by_key: BTreeMap<String, Vec<(&Segment, &Node)>> = BTreeMap::new();
        for (seg, node) in dir {
            by_key.entry(seg.fold_key()).or_default().push((seg, node));
        }
        for entries in by_key.values() {
            let bad = entries.len() > 1 || entries.iter().any(|(s, _)| !s.is_nfc());
            if bad {
                let paths = entries
                    .iter()
                    .map(|(s, _)| parent.join_segment(s))
                    .collect();
                self.plan.name_errors.push(NameError { paths });
            } else if let [(seg, Node::Folder(ch))] = entries.as_slice() {
                let child = parent.join_segment(seg);
                self.collect_subtree_name_errors(&child, ch);
            }
        }
        self.plan.name_errors.len() > before
    }
}

/// Returns `true` if `dir` contains any entry that differs from `agreed` (new
/// file/symlink/folder, edited file/symlink, or changed kind). Pure deletions
/// inside `dir` do not count as edits to preserve.
fn dir_has_edits_vs_agreed(dir: &DirMap, agreed: &DirMap) -> bool {
    for (seg, node) in dir {
        match (node, agreed.get(seg)) {
            (Node::Folder(ch), Some(Node::Folder(a_ch))) => {
                if dir_has_edits_vs_agreed(ch, a_ch) {
                    return true;
                }
            }
            (n, Some(a)) if n == a => {}
            _ => return true,
        }
    }
    false
}
