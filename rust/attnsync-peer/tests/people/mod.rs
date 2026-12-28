//! People who work in the folders of two machines, and what must be there afterwards.

use std::collections::{BTreeMap, BTreeSet};
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::time::{Duration, SystemTime};

use attnsync_kernel::{RelPath, conflict_original_path};
use attnsync_sim::Rng;

use crate::pair::{Engine, HOME, OUTPOST, Pair};

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
pub enum Node {
    Folder,
    File { hash: [u8; 32], exec: bool },
    Link(String),
}

impl std::fmt::Debug for Node {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Node::Folder => write!(f, "folder"),
            Node::File { hash, exec } => {
                let hash = blake3::Hash::from_bytes(*hash).to_hex();
                write!(f, "file {}{}", &hash[..8], if *exec { " +x" } else { "" })
            }
            Node::Link(target) => write!(f, "link to {target}"),
        }
    }
}

pub type Tree = BTreeMap<String, Node>;

#[derive(Clone, Copy, Debug)]
pub enum How {
    /// As most editors save.
    RenameOver,
    InPlace,
}

/// What a person does.
#[derive(Clone, Debug)]
pub enum Act {
    /// The bytes come from `what`.
    Write {
        path: String,
        what: String,
        len: usize,
        how: How,
    },
    Delete(String),
    Move(String, String),
    /// To a new name.
    Copy(String, String),
    MakeFolder(String),
    SetExec(String, bool),
    Link(String, String),
    /// Gives a file another time and nothing else.
    Touch(String),
}

pub fn bytes(what: &str, len: usize) -> Vec<u8> {
    let mut bytes = vec![0; len];
    blake3::Hasher::new_derive_key(what)
        .finalize_xof()
        .fill(&mut bytes);
    bytes
}

pub fn parent(path: &str) -> Option<&str> {
    path.rsplit_once('/').map(|(parent, _)| parent)
}

pub fn is_under(path: &str, folder: &str) -> bool {
    path.strip_prefix(folder)
        .is_some_and(|rest| rest.starts_with('/'))
}

pub fn is_at_or_under(path: &str, top: &str) -> bool {
    path == top || is_under(path, top)
}

/// The path itself, and then each folder it is in.
pub fn upwards(path: &str) -> impl Iterator<Item = &str> {
    std::iter::successors(Some(path), |path| parent(path))
}

/// What the act makes of a folder. It says nothing about any engine.
pub fn act_on_tree(tree: &mut Tree, act: &Act) {
    let make_parents = |tree: &mut Tree, path: &str| {
        for folder in upwards(path).skip(1) {
            tree.insert(folder.to_owned(), Node::Folder);
        }
    };
    match act {
        Act::Write {
            path, what, len, ..
        } => {
            make_parents(tree, path);
            let exec = matches!(tree.get(path), Some(Node::File { exec: true, .. }));
            let hash = *blake3::hash(&bytes(what, *len)).as_bytes();
            tree.insert(path.clone(), Node::File { hash, exec });
        }
        Act::Delete(path) => tree.retain(|other, _| !is_at_or_under(other, path)),
        Act::Move(from, to) => {
            make_parents(tree, to);
            let moved: Vec<String> = tree
                .keys()
                .filter(|path| is_at_or_under(path, from))
                .cloned()
                .collect();
            for path in moved {
                let node = tree.remove(&path).unwrap();
                tree.insert(format!("{to}{}", &path[from.len()..]), node);
            }
        }
        Act::Copy(from, to) => {
            make_parents(tree, to);
            tree.insert(to.clone(), tree[from].clone());
        }
        Act::MakeFolder(path) => {
            make_parents(tree, path);
            tree.insert(path.clone(), Node::Folder);
        }
        Act::SetExec(path, on) => match tree.get_mut(path) {
            Some(Node::File { exec, .. }) => *exec = *on,
            other => panic!("{path} is {other:?}"),
        },
        Act::Link(path, target) => {
            make_parents(tree, path);
            tree.insert(path.clone(), Node::Link(target.clone()));
        }
        Act::Touch(_) => {}
    }
}

pub fn act_on_disk(root: &Path, act: &Act, time: SystemTime) {
    let make_parents = |path: &Path| std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    let set_time = |path: &Path| {
        let file = std::fs::File::open(path).unwrap();
        file.set_modified(time).unwrap();
    };
    match act {
        Act::Write {
            path,
            what,
            len,
            how,
        } => {
            let path = root.join(path);
            make_parents(&path);
            match how {
                How::InPlace => {
                    std::fs::write(&path, bytes(what, *len)).unwrap();
                    set_time(&path);
                }
                How::RenameOver => {
                    // No engine syncs a name like this.
                    let new = path.with_file_name(".new.tmp.1");
                    std::fs::write(&new, bytes(what, *len)).unwrap();
                    if let Ok(old) = std::fs::symlink_metadata(&path)
                        && old.is_file()
                    {
                        std::fs::set_permissions(&new, old.permissions()).unwrap();
                    }
                    set_time(&new);
                    std::fs::rename(new, path).unwrap();
                }
            }
        }
        Act::Delete(path) => {
            let path = root.join(path);
            if std::fs::symlink_metadata(&path).unwrap().is_dir() {
                std::fs::remove_dir_all(path).unwrap();
            } else {
                std::fs::remove_file(path).unwrap();
            }
        }
        Act::Move(from, to) => {
            make_parents(&root.join(to));
            std::fs::rename(root.join(from), root.join(to)).unwrap();
        }
        Act::Copy(from, to) => {
            let to = root.join(to);
            make_parents(&to);
            std::fs::copy(root.join(from), &to).unwrap();
            set_time(&to);
        }
        Act::MakeFolder(path) => std::fs::create_dir_all(root.join(path)).unwrap(),
        Act::SetExec(path, on) => {
            let mode = if *on { 0o755 } else { 0o644 };
            let mode = std::fs::Permissions::from_mode(mode);
            std::fs::set_permissions(root.join(path), mode).unwrap();
        }
        Act::Link(path, target) => {
            let path = root.join(path);
            make_parents(&path);
            if std::fs::symlink_metadata(&path).is_ok() {
                std::fs::remove_file(&path).unwrap();
            }
            std::os::unix::fs::symlink(target, path).unwrap();
        }
        Act::Touch(path) => set_time(&root.join(path)),
    }
}

pub fn read_node(path: &Path) -> Option<Node> {
    let meta = std::fs::symlink_metadata(path).ok()?;
    Some(if meta.is_dir() {
        Node::Folder
    } else if meta.is_symlink() {
        let target = std::fs::read_link(path).ok()?;
        Node::Link(target.to_str().unwrap().to_owned())
    } else {
        Node::File {
            hash: *blake3::hash(&std::fs::read(path).ok()?).as_bytes(),
            exec: meta.permissions().mode() & 0o100 != 0,
        }
    })
}

/// The paths that are not the same on both machines.
pub fn what_differs(pair: &Pair) -> Vec<String> {
    let [home, outpost] = [HOME, OUTPOST].map(|side| read_tree(&pair.root(side)));
    let paths: BTreeSet<&String> = home.keys().chain(outpost.keys()).collect();
    let differ = paths
        .into_iter()
        .filter(|path| home.get(*path) != outpost.get(*path));
    differ.cloned().collect()
}

/// What a person sees in the folder.
/// What no engine syncs.
pub fn is_ignored(name: &str) -> bool {
    let is_temporary = name
        .strip_prefix('.')
        .is_some_and(|rest| rest.contains(".tmp."));
    is_temporary || name.starts_with(".seed-transfer-") || name == ".DS_Store"
}

/// Those of `paths` that are not the same on the two machines.
pub fn not_the_same<'a>(pair: &Pair, paths: impl IntoIterator<Item = &'a String>) -> Vec<String> {
    let differ = paths.into_iter().filter(|path| {
        let [home, outpost] = [HOME, OUTPOST].map(|side| read_node(&pair.root(side).join(path)));
        home != outpost
    });
    differ.cloned().collect()
}

pub fn read_tree(root: &Path) -> Tree {
    read_part(root, "")
}

/// What is at `top` and below it. Nothing for `top` is all of the folder.
pub fn read_part(root: &Path, top: &str) -> Tree {
    let mut tree = Tree::new();
    if !top.is_empty() {
        let Some(node) = read_node(&root.join(top)) else {
            return tree;
        };
        let is_folder = node == Node::Folder;
        tree.insert(top.to_owned(), node);
        if !is_folder {
            return tree;
        }
    }
    let mut folders = vec![top.to_owned()];
    while let Some(folder) = folders.pop() {
        // While the engines work, something can go while this looks at it.
        let Ok(entries) = std::fs::read_dir(root.join(&folder)) else {
            assert!(!folder.is_empty(), "no folder {root:?}");
            continue;
        };
        for entry in entries {
            let name = entry.unwrap().file_name().into_string().unwrap();
            if is_ignored(&name) || (folder.is_empty() && name == ".attn") {
                continue;
            }
            let path = if folder.is_empty() {
                name
            } else {
                format!("{folder}/{name}")
            };
            let Some(node) = read_node(&root.join(&path)) else {
                continue;
            };
            if node == Node::Folder {
                folders.push(path.clone());
            }
            tree.insert(path, node);
        }
    }
    tree
}

pub fn read_both(pair: &Pair, top: &str) -> Tree {
    let [home, outpost] = [HOME, OUTPOST].map(|side| read_part(&pair.root(side), top));
    assert!(
        home == outpost,
        "the two machines do not have the same: {:?}",
        what_differs(pair)
    );
    home
}

/// How the two machines changed a folder that was the same on both.
pub struct Changes<'a> {
    pub before: &'a Tree,
    pub after: [&'a Tree; 2],
}

impl Changes<'_> {
    fn paths(&self) -> BTreeSet<&String> {
        let [home, outpost] = self.after;
        let all = self.before.keys().chain(home.keys());
        all.chain(outpost.keys()).collect()
    }

    fn has_changed(&self, side: usize, path: &str) -> bool {
        self.after[side].get(path) != self.before.get(path)
    }

    /// The paths that both sides changed, and not to the same.
    fn conflicts(&self) -> BTreeSet<String> {
        let [home, outpost] = self.after;
        let differ = self.paths().into_iter().filter(|path| {
            home.get(*path) != outpost.get(*path)
                && self.has_changed(HOME, path)
                && self.has_changed(OUTPOST, path)
        });
        differ.cloned().collect()
    }

    /// Whether the two engines should end with the same. [`where_the_engines_differ`] says why
    /// not.
    fn are_comparable(&self) -> bool {
        let is_link = |tree: &Tree, path: &str| matches!(tree.get(path), Some(Node::Link(_)));
        let content = |tree: &Tree, path: &str| match tree.get(path) {
            Some(Node::File { hash, .. }) => Some(*hash),
            _ => None,
        };
        let one_changed_only_the_bit = |path: &str| {
            let before = content(self.before, path);
            (0..2).any(|side| {
                self.has_changed(side, path)
                    && before.is_some()
                    && content(self.after[side], path) == before
            })
        };
        let differ_in_the_bit = |path: &str| {
            let [home, outpost] = self.after.map(|tree| content(tree, path));
            home.is_some() && home == outpost
        };
        // One side deleted the file, the other has an empty folder instead.
        let is_gone_or_empty_folder = |path: &str| {
            content(self.before, path).is_some()
                && self.after.iter().any(|tree| !tree.contains_key(path))
                && self.after.iter().all(|tree| {
                    let mut at = tree.iter().filter(|(other, _)| is_at_or_under(other, path));
                    at.all(|(_, node)| *node == Node::Folder)
                })
        };
        // One side deleted the folder, the other has a file instead.
        let is_gone_folder_or_file = |path: &str| {
            self.before.get(path) == Some(&Node::Folder)
                && self.after.iter().any(|tree| !tree.contains_key(path))
        };
        // One side has no file there, but has a new one with the bytes that the other put there.
        let is_taken_for_moved = |path: &str| {
            (0..2).any(|side| {
                let (one, other) = (self.after[side], self.after[1 - side]);
                let there = content(other, path);
                let mut new = one.keys().filter(|new| self.has_changed(side, new));
                !one.contains_key(path)
                    && there.is_some()
                    && new.any(|new| content(one, new) == there)
            })
        };
        let of_conflicts = self.conflicts().iter().all(|path| {
            let all = [self.before, self.after[HOME], self.after[OUTPOST]];
            !all.iter().any(|tree| is_link(tree, path))
                && !one_changed_only_the_bit(path)
                && !differ_in_the_bit(path)
                && !is_gone_or_empty_folder(path)
                && !is_taken_for_moved(path)
                && !is_gone_folder_or_file(path)
        });
        // One side puts a file where the folder was in which the other one works.
        let works_in_it = |side: usize, folder: &str| {
            let mut paths = self.paths().into_iter();
            paths.any(|path| is_under(path, folder) && self.has_changed(side, path))
        };
        let of_folders = (0..2).all(|side| {
            self.before.iter().all(|(path, was)| {
                let now = self.after[side].get(path);
                *was != Node::Folder
                    || matches!(now, None | Some(Node::Folder))
                    || !works_in_it(1 - side, path)
            })
        });
        of_conflicts && of_folders
    }
}

/// What is at one name in a folder, or was: a path below the name, empty for the name itself.
pub type Version = Vec<(String, Node)>;

/// What there is in the end, with a conflict taken as one: whatever is at its name and in its
/// conflict copies, in no order.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Ending {
    plain: Tree,
    of_conflicts: BTreeMap<String, Version>,
}

impl Ending {
    fn without_folders(mut self) -> Self {
        self.plain.retain(|_, node| *node != Node::Folder);
        for nodes in self.of_conflicts.values_mut() {
            nodes.retain(|(_, node)| *node != Node::Folder);
        }
        self
    }

    /// Whether all that `tree` has must be there, under whatever name, and all that is missing
    /// is new since `before`.
    fn only_lacks_new(&self, tree: &Tree, before: &Tree) -> bool {
        let plain = self.plain.iter();
        let mut missing: Vec<(String, &Node)> =
            plain.map(|(path, node)| (path.clone(), node)).collect();
        for (name, nodes) in &self.of_conflicts {
            missing.extend(
                nodes
                    .iter()
                    .map(|(below, node)| (format!("{name}{below}"), node)),
            );
        }
        let (at_its_name, elsewhere): (Vec<_>, Vec<_>) = leaves(tree)
            .into_iter()
            .partition(|(path, node)| missing.contains(&(path.clone(), node)));
        for (path, node) in at_its_name.iter().chain(&elsewhere) {
            let same = missing
                .iter()
                .position(|missing| *missing == (path.clone(), node));
            let same = same.or_else(|| missing.iter().position(|(_, missing)| *missing == node));
            let Some(same) = same else {
                return false;
            };
            missing.remove(same);
        }
        let is_new = |(path, node): &(String, &Node)| before.get(path) != Some(*node);
        !missing.is_empty() && missing.iter().all(is_new)
    }
}

/// Go has all that it should have but for a version that one of the two people had just made.
/// It does so now and then, and nobody repairs it (seed s-mf868n). The story is in it.
#[derive(Debug)]
pub struct GoLost(pub String);

/// What `tree` has at `name` and below it.
pub fn version(tree: &Tree, name: &str) -> Version {
    let version = part(tree, name).into_iter();
    version
        .map(|(path, node)| (path[name.len()..].to_owned(), node))
        .collect()
}

pub fn original(path: &str) -> Option<String> {
    let path = RelPath::parse(path).unwrap();
    conflict_original_path(&path).map(|path| path.as_str().to_owned())
}

/// The conflict that has `path`: at its name, in a conflict copy, or in a folder that is one of
/// those. And where it is in that folder.
pub fn conflict_of<'a>(path: &'a str, conflicts: &BTreeSet<String>) -> Option<(String, &'a str)> {
    let mut all = upwards(path).map(|at| {
        let name = original(at).unwrap_or_else(|| at.to_owned());
        (name, &path[at.len()..])
    });
    all.find(|(name, _)| conflicts.contains(name))
}

pub fn result(tree: &Tree, conflicts: &BTreeSet<String>) -> Ending {
    let mut result = Ending::default();
    for (path, node) in tree {
        if let Some((name, below)) = conflict_of(path, conflicts) {
            let of_conflict = result.of_conflicts.entry(name).or_default();
            of_conflict.push((below.to_owned(), node.clone()));
        } else {
            result.plain.insert(path.clone(), node.clone());
        }
    }
    for nodes in result.of_conflicts.values_mut() {
        nodes.sort();
    }
    result
}

pub fn leaves(tree: &Tree) -> Tree {
    let leaves = tree.iter().filter(|(_, node)| **node != Node::Folder);
    leaves
        .map(|(path, node)| (path.clone(), node.clone()))
        .collect()
}

/// What an act of a person can wait for, see [`Pair::wait_seen`], and the paths of all else.
#[derive(Default)]
pub struct Seen {
    pub files: BTreeMap<String, Option<blake3::Hash>>,
    pub others: Vec<String>,
}

impl Seen {
    pub fn add(&mut self, changes: &Changes, side: usize) {
        for path in changes.paths() {
            if !changes.has_changed(side, path) {
                continue;
            }
            let hash = |tree: &Tree| match tree.get(path) {
                Some(Node::File { hash, .. }) => Some(*hash),
                _ => None,
            };
            let (before, now) = (hash(changes.before), hash(changes.after[side]));
            if !changes.after[side].contains_key(path) {
                self.files.insert(path.clone(), None);
            } else if now.is_some() && now != before {
                self.files
                    .insert(path.clone(), now.map(blake3::Hash::from_bytes));
            } else {
                self.others.push(path.clone());
            }
        }
    }
}

/// This engine waits 20 s before it believes that more files than this are gone, see
/// `MASS_DELETE_DELAY`.
pub const GONE_AT_ONCE: usize = 10;

/// Both sides draw from the same few names, so that they meet.
pub const NAMES: [&str; 7] = ["a.md", "b.md", "c", "e.tar.gz", ".hidden", "sub", "deep"];

pub struct Person<'a> {
    rng: &'a mut Rng,
    group: &'a str,
    before: &'a Tree,
    /// What the other side has changed. Without a preference for it, the two hardly ever meet
    /// in a folder that one of them deletes.
    near: BTreeSet<String>,
    /// Makes no two contents the same.
    written: &'a mut u32,
    /// Only one new file of a round is empty, see "edit, delete and the same elsewhere".
    may_be_empty: &'a mut bool,
    run: u64,
}

impl Person<'_> {
    fn pick(&mut self, from: &[String]) -> Option<String> {
        (!from.is_empty()).then(|| from[self.rng.index(from.len())].clone())
    }

    /// One of `from`, if possible at, above or below something that the other side changed.
    fn pick_near(&mut self, from: &[String]) -> Option<String> {
        let is_near = |path: &&String| {
            let mut near = self.near.iter();
            near.any(|near| is_at_or_under(near, path) || is_under(path, near))
        };
        let near: Vec<String> = from.iter().filter(is_near).cloned().collect();
        self.pick(if near.is_empty() { from } else { &near })
    }

    fn write(&mut self, path: String) -> Act {
        *self.written += 1;
        // To write nothing into an empty file is only a touch.
        let is_empty = matches!(self.before.get(&path), Some(Node::File { hash, .. })
            if *hash == *blake3::hash(b"").as_bytes());
        let len = match self.rng.below(12) {
            0 if !is_empty && std::mem::take(self.may_be_empty) => 0,
            1 => (128 << 10) - 1 + self.rng.index(3),
            2 => 300_000,
            _ => 1 + self.rng.index(3_000),
        };
        Act::Write {
            path,
            what: format!("{:x} {}", self.run, self.written),
            len,
            how: if self.rng.chance(50) {
                How::RenameOver
            } else {
                How::InPlace
            },
        }
    }

    /// One thing that someone does in the group, in one act or two.
    fn acts(&mut self, tree: &Tree) -> Vec<Act> {
        let of_kind = |is: fn(&Node) -> bool| -> Vec<String> {
            let paths = tree.iter().filter(|(_, node)| is(node));
            paths.map(|(path, _)| path.clone()).collect()
        };
        let files = of_kind(|node| matches!(node, Node::File { .. }));
        let links = of_kind(|node| matches!(node, Node::Link(_)));
        let mut parents = of_kind(|node| *node == Node::Folder);
        // Not the folder of the group.
        let folders: Vec<String> = parents
            .iter()
            .filter(|p| *p != self.group)
            .cloned()
            .collect();
        if parents.is_empty() {
            parents.push(self.group.to_owned());
        }
        let parent = self.pick(&parents).unwrap();
        let new = format!("{parent}/{}", NAMES[self.rng.index(NAMES.len())]);
        let is_free = !tree.contains_key(&new);
        let file = self.pick_near(&files);
        let folder = self.pick_near(&folders);
        let acts = match (self.rng.below(100), file, folder) {
            (0..30, Some(file), _) => Some(vec![self.write(file)]),
            (30..40, Some(file), _) => Some(vec![Act::Delete(file)]),
            (40..52, Some(file), _) if tree.get(&new) != Some(&Node::Folder) && file != new => {
                Some(vec![Act::Move(file, new.clone())])
            }
            (52..58, _, Some(folder)) if is_free && !is_under(&new, &folder) => {
                Some(vec![Act::Move(folder, new.clone())])
            }
            (58..64, _, Some(folder)) => Some(vec![Act::Delete(folder)]),
            (64..69, Some(file), _) => {
                let inside = self.write(format!("{file}/a.md"));
                Some(vec![Act::Delete(file), inside])
            }
            (69..73, _, Some(folder)) => {
                let instead = self.write(folder.clone());
                Some(vec![Act::Delete(folder), instead])
            }
            (73..80, Some(file), _) => {
                let on = !matches!(tree[&file], Node::File { exec: true, .. });
                Some(vec![Act::SetExec(file, on)])
            }
            (88..94, Some(file), _) if is_free && tree.get(&file) == self.before.get(&file) => {
                Some(vec![Act::Copy(file, new.clone())])
            }
            (80..84, ..) if is_free => Some(vec![Act::MakeFolder(new.clone())]),
            (84..88, ..) if is_free || links.contains(&new) => {
                *self.written += 1;
                Some(vec![Act::Link(
                    new.clone(),
                    format!("no file {}", self.written),
                )])
            }
            _ => None,
        };
        acts.unwrap_or_else(|| {
            let is_folder = tree.get(&new) == Some(&Node::Folder);
            let path = if is_folder || links.contains(&new) {
                format!("{parent}/new {}", self.written)
            } else {
                new
            };
            vec![self.write(path)]
        })
    }

    /// What one side does in a round, and what its folder is like then.
    fn some_acts(&mut self, before: &Tree) -> (Vec<Act>, Tree) {
        let (mut done, mut tree) = (Vec::new(), before.clone());
        // A new group begins with more, so that there are folders with files in them to meet in.
        let least = if before.is_empty() { 4 } else { 1 };
        for _ in 0..least + self.rng.below(3) {
            let acts = self.acts(&tree);
            for act in &acts {
                act_on_tree(&mut tree, act);
            }
            // The folders above the group are nobody's to change.
            tree.retain(|path, _| is_at_or_under(path, self.group));
            done.extend(acts);
        }
        (done, tree)
    }
}

/// What the two sides do in one group.
pub struct Turn {
    group: String,
    before: Tree,
    acts: [Vec<Act>; 2],
    after: [Tree; 2],
}

impl Turn {
    fn changes(&self) -> Changes<'_> {
        Changes {
            before: &self.before,
            after: self.after.each_ref(),
        }
    }

    /// Whether the files of the same bytes, those that someone copies and, if both sides do
    /// something, those from earlier rounds, stay as they are. If one of them goes, Go can take
    /// another for it, see "edit, delete and the same elsewhere".
    fn leaves_same_bytes_alone(&self) -> bool {
        let content = |path: &String| match self.before.get(path) {
            Some(Node::File { hash, .. }) => Some(*hash),
            _ => None,
        };
        let copied = self.acts.iter().flatten().filter_map(|act| match act {
            Act::Copy(from, _) => content(from),
            _ => None,
        });
        let mut same: BTreeSet<[u8; 32]> = copied.collect();
        if self.acts.iter().all(|acts| !acts.is_empty()) {
            let mut seen = BTreeSet::new();
            let twice = self.before.keys().filter_map(content);
            same.extend(twice.filter(|hash| !seen.insert(*hash)));
        }
        let changes = self.changes();
        self.before.keys().all(|path| {
            content(path).is_none_or(|hash| !same.contains(&hash))
                || (0..2).all(|side| !changes.has_changed(side, path))
        })
    }

    fn gone(&self, side: usize) -> usize {
        let after = &self.after[side];
        let gone = self.before.keys().filter(|path| !after.contains_key(*path));
        gone.count()
    }
}

/// When people work, which decides who can.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum When {
    /// One side in each group. If it were both, it would depend on the moment what they see of
    /// each other.
    Connected,
    /// Both sides, in the same groups.
    Apart,
    /// The Go engine has ended and this one has not begun. Only the home: the index tells the
    /// outpost what both had of the files that the outpost has not changed. What the outpost
    /// deleted would come back, and what it edited would get a conflict copy (F5).
    AfterGo,
}

pub fn draw_turn(
    rng: &mut Rng,
    group: &str,
    before: &Tree,
    when: When,
    written: &mut u32,
    may_be_empty: &mut bool,
    run: u64,
) -> Turn {
    let mut turn = Turn {
        group: group.to_owned(),
        before: before.clone(),
        acts: Default::default(),
        after: [before.clone(), before.clone()],
    };
    let both = when == When::Apart && rng.chance(65);
    let one = if when == When::AfterGo {
        HOME
    } else {
        rng.index(2)
    };
    let mut person = Person {
        rng,
        group,
        before,
        near: BTreeSet::new(),
        written,
        may_be_empty,
        run,
    };
    for side in 0..2 {
        if both || side == one {
            (turn.acts[side], turn.after[side]) = person.some_acts(before);
            if person.rng.chance(60) {
                let after = &turn.after[side];
                let all = before.keys().chain(after.keys());
                let changed = all.filter(|path| before.get(*path) != after.get(*path));
                person.near = changed.cloned().collect();
            }
        }
    }
    if both && person.rng.chance(8) {
        // They do the very same.
        turn.acts[OUTPOST] = turn.acts[HOME].clone();
        turn.after[OUTPOST] = turn.after[HOME].clone();
    }
    turn
}

pub fn part(tree: &Tree, group: &str) -> Tree {
    let part = tree.iter().filter(|(path, _)| is_at_or_under(path, group));
    part.map(|(path, node)| (path.clone(), node.clone()))
        .collect()
}

pub struct Run {
    /// Which operations: it is in every content that somebody writes.
    seed: u64,
    rng: Rng,
    /// One for each engine.
    pub pairs: Vec<Pair>,
    /// What the machines have. In a conflict the engines have another version at the name, and
    /// this is what our own engine has.
    pub now: Tree,
    /// The conflicts that nobody has cleared away, and what must be there.
    conflicts: BTreeSet<String>,
    expected: Ending,
    written: u32,
    pub acts: usize,
    pub had_conflicts: usize,
}

impl Run {
    /// All pairs have `now`.
    pub fn new(seed: u64, pairs: Vec<Pair>, now: Tree) -> Self {
        Self {
            seed,
            rng: Rng::new(seed),
            pairs,
            expected: result(&now, &BTreeSet::new()),
            now,
            conflicts: BTreeSet::new(),
            written: 0,
            acts: 0,
            had_conflicts: 0,
        }
    }

    /// Lets people work in each of `groups`, which are folders, and then all come to rest. After
    /// an error this engine is as it must be, and Go's folders are of no more use.
    pub fn round(&mut self, groups: &[String], when: When, time: SystemTime) -> Result<(), GoLost> {
        let turns = self.draw(groups, when);
        let newer = self.rng.index(2);
        self.play(&turns, when, time, newer)
    }

    fn draw(&mut self, groups: &[String], when: When) -> Vec<Turn> {
        let mut left = [GONE_AT_ONCE; 2];
        let mut may_be_empty = true;
        let mut turns = Vec::new();
        for group in groups {
            let before = part(&self.now, group);
            let has_conflict = self.conflicts.iter().any(|path| is_under(path, group));
            // The two engines have another version at the name of a conflict, so nobody goes on
            // with it. Someone may clear all of it away.
            let turn = if has_conflict {
                let mut turn = Turn {
                    group: group.clone(),
                    before: before.clone(),
                    acts: Default::default(),
                    after: [before.clone(), before],
                };
                if self.rng.chance(50) {
                    let side = self.rng.index(2);
                    turn.acts[side].push(Act::Delete(group.clone()));
                    turn.after[side].clear();
                }
                Some(turn)
            } else {
                let tries = std::iter::repeat_with(|| {
                    draw_turn(
                        &mut self.rng,
                        group,
                        &before,
                        when,
                        &mut self.written,
                        &mut may_be_empty,
                        self.seed,
                    )
                });
                tries.take(50).find(|turn| {
                    turn.changes().are_comparable()
                        && turn.leaves_same_bytes_alone()
                        && (0..2).all(|side| turn.gone(side) <= left[side])
                })
            };
            let turn = turn.filter(|turn| (0..2).all(|side| turn.gone(side) <= left[side]));
            if let Some(turn) = turn {
                for (side, left) in left.iter_mut().enumerate() {
                    *left -= turn.gone(side);
                    self.acts += turn.acts[side].len();
                }
                if !has_conflict {
                    self.had_conflicts += turn.changes().conflicts().len();
                }
                turns.push(turn);
            }
        }
        turns
    }

    /// People do what `turns` say, and then all come to rest.
    fn play(
        &mut self,
        turns: &[Turn],
        when: When,
        time: SystemTime,
        newer: usize,
    ) -> Result<(), GoLost> {
        let mut seen = [Seen::default(), Seen::default()];
        let mut names = Vec::new();
        for turn in turns {
            let changes = turn.changes();
            for (side, seen) in seen.iter_mut().enumerate() {
                seen.add(&changes, side);
            }
            self.expect(turn, &mut names);
        }
        for pair in &mut self.pairs {
            pair.empty_trash_of_go();
            if when != When::Connected {
                pair.disconnect();
            }
            for (n, turn) in turns.iter().enumerate() {
                for side in [HOME, OUTPOST] {
                    let later = if side == newer { 500 } else { 0 };
                    let time = time + Duration::from_secs(later + n as u64);
                    for act in &turn.acts[side] {
                        act_on_disk(&pair.root(side), act, time);
                    }
                }
            }
            if when != When::Connected {
                pair.connect_all_seen();
            } else {
                for side in [HOME, OUTPOST] {
                    pair.wait_seen(side, &seen[side].files);
                }
                for side in [HOME, OUTPOST] {
                    pair.wait_seen(1 - side, &seen[side].files);
                }
            }
            pair.rest(|pair| not_the_same(pair, seen.iter().flat_map(|seen| &seen.others)));
        }
        let mut result = Ok(());
        for turn in turns {
            let all = self.pairs.iter();
            let all = all.map(|pair| (pair.engine(), read_both(pair, &turn.group)));
            let all: Vec<(Engine, Tree)> = all.collect();
            // The other groups are looked at too.
            result = result.and(self.compare(turn, &all, &names));
            self.now
                .retain(|path, _| !is_at_or_under(path, &turn.group));
            self.now.extend(self.ours(all));
        }
        result
    }

    /// Of our own engine if it runs, or else of the only one.
    fn ours(&self, mut all: Vec<(Engine, Tree)>) -> Tree {
        let ours = all
            .iter()
            .position(|(engine, _)| *engine == Engine::Attnsync);
        all.swap_remove(ours.unwrap_or(0)).1
    }

    /// Compares all of the folders, also where nobody did anything.
    pub fn check_all(&self) {
        let now = result(&self.now, &self.conflicts);
        for pair in &self.pairs {
            let all = read_both(pair, "");
            assert!(
                result(&all, &self.conflicts) == now,
                "{:?} changed what nobody touched: {:?}",
                pair.engine(),
                (all.iter()
                    .filter(|(path, node)| self.now.get(*path) != Some(node)))
                .map(|(path, _)| path)
                .chain(self.now.keys().filter(|path| !all.contains_key(*path)))
                .collect::<Vec<_>>()
            );
        }
    }

    /// Folders with a few files each, none inside another, in which people can work.
    /// `is_good` says so for what is in one.
    pub fn draw_groups(&mut self, count: usize, is_good: impl Fn(&Tree) -> bool) -> Vec<String> {
        let folders = self.now.iter().filter(|(_, node)| **node == Node::Folder);
        let mut folders: Vec<String> = folders.map(|(path, _)| path.clone()).collect();
        let mut groups: Vec<String> = Vec::new();
        while groups.len() < count && !folders.is_empty() {
            let folder = folders.swap_remove(self.rng.index(folders.len()));
            let is_apart =
                |group: &String| !is_at_or_under(group, &folder) && !is_under(&folder, group);
            if groups.iter().all(is_apart) && is_good(&part(&self.now, &folder)) {
                groups.push(folder);
            }
        }
        groups
    }

    /// The folder with the most files that has no conflict in it, and how many it has.
    pub fn largest_folder(&self) -> (String, usize) {
        let mut files: BTreeMap<&str, usize> = BTreeMap::new();
        for (path, node) in &self.now {
            if matches!(node, Node::File { .. }) {
                for folder in upwards(path).skip(1) {
                    *files.entry(folder).or_default() += 1;
                }
            }
        }
        let has_none = |folder: &str| !self.conflicts.iter().any(|path| is_under(path, folder));
        let largest = files.into_iter().filter(|(folder, _)| has_none(folder));
        let (folder, count) = largest.max_by_key(|(_, count)| *count).unwrap();
        (folder.to_owned(), count)
    }

    /// While the machines are apart, the home gives a folder another name. Returns how many
    /// bytes went over each stream until all had it.
    pub fn move_while_apart(&mut self, from: &str, to: &str) -> Vec<(Engine, u64)> {
        let before = self.now.clone();
        let act = Act::Move(from.to_owned(), to.to_owned());
        act_on_tree(&mut self.now, &act);
        let mut seen = Seen::default();
        let changes = Changes {
            before: &before,
            after: [&self.now, &before],
        };
        seen.add(&changes, HOME);
        self.expected = result(&self.now, &self.conflicts);
        let all = self.pairs.iter_mut().map(|pair| {
            pair.disconnect();
            act_on_disk(&pair.root(HOME), &act, SystemTime::now());
            pair.wait_seen(HOME, &seen.files);
            let carried = pair.carried();
            pair.connect();
            pair.wait_seen(OUTPOST, &seen.files);
            pair.rest(|pair| not_the_same(pair, &seen.others));
            (pair.engine(), pair.carried() - carried)
        });
        all.collect()
    }

    /// Notes what must be in the group afterwards, and in `names` what this engine must have at
    /// the name of each new conflict: the home's version, or an edit if the home deleted it.
    fn expect(&mut self, turn: &Turn, names: &mut Vec<(String, Node)>) {
        if turn.acts.iter().all(Vec::is_empty) {
            return;
        }
        let changes = turn.changes();
        let is_elsewhere = |path: &String| !is_at_or_under(path, &turn.group);
        self.conflicts.retain(is_elsewhere);
        self.expected.plain.retain(|path, _| is_elsewhere(path));
        self.expected
            .of_conflicts
            .retain(|path, _| is_elsewhere(path));
        let conflicts = changes.conflicts();
        let [home, outpost] = changes.after;
        for path in changes.paths() {
            if conflict_of(path, &conflicts).is_some() {
                continue;
            }
            let side = if changes.has_changed(HOME, path) {
                home
            } else {
                outpost
            };
            if let Some(node) = side.get(path) {
                self.expected.plain.insert(path.clone(), node.clone());
            }
        }
        for name in conflicts {
            let mut nodes = [version(home, &name), version(outpost, &name)].concat();
            nodes.sort();
            self.expected.of_conflicts.insert(name.clone(), nodes);
            let first = if home.contains_key(&name) {
                home
            } else {
                outpost
            };
            names.extend(part(first, &name));
            self.conflicts.insert(name);
        }
    }

    fn go_knows(&self, group: &str) -> String {
        let go = self.pairs.iter().filter(|pair| pair.engine() == Engine::Go);
        go.map(|pair| pair.go_knows(group)).collect()
    }

    fn compare(
        &self,
        turn: &Turn,
        all: &[(Engine, Tree)],
        names: &[(String, Node)],
    ) -> Result<(), GoLost> {
        let of_group = |path: &String| is_at_or_under(path, &turn.group);
        let expected = Ending {
            plain: part(&self.expected.plain, &turn.group),
            of_conflicts: (self.expected.of_conflicts.iter())
                .filter(|(path, _)| of_group(path))
                .map(|(path, nodes)| (path.clone(), nodes.clone()))
                .collect(),
        }
        .without_folders();
        let story = || {
            let [home, outpost] = &turn.acts;
            format!(
                "in {}\nbefore: {:#?}\nthe home did: {home:#?}\nthe outpost did: {outpost:#?}\n\
                 now: {all:#?}",
                turn.group, turn.before
            )
        };
        let of = |tree| result(tree, &self.conflicts);
        let (ours, go): (Vec<_>, Vec<_>) = all
            .iter()
            .partition(|(engine, _)| *engine == Engine::Attnsync);
        // This engine comes first, so that it is judged also where Go is not as it should be.
        for (_, ours) in &ours {
            // An empty folder may stay or go, if the other side did something in it. But both
            // engines must do the same, see below.
            assert!(
                of(ours).without_folders() == expected,
                "attnsync has other files, {}",
                story()
            );
            for (path, node) in names.iter().filter(|(path, _)| of_group(path)) {
                assert!(
                    ours.get(path) == Some(node),
                    "{path} should be {node:?}, {}",
                    story()
                );
            }
        }
        for (_, go) in &go {
            if of(go).without_folders() == expected {
                continue;
            }
            let story = format!("{}\n{}", story(), self.go_knows(&turn.group));
            if expected.only_lacks_new(go, &turn.before) {
                return Err(GoLost(story));
            }
            panic!("Go has other files, {story}");
        }
        for two in all.windows(2) {
            let is_same = of(&two[0].1) == of(&two[1].1);
            assert!(is_same, "the folders differ, {}", story());
        }
        Ok(())
    }
}
