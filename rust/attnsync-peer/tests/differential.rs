//! The Go engine and this one, each between two machines on real disks. The same people do
//! the same things on both pairs, and both must end with the same files (F9).
//!
//! Where both machines changed a path, the two engines differ on purpose in which version
//! keeps the name: the newer one with Go, the home's here. So the test compares what is at
//! the name and in its conflict copies together, and checks for this engine alone what has
//! the name. The random operations leave out what the engines settle in different ways.
//! [`where_the_engines_differ`] has those cases, one by one.
#![expect(
    clippy::disallowed_methods,
    clippy::disallowed_types,
    reason = "the test is the people around real programs"
)]

mod pair;

use std::collections::{BTreeMap, BTreeSet};
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::time::{Duration, SystemTime};

use attnsync_kernel::{RelPath, conflict_original_path};
use attnsync_sim::{Rng, corpus_seeds, seeds};
use pair::{Engine, HOME, OUTPOST, Pair, SIDES};

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
enum Node {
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

type Tree = BTreeMap<String, Node>;

#[derive(Clone, Copy, Debug)]
enum How {
    /// As most editors save.
    RenameOver,
    InPlace,
}

/// What a person does.
#[derive(Clone, Debug)]
enum Act {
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

fn bytes(what: &str, len: usize) -> Vec<u8> {
    let mut bytes = vec![0; len];
    blake3::Hasher::new_derive_key(what)
        .finalize_xof()
        .fill(&mut bytes);
    bytes
}

fn parent(path: &str) -> Option<&str> {
    path.rsplit_once('/').map(|(parent, _)| parent)
}

fn is_under(path: &str, folder: &str) -> bool {
    path.strip_prefix(folder)
        .is_some_and(|rest| rest.starts_with('/'))
}

fn is_at_or_under(path: &str, top: &str) -> bool {
    path == top || is_under(path, top)
}

/// The path itself, and then each folder it is in.
fn upwards(path: &str) -> impl Iterator<Item = &str> {
    std::iter::successors(Some(path), |path| parent(path))
}

/// What the act makes of a folder. It says nothing about any engine.
fn act_on_tree(tree: &mut Tree, act: &Act) {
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

fn act_on_disk(root: &Path, act: &Act, time: SystemTime) {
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

fn read_node(path: &Path) -> Option<Node> {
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
fn what_differs(pair: &Pair) -> Vec<String> {
    let [home, outpost] = [HOME, OUTPOST].map(|side| read_tree(&pair.root(side)));
    let paths: BTreeSet<&String> = home.keys().chain(outpost.keys()).collect();
    let differ = paths
        .into_iter()
        .filter(|path| home.get(*path) != outpost.get(*path));
    differ.cloned().collect()
}

/// What a person sees in the folder.
fn read_tree(root: &Path) -> Tree {
    let mut tree = Tree::new();
    let mut folders = vec![String::new()];
    while let Some(folder) = folders.pop() {
        // While the engines work, something can go while this looks at it.
        let Ok(entries) = std::fs::read_dir(root.join(&folder)) else {
            assert!(!folder.is_empty(), "no folder {root:?}");
            continue;
        };
        for entry in entries {
            let name = entry.unwrap().file_name().into_string().unwrap();
            if folder.is_empty() && name == ".attn" {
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

fn read_both(pair: &Pair) -> Tree {
    let [home, outpost] = [HOME, OUTPOST].map(|side| read_tree(&pair.root(side)));
    assert_eq!(home, outpost, "the two machines do not have the same");
    home
}

/// How the two machines changed a folder that was the same on both.
struct Changes<'a> {
    before: &'a Tree,
    after: [&'a Tree; 2],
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
type Version = Vec<(String, Node)>;

/// What there is in the end, with a conflict taken as one: whatever is at its name and in its
/// conflict copies, in no order.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Ending {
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
}

/// What `tree` has at `name` and below it.
fn version(tree: &Tree, name: &str) -> Version {
    let version = part(tree, name).into_iter();
    version
        .map(|(path, node)| (path[name.len()..].to_owned(), node))
        .collect()
}

fn original(path: &str) -> Option<String> {
    let path = RelPath::parse(path).unwrap();
    conflict_original_path(&path).map(|path| path.as_str().to_owned())
}

/// The conflict that has `path`: at its name, in a conflict copy, or in a folder that is one of
/// those. And where it is in that folder.
fn conflict_of<'a>(path: &'a str, conflicts: &BTreeSet<String>) -> Option<(String, &'a str)> {
    let mut all = upwards(path).map(|at| {
        let name = original(at).unwrap_or_else(|| at.to_owned());
        (name, &path[at.len()..])
    });
    all.find(|(name, _)| conflicts.contains(name))
}

fn result(tree: &Tree, conflicts: &BTreeSet<String>) -> Ending {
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

fn leaves(tree: &Tree) -> Tree {
    let leaves = tree.iter().filter(|(_, node)| **node != Node::Folder);
    leaves
        .map(|(path, node)| (path.clone(), node.clone()))
        .collect()
}

/// What an act of a person can wait for, see [`Pair::wait_seen`], and the paths of all else.
#[derive(Default)]
struct Seen {
    files: BTreeMap<String, Option<blake3::Hash>>,
    others: Vec<String>,
}

impl Seen {
    fn add(&mut self, changes: &Changes, side: usize) {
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

const GROUPS: usize = 30;

/// The machines are apart in every other one.
const ROUNDS: usize = 5;

/// This engine waits 20 s before it believes that more files than this are gone, see
/// `MASS_DELETE_DELAY`.
const GONE_AT_ONCE: usize = 10;

/// Both sides draw from the same few names, so that they meet.
const NAMES: [&str; 7] = ["a.md", "b.md", "c", "e.tar.gz", ".hidden", "sub", "deep"];

struct Person<'a> {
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
            .filter(|p| p.contains('/'))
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
            done.extend(acts);
        }
        (done, tree)
    }
}

/// What the two sides do in one group.
struct Turn {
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

/// Both sides work at once only while they are apart. Otherwise it would depend on the
/// moment what they see of each other.
fn draw_turn(
    rng: &mut Rng,
    group: &str,
    before: &Tree,
    is_apart: bool,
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
    let both = is_apart && rng.chance(65);
    let one = rng.index(2);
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

fn part(tree: &Tree, group: &str) -> Tree {
    let part = tree.iter().filter(|(path, _)| is_at_or_under(path, group));
    part.map(|(path, node)| (path.clone(), node.clone()))
        .collect()
}

/// Prints how to run the seed again, if the run panics.
struct Replay(u64);

impl Drop for Replay {
    fn drop(&mut self) {
        if std::thread::panicking() {
            let seed = self.0;
            eprintln!(
                "the same operations again: ATTNSYNC_SIM_SEED={seed:#018x} cargo test -p \
                 attnsync-peer --test differential -- --ignored both_engines_end_with_the_same\n\
                 keep it: commit rust/corpus/sim/differential/{seed:016x}"
            );
        }
    }
}

struct Run {
    /// Go, then this engine.
    pairs: [Pair; 2],
    /// What this engine's machines have.
    now: Tree,
    /// The conflicts that nobody has cleared away, and what must be there.
    conflicts: BTreeSet<String>,
    expected: Ending,
}

impl Run {
    /// People work in all groups, and then all come to rest.
    fn round(&mut self, turns: &[Turn], is_apart: bool, time: SystemTime, newer: usize) {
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
            if is_apart {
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
            if is_apart {
                pair.connect_all_seen();
            } else {
                for side in [HOME, OUTPOST] {
                    pair.wait_seen(side, &seen[side].files);
                }
                for side in [HOME, OUTPOST] {
                    pair.wait_seen(1 - side, &seen[side].files);
                }
            }
            pair.rest(|pair| {
                let others = seen.iter().flat_map(|seen| &seen.others);
                let differ = others.filter(|path| {
                    let [home, outpost] =
                        [HOME, OUTPOST].map(|side| read_node(&pair.root(side).join(path)));
                    home != outpost
                });
                differ.cloned().collect()
            });
        }
        let [go, ours] = self.pairs.each_ref().map(read_both);
        for turn in turns {
            self.compare(
                turn,
                &part(&go, &turn.group),
                &part(&ours, &turn.group),
                &names,
            );
        }
        assert_eq!(result(&go, &self.conflicts), result(&ours, &self.conflicts));
        self.now = ours;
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

    fn compare(&self, turn: &Turn, go: &Tree, ours: &Tree, names: &[(String, Node)]) {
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
                 Go has: {go:#?}\nattnsync has: {ours:#?}",
                turn.group, turn.before
            )
        };
        let [of_go, of_ours] = [go, ours].map(|tree| result(tree, &self.conflicts));
        for (engine, result) in [(Engine::Go, &of_go), (Engine::Attnsync, &of_ours)] {
            // An empty folder may stay or go, if the other side did something in it. But both
            // engines must do the same, see below.
            assert!(
                result.clone().without_folders() == expected,
                "{engine:?} has other files, {}",
                story()
            );
        }
        assert!(of_go == of_ours, "the folders differ, {}", story());
        for (path, node) in names.iter().filter(|(path, _)| of_group(path)) {
            assert!(
                ours.get(path) == Some(node),
                "{path} should be {node:?}, {}",
                story()
            );
        }
    }
}

fn run(seed: u64) {
    let _replay = Replay(seed);
    let mut rng = Rng::new(seed);
    let dir = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
    let pairs = [(Engine::Go, "go"), (Engine::Attnsync, "attnsync")]
        .map(|(engine, name)| Pair::new(engine, dir.path().join(name)));
    let mut run = Run {
        pairs,
        now: Tree::new(),
        conflicts: BTreeSet::new(),
        expected: Ending::default(),
    };
    let mut written = 0;
    let (mut conflicts, mut acts) = (0, 0);
    // Go knows an edit by size and time, so each round has times of its own.
    let start = SystemTime::now() - Duration::from_secs(100_000);
    for round in 0..ROUNDS {
        let is_apart = round % 2 == 1;
        let mut left = [GONE_AT_ONCE; 2];
        let mut may_be_empty = true;
        let mut turns = Vec::new();
        for n in 0..GROUPS {
            let group = format!("g{n:02}");
            let before = part(&run.now, &group);
            let has_conflict = run.conflicts.iter().any(|path| is_under(path, &group));
            // The two engines have another version at the name of a conflict, so nobody goes on
            // with it. Someone may clear all of it away.
            let turn = if has_conflict {
                let mut turn = Turn {
                    group: group.clone(),
                    before: before.clone(),
                    acts: Default::default(),
                    after: [before.clone(), before],
                };
                if rng.chance(50) {
                    let side = rng.index(2);
                    turn.acts[side].push(Act::Delete(group));
                    turn.after[side].clear();
                }
                Some(turn)
            } else {
                let tries = std::iter::repeat_with(|| {
                    draw_turn(
                        &mut rng,
                        &group,
                        &before,
                        is_apart,
                        &mut written,
                        &mut may_be_empty,
                        seed,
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
                    acts += turn.acts[side].len();
                }
                conflicts += if has_conflict {
                    0
                } else {
                    turn.changes().conflicts().len()
                };
                turns.push(turn);
            }
        }
        let time = start + Duration::from_secs(1_000 * round as u64);
        run.round(&turns, is_apart, time, rng.index(2));
    }
    for pair in &mut run.pairs {
        pair.stop();
    }
    println!("seed {seed:#018x}: {acts} acts, {conflicts} conflicts");
}

#[test]
#[ignore = "a seed takes half a minute, so CI runs it by name (scripts/rust-checks.sh)"]
fn both_engines_end_with_the_same() {
    let is_replay = std::env::var("ATTNSYNC_SIM_SEED").is_ok();
    let kept = if is_replay {
        Vec::new()
    } else {
        corpus_seeds("differential")
    };
    for seed in kept.into_iter().chain(seeds(1)) {
        run(seed);
    }
}

/// A case in which the two engines end with different files. `~` stands for the tag of a
/// conflict copy, `+x` for the executable bit, `/` for a folder.
struct Differ {
    name: &'static str,
    before: Vec<Act>,
    /// Two times to act. The engines look in between.
    home: [Vec<Act>; 2],
    outpost: [Vec<Act>; 2],
    /// Where the home's files are the newer ones, and where the outpost's are. None if the
    /// machines never come to rest.
    go: Option<[&'static str; 2]>,
    /// In both.
    ours: &'static str,
}

/// Each difference between the engines that the random operations leave out, with its reason.
/// Both sides did something while they were apart.
fn all_that_differ() -> Vec<Differ> {
    let write = |path: &str, what: &str| Act::Write {
        path: path.into(),
        what: what.into(),
        len: 20,
        how: How::RenameOver,
    };
    let edit = |what: &str| [vec![write("f", what)], vec![]];
    let there_and_back = || [vec![write("f", "mid")], vec![write("f", "base")]];
    let once = |act: Act| [vec![act], vec![]];
    let touch = || once(Act::Touch("f".into()));
    let delete = || once(Act::Delete("f".into()));
    let exec = || once(Act::SetExec("f".into(), true));
    let link = |to: &str| once(Act::Link("f".into(), to.into()));
    let edit_and_exec = |what: &str| {
        [
            vec![write("f", what), Act::SetExec("f".into(), true)],
            vec![],
        ]
    };
    let file = || vec![write("f", "base")];
    let linked = || vec![Act::Link("f".into(), "base".into())];
    let folder = || vec![write("d/a", "a"), write("d/b", "b")];
    let twice = || vec![write("f", "base"), write("g", "base")];
    let copy = || once(Act::Copy("f".into(), "g".into()));
    let folder_instead = || [vec![Act::Delete("f".into()), write("f/a", "O")], vec![]];
    let empty_folder = || vec![Act::MakeFolder("f".into())];
    let file_instead = |what: &str| [vec![Act::Delete("f".into()), write("f", what)], vec![]];
    let empty_folder_instead = || {
        [
            vec![Act::Delete("f".into()), Act::MakeFolder("f".into())],
            vec![],
        ]
    };
    let instead_of_folder = |what: &str| [vec![Act::Delete("d".into()), write("d", what)], vec![]];
    let case = |name, before, home, outpost, go, ours| Differ {
        name,
        before,
        home,
        outpost,
        go,
        ours,
    };
    vec![
        // This engine compares contents. A file with a new time, or with its old content again,
        // has not changed. For Go it has, and if it is the newer one it wins over an edit.
        case(
            "touch, edit",
            file(),
            touch(),
            edit("O"),
            Some(["f=base f~=O", "f=O"]),
            "f=O",
        ),
        case(
            "edit, touch",
            file(),
            edit("H"),
            touch(),
            Some(["f=H", "f=base f~=H"]),
            "f=H",
        ),
        case(
            "back, edit",
            file(),
            there_and_back(),
            edit("O"),
            Some(["f=base f~=O", "f=O"]),
            "f=O",
        ),
        case(
            "edit, back",
            file(),
            edit("H"),
            there_and_back(),
            Some(["f=H", "f=base f~=H"]),
            "f=H",
        ),
        case(
            "back, delete",
            file(),
            there_and_back(),
            delete(),
            Some(["f~=base", "f~=base"]),
            "",
        ),
        case(
            "touch, delete",
            file(),
            touch(),
            delete(),
            Some(["f~=base", "f~=base"]),
            "",
        ),
        case(
            "delete, touch",
            file(),
            delete(),
            touch(),
            Some(["f~=base", "f~=base"]),
            "",
        ),
        // The executable bit is a part of the file. Go drops a new bit without a copy.
        case(
            "bit, edit",
            file(),
            exec(),
            edit("O"),
            Some(["f=O", "f=O"]),
            "f=base+x f~=O",
        ),
        case(
            "edit, bit",
            file(),
            edit("H"),
            exec(),
            Some(["f=H", "f=H"]),
            "f=H f~=base+x",
        ),
        case(
            "bit, delete",
            file(),
            exec(),
            delete(),
            Some(["f~=base+x", "f~=base+x"]),
            "f=base+x",
        ),
        case(
            "delete, bit",
            file(),
            delete(),
            exec(),
            Some(["f~=base+x", "f~=base+x"]),
            "f=base+x",
        ),
        // The same edit on both sides, and a new bit on one. With Go the newer file has it all.
        case(
            "same and bit, same",
            file(),
            edit_and_exec("S"),
            edit("S"),
            Some(["f=S+x", "f=S"]),
            "f=S+x",
        ),
        case(
            "same, same and bit",
            file(),
            edit("S"),
            edit_and_exec("S"),
            Some(["f=S", "f=S+x"]),
            "f=S+x",
        ),
        // For Go a new file with the bytes of one that is to go is that one, moved. The bytes are
        // still there, under the new name only.
        case(
            "edit, delete and the same elsewhere",
            file(),
            edit("S"),
            [vec![Act::Delete("f".into()), write("g", "S")], vec![]],
            Some(["g=S", "g=S"]),
            "f=S g=S",
        ),
        case(
            "moved over it, delete and moved elsewhere",
            vec![write("f", "base"), write("g", "S")],
            once(Act::Move("g".into(), "f".into())),
            [
                vec![Act::Delete("f".into()), Act::Move("g".into(), "h".into())],
                vec![],
            ],
            Some(["h=S", "h=S"]),
            "f=S h=S",
        ),
        // Go does not look for conflicts of links. One of the two is lost.
        case(
            "link, link",
            vec![],
            link("H"),
            link("O"),
            Some(["f->O", "f->O"]),
            "f->H f~->O",
        ),
        case(
            "link, file",
            vec![],
            link("H"),
            edit("O"),
            Some(["f=O", "f=O"]),
            "f->H f~=O",
        ),
        case(
            "file, link",
            vec![],
            edit("H"),
            link("O"),
            Some(["f=H", "f=H"]),
            "f=H f~->O",
        ),
        case(
            "other link, other link",
            linked(),
            link("H"),
            link("O"),
            Some(["f->O", "f->O"]),
            "f->H f~->O",
        ),
        case(
            "delete, other link",
            linked(),
            delete(),
            link("O"),
            Some(["", ""]),
            "f->O",
        ),
        case(
            "other link, file",
            linked(),
            link("H"),
            edit("O"),
            Some(["f=O", "f=O"]),
            "f->H f~=O",
        ),
        case(
            "file, other link",
            linked(),
            edit("H"),
            link("O"),
            Some(["f=H", "f=H"]),
            "f=H f~->O",
        ),
        case(
            "other link, delete",
            linked(),
            link("H"),
            delete(),
            Some(["", ""]),
            "f->H",
        ),
        // An edit beats a delete, also that of the folder around it.
        case(
            "folder deleted, edit in it",
            folder(),
            once(Act::Delete("d".into())),
            once(write("d/a", "O")),
            Some(["d/ d/a~=O", "d/ d/a~=O"]),
            "d/ d/a=O",
        ),
        case(
            "edit in it, folder deleted",
            folder(),
            once(write("d/a", "H")),
            once(Act::Delete("d".into())),
            Some(["d/ d/a~=H", "d/ d/a~=H"]),
            "d/ d/a=H",
        ),
        case(
            "folder deleted, new in it",
            folder(),
            once(Act::Delete("d".into())),
            [
                vec![write("d/f", "O"), Act::MakeFolder("d/sub".into())],
                vec![],
            ],
            Some(["d/ d/f=O d/sub/", "d/ d/f=O d/sub/"]),
            "d/ d/f=O d/sub/",
        ),
        case(
            "new in it, folder deleted",
            folder(),
            [
                vec![write("d/f", "H"), Act::MakeFolder("d/sub".into())],
                vec![],
            ],
            once(Act::Delete("d".into())),
            Some(["d/ d/f=H d/sub/", "d/ d/f=H d/sub/"]),
            "d/ d/f=H d/sub/",
        ),
        case(
            "bit, folder for file",
            file(),
            exec(),
            folder_instead(),
            Some(["f/ f/a=O f~=base+x", "f/ f/a=O f~=base+x"]),
            "f=base+x f~/ f~/a=O",
        ),
        case(
            "folder for file, bit",
            file(),
            folder_instead(),
            exec(),
            Some(["f/ f/a=O f~=base+x", "f/ f/a=O f~=base+x"]),
            "f/ f/a=O f~=base+x",
        ),
        // Two files with the same bytes, and only one of them changes.
        case(
            "copy, edit",
            file(),
            copy(),
            edit("O"),
            Some(["f=O g=base", "f=O g=base"]),
            "f=O g=base",
        ),
        case(
            "edit, copy",
            file(),
            edit("H"),
            copy(),
            Some(["f=H g=base", "f=H g=base"]),
            "f=H g=base",
        ),
        case(
            "copy, delete",
            file(),
            copy(),
            delete(),
            Some(["g=base", "g=base"]),
            "g=base",
        ),
        case(
            "delete, copy",
            file(),
            delete(),
            copy(),
            Some(["g=base", "g=base"]),
            "g=base",
        ),
        case(
            "edit, the same elsewhere moved",
            twice(),
            edit("H"),
            once(Act::Move("g".into(), "h".into())),
            Some(["f=H h=base", "f=H h=base"]),
            "f=H h=base",
        ),
        case(
            "the same elsewhere moved, delete",
            twice(),
            once(Act::Move("g".into(), "h".into())),
            delete(),
            Some(["h=base", "h=base"]),
            "h=base",
        ),
        // Go loses the file. It takes the delete of the folder for the newer one, and removes
        // what is there now without a look, a conflict copy or the trash.
        case(
            "folder deleted, file for it",
            folder(),
            once(Act::Delete("d".into())),
            instead_of_folder("O"),
            Some(["", ""]),
            "d=O",
        ),
        case(
            "file for folder, folder deleted",
            folder(),
            instead_of_folder("H"),
            once(Act::Delete("d".into())),
            Some(["", ""]),
            "d=H",
        ),
        case(
            "empty folder deleted, file for it",
            empty_folder(),
            delete(),
            file_instead("O"),
            Some(["", ""]),
            "f=O",
        ),
        case(
            "file for empty folder, folder deleted",
            empty_folder(),
            file_instead("H"),
            delete(),
            Some(["", ""]),
            "f=H",
        ),
        // The Go machines never come to rest if Go notices the delete in a later second than the
        // one in which somebody made the folder: "encountered directory when trying to remove
        // file/symlink". With a file in the folder they do.
        case(
            "delete, empty folder for file",
            file(),
            delete(),
            empty_folder_instead(),
            None,
            "f/",
        ),
        case(
            "empty folders for file, delete",
            file(),
            [
                vec![Act::Delete("f".into()), Act::MakeFolder("f/sub".into())],
                vec![],
            ],
            delete(),
            None,
            "f/ f/sub/",
        ),
        // Go stamps a delete with the present time.
        case(
            "delete, then empty folder for file",
            file(),
            delete(),
            [
                vec![],
                vec![Act::Delete("f".into()), Act::MakeFolder("f".into())],
            ],
            Some(["f/", "f/"]),
            "f/",
        ),
        // Nor here. They cannot remove the folder with the edit in it, and try again for ever.
        case(
            "file for folder, edit in it",
            folder(),
            instead_of_folder("H"),
            once(write("d/a", "O")),
            None,
            "d=H d~/ d~/a=O",
        ),
        case(
            "edit in it, file for folder",
            folder(),
            once(write("d/a", "H")),
            instead_of_folder("O"),
            None,
            "d/ d/a=H d~=O",
        ),
    ]
}

/// The files below `top`, as [`Differ`] writes them.
fn show(tree: &Tree, top: &str) -> String {
    let names = ["base", "mid", "a", "b", "H", "O", "S"];
    let hash = |what: &str| *blake3::hash(&bytes(&format!("{top} {what}"), 20)).as_bytes();
    let known = names.map(|what| (hash(what), what));
    let below = tree.iter().filter_map(|(path, node)| {
        let path = path.strip_prefix(top)?.strip_prefix('/')?;
        let parts = path.split('/').map(|part| match original(part) {
            Some(original) => format!("{original}~"),
            None => part.to_owned(),
        });
        let path = parts.collect::<Vec<_>>().join("/");
        Some(match node {
            Node::Folder => format!("{path}/"),
            Node::Link(target) => format!("{path}->{target}"),
            Node::File { hash, exec } => {
                let what = known.iter().find(|(known, _)| known == hash);
                let what = what.map_or("?", |(_, what)| what);
                format!("{path}={what}{}", if *exec { "+x" } else { "" })
            }
        })
    });
    let mut below: Vec<String> = below.collect();
    below.sort();
    below.join(" ")
}

fn inside(top: &str, act: &Act) -> Act {
    let inside = |path: &String| format!("{top}/{path}");
    match act.clone() {
        Act::Write {
            path,
            what,
            len,
            how,
        } => Act::Write {
            path: inside(&path),
            // With the same bytes elsewhere, Go can make a new file of one that was deleted.
            what: format!("{top} {what}"),
            len,
            how,
        },
        Act::Delete(path) => Act::Delete(inside(&path)),
        Act::Move(from, to) => Act::Move(inside(&from), inside(&to)),
        Act::Copy(from, to) => Act::Copy(inside(&from), inside(&to)),
        Act::MakeFolder(path) => Act::MakeFolder(inside(&path)),
        Act::SetExec(path, on) => Act::SetExec(inside(&path), on),
        Act::Link(path, target) => Act::Link(inside(&path), target),
        Act::Touch(path) => Act::Touch(inside(&path)),
    }
}

#[test]
#[ignore = "CI runs it by name (scripts/rust-checks.sh)"]
fn where_the_engines_differ() {
    let dir = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
    let cases = all_that_differ();
    let mut wrong = Vec::new();
    for (engine, name) in [(Engine::Go, "go"), (Engine::Attnsync, "attnsync")] {
        let mut pair = Pair::new(engine, dir.path().join(name));
        let cases = cases
            .iter()
            .filter(|case| engine == Engine::Attnsync || case.go.is_some());
        // Each case twice: the home's files are newer, or the outpost's.
        let cases: Vec<(String, usize, &Differ)> = cases
            .enumerate()
            .flat_map(|(n, case)| {
                [HOME, OUTPOST].map(|newer| (format!("{n}-{newer}"), newer, case))
            })
            .collect();
        // In whole seconds, as Go stamps a delete. It keeps the rest of the second from the file.
        let now = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap();
        let start = SystemTime::UNIX_EPOCH + Duration::from_secs(now.as_secs() - 10_000);
        let mut before = Tree::new();
        for (top, _, case) in &cases {
            std::fs::create_dir(pair.root(HOME).join(top)).unwrap();
            for act in case.before.iter().map(|act| inside(top, act)) {
                act_on_disk(&pair.root(HOME), &act, start);
                act_on_tree(&mut before, &act);
            }
        }
        let mut seen = Seen::default();
        let nothing = Tree::new();
        let changes = Changes {
            before: &nothing,
            after: [&before, &nothing],
        };
        seen.add(&changes, HOME);
        pair.wait_seen(HOME, &seen.files);
        pair.wait_seen(OUTPOST, &seen.files);
        pair.rest(what_differs);
        pair.disconnect();

        let mut after = [before.clone(), before];
        for step in 0..2 {
            for side in [HOME, OUTPOST] {
                let was = after[side].clone();
                for (top, newer, case) in &cases {
                    let later = if side == *newer { 500 } else { 0 } + step as u64;
                    let time = start + Duration::from_secs(1_000 + later);
                    let steps = if side == HOME {
                        &case.home
                    } else {
                        &case.outpost
                    };
                    for act in steps[step].iter().map(|act| inside(top, act)) {
                        act_on_disk(&pair.root(side), &act, time);
                        act_on_tree(&mut after[side], &act);
                    }
                }
                let mut seen = Seen::default();
                let changes = Changes {
                    before: &was,
                    after: [&after[side], &after[side]],
                };
                seen.add(&changes, side);
                pair.wait_seen(side, &seen.files);
            }
        }
        pair.connect_all_seen();
        pair.rest(|_| Vec::new());
        let tree = read_both(&pair);
        for (top, newer, case) in &cases {
            let expected = match engine {
                Engine::Go => case.go.unwrap()[*newer],
                Engine::Attnsync => case.ours,
            };
            let got = show(&tree, top);
            if got != expected {
                let newer = SIDES[*newer];
                wrong.push(format!(
                    "{engine:?}, {}, newer at the {newer}: {got:?}, not {expected:?}",
                    case.name
                ));
            }
        }
        pair.stop();
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// Go tries this for ever, see `Pair::empty_trash_of_go`.
#[test]
fn the_trash_takes_a_file_and_then_a_folder_of_its_name() {
    let dir = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
    let mut pair = Pair::new(Engine::Attnsync, dir.path().join("attnsync"));
    let write = |path: &str, what: &str| Act::Write {
        path: path.into(),
        what: what.into(),
        len: 20,
        how: How::RenameOver,
    };
    let steps = [
        vec![write("a", "file")],
        vec![Act::Delete("a".into()), write("a/b", "in the folder")],
        vec![write("a/b", "new")],
    ];
    let mut now = Tree::new();
    for acts in steps {
        let before = now.clone();
        for act in &acts {
            act_on_disk(&pair.root(HOME), act, SystemTime::now());
            act_on_tree(&mut now, act);
        }
        let changes = Changes {
            before: &before,
            after: [&now, &before],
        };
        let mut seen = Seen::default();
        seen.add(&changes, HOME);
        pair.wait_seen(HOME, &seen.files);
        pair.wait_seen(OUTPOST, &seen.files);
        pair.rest(what_differs);
    }
    pair.stop();
    let trash: Vec<Node> = leaves(&read_tree(&pair.trash(OUTPOST)))
        .into_values()
        .collect();
    for what in ["file", "in the folder"] {
        let hash = *blake3::hash(&bytes(what, 20)).as_bytes();
        let node = Node::File { hash, exec: false };
        assert!(
            trash.contains(&node),
            "{what:?} is not in the trash: {trash:?}"
        );
    }
}
