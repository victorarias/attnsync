//! What people wrote, and what must become of it. The engines never see it.

use std::collections::{BTreeMap, BTreeSet};

use attnsync_kernel::{RelPath, conflict_original_path, fold_key};

use crate::MachineId;
use crate::memdisk::{Item, Tree};

/// One content at one path, as a person made it. A conflict copy counts as the
/// path that it is a copy of, and names that differ only by case are one path:
/// neither a move aside nor a new spelling changes what a person wrote.
pub type Value = (String, Item);

/// Every content that a person made, on any machine. A content that a person
/// saw and replaced (by an edit, a delete or a move) must not come back. Every
/// other one must be on every machine at the end, at its path or in a conflict
/// copy of it: no engine may choose between two contents that did not know of
/// each other. Two files with the same bytes are the exception: if only the
/// executable bit differs, one of the two is enough.
///
/// A folder says less, because people make the same one twice, and it stays for
/// what others put in it. One that nobody removed must be there, and there is none
/// that nobody made.
#[derive(Clone, Debug, Default)]
pub struct Ledger {
    made: BTreeMap<Value, Made>,
    /// Every folder that a person made, and whether one removed it.
    folders: BTreeMap<String, bool>,
    /// Paths that a person gave a name that differs by case only, by a rename or by
    /// deleting it and making it again. If somebody
    /// replaces a content there before the new name is known to them, the
    /// renamed one stays, as after any other move. So below these paths a
    /// replaced content may be there or not. Two people can also spell a name
    /// apart, or both give it the same new spelling. Then no engine knows what
    /// they had in common below it, and a new executable bit there can give way.
    ///
    /// All of that is over once every machine holds the same and knows it.
    respelled: BTreeSet<String>,
    /// The same, for good.
    ever_respelled: BTreeSet<String>,
    /// How each path was last spelled by a person, since all machines agreed.
    spelled: BTreeMap<String, String>,
}

#[derive(Clone, Copy, Debug)]
struct Made {
    by: (usize, MachineId),
    replaced: Option<(usize, MachineId)>,
    /// It is no conflict copy.
    has_its_name: bool,
    /// A person made it from the file with the other executable bit, so an
    /// engine that keeps that one undoes what the person did.
    from_twin: bool,
    /// Every machine held the same and knew it when a person had replaced this and
    /// it was gone, so nothing brings it back.
    over: bool,
    /// The same, when a new spelling had already brought it back or cost it its
    /// executable bit.
    excused: bool,
}

/// What a machine holds at the end that it should not, or lacks.
#[derive(Debug, Default)]
pub struct Findings {
    pub lost: Vec<String>,
    pub returned: Vec<String>,
    pub unknown: Vec<String>,
    pub renamed: Vec<String>,
}

/// The path that all spellings and conflict copies of `path` count as.
fn original(path: &str) -> String {
    let original: Vec<String> = path
        .split('/')
        .map(|name| {
            let original = RelPath::parse(name)
                .ok()
                .and_then(|name| conflict_original_path(&name));
            fold_key(original.as_ref().map_or(name, RelPath::as_str))
        })
        .collect();
    original.join("/")
}

pub fn value(path: &str, item: &Item) -> Value {
    (original(path), item.clone())
}

/// The same bytes at the same path, with the other executable bit.
fn twin((path, item): &Value) -> Option<Value> {
    let Item::File { content, exec } = item else {
        return None;
    };
    let item = Item::File {
        content: content.clone(),
        exec: !exec,
    };
    Some((path.clone(), item))
}

pub fn values(tree: &Tree) -> BTreeSet<Value> {
    tree.iter()
        .filter(|(_, item)| !matches!(item, Item::Dir))
        .map(|(path, item)| value(path, item))
        .collect()
}

fn folders(tree: &Tree) -> BTreeSet<String> {
    tree.iter()
        .filter(|(_, item)| matches!(item, Item::Dir))
        .map(|(path, _)| original(path))
        .collect()
}

/// The values that are not in a conflict copy.
pub fn under_their_names(tree: &Tree) -> BTreeSet<Value> {
    tree.iter()
        .filter(|(path, item)| !matches!(item, Item::Dir) && fold_key(path) == original(path))
        .map(|(path, item)| value(path, item))
        .collect()
}

/// `path` and every folder above it.
fn ends(path: &str) -> impl Iterator<Item = &str> {
    let ends = path.match_indices('/').map(|(i, _)| i);
    ends.chain([path.len()]).map(|end| &path[..end])
}

/// How each path is spelled.
fn spellings(tree: &Tree) -> BTreeMap<String, &str> {
    tree.keys()
        .map(|path| (fold_key(path), path.as_str()))
        .collect()
}

impl Ledger {
    /// A person changed machine `m` from `before` to `after` at once.
    pub fn person(&mut self, step: usize, m: MachineId, before: &Tree, after: &Tree) {
        let (old, new) = (spellings(before), spellings(after));
        for (path, spelling) in new {
            let was = old.get(&path).copied();
            if was == Some(spelling) {
                continue;
            }
            // Whoever deletes `A` and makes `a` has given it a new spelling too.
            let known = self.spelled.insert(path.clone(), spelling.to_owned());
            if was.is_some() || known.is_some_and(|known| known != spelling) {
                self.respelled.insert(original(&path));
                self.ever_respelled.insert(original(&path));
            }
        }
        let (had, has) = (folders(before), folders(after));
        for gone in had.difference(&has) {
            self.folders.insert(gone.clone(), true);
        }
        for new in has.difference(&had) {
            self.folders.entry(new.clone()).or_default();
        }
        let named = under_their_names(after);
        let (before, after) = (values(before), values(after));
        for gone in before.difference(&after) {
            if let Some(made) = self.made.get_mut(gone) {
                made.replaced.get_or_insert((step, m));
            }
        }
        for new in after.difference(&before) {
            let made = Made {
                by: (step, m),
                replaced: None,
                has_its_name: named.contains(new),
                from_twin: twin(new).is_some_and(|twin| before.contains(&twin)),
                over: false,
                excused: false,
            };
            let twice = self.made.insert(new.clone(), made);
            assert!(twice.is_none(), "the workload made one content twice");
        }
    }

    /// Whether a person ever put `item` at `path`. The workload does so once
    /// at most: a content that was replaced and then made again could no longer
    /// be told from one that came back.
    pub fn knows(&self, path: &str, item: &Item) -> bool {
        self.made.contains_key(&value(path, item))
    }

    pub fn is_respelled(&self, path: &str) -> bool {
        ends(path).any(|end| self.respelled.contains(end))
    }

    /// Every machine holds `tree` and knows that the others do.
    pub fn all_agree(&mut self, tree: &Tree) {
        let holds = values(tree);
        let states: Vec<(bool, bool)> = self
            .made
            .iter()
            .map(|(v, made)| {
                let held = holds.contains(v);
                let excused = match made.replaced {
                    Some(_) => held && self.is_respelled(&v.0),
                    None => !held && self.twin_is_enough(v, made, &holds),
                };
                (made.replaced.is_some() && !held, excused)
            })
            .collect();
        for (made, (over, excused)) in self.made.values_mut().zip(states) {
            made.over |= over;
            made.excused |= excused;
        }
        self.respelled.clear();
        self.spelled = spellings(tree)
            .into_iter()
            .map(|(path, spelling)| (path, spelling.to_owned()))
            .collect();
    }

    /// Whether a machine that holds `holds` lacks `v`, which nobody replaced.
    pub fn is_missing(&self, v: &Value, holds: &BTreeSet<Value>) -> bool {
        !holds.contains(v)
            && self.made.get(v).is_some_and(|made| {
                made.replaced.is_none() && !made.excused && !self.twin_is_enough(v, made, holds)
            })
    }

    /// How many things people made at `path` that are no folder.
    fn made_at(&self, path: &str) -> usize {
        self.made.keys().filter(|v| v.0 == path).count()
    }

    /// Whether nothing else was ever at `path` or took the place of a folder above
    /// it. Then there is no reason for a conflict copy.
    fn had_no_rival(&self, path: &str) -> bool {
        self.made_at(path) == 1
            && !self.folders.contains_key(path)
            && !ends(path).any(|end| self.ever_respelled.contains(end))
            && ends(path).all(|end| end == path || self.made_at(end) == 0)
    }

    /// Whether the same bytes with the other executable bit stand for `v`: they
    /// are there, or a person saw and replaced them.
    fn twin_is_enough(&self, v: &Value, made: &Made, holds: &BTreeSet<Value>) -> bool {
        (!made.from_twin || self.is_respelled(&v.0))
            && twin(v).is_some_and(|twin| {
                let replaced = |made: &Made| made.replaced.is_some();
                holds.contains(&twin) || self.made.get(&twin).is_some_and(replaced)
            })
    }

    pub fn check(&self, m: MachineId, tree: &Tree, found: &mut Findings) {
        let holds = values(tree);
        for (v, made) in &self.made {
            let (path, item) = v;
            let (step, by) = made.by;
            let what = format!(
                "{path} ({}), made on machine {by} at step {step}",
                item.describe()
            );
            match made.replaced {
                None if self.is_missing(v, &holds) => {
                    found.lost.push(format!("machine {m} lacks {what}"))
                }
                Some((step, by))
                    if holds.contains(v)
                        && !made.excused
                        && (made.over || !self.is_respelled(path)) =>
                {
                    found.returned.push(format!(
                        "machine {m} holds {what}, which a person replaced on machine {by} at step {step}"
                    ));
                }
                _ => {}
            }
        }
        let named = under_their_names(tree);
        for (v, made) in &self.made {
            if made.replaced.is_none()
                && made.has_its_name
                && holds.contains(v)
                && !named.contains(v)
                && self.had_no_rival(&v.0)
            {
                found.renamed.push(format!(
                    "machine {m} holds {} only as a conflict copy, and nothing else was ever there",
                    v.0
                ));
            }
        }
        let here = folders(tree);
        for (path, removed) in &self.folders {
            let is_file_too = ends(path).any(|end| self.made_at(end) > 0);
            if !removed && !is_file_too && !here.contains(path) {
                found
                    .lost
                    .push(format!("machine {m} lacks the folder {path}"));
            }
        }
        for path in here.iter().filter(|p| !self.folders.contains_key(*p)) {
            found
                .unknown
                .push(format!("machine {m} holds the folder {path}"));
        }
        for (path, item) in holds.iter().filter(|v| !self.made.contains_key(*v)) {
            found
                .unknown
                .push(format!("machine {m} holds {path} ({})", item.describe()));
        }
    }
}
