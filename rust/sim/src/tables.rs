//! What the engines' tables say, and what must be true of it at any moment. A wrong
//! line in a table can do its harm much later, or in few runs.

use std::collections::{BTreeMap, BTreeSet};

use attnsync_kernel::{Hash, Kind, RelPath, conflict_original_path, fold_key};

use crate::MachineId;
use crate::driver::HOME;
use crate::memdisk::{Item, Tree};

/// How many offers of one outpost a home remembers.
const OFFERS: usize = 64;

/// What the table of one machine says.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Tables {
    pub term: String,
    pub counter: u64,
    /// What is in the folder.
    pub rows: BTreeMap<String, Kind>,
    /// For each conflict copy whose original the table names: that one.
    pub originals: BTreeMap<String, String>,
    /// What an outpost and the home agreed on.
    pub agreed: BTreeMap<String, Kind>,
    /// How many offers an outpost has noted.
    pub offers: usize,
}

/// What the machines ever held and the home ever said.
#[derive(Debug)]
pub struct History {
    /// Without the case of names: a new spelling and a new content reach the others one
    /// after the other.
    held: Vec<BTreeSet<(String, Kind)>>,
    states: BTreeMap<(String, u64), BTreeMap<String, Kind>>,
}

fn kind_of(item: &Item) -> Kind {
    match item {
        Item::File { content, exec } => Kind::File {
            hash: Hash(*blake3::hash(content).as_bytes()),
            exec: *exec,
        },
        Item::Dir => Kind::Folder,
        Item::Symlink(target) => Kind::Symlink {
            target: target.to_string_lossy().into_owned(),
        },
    }
}

impl History {
    pub fn new(machines: usize) -> Self {
        Self {
            held: vec![BTreeSet::new(); machines],
            states: BTreeMap::new(),
        }
    }

    /// Machine `m` went from `before` to `after`.
    pub fn saw(&mut self, m: MachineId, before: &Tree, after: &Tree) {
        let new = after
            .iter()
            .filter(|(p, item)| before.get(*p) != Some(item));
        self.held[m].extend(new.map(|(p, item)| (fold_key(p), kind_of(item))));
    }

    /// What is wrong with the table of machine `m`.
    pub fn check(&mut self, m: MachineId, tables: &Tables) -> Option<String> {
        let Tables {
            term,
            counter,
            rows,
            originals,
            agreed,
            offers,
        } = tables;
        for (path, kind) in agreed {
            // Someone can change a file between an engine's look at it and its new name as
            // a conflict copy, or as part of one. Then what the engine saw was only at the
            // old name. The row of a copy that has gone since does not say that name any
            // more, but the copy's own name does.
            let ends = path.match_indices('/').map(|(end, _)| end);
            let old_names = ends.chain([path.len()]).filter_map(|end| {
                let copy = &path[..end];
                let original = originals.get(copy).cloned().or_else(|| {
                    let original = conflict_original_path(&RelPath::parse(copy).ok()?)?;
                    Some(original.as_str().to_owned())
                })?;
                Some(format!("{original}{}", &path[end..]))
            });
            let names: Vec<String> = old_names.chain([path.clone()]).collect();
            for who in [m, HOME] {
                let held = |name: &String| self.held[who].contains(&(fold_key(name), kind.clone()));
                if !names.iter().any(held) {
                    return Some(format!(
                        "machine {m} says that {path} was agreed as {kind:?}, and machine {who} never held that"
                    ));
                }
            }
            let folder = path.rfind('/').map(|i| &path[..i]);
            if folder.is_some_and(|folder| agreed.get(folder) != Some(&Kind::Folder)) {
                return Some(format!(
                    "machine {m} says that {path} was agreed, and not its folder"
                ));
            }
        }
        if *offers > OFFERS {
            return Some(format!(
                "machine {m} noted {offers} offers, more than the home remembers"
            ));
        }
        if m == HOME && *counter > 0 {
            let state = (term.clone(), *counter);
            if let Some(before) = self.states.get(&state) {
                if before != rows {
                    return Some(format!("the home's {state:?} means two things"));
                }
            } else {
                self.states.insert(state, rows.clone());
            }
        }
        None
    }
}
