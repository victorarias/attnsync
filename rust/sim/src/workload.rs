//! What people do on machines that all write.

use std::collections::BTreeMap;
use std::io;
use std::path::{Path, PathBuf};

use attnsync_kernel::fold_key;

use crate::driver::{MachineId, Plan};
use crate::ledger::Ledger;
use crate::memdisk::{Item, Storage, Tree};
use crate::rng::Rng;

/// Longer than what an engine sends in one piece: the real one's are 128 KiB.
const LONG: usize = 130_000;

/// What a person did, for the counts.
#[derive(Clone, Copy, Debug)]
pub enum Did {
    Write,
    Delete,
    Move,
    CaseRename,
    Other,
}

/// One act, drawn before it is done. Paths are relative to the synced folder.
#[derive(Clone, Debug)]
pub enum Act {
    Write {
        path: String,
        content: Vec<u8>,
        by_rename: bool,
    },
    /// Deletes a file, or a folder with all that is in it, deepest first.
    Delete {
        entries: Vec<(String, bool)>,
    },
    Move {
        from: String,
        to: String,
    },
    CaseRename {
        from: String,
        to: String,
    },
    MakeDir {
        path: String,
    },
    SetExecutable {
        path: String,
        exec: bool,
    },
    MakeSymlink {
        path: String,
        target: PathBuf,
    },
    /// Takes away the right to read a file.
    Lock {
        path: String,
    },
    /// Uses up what the system has for watching folders.
    TakeWatches,
}

/// Two names differ by case only, on two machines or on one: a person and an
/// engine can each make one at the same moment. No engine can choose between
/// them, so it reports an error, and a person takes the home's spelling. What
/// that person does about the first such name in `tree`.
pub fn agree_on_spelling(tree: &Tree, home: &Tree) -> Option<Act> {
    let mut seen = BTreeMap::new();
    let twice = tree
        .keys()
        .find_map(|path| seen.insert(fold_key(path), path).map(|other| [other, path]));
    if let Some([one, other]) = twice {
        let path = if home.contains_key(one) { other } else { one };
        return Some(delete(tree, path));
    }
    tree.keys().find_map(|from| {
        let to = spelled_as_in(home, from);
        let parent = |p: &str| p.rfind('/').map(|i| p[..i].to_owned());
        (to != *from && parent(&to) == parent(from) && !tree.contains_key(&to)).then(|| {
            Act::CaseRename {
                from: from.clone(),
                to,
            }
        })
    })
}

/// Where and when a person acts: on machine `m`, which holds `tree`.
pub struct At<'a> {
    pub step: usize,
    pub m: MachineId,
    pub tree: &'a Tree,
    pub home: &'a Tree,
}

/// Draws an act that is possible there, or nothing.
pub fn draw(rng: &mut Rng, at: &At<'_>, plan: &Plan, ledger: &Ledger) -> Option<Act> {
    let At {
        step,
        m,
        tree,
        home,
    } = *at;
    let names = &plan.names;
    let any = |rng: &mut Rng, want: fn(&Item) -> bool| -> Option<String> {
        let found: Vec<&String> = tree
            .iter()
            .filter(|(_, i)| want(i))
            .map(|(p, _)| p)
            .collect();
        (!found.is_empty()).then(|| found[rng.index(found.len())].clone())
    };
    let is_file: fn(&Item) -> bool = |i| matches!(i, Item::File { .. });
    let name = spelled_as_in(tree, &names[rng.index(names.len())]);
    match rng.below(100) {
        0..55 => {
            // An existing file can also be a conflict copy, which a person edits
            // and deletes like any other file.
            let path = match rng.chance(25) {
                true => any(rng, is_file)?,
                false => name,
            };
            let mut content = format!("{m}/{step}/{:x}", rng.next_u64()).into_bytes();
            match rng.below(20) {
                0 if !knows_bytes(ledger, &path, &[]) => content.clear(),
                // Longer than any buffer that an engine reads a name into.
                1 | 2 => content.resize(100 + rng.index(5_000), b'.'),
                3 if plan.varied => content.resize(LONG + rng.index(LONG), b'.'),
                4 | 5 if plan.varied => {
                    // A copy of another file, or of this one as it is elsewhere.
                    let Item::File { content: copy, .. } = &tree[&any(rng, is_file)?] else {
                        return None;
                    };
                    if !knows_bytes(ledger, &path, copy) {
                        content.clone_from(copy);
                    }
                }
                _ => {}
            }
            Some(Act::Write {
                path,
                content,
                by_rename: rng.chance(50),
            })
        }
        55..68 => {
            let path = any(rng, |_| true)?;
            Some(delete(tree, &path))
        }
        68..80 => {
            let from = any(rng, |_| true)?;
            let free = !tree.contains_key(&name) && !name.starts_with(&format!("{from}/"));
            let new = within(tree, &from).all(|(p, item)| {
                matches!(item, Item::Dir)
                    || !ledger.knows(&format!("{name}{}", &p[from.len()..]), item)
            });
            (free && new).then_some(Act::Move { from, to: name })
        }
        80..86 => (!tree.contains_key(&name)).then_some(Act::MakeDir { path: name }),
        86..91 => {
            let path = any(rng, is_file)?;
            let Item::File { content, exec } = &tree[&path] else {
                return None;
            };
            let exec = !exec;
            let content = content.clone();
            let new = !ledger.knows(&path, &Item::File { content, exec });
            new.then_some(Act::SetExecutable { path, exec })
        }
        91..95 => {
            let mut target = PathBuf::from(format!("to/{m}/{step}"));
            if plan.varied && rng.chance(50) {
                target = any(rng, |i| matches!(i, Item::Dir))?.into();
            }
            let new = !ledger.knows(&name, &Item::Symlink(target.clone()));
            (new && !tree.contains_key(&name)).then_some(Act::MakeSymlink { path: name, target })
        }
        _ if !plan.case_renames => None,
        _ => {
            if let Some(act) = agree_on_spelling(tree, home) {
                return Some(act);
            }
            let from = any(rng, |_| true)?;
            let at = from.rfind('/').map_or(0, |i| i + 1);
            let first = from[at..]
                .chars()
                .next()
                .filter(char::is_ascii_alphabetic)?;
            let other = if first.is_ascii_lowercase() {
                first.to_ascii_uppercase()
            } else {
                first.to_ascii_lowercase()
            };
            let to = format!("{}{other}{}", &from[..at], &from[at + 1..]);
            Some(Act::CaseRename { from, to })
        }
    }
}

/// Whether a file with these bytes was ever at `path`, executable or not.
fn knows_bytes(ledger: &Ledger, path: &str, bytes: &[u8]) -> bool {
    [false, true].into_iter().any(|exec| {
        let content = bytes.to_vec();
        ledger.knows(path, &Item::File { content, exec })
    })
}

fn delete(tree: &Tree, path: &str) -> Act {
    let mut entries: Vec<(String, bool)> = within(tree, path)
        .map(|(p, i)| (p.clone(), matches!(i, Item::Dir)))
        .collect();
    entries.reverse();
    Act::Delete { entries }
}

/// The entry at `path` and all below it, parents first.
fn within<'a>(tree: &'a Tree, path: &'a str) -> impl Iterator<Item = (&'a String, &'a Item)> {
    tree.iter().filter(move |(p, _)| {
        p.strip_prefix(path)
            .is_some_and(|rest| rest.is_empty() || rest.starts_with('/'))
    })
}

/// `path`, with each name that the folder already has in another case spelled
/// as it is there. A person who opens `a` where there is an `A` edits `A`, and
/// two such names on one machine would be an error that no engine resolves.
fn spelled_as_in(tree: &Tree, path: &str) -> String {
    let mut at = String::new();
    for name in path.split('/') {
        let spelled = tree
            .keys()
            .filter_map(|p| p.strip_prefix(at.as_str()))
            .find(|rest| !rest.contains('/') && fold_key(rest) == fold_key(name))
            .unwrap_or(name)
            .to_owned();
        at.push_str(&spelled);
        at.push('/');
    }
    at.pop();
    at
}

impl Act {
    /// For the trace of a run, without all the bytes of a file.
    pub fn describe(&self) -> String {
        match self {
            Act::Write {
                path,
                content,
                by_rename,
            } => {
                let hash = blake3::hash(content);
                let len = content.len();
                format!("writes {path}, {len} bytes, {hash}, by rename: {by_rename}")
            }
            act => format!("{act:?}"),
        }
    }

    /// Does it, if the disk lets a person do so.
    pub fn run(&self, storage: &Storage, folder: &Path) -> Option<Did> {
        self.try_run(storage, folder).ok()?;
        Some(match self {
            Act::Write { .. } => Did::Write,
            Act::Delete { .. } => Did::Delete,
            Act::Move { .. } => Did::Move,
            Act::CaseRename { .. } => Did::CaseRename,
            Act::MakeDir { .. }
            | Act::SetExecutable { .. }
            | Act::MakeSymlink { .. }
            | Act::Lock { .. }
            | Act::TakeWatches => Did::Other,
        })
    }

    fn try_run(&self, storage: &Storage, folder: &Path) -> io::Result<()> {
        let make_parent = |path: &str| match Path::new(path).parent() {
            Some(parent) => storage.user_mkdir(&folder.join(parent)),
            None => Ok(()),
        };
        match self {
            Act::Write {
                path,
                content,
                by_rename,
            } => storage.user_write(&folder.join(path), content, *by_rename),
            Act::Delete { entries } => entries.iter().try_for_each(|(path, is_dir)| {
                let path = folder.join(path);
                if *is_dir {
                    storage.user_remove_dir(&path)
                } else {
                    storage.user_remove(&path)
                }
            }),
            Act::Move { from, to } => {
                make_parent(to)?;
                storage.user_rename(&folder.join(from), &folder.join(to))
            }
            Act::CaseRename { from, to } => {
                storage.user_rename(&folder.join(from), &folder.join(to))
            }
            Act::MakeDir { path } => storage.user_mkdir(&folder.join(path)),
            Act::SetExecutable { path, exec } => {
                let mode = if *exec { 0o755 } else { 0o644 };
                storage.user_set_mode(&folder.join(path), mode)
            }
            Act::TakeWatches => {
                storage.degrade_watches("no watches left");
                Ok(())
            }
            Act::Lock { path } => storage.user_set_mode(&folder.join(path), 0),
            Act::MakeSymlink { path, target } => {
                make_parent(path)?;
                storage.user_symlink(target, &folder.join(path))
            }
        }
    }
}
