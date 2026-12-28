//! What people wrote, and what must become of it. The engines never see it.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::RangeInclusive;
use std::time::SystemTime;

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
    /// When people changed each file. The same one can be made on several machines.
    times: BTreeMap<Value, BTreeSet<SystemTime>>,
    /// When an engine stopped halfway, or tidied up after that.
    stops: Vec<RangeInclusive<SystemTime>>,
    /// A machine lost its table. What it holds can become a conflict copy although others
    /// have it too.
    was_forgotten: bool,
    /// What became such a copy, once all agreed again.
    doubled: BTreeSet<Value>,
    /// The names under which people let go of a content while a machine still had it.
    let_go: BTreeMap<Value, BTreeSet<String>>,
    /// The conflict copies that an engine left in a folder above that of the file.
    left_above: BTreeMap<Value, LeftAbove>,
}

#[derive(Clone, Debug)]
struct LeftAbove {
    /// What it is a copy of.
    of: Value,
    /// A person saw and replaced it.
    replaced: bool,
}

#[derive(Clone, Debug)]
struct Made {
    by: (usize, MachineId),
    replaced: Option<(usize, MachineId)>,
    /// A person put it back after somebody had replaced it. The news of the replacement
    /// may still be on its way, so it may go once more before it is back everywhere.
    undone: bool,
    /// It is no conflict copy.
    has_its_name: bool,
    /// A person made it from the file with the other executable bit, so an
    /// engine that keeps that one undoes what the person did.
    from_twin: bool,
    /// The same, for good.
    was_twin: bool,
    /// When and where people replaced it, or let go of one of two equal ones.
    let_go_by: BTreeSet<(usize, MachineId)>,
    /// It went when a folder went back to a backup, and nobody had its bytes any more, also
    /// not with the other executable bit.
    went_with_a_backup: bool,
    /// Every machine held the same and knew it when a person had replaced this and
    /// it was gone, so nothing brings it back.
    over: bool,
    /// The same, when a new spelling had already brought it back or cost it its
    /// executable bit. Or a person replaced it and no engine can know that.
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
pub fn twin((path, item): &Value) -> Option<Value> {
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

/// Every name under which each value is there.
fn names(tree: &Tree) -> impl Iterator<Item = (Value, String)> {
    let files = tree.iter().filter(|(_, item)| **item != Item::Dir);
    files.map(|(path, item)| (value(path, item), fold_key(path)))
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

/// The conflict copies of what the file itself holds too.
pub fn doubled(tree: &Tree) -> impl Iterator<Item = (&String, Value)> {
    let named = under_their_names(tree);
    tree.iter()
        .filter(|(path, item)| !matches!(item, Item::Dir) && fold_key(path) != original(path))
        .map(|(path, item)| (path, value(path, item)))
        .filter(move |(_, v)| named.contains(v))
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

impl Made {
    fn was_let_go(&self) -> bool {
        self.replaced.is_some() || self.excused
    }
}

impl Ledger {
    /// A person changed machine `m` from `before` to `after` at once. `others` is what the
    /// other machines hold.
    pub fn person(
        &mut self,
        step: usize,
        m: MachineId,
        before: &Tree,
        after: &Tree,
        others: &[&Tree],
    ) {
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
        // Also whoever moves a folder with a file and an equal conflict copy of it.
        let had: BTreeSet<Value> = doubled(before).map(|(_, v)| v).collect();
        let made = doubled(after).map(|(_, v)| v);
        self.doubled.extend(made.filter(|v| !had.contains(v)));
        let let_go = self.let_go_of(before, after, others);
        let named = under_their_names(after);
        let (before, after) = (values(before), values(after));
        for gone in before.difference(&after) {
            if let Some(made) = self.made.get_mut(gone) {
                made.replaced.get_or_insert((step, m));
                made.let_go_by.insert((step, m));
            }
            if let Some(copy) = self.left_above.get_mut(gone) {
                copy.replaced = true;
            }
        }
        for new in after.difference(&before) {
            let made = Made {
                by: (step, m),
                replaced: None,
                undone: self.made.contains_key(new),
                has_its_name: named.contains(new),
                from_twin: twin(new).is_some_and(|twin| before.contains(&twin)),
                was_twin: twin(new).is_some_and(|twin| before.contains(&twin)),
                let_go_by: BTreeSet::new(),
                went_with_a_backup: false,
                over: false,
                excused: false,
            };
            let before = self.made.insert(new.clone(), made);
            // Only a script undoes an edit, where no other machine edits the file.
            let undone = before.is_none_or(|before| before.replaced.is_some());
            assert!(undone, "the workload made one content twice");
        }
        for v in let_go {
            self.excuse(&v);
            if let Some(made) = self.made.get_mut(&v) {
                made.let_go_by.insert((step, m));
            }
        }
    }

    /// Two outposts can each make a conflict copy of one content. If one person deletes the
    /// one, and another person the other, nobody has replaced the last of them, and it goes
    /// all the same. And if a person replaces the only one that their machine has, the other
    /// one still comes. Returns what that is now true of.
    fn let_go_of(&mut self, before: &Tree, after: &Tree, others: &[&Tree]) -> Vec<Value> {
        let (had, has): (BTreeSet<_>, BTreeSet<_>) =
            (names(before).collect(), names(after).collect());
        let mut gone = BTreeSet::new();
        for (v, name) in had.difference(&has) {
            self.let_go
                .entry(v.clone())
                .or_default()
                .insert(name.clone());
            gone.insert(v.clone());
        }
        for (v, name) in has.difference(&had) {
            if let Some(let_go) = self.let_go.get_mut(v) {
                let_go.remove(name);
            }
        }
        let elsewhere: BTreeSet<_> = others.iter().flat_map(|tree| names(tree)).collect();
        gone.retain(|v| {
            let let_go = &self.let_go[v];
            let mut held = has.union(&elsewhere).filter(|(held, _)| held == v);
            match has.iter().any(|(held, _)| held == v) {
                true => held.all(|(_, name)| let_go.contains(name)),
                false => held.any(|(_, name)| !let_go.contains(name)),
            }
        });
        gone.into_iter().collect()
    }

    /// An engine changed a machine from `before` to `after`. If the folder of a file goes
    /// while the engine has the file in its hands, it leaves it as a conflict copy in the
    /// next folder above that is still there. Whoever has that copy lacks nothing. A folder with
    /// a new spelling is gone for the engine too, unless the disk takes both for one.
    pub fn engine(&mut self, before: &Tree, after: &Tree) {
        let there = folders(after);
        for (path, item) in after {
            let copy = value(path, item);
            let is_copy = *item != Item::Dir && fold_key(path) != copy.0;
            if before.contains_key(path) || !is_copy || self.made.contains_key(&copy) {
                continue;
            }
            let (above, name) = copy.0.rsplit_once('/').unwrap_or(("", &copy.0));
            let was_below = |(v, made): &(&Value, &Made)| {
                let folder = v.0.rsplit_once('/').filter(|(_, n)| *n == name);
                let is_gone = |(folder, _): (&str, &str)| {
                    let is_below = above.is_empty() || folder.starts_with(&format!("{above}/"));
                    is_below && (!there.contains(folder) || self.is_respelled(folder))
                };
                v.1 == *item && made.replaced.is_none() && folder.is_some_and(is_gone)
            };
            let of = self.made.iter().find(was_below).map(|(of, _)| of.clone());
            if let Some(of) = of {
                self.left_above.entry(copy).or_insert(LeftAbove {
                    of,
                    replaced: false,
                });
            }
        }
    }

    /// Whether `v` is in a folder above instead, or a person saw and replaced it there.
    fn is_above(&self, v: &Value, holds: &BTreeSet<Value>) -> bool {
        self.left_above
            .iter()
            .any(|(copy, above)| above.of == *v && (above.replaced || holds.contains(copy)))
    }

    /// The times of the files on a machine that a person changed from `before` to
    /// `after`.
    pub fn times(&mut self, times: &BTreeMap<String, SystemTime>, before: &Tree, after: &Tree) {
        for (path, item) in after {
            if let Some(time) = times.get(path).filter(|_| before.get(path) != Some(item)) {
                let times = self.times.entry(value(path, item)).or_default();
                times.insert(*time);
            }
        }
    }

    /// An engine stopped halfway in `when` on the machine's own clock, or tidied up after
    /// that. It gives the present time to what it is about to put in the trash. If it
    /// stops there, the file goes back. And after a power loss the file can be in both
    /// places, so a person has it with that time too.
    pub fn stopped(&mut self, when: RangeInclusive<SystemTime>) {
        self.stops.push(when);
    }

    /// A file in `tree` with a time that no person's edit gave it.
    pub fn wrong_time(&self, times: &BTreeMap<String, SystemTime>, tree: &Tree) -> Option<String> {
        times.iter().find_map(|(path, time)| {
            let right = self.times.get(&value(path, tree.get(path)?))?;
            let is_wrong =
                !right.contains(time) && !self.stops.iter().any(|when| when.contains(time));
            is_wrong.then(|| format!("{path} from {time:?}, not from {right:?}"))
        })
    }

    /// A person replaced this, and no engine can know. So it may come back.
    pub fn excuse(&mut self, v: &Value) {
        if let Some(made) = self.made.get_mut(v) {
            made.excused = true;
        }
    }

    /// No engine knows any more what a person replaced by this, or this by. So it may
    /// come back, and a new executable bit can give way.
    /// Only if it was made or replaced in a step and on a machine that is `forgotten`.
    pub fn forget(&mut self, v: &Value, forgotten: impl Fn(usize, MachineId) -> bool) {
        self.was_forgotten = true;
        if let Some(made) = self.made.get_mut(v) {
            made.excused |= made.replaced.is_some_and(|(step, by)| forgotten(step, by));
            made.from_twin &= !forgotten(made.by.0, made.by.1);
        }
    }

    /// An old table says which executable bit was agreed on, and that can be what another
    /// machine has only since then. So the bit that a machine without its table has here
    /// can win. Only the bit gives way, never the bytes.
    pub fn forget_bit(&mut self, here: &Value, forgotten: impl Fn(usize) -> bool) {
        if let Some(made) = twin(here).and_then(|twin| self.made.get_mut(&twin)) {
            made.from_twin &= !forgotten(made.by.0);
        }
    }

    /// The same for the bit that a person on machine `m` gave to what it has here.
    pub fn forget_own_bit(
        &mut self,
        here: &Value,
        m: MachineId,
        forgotten: impl Fn(usize) -> bool,
    ) {
        if let Some(made) = self.made.get_mut(here).filter(|made| made.by.1 == m) {
            made.from_twin &= !forgotten(made.by.0);
        }
    }

    /// All hold `tree`, and nothing is on its way that the lost table would have known.
    pub fn loss_is_over(&mut self, tree: &Tree) {
        if std::mem::take(&mut self.was_forgotten) {
            self.doubled.extend(doubled(tree).map(|(_, v)| v));
        }
    }

    /// The folder of a machine went back from `before` to `after`, which is an older one.
    /// `others` is what the other machines hold. What no other machine has is gone for good.
    /// What a person had replaced since then may come back.
    pub fn goes_back(&mut self, before: &Tree, after: &Tree, others: &[&Tree]) {
        let (had, holds) = (values(before), values(after));
        let elsewhere: BTreeSet<Value> = others.iter().flat_map(|tree| values(tree)).collect();
        let is_there = |v: &Value| holds.contains(v) || elsewhere.contains(v);
        for v in had.iter().filter(|v| !is_there(v)) {
            self.excuse(v);
            if let Some(made) = self.made.get_mut(v) {
                made.went_with_a_backup = !twin(v).is_some_and(|twin| is_there(&twin));
            }
        }
        for v in holds.difference(&had) {
            let made = self.made.get_mut(v);
            if let Some(made) = made.filter(|made| made.replaced.is_some()) {
                made.excused = true;
                made.over = false;
            }
        }
        let elsewhere: BTreeSet<String> = others.iter().flat_map(|tree| folders(tree)).collect();
        for gone in folders(before).difference(&folders(after)) {
            if !elsewhere.contains(gone) {
                self.folders.insert(gone.clone(), true);
            }
        }
    }

    /// Whether a person replaced this, or people let go of it under all its names.
    pub fn was_let_go(&self, v: &Value) -> bool {
        self.made.get(v).is_some_and(Made::was_let_go)
    }

    /// The same, or only under its own name, while a conflict copy of it stayed.
    pub fn was_let_go_in_place(&self, v: &Value) -> bool {
        self.was_let_go(v) || self.let_go.get(v).is_some_and(|names| names.contains(&v.0))
    }

    /// In which step and on which machine a person replaced this.
    pub fn replaced_by(&self, v: &Value) -> Option<(usize, MachineId)> {
        self.made.get(v)?.replaced
    }

    /// In which step and on which machine a person made this.
    pub fn made_by(&self, v: &Value) -> Option<(usize, MachineId)> {
        Some(self.made.get(v)?.by)
    }

    /// Whether a machine can hold this in the file and in a conflict copy of it too.
    pub fn may_be_doubled(&self, v: &Value) -> bool {
        self.was_forgotten || self.doubled.contains(v)
    }

    /// Whether a person replaced this, and it may come back all the same.
    pub fn may_return(&self, v: &Value) -> bool {
        let made = self.made.get(v);
        made.is_some_and(|made| made.replaced.is_some() && made.excused)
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
            // It is gone everywhere, so nobody can bring it back.
            made.excused &= !made.over;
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
                made.replaced.is_none()
                    && !made.excused
                    && !self.twin_is_enough(v, made, holds)
                    && !self.is_above(v, holds)
            })
    }

    /// The same, for what a machine lacks only for a moment.
    pub fn is_away(&self, v: &Value, holds: &BTreeSet<Value>) -> bool {
        // If a person lets go of one of two equal copies, a machine can lose that one before it
        // gets the other.
        self.is_missing(v, holds) && !self.made[v].undone && !self.let_go.contains_key(v)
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
                // Whoever gives a file another executable bit has replaced its twin by that,
                // and has not let go of the bytes. Another person can have.
                let is_another = |twin: &Made| {
                    !made.was_twin || twin.let_go_by.iter().any(|act| *act != made.by)
                };
                let gone = self.made.get(&twin);
                let is_gone = |t: &Made| t.went_with_a_backup || t.was_let_go() && is_another(t);
                holds.contains(&twin) || gone.is_some_and(is_gone)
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
        for (path, v) in doubled(tree) {
            if !self.may_be_doubled(&v) {
                found.renamed.push(format!(
                    "machine {m} holds {path}, and the file itself holds the same"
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
        let is_known = |v: &Value| {
            let is_above = self.left_above.get(v).is_some_and(|copy| !copy.replaced);
            is_above || self.made.contains_key(v)
        };
        for (path, item) in holds.iter().filter(|v| !is_known(v)) {
            found
                .unknown
                .push(format!("machine {m} holds {path} ({})", item.describe()));
        }
    }
}
