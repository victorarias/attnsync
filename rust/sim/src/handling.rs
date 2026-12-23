//! What an engine does to people's contents while it works. At the end of a run
//! everything can be in its place again, and people still saw it vanish.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use attnsync_clock::Instant;
use attnsync_kernel::fold_key;

use crate::clock::now;
use crate::driver::{HOME, Kind, MachineId};
use crate::ledger::{Ledger, Value, under_their_names, value, values};
use crate::memdisk::{Item, Tree};

/// How long an engine may take to put what it moved aside under another name.
/// Receipt: 22 ms at most in 6,400 runs (2026-12-23), in which each call to the disk takes
/// up to 2 ms.
const PUT_BACK: Duration = Duration::from_millis(100);

/// How long a name may be empty while the home has a file there. It is 43 ms at most in
/// all runs but one of 14,000 (2026-12-23). In that one, someone gave a folder and the
/// file in it a new spelling while the home read the folder. So the home saw the file only
/// with its next scan, 100 ms later.
const EMPTY: Duration = Duration::from_millis(500);

/// How long before an engine's change the home can have looked at the name. An
/// edit after that look becomes the conflict copy, and nothing is lost.
const LOOKED: Duration = Duration::from_millis(40);

/// How long an engine may need to note in its table what it has put on the disk.
/// Receipt: 77 ms is enough in 3,192 runs (2026-12-23). How often this excuses
/// something is in `Stats::unnoted`.
pub const NOTED: Duration = Duration::from_millis(200);

/// How long the next engine may need to open the folder and finish what the last one
/// began. After a disk that failed, an engine waits for 1 s before it opens the folder
/// again, and that takes 0.5 s.
pub const OPENED: Duration = Duration::from_secs(2);

#[derive(Debug)]
pub struct Handling {
    /// On each machine, what an engine took away and nobody had replaced, and when.
    away: Vec<BTreeMap<Value, Instant>>,
    /// On each machine, until when a write that failed may hold its engine up.
    held_up: Vec<Option<Instant>>,
    /// On each machine, the names that an engine emptied while the home has something
    /// there: when, and where the conflict copy is, if it made one.
    freed: Vec<BTreeMap<String, (Instant, Option<String>)>>,
    /// Since when the home has something at each name, without a break.
    at_home: BTreeMap<String, Instant>,
    /// On each machine, since when each name holds what it holds. A new spelling changes
    /// nothing about that.
    held: Vec<BTreeMap<String, Instant>>,
    /// Since when the home holds each content under its own name.
    named: BTreeMap<Value, Instant>,
    /// On each machine, when an engine put each content there.
    came: Vec<BTreeMap<Value, Instant>>,
    /// Of these, what came just before a crash or a write that failed, and when that was.
    /// The table does not say yet that it came. If a person replaces it before the
    /// next engine finds it there, no engine will know what that person saw.
    unnoted: Vec<BTreeMap<Value, Instant>>,
    /// The other order: what a person replaced just after it came, and when it came.
    /// If the machine goes down now, no engine will know either.
    replaced: Vec<BTreeMap<Value, Instant>>,
    /// On each machine, what an engine took out of the folder.
    taken: Vec<BTreeSet<Value>>,
}

/// Whether `tree` has something at `path`, in any spelling.
fn is_there(tree: &Tree, path: &str) -> bool {
    let key = fold_key(path);
    tree.contains_key(path) || tree.keys().any(|p| fold_key(p) == key)
}

impl Handling {
    pub fn new(machines: usize) -> Self {
        Self {
            away: vec![BTreeMap::new(); machines],
            held_up: vec![None; machines],
            freed: vec![BTreeMap::new(); machines],
            at_home: BTreeMap::new(),
            held: vec![BTreeMap::new(); machines],
            named: BTreeMap::new(),
            came: vec![BTreeMap::new(); machines],
            unnoted: vec![BTreeMap::new(); machines],
            replaced: vec![BTreeMap::new(); machines],
            taken: vec![BTreeSet::new(); machines],
        }
    }

    /// Machine `m` went from `before` to `after`, by an engine or a person.
    pub fn saw(
        &mut self,
        m: MachineId,
        before: &Tree,
        after: &Tree,
        by_person: bool,
        ledger: &Ledger,
    ) -> Option<(Kind, String)> {
        let (had, holds) = (values(before), values(after));
        for v in had.difference(&holds) {
            if by_person {
                self.taken[m].remove(v);
            } else {
                self.taken[m].insert(v.clone());
            }
        }
        if !by_person {
            for v in holds.difference(&had) {
                self.came[m].insert(v.clone(), now());
            }
            for (path, item) in before {
                if after.contains_key(path) || *item == Item::Dir || is_there(after, path) {
                    continue;
                }
                let v = value(path, item);
                let mut new = after.iter().filter(|(p, _)| !before.contains_key(*p));
                let copy = new.find(|(p, item)| value(p, item) == v);
                // Otherwise the home may have deleted what was here.
                let home_had_it = self.held[m].get(&fold_key(path)).is_some_and(|here| {
                    let at_home = self.at_home.get(&fold_key(path));
                    at_home.is_some_and(|since| since <= here)
                });
                if copy.is_some() || home_had_it {
                    let copy = copy.map(|(path, _)| path.clone());
                    self.freed[m].insert(path.clone(), (now(), copy));
                }
            }
            for v in had.difference(&holds) {
                if ledger.is_away(v, &holds) {
                    self.away[m].entry(v.clone()).or_insert_with(now);
                }
            }
        }
        if by_person {
            // Whoever changes the copy at once stops the engine halfway. It looks again
            // before it goes on.
            let is_untouched = |copy: &String| before.get(copy) == after.get(copy);
            self.freed[m].retain(|_, (_, copy)| copy.as_ref().is_none_or(is_untouched));
        }
        let there: BTreeSet<String> = after.keys().map(|path| fold_key(path)).collect();
        self.held[m].retain(|key, _| there.contains(key));
        for (path, item) in after {
            let key = fold_key(path);
            let was_here = |(p, before): (&String, &Item)| before == item && fold_key(p) == key;
            if before.get(path) != Some(item) && !before.iter().any(was_here) {
                self.held[m].insert(key, now());
            }
        }
        if m != HOME {
            return None;
        }
        self.at_home.retain(|path, _| there.contains(path));
        for path in there {
            self.at_home.entry(path).or_insert_with(now);
        }
        let named = under_their_names(after);
        let mut gave_way = None;
        if !by_person {
            let had_copies = &values(before) - &under_their_names(before);
            let copied = holds.iter().find(|v| {
                // What counts is when the engine took it, not when the copy came.
                let took = self.away[m].get(*v).copied().unwrap_or_else(now);
                let old = self.named.get(*v).is_some_and(|at| took > *at + LOOKED);
                let is_copy = !named.contains(*v);
                old && is_copy
                    && !had_copies.contains(*v)
                    && !ledger.is_respelled(&v.0)
                    && !ledger.may_return(v)
            });
            gave_way = copied.map(|(path, item)| {
                let what = item.describe();
                let detail = format!("the home's own {path} ({what}) became a conflict copy");
                (Kind::GaveWay, detail)
            });
        }
        if by_person {
            // What a person replaced is not the home's any more.
            self.named.retain(|v, _| named.contains(v));
        }
        for v in named {
            self.named.entry(v).or_insert_with(now);
        }
        gave_way
    }

    /// What a person who changes machine `m` from `before` to `after` replaces, and no
    /// engine will know of.
    pub fn unnoted(&mut self, m: MachineId, before: &Tree, after: &Tree) -> Vec<Value> {
        let gone = &values(before) - &values(after);
        for v in &gone {
            if let Some(at) = self.came[m].remove(v) {
                self.replaced[m].insert(v.clone(), at);
            }
        }
        let is_unnoted = |v: &Value| {
            let down = self.unnoted[m].get(v);
            down.is_some_and(|at| now() <= *at + OPENED)
        };
        gone.into_iter().filter(is_unnoted).collect()
    }

    /// Machine `m` is down, or a write of its engine failed. What the engine did just
    /// before is on the disk and may not be in the table, and it may take a while until
    /// the engine goes on. Returns what people replaced of
    /// it, and no engine will know of.
    pub fn missed_by_table(&mut self, m: MachineId) -> Vec<Value> {
        self.freed[m].clear();
        self.held_up[m] = Some(now() + OPENED);
        let came = std::mem::take(&mut self.came[m]);
        let is_new = |(_, at): &(Value, Instant)| now() <= *at + NOTED;
        self.unnoted[m].extend(came.into_iter().filter(is_new));
        self.unnoted[m].values_mut().for_each(|at| *at = now());
        let replaced = std::mem::take(&mut self.replaced[m]);
        replaced
            .into_iter()
            .filter(is_new)
            .map(|(v, _)| v)
            .collect()
    }

    /// Machine `m` is down and holds `tree`. A power loss may have undone what the
    /// engine wrote, and the next engine has to open the folder first. The end of the
    /// run tells what is lost.
    pub fn crashed(&mut self, m: MachineId, tree: &Tree) {
        self.away[m].clear();
        self.freed[m].clear();
        if m == HOME {
            let named = under_their_names(tree);
            self.named.retain(|v, _| named.contains(v));
        }
    }

    /// How much an engine took out of the folder of machine `m`.
    pub fn taken(&self, m: MachineId) -> usize {
        self.taken[m].len()
    }

    /// Something that an engine took out of the folder of machine `m`, and that is
    /// neither in `kept` nor in the folder now.
    pub fn not_in(&self, m: MachineId, kept: &[Item], tree: &Tree) -> Option<String> {
        let same = |a: &Item, b: &Item| match (a, b) {
            (Item::File { content: a, .. }, Item::File { content: b, .. }) => a == b,
            (a, b) => a == b,
        };
        let is_kept = |item| kept.iter().chain(tree.values()).any(|k| same(k, item));
        let (path, item) = self.taken[m].iter().find(|(_, item)| !is_kept(item))?;
        Some(format!("{path} ({})", item.describe()))
    }

    /// A name that has been empty for too long on machine `m`, which holds `tree`. The
    /// engine took away what was there before it had what comes there.
    pub fn empty_too_long(&mut self, m: MachineId, tree: &Tree, home: &Tree) -> Option<String> {
        let freed = &mut self.freed[m];
        // Once a file has the name of a folder, nothing can be below it.
        let is_below_a_file = |path: &str| {
            let mut above = path.match_indices('/').map(|(end, _)| &path[..end]);
            above.any(|dir| tree.get(dir).is_some_and(|item| *item != Item::Dir))
        };
        freed.retain(|path, _| {
            !is_there(tree, path) && is_there(home, path) && !is_below_a_file(path)
        });
        let (path, _) = freed.iter().find(|(_, (at, _))| now() > *at + EMPTY)?;
        Some(format!("machine {m} has nothing at {path}"))
    }

    /// What has been away for too long on machine `m`, which holds `tree`. An outpost
    /// whose home made it a conflict copy has to fetch it under that name.
    pub fn away_too_long(
        &mut self,
        m: MachineId,
        tree: &Tree,
        home: &Tree,
        ledger: &Ledger,
    ) -> Option<String> {
        let away = &mut self.away[m];
        if away.is_empty() {
            return None;
        }
        let holds = values(tree);
        let copies = &values(home) - &under_their_names(home);
        away.retain(|v, _| ledger.is_away(v, &holds) && !copies.contains(v));
        if self.held_up[m].is_some_and(|until| now() <= until) {
            return None;
        }
        let ((path, item), _) = away.iter().find(|(_, at)| now() > **at + PUT_BACK)?;
        let what = item.describe();
        Some(format!(
            "an engine took {path} ({what}) away on machine {m}"
        ))
    }
}
