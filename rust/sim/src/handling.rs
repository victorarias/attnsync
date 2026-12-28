//! What an engine does to people's contents while it works. At the end of a run
//! everything can be in its place again, and people still saw it vanish.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use attnsync_clock::Instant;
use attnsync_kernel::fold_key;

use crate::clock::now;
use crate::driver::{HOME, Kind, MachineId};
use crate::ledger::{Ledger, Value, doubled, under_their_names, value, values};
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

/// How long the news of a delete at the home may need to reach an outpost, if it is
/// connected. Receipt: 938 runs passed with this limit (2026-12-24).
const HEARD: Duration = Duration::from_secs(2);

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
    home: MachineId,
    /// On each machine, what an engine took away and nobody had replaced, and when.
    away: Vec<BTreeMap<Value, Instant>>,
    /// Of these, what the engine had swapped in just before, over something that a person
    /// had put there in that moment. It swapped it out again, and the person's is back. So
    /// nobody misses it.
    swapped_out: Vec<BTreeSet<Value>>,
    /// On each machine, what an engine swapped in like that, and what the person had there.
    swapped_in: Vec<BTreeMap<Value, SwappedIn>>,
    /// On each machine, when a person last changed each name.
    touched: Vec<BTreeMap<String, Instant>>,
    /// On each machine, when a person last gave each name another spelling.
    respelled: Vec<BTreeMap<String, Instant>>,
    /// On each machine that is stopping, since when. Nobody looks at it until it has
    /// stopped, so what is new then can have come at any time since.
    stopping: Vec<Option<Instant>>,
    /// On each machine, until when a write that failed may hold its engine up.
    held_up: Vec<Option<Instant>>,
    /// On each machine, the names that an engine emptied while the home has something
    /// there: when, and where the conflict copy is, if it made one.
    freed: Vec<BTreeMap<String, (Instant, Option<String>)>>,
    /// When the last connection of each outpost began. None on the home.
    connected: Vec<Option<Instant>>,
    /// Since when the home has something at each name, without a break.
    at_home: BTreeMap<String, Instant>,
    /// When the home last had nothing more at a name that it had something at.
    emptied_at_home: BTreeMap<String, Instant>,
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

#[derive(Clone, Debug)]
struct SwappedIn {
    at: Instant,
    path: String,
    persons: Tree,
}

/// Whether one of the two is the other or a folder above it.
fn are_related(a: &str, b: &str) -> bool {
    let is_above = |a: &str, b: &str| b.strip_prefix(a).is_some_and(|rest| rest.starts_with('/'));
    a == b || is_above(a, b) || is_above(b, a)
}

/// What `tree` has at `path` and below it.
fn part_at(tree: &Tree, path: &str) -> Tree {
    let is_in = |p: &str| p.starts_with(path) && are_related(p, path);
    let part = tree.iter().filter(|(p, _)| is_in(p));
    part.map(|(p, item)| (p.clone(), item.clone())).collect()
}

/// Whether `tree` has something at `path`, in any spelling.
fn is_there(tree: &Tree, path: &str) -> bool {
    let key = fold_key(path);
    tree.contains_key(path) || tree.keys().any(|p| fold_key(p) == key)
}

impl Handling {
    pub fn new(machines: usize) -> Self {
        Self {
            home: HOME,
            away: vec![BTreeMap::new(); machines],
            swapped_out: vec![BTreeSet::new(); machines],
            swapped_in: vec![BTreeMap::new(); machines],
            touched: vec![BTreeMap::new(); machines],
            respelled: vec![BTreeMap::new(); machines],
            stopping: vec![None; machines],
            held_up: vec![None; machines],
            freed: vec![BTreeMap::new(); machines],
            connected: vec![None; machines],
            at_home: BTreeMap::new(),
            emptied_at_home: BTreeMap::new(),
            held: vec![BTreeMap::new(); machines],
            named: BTreeMap::new(),
            came: vec![BTreeMap::new(); machines],
            unnoted: vec![BTreeMap::new(); machines],
            replaced: vec![BTreeMap::new(); machines],
            taken: vec![BTreeSet::new(); machines],
        }
    }

    /// Machine `m` went from `before` to `after`, by an engine or a person. If the power went,
    /// `at_loss` is what it held just before. What is gone since then the power loss undid.
    pub fn saw(
        &mut self,
        m: MachineId,
        before: &Tree,
        after: &Tree,
        by_person: bool,
        at_loss: Option<&Tree>,
        ledger: &Ledger,
    ) -> Option<(Kind, String)> {
        let (had, holds) = (values(before), values(after));
        let came = self.stopping[m].unwrap_or_else(now);
        for v in had.difference(&values(at_loss.unwrap_or(after))) {
            if by_person {
                self.taken[m].remove(v);
            } else {
                self.taken[m].insert(v.clone());
            }
        }
        if !by_person {
            for v in holds.difference(&had) {
                self.came[m].insert(v.clone(), now());
                self.swapped_out[m].remove(v);
                self.swapped_in[m].remove(v);
            }
            for (path, item) in after {
                if before.get(path).is_none_or(|old| old == item) {
                    continue;
                }
                let is_new =
                    |(p, at): (&String, &Instant)| came <= *at + LOOKED && are_related(p, path);
                if self.touched[m].iter().any(is_new) {
                    let swapped_in = SwappedIn {
                        at: now(),
                        path: path.clone(),
                        persons: part_at(before, path),
                    };
                    self.swapped_in[m].insert(value(path, item), swapped_in);
                }
            }
            for (path, item) in before {
                if after.contains_key(path) || *item == Item::Dir || is_there(after, path) {
                    continue;
                }
                let v = value(path, item);
                let mut new = after.iter().filter(|(p, _)| !before.contains_key(*p));
                let copy = new.find(|(p, item)| value(p, item) == v);
                // Otherwise the home may have deleted what was here. If that was since this
                // connection began, the home can have something there again, and the news
                // of that can still be on its way.
                let key = fold_key(path);
                let was_deleted = self.connected[m].is_some_and(|since| {
                    let emptied = self.emptied_at_home.get(&key);
                    emptied.is_some_and(|at| *at >= since - NOTED && now() <= *at + HEARD)
                });
                let home_had_it = !was_deleted
                    && self.held[m].get(&key).is_some_and(|here| {
                        let at_home = self.at_home.get(&key);
                        at_home.is_some_and(|since| since <= here)
                    });
                let stops_halfway = copy.is_some() && self.was_respelled(m, &key, now());
                if (copy.is_some() || home_had_it) && !stops_halfway {
                    let copy = copy.map(|(path, _)| path.clone());
                    self.freed[m].insert(path.clone(), (now(), copy));
                }
            }
            for v in had.difference(&holds) {
                if ledger.is_away(v, &holds) {
                    self.away[m].entry(v.clone()).or_insert_with(now);
                    let swapped_in = self.swapped_in[m].remove(v);
                    if swapped_in.is_some_and(|s| {
                        now() <= s.at + PUT_BACK && part_at(after, &s.path) == s.persons
                    }) {
                        self.swapped_out[m].insert(v.clone());
                    }
                }
            }
        }
        if by_person {
            for path in before.keys().chain(after.keys()) {
                if before.get(path) != after.get(path) {
                    self.touched[m].insert(path.clone(), now());
                }
            }
            for path in after.keys() {
                if !before.contains_key(path) && is_there(before, path) {
                    self.respelled[m].insert(fold_key(path), now());
                }
            }
            // Whoever changes the copy at once stops the engine halfway. It looks again
            // before it goes on. So does a new spelling of the name or of a folder above.
            let is_untouched = |copy: &String| before.get(copy) == after.get(copy);
            let mut freed = std::mem::take(&mut self.freed[m]);
            freed.retain(|path, (at, copy)| {
                copy.as_ref().is_none_or(|copy| {
                    is_untouched(copy) && !self.was_respelled(m, &fold_key(path), *at)
                })
            });
            self.freed[m] = freed;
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
        if m != self.home {
            return None;
        }
        for (path, _) in self.at_home.extract_if(.., |path, _| !there.contains(path)) {
            self.emptied_at_home.insert(path, now());
        }
        // A disk that tells spellings apart can hold two of one name, and the outposts have
        // only one of them. If that one goes, they delete it before they fetch the other.
        for path in before.keys().filter(|path| !after.contains_key(*path)) {
            let key = fold_key(path);
            let is_other = |p: &&String| *p != path && fold_key(p) == key;
            if before
                .keys()
                .filter(is_other)
                .any(|p| after.contains_key(p))
            {
                self.emptied_at_home.insert(key, now());
            }
        }
        for path in there {
            self.at_home.entry(path).or_insert_with(now);
        }
        let named = under_their_names(after);
        let mut gave_way = None;
        if !by_person {
            let had_copies = &values(before) - &under_their_names(before);
            let copied = holds.iter().find(|v| {
                // What counts is when the engine took it, not when the copy came.
                let took = self.away[m].get(*v).copied().unwrap_or(came);
                let old = self.named.get(*v).is_some_and(|at| took > *at + LOOKED);
                let is_copy = !named.contains(*v);
                // An outpost can offer again what the home has only as a conflict copy, from
                // an old table, and take it back. Or a person deletes one of the two, also on
                // another machine. Then the copy is not what became of it.
                let was_doubled = ledger.may_be_doubled(v)
                    && (ledger.was_let_go_in_place(v)
                        || doubled(before).any(|(_, d)| d == **v) && !is_there(after, &v.0));
                old && is_copy
                    && !was_doubled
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

    /// Whether a person gave `name` or a folder above it another spelling on machine `m`, so
    /// close to `freed`, when its engine made a conflict copy, that the engine did not know.
    /// It has to compare again then, before it puts something else there. For that an
    /// outpost needs its connection, and the home needs none.
    fn was_respelled(&self, m: MachineId, name: &str, freed: Instant) -> bool {
        m != self.home
            && self.respelled[m].iter().any(|(respelled, at)| {
                let is_close = freed <= *at + LOOKED && *at <= freed + LOOKED;
                is_close && name.starts_with(respelled.as_str()) && are_related(respelled, name)
            })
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
        if m == self.home {
            let named = under_their_names(tree);
            self.named.retain(|v, _| named.contains(v));
        }
    }

    /// Machine `m` is told to stop. [`Self::stopped`] once that is looked at.
    pub fn stops(&mut self, m: MachineId) {
        self.stopping[m] = Some(now());
    }

    pub fn stopped(&mut self, m: MachineId) {
        self.stopping[m] = None;
    }

    /// Machine `m` is the home from now on, and holds `tree`. What the last home had at a
    /// name too, the home has had there since then.
    pub fn home_is(&mut self, m: MachineId, tree: &Tree) {
        self.home = m;
        self.connected[m] = None;
        self.freed[m].clear();
        let there: BTreeSet<String> = tree.keys().map(|path| fold_key(path)).collect();
        let named = under_their_names(tree);
        self.at_home.retain(|path, _| there.contains(path));
        self.named.retain(|v, _| named.contains(v));
        for path in there {
            self.at_home.entry(path).or_insert_with(now);
        }
        for v in named {
            self.named.entry(v).or_insert_with(now);
        }
    }

    pub fn connects(&mut self, m: MachineId) {
        self.connected[m] = Some(now());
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
        let swapped_out = &self.swapped_out[m];
        let is_missed =
            |(v, at): &(&Value, &Instant)| now() > **at + PUT_BACK && !swapped_out.contains(*v);
        let ((path, item), _) = away.iter().find(is_missed)?;
        let what = item.describe();
        Some(format!(
            "an engine took {path} ({what}) away on machine {m}"
        ))
    }
}
