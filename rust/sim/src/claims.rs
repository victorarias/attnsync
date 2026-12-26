//! Whether "in sync" was true when the home said it.
//!
//! The home cannot know of an outpost's edit in the instant it is made, so two
//! folders may differ under a claim for a moment. That is allowed only if a
//! person made the difference, and only until the news can have arrived. A
//! difference that an engine's own write made is a false claim at once: an
//! engine knows what it is about to do.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use attnsync_clock::Instant;
use attnsync_kernel::fold_key;

use crate::MachineId;
use crate::clock::now;
use crate::ledger::{Value, values};
use crate::memdisk::Tree;

/// How long, in simulated time, everything takes that needs no time to pass.
/// Tokio's timers count whole milliseconds, so a wait that ends within the
/// present millisecond and one that rounds up from it are both over by then.
pub const INSTANT: Duration = Duration::from_millis(2);

/// How long an outpost may need to hear of a change at the home, which tells of it after
/// a scan.
pub const TOLD: Duration = Duration::from_secs(2);

/// The same for what is gone. If that is many files, the home waits 20 s before it
/// believes it, and begins again whenever more goes, or when it starts.
const DELETE_TOLD: Duration = Duration::from_secs(22);

const NEWS: &str = "the news of a person's edit had time to arrive";

#[derive(Clone, Copy, Debug)]
struct Change {
    /// Orders the changes of all machines.
    seq: u64,
    by_person: bool,
    at: Instant,
}

/// Who changed each path last, on each machine.
#[derive(Debug, Default)]
pub struct Changes {
    seq: u64,
    machines: Vec<Seen>,
    /// The home, and all it has held since it became it.
    held_as_home: (MachineId, BTreeSet<Value>),
    /// Of that, what it has held since each outpost was last in sync with it.
    held_since_sync: BTreeMap<MachineId, BTreeSet<Value>>,
}

#[derive(Clone, Debug, Default)]
struct Seen {
    tree: Tree,
    last: BTreeMap<String, Change>,
}

/// A time in which a link carried nothing and reported no error.
#[derive(Clone, Copy, Debug)]
pub struct Silence {
    pub since: Instant,
    /// When it last carried something, if that was later. Both sides wait for their deadline
    /// from here.
    pub spoke_at: Instant,
    /// When the home knows of it at the latest.
    pub noticed_by: Instant,
    pub until: Option<Instant>,
}

/// What a claim is judged by.
pub struct Rule {
    /// The longest a watcher takes to report a change.
    pub watch_lag: Duration,
    /// When the home's engine started.
    pub home_up: Instant,
    /// When another machine became the home. All that it has is news then.
    pub moved_at: Option<Instant>,
    /// How long an engine takes to notice that its link is silent.
    pub deadline: Duration,
}

impl Changes {
    pub fn new(machines: usize) -> Self {
        Self {
            seq: 0,
            machines: vec![Seen::default(); machines],
            held_as_home: Default::default(),
            held_since_sync: BTreeMap::new(),
        }
    }

    pub fn home_is(&mut self, m: MachineId) {
        // One that resumes after nobody took over has sent what it had before, too.
        if self.held_as_home.0 != m {
            self.held_as_home = (m, values(self.tree(m)));
            self.held_since_sync.clear();
        }
    }

    /// The home and outpost `o` are in sync, so nothing older is on its way to it.
    pub fn in_sync(&mut self, o: MachineId) {
        let holds = values(self.tree(self.held_as_home.0));
        self.held_since_sync.insert(o, holds);
    }

    /// What can be on its way from the home to outpost `o`.
    pub fn can_arrive(&self, o: MachineId) -> &BTreeSet<Value> {
        self.held_since_sync.get(&o).unwrap_or(&self.held_as_home.1)
    }

    /// What the home can have sent.
    pub fn held_as_home(&self) -> &BTreeSet<Value> {
        &self.held_as_home.1
    }

    pub fn tree(&self, m: MachineId) -> &Tree {
        &self.machines[m].tree
    }

    /// Machine `m` holds `tree` now. Call it before each act of a person, so
    /// what an engine did until then is not taken for the person's.
    pub fn saw(&mut self, m: MachineId, tree: Tree, by_person: bool) {
        let seen = &mut self.machines[m];
        for path in tree.keys().chain(seen.tree.keys()) {
            if tree.get(path) != seen.tree.get(path) {
                self.seq += 1;
                let change = Change {
                    seq: self.seq,
                    by_person,
                    at: now(),
                };
                seen.last.insert(path.clone(), change);
            }
        }
        seen.tree = tree;
        if self.held_as_home.0 == m {
            let holds = values(self.tree(m));
            for held in self.held_since_sync.values_mut() {
                held.extend(holds.iter().cloned());
            }
            self.held_as_home.1.extend(holds);
        }
    }

    /// Why a claim that `home` and `outpost` are in sync is false now, if it is.
    pub fn false_claim(
        &self,
        home: MachineId,
        outpost: MachineId,
        silence: Option<Silence>,
        rule: &Rule,
    ) -> Option<&'static str> {
        let (h, o) = (&self.machines[home], &self.machines[outpost]);
        h.tree
            .keys()
            .chain(o.tree.keys())
            .filter(|path| h.tree.get(*path) != o.tree.get(*path))
            .find_map(|path| {
                let (at_home, there) = (h.last.get(path), o.last.get(path));
                let on_home = at_home.map(|c| c.seq) > there.map(|c| c.seq);
                let last = if on_home { at_home } else { there }?;
                if !last.by_person {
                    return Some("an engine's own write made the difference");
                }
                // A watcher without lag reports at once, and the home needs no
                // message to hear of its own disk.
                let heard = if on_home && rule.watch_lag.is_zero() {
                    Duration::ZERO
                } else {
                    rule.watch_lag + INSTANT
                };
                let mut excused_until = last.at + heard;
                // Whatever happened at the home since: it cannot know of an edit
                // on the other side of a silent link.
                if let (Some(s), Some(there)) = (silence, there)
                    && there.by_person
                    && there.at + rule.watch_lag + INSTANT >= s.since
                {
                    let over = s.until.map_or(s.noticed_by, |u| u.min(s.noticed_by));
                    excused_until = excused_until.max(over + INSTANT);
                }
                (now() > excused_until).then_some(NEWS)
            })
    }

    /// Why the claim of `outpost` that it has nothing left to do is false now, if it is.
    /// It claims that only for what it has heard of. So what the home's engine did is
    /// news to it too, like what a person did there.
    pub fn false_idle(
        &self,
        home: MachineId,
        outpost: MachineId,
        silence: Option<Silence>,
        rule: &Rule,
    ) -> Option<&'static str> {
        let (h, o) = (&self.machines[home], &self.machines[outpost]);
        let last = h.last.values().map(|change| change.at).max();
        // The home may have noticed a silence long before the outpost does.
        let link_up = silence.map(|s| s.until.unwrap_or(s.spoke_at + rule.deadline));
        let up = Some(rule.home_up).max(link_up);
        let is_false = |path: &String| {
            // The home may have changed it, or a folder that it is in, under another
            // spelling.
            let key = fold_key(path);
            let leads_there = |other: &String| {
                let rest = key.strip_prefix(&fold_key(other));
                rest.is_some_and(|rest| rest.is_empty() || rest.starts_with('/'))
            };
            let mut names = BTreeSet::new();
            let mut on_the_way = h.tree.keys().filter(|other| leads_there(other));
            if !on_the_way.all(|name| names.insert(fold_key(name))) {
                // The home has two spellings of a name. It tells nobody of either, and
                // reports an error until a person has settled it.
                return false;
            }
            let at_home = h.last.iter().filter(|(other, _)| leads_there(other));
            let changed = at_home.map(|(_, change)| change.at).max();
            let changed = changed.max(rule.moved_at);
            let told = changed.and_then(|at| match h.tree.contains_key(path) {
                true => Some(up.max(Some(at))? + TOLD),
                false => Some(up.max(last)? + DELETE_TOLD),
            });
            let own = o.last.get(path).map(|c| c.at + rule.watch_lag + INSTANT);
            own.max(told).is_some_and(|until| now() > until)
        };
        let mut paths = h.tree.keys().chain(o.tree.keys());
        let is_wrong = paths.any(|path| h.tree.get(path) != o.tree.get(path) && is_false(path));
        is_wrong.then_some(NEWS)
    }
}
