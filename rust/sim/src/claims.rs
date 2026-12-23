//! Whether "in sync" was true when the home said it.
//!
//! The home cannot know of an outpost's edit in the instant it is made, so two
//! folders may differ under a claim for a moment. That is allowed only if a
//! person made the difference, and only until the news can have arrived. A
//! difference that an engine's own write made is a false claim at once: an
//! engine knows what it is about to do.

use std::time::Duration;

use attnsync_clock::Instant;

use crate::MachineId;
use crate::clock::now;
use crate::memdisk::Tree;

/// How long, in simulated time, everything takes that needs no time to pass.
/// Tokio's timers count whole milliseconds, so a wait that ends within the
/// present millisecond and one that rounds up from it are both over by then.
pub const INSTANT: Duration = Duration::from_millis(2);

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
}

#[derive(Clone, Debug, Default)]
struct Seen {
    tree: Tree,
    last: std::collections::BTreeMap<String, Change>,
}

/// A time in which a link carried nothing and reported no error.
#[derive(Clone, Copy, Debug)]
pub struct Silence {
    pub since: Instant,
    pub until: Option<Instant>,
}

/// What a claim is judged by.
pub struct Rule {
    /// The longest a watcher takes to report a change.
    pub watch_lag: Duration,
    /// How long an engine may take to notice that a link is silent.
    pub silence_limit: Duration,
}

impl Changes {
    pub fn new(machines: usize) -> Self {
        Self {
            seq: 0,
            machines: vec![Seen::default(); machines],
        }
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
                    let limit = s.since + rule.silence_limit;
                    excused_until =
                        excused_until.max(s.until.map_or(limit, |u| u.min(limit)) + INSTANT);
                }
                (now() > excused_until).then_some("the news of a person's edit had time to arrive")
            })
    }
}
