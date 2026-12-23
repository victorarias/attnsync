//! What an engine does to people's contents while it works. At the end of a run
//! everything can be in its place again, and people still saw it vanish.

use std::collections::BTreeMap;
use std::time::Duration;

use attnsync_clock::Instant;

use crate::clock::now;
use crate::driver::{HOME, Kind, MachineId};
use crate::ledger::{Ledger, Value, under_their_names, values};
use crate::memdisk::Tree;

/// How long an engine may take to put what it moved aside under another name.
/// The small engine needs at most five calls of 2 ms.
const PUT_BACK: Duration = Duration::from_millis(20);

/// How long before an engine's change the home can have looked at the name. An
/// edit after that look becomes the conflict copy, and nothing is lost.
const LOOKED: Duration = Duration::from_millis(40);

#[derive(Debug)]
pub struct Handling {
    /// On each machine, what an engine took away and nobody had replaced.
    away: Vec<BTreeMap<Value, Instant>>,
    /// Since when the home holds each content under its own name.
    named: BTreeMap<Value, Instant>,
}

impl Handling {
    pub fn new(machines: usize) -> Self {
        Self {
            away: vec![BTreeMap::new(); machines],
            named: BTreeMap::new(),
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
        let holds = values(after);
        if !by_person {
            for v in values(before).difference(&holds) {
                if ledger.is_missing(v, &holds) {
                    self.away[m].entry(v.clone()).or_insert_with(now);
                }
            }
        }
        if m != HOME {
            return None;
        }
        let named = under_their_names(after);
        let mut gave_way = None;
        if !by_person {
            let had_copies = &values(before) - &under_their_names(before);
            let copied = holds.iter().find(|v| {
                let old = self.named.get(*v).is_some_and(|at| now() > *at + LOOKED);
                let is_copy = !named.contains(*v);
                old && is_copy && !had_copies.contains(*v) && !ledger.is_respelled(&v.0)
            });
            gave_way = copied.map(|(path, item)| {
                let what = item.describe();
                let detail = format!("the home's own {path} ({what}) became a conflict copy");
                (Kind::GaveWay, detail)
            });
        }
        for v in named {
            self.named.entry(v).or_insert_with(now);
        }
        gave_way
    }

    /// What has been away for too long on machine `m`, which holds `tree`. While a
    /// machine is down, its engine can put nothing back. An outpost whose home made
    /// it a conflict copy has to fetch it under that name.
    pub fn away_too_long(
        &mut self,
        m: MachineId,
        tree: &Tree,
        home: &Tree,
        is_down: bool,
        ledger: &Ledger,
    ) -> Option<String> {
        let away = &mut self.away[m];
        if away.is_empty() {
            return None;
        }
        let holds = values(tree);
        let copies = &values(home) - &under_their_names(home);
        away.retain(|v, _| ledger.is_missing(v, &holds) && !copies.contains(v));
        if is_down {
            away.values_mut().for_each(|at| *at = now());
        }
        let ((path, item), _) = away.iter().find(|(_, at)| now() > **at + PUT_BACK)?;
        let what = item.describe();
        Some(format!(
            "an engine took {path} ({what}) away on machine {m}"
        ))
    }
}
