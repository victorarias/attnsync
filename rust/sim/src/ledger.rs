use std::collections::BTreeMap;

use crate::MachineId;

/// Every content the workload wrote or deleted, in order. The engine never
/// sees it; the simulation checks the final trees against it.
#[derive(Clone, Debug, Default)]
pub struct Ledger {
    entries: Vec<Written>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Written {
    pub step: usize,
    pub machine: MachineId,
    /// Relative to the synced folder.
    pub path: String,
    /// `None` for a delete.
    pub content: Option<Vec<u8>>,
}

impl Ledger {
    pub fn wrote(&mut self, step: usize, machine: MachineId, path: &str, content: &[u8]) {
        self.entries.push(Written {
            step,
            machine,
            path: path.to_owned(),
            content: Some(content.to_vec()),
        });
    }

    pub fn deleted(&mut self, step: usize, machine: MachineId, path: &str) {
        self.entries.push(Written {
            step,
            machine,
            path: path.to_owned(),
            content: None,
        });
    }

    pub fn entries(&self) -> &[Written] {
        &self.entries
    }

    /// What each path must end as on every machine: the last thing written
    /// there, since the workload writes on the home only.
    pub fn last_by_path(&self) -> BTreeMap<&str, &Written> {
        let mut last = BTreeMap::new();
        for w in &self.entries {
            last.insert(w.path.as_str(), w);
        }
        last
    }
}
