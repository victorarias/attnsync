//! What the other side leaves out of a folder.

use attnsync_disk::{FsBehavior, IgnoreList, IgnoreRule};
use attnsync_kernel::RelPath;
use attnsync_link::Ignores;

/// The peer's list, read as its own disk compares names.
pub struct PeerIgnores {
    list: IgnoreList,
    names: FsBehavior,
}

impl PeerIgnores {
    pub fn new(said: &Ignores) -> Self {
        // Whether a file may go with its folder is for the peer to decide.
        let rules = said.patterns.iter().map(|p| IgnoreRule::new(p, false));
        Self {
            list: IgnoreList::new(rules.collect()),
            names: FsBehavior {
                case_sensitive: said.case_sensitive,
                normalization_sensitive: said.normalization_sensitive,
            },
        }
    }

    pub fn hides(&self, path: &RelPath) -> bool {
        self.list.is_ignored_path(path.as_str(), self.names)
    }
}
