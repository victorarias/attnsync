// Conversion of lib/versioner/empty_dir_tracker.go.

use std::collections::HashSet;

use fs::Filesystem;
use go::filepath;

/// Go's `emptyDirTracker map[string]struct{}`.
#[derive(Debug, Default)]
pub(crate) struct EmptyDirTracker(HashSet<String>);

impl EmptyDirTracker {
    pub(crate) fn add_dir(&mut self, path: &str) {
        if path == "." {
            return;
        }
        self.0.insert(path.to_string());
    }

    /// Remove all dirs from the path to the file
    pub(crate) fn add_file(&mut self, path: &str) {
        let mut dir = filepath::dir(path);
        while dir != "." {
            self.0.remove(&dir);
            dir = filepath::dir(&dir);
        }
    }

    pub(crate) fn empty_dirs(&self) -> Vec<String> {
        let mut empty: Vec<String> = self.0.iter().cloned().collect();
        empty.sort_by(|a, b| b.cmp(a));
        empty
    }

    pub(crate) fn delete_empty_dirs(&self, filesystem: &dyn Filesystem) {
        for path in self.empty_dirs() {
            slogutil::adapter(Some(&fs::logger(filesystem)))
                .debugln(&[&"Cleaner: deleting empty directory", &path]);
            if let Err(err) = filesystem.remove(&path) {
                fs::logger(filesystem).warn(
                    "Failed to remove versioned directory",
                    &[slogutil::file_path(&path), slogutil::error(&err)],
                );
            }
        }
    }
}
