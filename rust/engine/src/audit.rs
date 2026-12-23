//! The home and an outpost check that "in sync" is true. The home says what its table
//! holds, as one hash, and the outpost compares that with its own table. Whether a table is
//! true to its disk is what each machine checks by itself, in its hourly scan.

use std::time::Duration;

use attnsync_kernel::{Hash, Kind, RelPath};

/// From one audit to the next. The first one comes as soon as an outpost that has just
/// connected has nothing left to do.
pub const AUDIT_EVERY: Duration = Duration::from_secs(60 * 60);

/// One hash over a list of entries, which is sorted by path.
pub fn digest<'a>(entries: impl Iterator<Item = (&'a RelPath, &'a Kind)>) -> Hash {
    let mut hasher = blake3::Hasher::new();
    for (path, kind) in entries {
        // No path and no target of a symlink has a zero byte in it.
        hasher.update(path.as_str().as_bytes()).update(&[0]);
        match kind {
            Kind::File { hash, exec } => hasher.update(&[1, u8::from(*exec)]).update(&hash.0),
            Kind::Folder => hasher.update(&[2]),
            Kind::Symlink { target } => hasher.update(&[3]).update(target.as_bytes()).update(&[0]),
        };
    }
    Hash(*hasher.finalize().as_bytes())
}
