// Conversion of lib/osutil/tempfile.go.

use std::sync::{Arc, Mutex};

use fs::{File, FileMode, Filesystem, OPT_CREATE, OPT_EXCLUSIVE, OPT_READ_WRITE};
use go::errors::Error;
use go::filepath;

static RAND: Mutex<u32> = Mutex::new(0);

fn reseed() -> u32 {
    (go::time::now().unix_nano() + i64::from(std::process::id())) as u32
}

fn next_suffix() -> String {
    let mut rand = RAND.lock().unwrap_or_else(|e| e.into_inner());
    let mut r = *rand;
    if r == 0 {
        r = reseed();
    }
    r = r.wrapping_mul(1664525).wrapping_add(1013904223); // constants from Numerical Recipes
    *rand = r;
    drop(rand);
    (1_000_000_000 + i64::from(r % 1_000_000_000)).to_string()[1..].to_string()
}

/// TempFile creates a new temporary file in the directory dir
/// with a name beginning with prefix, opens the file for reading
/// and writing, and returns the resulting *os.File.
/// If dir is the empty string, TempFile uses the default directory
/// for temporary files (see os.TempDir).
/// Multiple programs calling TempFile simultaneously
/// will not choose the same file. The caller can use f.Name()
/// to find the pathname of the file. It is the caller's responsibility
/// to remove the file when no longer needed.
pub fn temp_file(
    filesystem: &dyn Filesystem,
    dir: &str,
    prefix: &str,
) -> Result<Arc<dyn File>, Error> {
    let mut nconflict = 0;
    let mut last_err = None;
    for _ in 0..10000 {
        let name = filepath::join(&[dir.to_string(), format!("{prefix}{}", next_suffix())]);
        match filesystem.open_file(
            &name,
            OPT_READ_WRITE | OPT_CREATE | OPT_EXCLUSIVE,
            FileMode(0o600),
        ) {
            Err(err) if fs::is_exist(&err) => {
                nconflict += 1;
                if nconflict > 10 {
                    *RAND.lock().unwrap_or_else(|e| e.into_inner()) = reseed();
                }
                last_err = Some(err);
                continue;
            }
            res => return res,
        }
    }
    Err(last_err.expect("the loop ran"))
}
