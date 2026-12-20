// Conversion of lib/model/sharedpullerstate_test.go.

use std::collections::HashMap;
use std::sync::Arc;

use go::time::Time;
use parking_lot::RwLock;
use protocol::FileInfo;

use crate::{SharedPullerState, SharedPullerStateMut};

/// Test creating temporary file inside read-only directory
#[test]
fn test_read_only_dir() {
    let ffs = fs::new_filesystem(&fs::FILESYSTEM_TYPE_FAKE, &rand::string(32), &[]);
    let _ = ffs.mkdir("testdir", fs::FileMode(0o555));

    // Go's struct literal sets fs and tempName; every other field is zero.
    let s = SharedPullerState {
        sl: slogutil::logger(None),
        fs: ffs,
        folder: String::new(),
        temp_name: "testdir/.temp_name".to_string(),
        real_name: String::new(),
        reused: 0,
        ignore_perms: false,
        has_cur_file: false,
        cur_file: FileInfo::default(),
        cur_file_blocks: HashMap::new(),
        sparse: false,
        created: Time::default(),
        fsync: false,
        mut_: RwLock::new(SharedPullerStateMut {
            file: FileInfo::default(),
            err: None,
            writer: None,
            copy_total: 0,
            pull_total: 0,
            copy_origin: 0,
            copy_needed: 0,
            pull_needed: 0,
            updated: Time::default(),
            closed: false,
            available: Vec::new(),
            available_updated: Time::default(),
        }),
    };

    // Go checks for a nil fd; the Rust result has none.
    let fd: Arc<crate::LockedWriterAt> = match s.temp_file() {
        Ok(fd) => fd,
        Err(err) => panic!("{}", err),
    };
    let _ = fd;

    s.fail(None);
    let _ = s.final_close();
}
