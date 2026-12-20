// Conversion of lib/fs/walkfs_test.go.
//
// testWalkTraverseDirJunct and testWalkInfiniteRecursion exercise Windows
// directory junctions and skip everywhere else; they are not converted.

use crate::filesystem::{FileMode, new_filesystem};
use crate::types::FilesystemType;

pub(crate) fn test_walk_skip_symlink(fs_type: &FilesystemType, uri: &str) {
    let fs = new_filesystem(fs_type, uri, &[]);

    fs.mkdir_all("target/foo", FileMode(0o755)).unwrap();
    fs.mkdir("towalk", FileMode(0o755)).unwrap();
    fs.create_symlink("target", "towalk/symlink").unwrap();
    fs.walk("towalk", &mut |_path, info, err| {
        if let Some(err) = err {
            panic!("{err}");
        }
        let info = info.expect("info without error");
        if info.name() != "symlink" && info.name() != "towalk" {
            panic!("Walk unexpected file {}", info.name());
        }
        Ok(())
    })
    .unwrap();
}
