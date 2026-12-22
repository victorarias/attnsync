//! A second filesystem for tests of what cannot be renamed across one: a tmpfs
//! on Linux, a mounted disk image on macOS.

use std::path::PathBuf;

use tempfile::TempDir;

pub struct OtherFilesystem {
    /// An empty folder on it, with symlinks resolved.
    pub path: PathBuf,
    _dir: TempDir,
}

#[cfg(target_os = "linux")]
impl OtherFilesystem {
    pub fn mount() -> Self {
        let dir = TempDir::new_in("/dev/shm").expect("tempdir in /dev/shm");
        Self {
            path: std::fs::canonicalize(dir.path()).unwrap(),
            _dir: dir,
        }
    }
}

#[cfg(target_os = "macos")]
impl OtherFilesystem {
    pub fn mount() -> Self {
        let dir = TempDir::new().unwrap();
        let image = dir.path().join("second.dmg");
        let mount = dir.path().join("mnt");
        std::fs::create_dir(&mount).unwrap();
        let created = std::process::Command::new("hdiutil")
            .args(["create", "-size", "16m", "-fs", "APFS"])
            .args(["-volname", "attnsync_test"])
            .arg(&image)
            .status()
            .expect("hdiutil create");
        assert!(created.success(), "hdiutil create failed");
        let attached = std::process::Command::new("hdiutil")
            .args(["attach", "-nobrowse", "-mountpoint"])
            .arg(&mount)
            .arg(&image)
            .status()
            .expect("hdiutil attach");
        assert!(attached.success(), "hdiutil attach failed");
        Self {
            path: std::fs::canonicalize(&mount).unwrap(),
            _dir: dir,
        }
    }
}

#[cfg(target_os = "macos")]
impl Drop for OtherFilesystem {
    fn drop(&mut self) {
        let _ = std::process::Command::new("hdiutil")
            .args(["detach", "-force"])
            .arg(&self.path)
            .status();
    }
}
