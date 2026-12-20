// Conversion of lib/osutil/osutil_test.go.

use std::io::Read;
use std::sync::Arc;

use fs::{FileMode, Filesystem};
use go::filepath;

use crate::{ip_from_string, is_deleted, native_filename, rename_or_copy};

#[test]
fn test_is_deleted() {
    let cases = [
        ("del".to_string(), true),
        ("del.file".to_string(), false),
        (filepath::join(&["del", "del"]), true),
        ("file".to_string(), false),
        ("linkToFile".to_string(), false),
        ("linkToDel".to_string(), false),
        ("linkToDir".to_string(), false),
        (filepath::join(&["linkToDir", "file"]), true),
        (filepath::join(&["file", "behindFile"]), true),
        ("dir".to_string(), false),
        ("dir.file".to_string(), false),
        (filepath::join(&["dir", "file"]), false),
        (filepath::join(&["dir", "del"]), true),
        (filepath::join(&["dir", "del", "del"]), true),
        (filepath::join(&["del", "del", "del"]), true),
    ];

    let test_fs = fs::new_filesystem(&fs::FILESYSTEM_TYPE_FAKE, "testdata", &[]);

    let _ = test_fs.mkdir_all("dir", FileMode(0o777));
    for f in [
        "file",
        "del.file",
        "dir.file",
        &filepath::join(&["dir", "file"]),
    ] {
        let fd = test_fs.create(f).unwrap();
        let _ = fd.close();
    }

    for n in ["Dir", "File", "Del"] {
        test_fs
            .create_symlink(&n.to_lowercase(), &format!("linkTo{n}"))
            .unwrap();
    }

    for (path, is_del) in &cases {
        assert_eq!(is_deleted(&*test_fs, path), *is_del, "IsDeleted({path})");
    }
}

fn read_all(fd: &dyn fs::File) -> Vec<u8> {
    let mut buf = Vec::new();
    let mut r: &dyn fs::File = fd;
    r.read_to_end(&mut buf).unwrap();
    buf
}

#[test]
fn test_rename_or_copy() {
    let fake = |uri: String| fs::new_filesystem(&fs::FILESYSTEM_TYPE_FAKE, &uri, &[]);
    let same_fs = fake(format!("{}?content=true", rand::string(32)));
    type Case = (Arc<dyn Filesystem>, Arc<dyn Filesystem>, String);
    let tests: Vec<Case> = vec![
        (same_fs.clone(), same_fs, "file".to_string()),
        (
            fake(format!("{}?content=true", rand::string(32))),
            fake(format!("{}?content=true", rand::string(32))),
            "file".to_string(),
        ),
        (
            fake("fake://fake/?files=1&seed=42".to_string()),
            fake(format!("{}?content=true", rand::string(32))),
            native_filename("05/7a/4d52f284145b9fe8"),
        ),
    ];

    for (src, dst, file) in tests {
        let mut content = src.uri().into_bytes();
        match src.lstat(&file) {
            Err(err) => {
                assert!(fs::is_not_exist(&err), "{err}");
                let fd = src.create(&file).unwrap();
                fd.write(src.uri().as_bytes()).unwrap();
                let _ = fd.close();
            }
            Ok(_) => {
                let fd = src.open(&file).unwrap();
                content = read_all(&*fd);
                let _ = fd.close();
            }
        }

        rename_or_copy(fs::COPY_RANGE_METHOD_STANDARD, &*src, &*dst, &file, "new").unwrap();

        let fd = dst.open("new").unwrap();
        let buf = read_all(&*fd);
        let _ = fd.close();
        assert!(
            buf == content,
            "expected {} bytes of content, got {}",
            content.len(),
            buf.len()
        );
    }
}

#[test]
fn test_ip_from_string() {
    let cases = [
        ("192.168.178.1", "192.168.178.1"),
        ("192.168.178.1:8384", "192.168.178.1"),
        ("fe80::20c:29ff:fe9a:46d2", "fe80::20c:29ff:fe9a:46d2"),
        (
            "[fe80::20c:29ff:fe9a:46d2]:8384",
            "fe80::20c:29ff:fe9a:46d2",
        ),
        (
            "[fe80::20c:29ff:fe9a:46d2%eno1]:8384",
            "fe80::20c:29ff:fe9a:46d2",
        ),
        ("google.com", ""),
        ("1.1.1.1.1", ""),
        ("", ""),
    ];

    for (input, out) in cases {
        let address = ip_from_string(input)
            .map(|ip| ip.to_string())
            .unwrap_or_default();

        assert_eq!(out, address, "result for {input:?}");
    }
}
