// Conversion of lib/versioner/external_test.go.

use crate::external::External;
use crate::versioner::Versioner;

/// Go's `./_external_test/external.sh`, read in place.
const EXTERNAL_SH: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../../lib/versioner/_external_test/external.sh"
);

/// Go's `prepForRemoval`, in a temporary directory instead of `./testdata`:
/// the Rust tests run in parallel.
fn prep_for_removal(root: &std::path::Path, file: &str) {
    let path = root.join(file);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(&path, b"hello\n").unwrap();
}

#[test]
fn test_external_no_command() {
    let testdata = tempfile::tempdir().unwrap();
    let file = "folder path/long filename.txt";
    prep_for_removal(testdata.path(), file);

    // The file should exist before the versioner run.

    std::fs::symlink_metadata(testdata.path().join(file)).expect("File should exist");

    // The versioner should fail due to missing command.

    let e = External {
        filesystem: fs::new_filesystem(
            &fs::FILESYSTEM_TYPE_BASIC,
            testdata.path().to_str().unwrap(),
            &[],
        ),
        command: "nonexistent command".into(),
    };
    assert!(e.archive(file).is_err(), "Command should have failed");

    // The file should not have been removed.

    std::fs::symlink_metadata(testdata.path().join(file)).expect("File should still exist");
}

#[test]
fn test_external() {
    let cmd = format!("{EXTERNAL_SH} %FOLDER_PATH% %FILE_PATH%");

    let testdata = tempfile::tempdir().unwrap();
    let file = go::filepath::join(&[
        "folder path",
        "dir (parens)",
        "/long filename (parens).txt",
    ]);
    prep_for_removal(testdata.path(), &file);

    // The file should exist before the versioner run.

    std::fs::symlink_metadata(testdata.path().join(&file)).expect("File should exist");

    // The versioner should run successfully.

    let e = External {
        filesystem: fs::new_filesystem(
            &fs::FILESYSTEM_TYPE_BASIC,
            testdata.path().to_str().unwrap(),
            &[],
        ),
        command: cmd,
    };
    e.archive(&file).unwrap();

    // The file should no longer exist.

    let err = std::fs::symlink_metadata(testdata.path().join(&file)).err();
    assert!(
        err.is_some_and(|e| e.kind() == std::io::ErrorKind::NotFound),
        "File should no longer exist"
    );
}

#[test]
fn test_external_command_split() {
    let mut e = External {
        filesystem: fs::new_filesystem(&fs::FILESYSTEM_TYPE_FAKE, "TestExternalCommandSplit", &[]),
        command: String::new(),
    };

    let cases: &[(&str, bool)] = &[
        (r#"echo %FOLDER_PATH% %FILE_PATH%"#, true),
        (r#"echo "%FOLDER_PATH% %FILE_PATH%""#, false),
        (r#"echo %FOLDER_PATH%/%FILE_PATH%"#, true),
        (r#"echo "%FOLDER_PATH%/%FILE_PATH%""#, true),
        (r#"echo '%FOLDER_PATH%/%FILE_PATH%'"#, true),
        (r#"echo "'%FOLDER_PATH%/%FILE_PATH%'""#, false),
        (r#"sh -c "echo '%FOLDER_PATH%/%FILE_PATH%'""#, false),
        (r#"sh -c "echo %FOLDER_PATH%/%FILE_PATH%""#, false),
    ];

    for &(cmd, safe) in cases {
        e.command = cmd.to_string();
        let res = e.prepare_command("evil file name");
        if safe {
            if let Err(err) = &res {
                panic!("{cmd:?}: {err}");
            }
        } else if let Ok(res) = &res {
            panic!(
                "should be unsafe: {cmd:?} (path {:?}, args {:?})",
                res.get_program(),
                res.get_args().collect::<Vec<_>>()
            );
        }
    }
}

#[test]
fn test_external_whitespace_command() {
    // A whitespace-only command splits into zero words; prepareCommand must
    // return an error rather than panicking on words[0].
    let mut e = External {
        filesystem: fs::new_filesystem(
            &fs::FILESYSTEM_TYPE_FAKE,
            "TestExternalWhitespaceCommand",
            &[],
        ),
        command: String::new(),
    };
    for cmd in [" ", "\t", "\n", "  \t \n"] {
        e.command = cmd.to_string();
        assert!(
            e.prepare_command("file").is_err(),
            "expected error for command {cmd:?}, got nil"
        );
    }
}
