// Conversion of lib/versioner/staggered_test.go.

use go::time::{self, Time};

use crate::staggered::new_staggered;
use crate::versioner::{TIME_FORMAT, Versioner};

#[test]
fn test_staggered_versioning_version_count() {
    /* Default settings:

    {30, 3600},       // first hour -> 30 sec between versions
    {3600, 86400},    // next day -> 1 h between versions
    {86400, 592000},  // next 30 days -> 1 day between versions
    {604800, maxAge}, // next year -> 1 week between versions
    */

    let now = parse_time("20160415-140000");
    let versions_with_mtime: Vec<String> = [
        // 14:00:00 is "now"
        "test~20160415-140000", // 0 seconds ago
        "test~20160415-135959", // 1 second ago
        "test~20160415-135931", // 29 seconds ago
        "test~20160415-135930", // 30 seconds ago
        "test~20160415-130059", // 59 minutes 01 seconds ago
        "test~20160415-130030", // 59 minutes 30 seconds ago
        "test~20160415-130000", // 1 hour ago
        "test~20160415-120001", // 1 hour 59:59 ago
        "test~20160414-155959", // 22 hours 1 second ago
        "test~20160414-150001", // 22 hours 59 seconds ago
        "test~20160414-150000", // 23 hours ago
        "test~20160414-140000", // 1 day ago
        "test~20160414-130001", // 1 days 59:59 second ago
        "test~20160409-135959", // 6 days 1 second ago
        "test~20160408-140001", // 6 days 23:59:59 second ago
        "test~20160408-140000", // 7 days ago
        "test~20160408-135959", // 7 days 1 second ago
        "test~20160407-140001", // 7 days 23:59:59 ago
        "test~20160407-140000", // 8 days ago
        "test~20160317-140000", // 29 days ago
        "test~20160317-135959", // 29 days 1 second ago
        "test~20160316-140000", // 30 days ago
        "test~20160308-135959", // 37 days 1 second ago
        "test~20160301-140000", // 44 days ago
        "test~20160223-140000", // 51 days ago
        "test~20150423-140000", // 358 days ago (!!! 2016 was a leap year !!!)
        "test~20150417-140000", // 364 days ago
        "test~20150416-140000", // 365 days ago
        // exceeds maxAge
        "test~20150416-135959", // 365 days 1 second ago
        "test~20150416-135958", // 365 days 2 seconds ago
        "test~20150414-140000", // 367 days ago
    ]
    .into_iter()
    .map(String::from)
    .collect();

    let mut delete: Vec<String> = [
        "test~20160415-135959", // 1 second ago
        "test~20160415-135931", // 29 seconds ago
        "test~20160415-130059", // 59 minutes 01 seconds ago
        "test~20160415-130000", // 1 hour ago
        "test~20160414-155959", // 22 hours 1 second ago
        "test~20160414-150001", // 22 hours 59 seconds ago
        "test~20160414-140000", // 1 day ago
        "test~20160409-135959", // 6 days 1 second ago
        "test~20160408-140001", // 6 days 23:59:59 second ago
        "test~20160408-135959", // 7 days 1 second ago
        "test~20160407-140001", // 7 days 23:59:59 ago
        "test~20160317-135959", // 29 days 1 second ago
        "test~20160308-135959", // 37 days 1 second ago
        "test~20150417-140000", // 364 days ago
        "test~20150416-135959", // 365 days 1 second ago
        "test~20150416-135958", // 365 days 2 seconds ago
        "test~20150414-140000", // 367 days ago
    ]
    .into_iter()
    .map(String::from)
    .collect();
    delete.sort();

    let mut cfg = config::FolderConfiguration {
        filesystem_type: config::FILESYSTEM_TYPE_BASIC,
        path: "testdata".into(),
        ..Default::default()
    };
    cfg.versioning
        .params
        .insert("maxAge".into(), (365 * 86400).to_string());

    let v = new_staggered(&cfg);
    let mut rem = v.to_remove(versions_with_mtime, now);
    rem.sort();

    assert_eq!(
        rem, delete,
        "Incorrect deleted files; got {rem:?}, expected {delete:?}"
    );
}

fn parse_time(input: &str) -> Time {
    time::parse_in_location(TIME_FORMAT, input, time::LOCAL).unwrap()
}

#[test]
fn test_create_version_path() {
    const VERSIONS_DIR: &str = "some/nested/dir";
    const ARCHIVE_FILE: &str = "testfile";

    // Create a test dir and file
    let tmp_dir = tempfile::tempdir().unwrap();
    let tmp_dir = tmp_dir.path().to_str().unwrap().to_string();
    std::fs::write(format!("{tmp_dir}/{ARCHIVE_FILE}"), b"sup").unwrap();

    let mut folder_cfg = config::FolderConfiguration {
        id: "default".into(),
        filesystem_type: config::FILESYSTEM_TYPE_BASIC,
        path: tmp_dir.clone(),
        ..Default::default()
    };
    folder_cfg.versioning.r#type = "staggered".into();
    folder_cfg.versioning.fs_type = config::FILESYSTEM_TYPE_BASIC;
    folder_cfg.versioning.fs_path = VERSIONS_DIR.into();

    // Archive the file
    let versioner = new_staggered(&folder_cfg);
    versioner.archive(ARCHIVE_FILE).unwrap();

    // Look for files named like the test file, in the archive dir.
    let files = go::filepath::glob(&format!(
        "{}*",
        go::filepath::join(&[tmp_dir.as_str(), VERSIONS_DIR, ARCHIVE_FILE])
    ))
    .unwrap();
    assert!(!files.is_empty(), "expected file to have been archived");
}
