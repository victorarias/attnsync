// Copyright (C) 2026 The attn Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

// Conversion of lib/attnsync/import_test.go. TestImportLeavesTheProcessIdle
// is not converted: Rust runs no package initialisers, so linking the crate
// cannot start background work (see NOTES.md).

use std::process::Command;

#[test]
fn test_import_links_no_metrics_library() {
    let output = Command::new(env!("CARGO"))
        .args([
            "tree",
            "-e",
            "normal",
            "--prefix",
            "none",
            "-p",
            "st-attnsync",
        ])
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .output()
        .expect("run cargo tree");
    let text = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success(),
        "list dependencies: {}\n{}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
    for pkg in text.lines().filter_map(|l| l.split_whitespace().next()) {
        assert!(
            !pkg.starts_with("prometheus"),
            "attnsync links {pkg}, whose initialisation every importing process pays"
        );
    }
}
