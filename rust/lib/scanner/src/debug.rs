// Conversion of lib/scanner/debug.go.

use std::sync::LazyLock;

use slogutil::Adapter;

#[allow(dead_code)]
pub(crate) static L: LazyLock<Adapter> =
    LazyLock::new(|| slogutil::new_adapter("File change detection and hashing"));
