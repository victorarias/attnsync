// Conversion of lib/fs/debug.go.

use std::sync::LazyLock;

use slogutil::Adapter;

#[allow(dead_code)]
pub(crate) static L: LazyLock<Adapter> =
    LazyLock::new(|| slogutil::new_adapter("Filesystem access"));
