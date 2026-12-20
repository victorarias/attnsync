use std::sync::LazyLock;

use slogutil::Adapter;

// Unused, as in Go, where every log call goes through the connection's logger.
#[allow(dead_code)]
pub(crate) static L: LazyLock<Adapter> =
    LazyLock::new(|| slogutil::new_adapter("The BEP protocol"));
