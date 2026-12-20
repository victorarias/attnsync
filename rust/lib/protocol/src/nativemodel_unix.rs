// Normal Unixes uses NFC and slashes, which is the wire format.

use std::sync::Arc;

use crate::protocol::RawModel;

pub(crate) fn make_native(m: Arc<dyn RawModel>) -> Arc<dyn RawModel> {
    m
}
