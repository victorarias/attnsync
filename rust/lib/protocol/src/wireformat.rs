use std::collections::HashMap;
use std::convert::Infallible;
use std::sync::Arc;

use go::chan::Receiver;
use go::context::Context;
use go::errors::Error;
use go::time::Time;
use unicode_normalization::UnicodeNormalization;

use crate::bep_clusterconfig::ClusterConfig;
use crate::bep_download_progress::DownloadProgress;
use crate::bep_index_updates::{Index, IndexUpdate};
use crate::bep_request_response::Request;
use crate::deviceid::DeviceID;
use crate::encryption::EncryptedConnection;
use crate::protocol::{Addr, Connection, ConnectionInfo, Statistics};

/// Go's `wireFormatConnection`, which embeds the encrypted connection.
pub(crate) struct WireFormatConnection {
    pub(crate) connection: EncryptedConnection,
}

fn nfc_to_slash(name: &str) -> String {
    go::filepath::to_slash(name).nfc().collect()
}

impl Connection for WireFormatConnection {
    fn index(&self, ctx: &Context, mut idx: Index) -> Result<(), Error> {
        for f in idx.files.iter_mut() {
            f.name = nfc_to_slash(&f.name);
        }

        self.connection.index(ctx, idx)
    }

    fn index_update(&self, ctx: &Context, mut idx_up: IndexUpdate) -> Result<(), Error> {
        for f in idx_up.files.iter_mut() {
            f.name = nfc_to_slash(&f.name);
        }

        self.connection.index_update(ctx, idx_up)
    }

    fn request(&self, ctx: &Context, mut req: Request) -> Result<Vec<u8>, Error> {
        req.name = nfc_to_slash(&req.name);
        self.connection.request(ctx, req)
    }

    fn cluster_config(&self, config: ClusterConfig, passwords: &HashMap<String, String>) {
        self.connection.cluster_config(config, passwords)
    }

    fn download_progress(&self, ctx: &Context, dp: DownloadProgress) {
        self.connection.download_progress(ctx, dp)
    }

    fn start(&self) {
        self.connection.start()
    }

    fn close(&self, err: Error) {
        self.connection.close(err)
    }

    fn device_id(&self) -> DeviceID {
        self.connection.device_id()
    }

    fn statistics(&self) -> Statistics {
        self.connection.statistics()
    }

    fn closed(&self) -> Receiver<Infallible> {
        self.connection.closed()
    }
}

impl ConnectionInfo for WireFormatConnection {
    fn r#type(&self) -> String {
        self.connection.r#type()
    }
    fn transport(&self) -> String {
        self.connection.transport()
    }
    fn is_local(&self) -> bool {
        self.connection.is_local()
    }
    fn remote_addr(&self) -> Option<Arc<dyn Addr>> {
        self.connection.remote_addr()
    }
    fn priority(&self) -> i64 {
        self.connection.priority()
    }
    fn string(&self) -> String {
        self.connection.string()
    }
    fn crypto(&self) -> String {
        self.connection.crypto()
    }
    fn established_at(&self) -> Time {
        self.connection.established_at()
    }
    fn connection_id(&self) -> String {
        self.connection.connection_id()
    }
}
