// Darwin uses NFD normalization

use std::sync::Arc;

use go::errors::Error;
use unicode_normalization::UnicodeNormalization;

use crate::bep_clusterconfig::ClusterConfig;
use crate::bep_download_progress::DownloadProgress;
use crate::bep_index_updates::{Index, IndexUpdate};
use crate::bep_request_response::Request;
use crate::protocol::{RawModel, RequestResponse};

pub(crate) fn make_native(m: Arc<dyn RawModel>) -> Arc<dyn RawModel> {
    Arc::new(NativeModel { raw_model: m })
}

struct NativeModel {
    raw_model: Arc<dyn RawModel>,
}

impl RawModel for NativeModel {
    fn index(&self, mut idx: Index) -> Result<(), Error> {
        for f in idx.files.iter_mut() {
            f.name = f.name.nfd().collect();
        }
        self.raw_model.index(idx)
    }

    fn index_update(&self, mut idx_up: IndexUpdate) -> Result<(), Error> {
        for f in idx_up.files.iter_mut() {
            f.name = f.name.nfd().collect();
        }
        self.raw_model.index_update(idx_up)
    }

    fn request(&self, mut req: Request) -> Result<Arc<dyn RequestResponse>, Error> {
        req.name = req.name.nfd().collect();
        self.raw_model.request(req)
    }

    // Go embeds rawModel; the other methods pass through.
    fn cluster_config(&self, config: ClusterConfig) -> Result<(), Error> {
        self.raw_model.cluster_config(config)
    }

    fn closed(&self, err: Error) {
        self.raw_model.closed(err)
    }

    fn download_progress(&self, p: DownloadProgress) -> Result<(), Error> {
        self.raw_model.download_progress(p)
    }
}
