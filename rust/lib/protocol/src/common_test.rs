use std::sync::Arc;
use std::time::Duration;

use go::chan::{self, select};
use go::errors::Error;
use go::sync::Done;
use parking_lot::Mutex;

use crate::bep_clusterconfig::ClusterConfig;
use crate::bep_download_progress::DownloadProgress;
use crate::bep_fileinfo::FileInfo;
use crate::bep_index_updates::{Index, IndexUpdate};
use crate::bep_request_response::Request;
use crate::protocol::{Connection, Model, RequestResponse};

type IndexFn = Arc<dyn Fn(&str, &[FileInfo]) + Send + Sync>;
type CcFn = Arc<dyn Fn(&ClusterConfig) + Send + Sync>;

/// What the last request asked for; Go records it, and no test here reads it.
#[allow(dead_code)]
#[derive(Default)]
pub(crate) struct Requested {
    pub(crate) folder: String,
    pub(crate) name: String,
    pub(crate) offset: i64,
    pub(crate) size: i32,
    pub(crate) hash: Vec<u8>,
    pub(crate) from_temporary: bool,
}

pub(crate) struct TestModel {
    pub(crate) data: Mutex<Vec<u8>>,
    pub(crate) requested: Mutex<Requested>,
    pub(crate) index_fn: Mutex<Option<IndexFn>>,
    pub(crate) cc_fn: Mutex<Option<CcFn>>,
    pub(crate) closed_ch: Done,
    closed_err: Mutex<Option<Error>>,
}

pub(crate) fn new_test_model() -> Arc<TestModel> {
    Arc::new(TestModel {
        data: Mutex::new(Vec::new()),
        requested: Mutex::new(Requested::default()),
        index_fn: Mutex::new(None),
        cc_fn: Mutex::new(None),
        closed_ch: Done::new(),
        closed_err: Mutex::new(None),
    })
}

impl Model for TestModel {
    fn index(&self, _: &Arc<dyn Connection>, idx: Index) -> Result<(), Error> {
        let f = self.index_fn.lock().clone();
        if let Some(f) = f {
            f(&idx.folder, &idx.files);
        }
        Ok(())
    }

    fn index_update(&self, _: &Arc<dyn Connection>, _: IndexUpdate) -> Result<(), Error> {
        Ok(())
    }

    fn request(
        &self,
        _: &Arc<dyn Connection>,
        req: Request,
    ) -> Result<Arc<dyn RequestResponse>, Error> {
        *self.requested.lock() = Requested {
            folder: req.folder,
            name: req.name,
            offset: req.offset,
            size: req.size as i32,
            hash: req.hash,
            from_temporary: req.from_temporary,
        };
        let buf = self.data.lock().clone();
        Ok(Arc::new(FakeRequestResponse { data: buf }))
    }

    fn closed(&self, _: &Arc<dyn Connection>, err: Error) {
        *self.closed_err.lock() = Some(err);
        self.closed_ch.close();
    }

    fn cluster_config(&self, _: &Arc<dyn Connection>, config: ClusterConfig) -> Result<(), Error> {
        let f = self.cc_fn.lock().clone();
        if let Some(f) = f {
            f(&config);
        }
        Ok(())
    }

    fn download_progress(&self, _: &Arc<dyn Connection>, _: DownloadProgress) -> Result<(), Error> {
        Ok(())
    }
}

impl TestModel {
    pub(crate) fn closed_error(&self) -> Option<Error> {
        select! {
            recv(self.closed_ch.chan()) -> _ => self.closed_err.lock().clone(),
            recv(chan::after(Duration::from_secs(1))) -> _ => None, // Timeout
        }
    }
}

struct FakeRequestResponse {
    data: Vec<u8>,
}

impl RequestResponse for FakeRequestResponse {
    fn data(&self) -> &[u8] {
        &self.data
    }

    fn close(&self) {}

    fn wait(&self) {}
}
