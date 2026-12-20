// Conversion of lib/model/fakeconns_test.go.

use std::collections::HashMap;
use std::convert::Infallible;
use std::sync::{Arc, Once, Weak};

use go::chan::Receiver;
use go::context::Context;
use go::errors::Error;
use go::sync::Done;
use go::time::Time;
use parking_lot::Mutex;
use protocol::{DeviceID, FileInfo, FileInfoType, FlagLocal, Vector};

use crate::Model;
use crate::testutils_test::TestModel;

#[derive(Clone, Debug, Default)]
pub(crate) struct DownloadProgressMessage {
    pub(crate) folder: String,
    pub(crate) updates: Vec<protocol::FileDownloadProgressUpdate>,
}

pub(crate) fn new_fake_connection(id: DeviceID, model: Arc<dyn Model>) -> Arc<FakeConnection> {
    let _ = (id, model);
    todo!("fakeconns_test.go:newFakeConnection")
}

/// Go's `fakeConnection`: embeds the counterfeiter `*protocolmocks.Connection`
/// (here the `connection` field, delegated to below) and overrides
/// DownloadProgress.
pub(crate) struct FakeConnection {
    pub(crate) me: Weak<FakeConnection>,
    pub(crate) connection: protocol::mocks::Connection,
    pub(crate) id: DeviceID,
    pub(crate) model: Arc<dyn Model>,
    pub(crate) closed: Done,
    pub(crate) close_once: Once,
    pub(crate) mut_: Mutex<FakeConnectionState>,
}

/// The mutable fields of `fakeConnection`. Go guards files and fileData
/// with `mut` and writes the others unguarded.
#[derive(Default)]
pub(crate) struct FakeConnectionState {
    pub(crate) download_progress_messages: Vec<DownloadProgressMessage>,
    pub(crate) files: Vec<FileInfo>,
    pub(crate) file_data: HashMap<String, Vec<u8>>,
    pub(crate) folder: String,
}

impl FakeConnection {
    pub(crate) fn me(&self) -> Arc<FakeConnection> {
        self.me.upgrade().expect("fake connection used after drop")
    }

    pub(crate) fn set_index_fn(
        &self,
        fn_: impl Fn(&Context, &str, &[FileInfo]) -> Result<(), Error> + Send + Sync + 'static,
    ) {
        let fn_ = Arc::new(fn_);
        let f2 = fn_.clone();
        self.connection
            .index_calls(move |(ctx, idx)| fn_(&ctx, &idx.folder, &idx.files));
        self.connection
            .index_update_calls(move |(ctx, idx_up)| f2(&ctx, &idx_up.folder, &idx_up.files));
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn add_file_locked(
        &self,
        st: &mut FakeConnectionState,
        name: &str,
        flags: u32,
        ftype: FileInfoType,
        data: &[u8],
        version: Vector,
        local_flags: FlagLocal,
    ) {
        let _ = (st, name, flags, ftype, data, version, local_flags);
        todo!("fakeconns_test.go:fakeConnection.addFileLocked")
    }

    pub(crate) fn add_file(&self, name: &str, flags: u32, ftype: FileInfoType, data: &[u8]) {
        let mut st = self.mut_.lock();
        let version = Vector::default().update(self.id.short());
        self.add_file_locked(&mut st, name, flags, ftype, data, version, FlagLocal(0));
    }

    pub(crate) fn update_file(&self, name: &str, flags: u32, ftype: FileInfoType, data: &[u8]) {
        let mut st = self.mut_.lock();
        if let Some(i) = st.files.iter().position(|fi| fi.name == name) {
            let fi = st.files.remove(i);
            let version = fi.version.update(self.id.short());
            self.add_file_locked(&mut st, name, flags, ftype, data, version, FlagLocal(0));
        }
    }

    pub(crate) fn delete_file(&self, name: &str) {
        let _ = name;
        todo!("fakeconns_test.go:fakeConnection.deleteFile")
    }

    pub(crate) fn send_index_update(&self) {
        let (folder, to_send) = {
            let st = self.mut_.lock();
            let to_send: Vec<FileInfo> = st
                .files
                .iter()
                .cloned()
                .map(crate::prepare_file_info_for_index)
                .collect();
            (st.folder.clone(), to_send)
        };
        let conn: Arc<dyn protocol::Connection> = self.me();
        let _ = self.model.index_update(
            &conn,
            protocol::IndexUpdate {
                folder,
                files: to_send,
                ..Default::default()
            },
        );
    }
}

impl protocol::Connection for FakeConnection {
    fn index(&self, ctx: &Context, idx: protocol::Index) -> Result<(), Error> {
        self.connection.index(ctx, idx)
    }
    fn index_update(&self, ctx: &Context, idx_up: protocol::IndexUpdate) -> Result<(), Error> {
        self.connection.index_update(ctx, idx_up)
    }
    fn request(&self, ctx: &Context, req: protocol::Request) -> Result<Vec<u8>, Error> {
        self.connection.request(ctx, req)
    }
    fn cluster_config(&self, config: protocol::ClusterConfig, passwords: &HashMap<String, String>) {
        self.connection.cluster_config(config, passwords)
    }
    fn download_progress(&self, _ctx: &Context, dp: protocol::DownloadProgress) {
        self.mut_
            .lock()
            .download_progress_messages
            .push(DownloadProgressMessage {
                folder: dp.folder,
                updates: dp.updates,
            });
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
    fn statistics(&self) -> protocol::Statistics {
        self.connection.statistics()
    }
    fn closed(&self) -> Receiver<Infallible> {
        self.connection.closed()
    }
}

impl protocol::ConnectionInfo for FakeConnection {
    fn r#type(&self) -> String {
        self.connection.r#type()
    }
    fn transport(&self) -> String {
        self.connection.transport()
    }
    fn is_local(&self) -> bool {
        self.connection.is_local()
    }
    fn remote_addr(&self) -> Option<Arc<dyn protocol::Addr>> {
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

pub(crate) fn add_fake_conn(m: &TestModel, dev: DeviceID, folder_id: &str) -> Arc<FakeConnection> {
    let _ = (m, dev, folder_id);
    todo!("fakeconns_test.go:addFakeConn")
}
