// Conversion of lib/model/fakeconns_test.go.

use std::collections::HashMap;
use std::convert::Infallible;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Once, Weak};

use go::chan::Receiver;
use go::context::Context;
use go::errors::Error;
use go::sync::Done;
use go::time::Time;
use parking_lot::Mutex;
use protocol::{DeviceID, FileInfo, FileInfoType, FlagLocal, Vector};

use crate::Model;
use crate::testutils_test::{MY_ID, TestModel};

#[derive(Clone, Debug, Default)]
pub(crate) struct DownloadProgressMessage {
    pub(crate) folder: String,
    pub(crate) updates: Vec<protocol::FileDownloadProgressUpdate>,
}

pub(crate) fn new_fake_connection(id: DeviceID, model: Arc<dyn Model>) -> Arc<FakeConnection> {
    Arc::new_cyclic(|me: &Weak<FakeConnection>| {
        let f = FakeConnection {
            me: me.clone(),
            connection: protocol::mocks::Connection::default(),
            id,
            model,
            closed: Done::new(),
            close_once: Once::new(),
            mut_: Mutex::new(FakeConnectionState::default()),
        };
        let w = me.clone();
        f.connection.request_calls(move |(_ctx, req)| {
            let f = w.upgrade().expect("fake connection used after drop");
            let data = f.mut_.lock().file_data.get(&req.name).cloned();
            Ok(data.unwrap_or_default())
        });
        f.connection.device_id_returns(id);
        f.connection.connection_id_returns(rand::string(16));
        let w = me.clone();
        f.connection.close_calls(move |(err,)| {
            let f = w.upgrade().expect("fake connection used after drop");
            f.close_once.call_once(|| {
                f.closed.close();
                let conn: Arc<dyn protocol::Connection> = f.clone();
                f.model.closed(&conn, err);
            });
            f.connection.closed_returns(f.closed.chan().clone());
        });
        f.connection.string_returns(rand::string(8));
        f
    })
}

/// Go's `internal/timeutil.StrictlyMonotonicNanos` (a test-only package
/// with no crate): the current Unix time in nanoseconds, strictly greater
/// than any value returned before.
fn strictly_monotonic_nanos() -> i64 {
    static PREV_NANOS: AtomicI64 = AtomicI64::new(0);
    loop {
        let old = PREV_NANOS.load(Ordering::SeqCst);
        let now = go::time::now().unix_nano().max(old + 1);
        if PREV_NANOS
            .compare_exchange(old, now, Ordering::SeqCst, Ordering::SeqCst)
            .is_ok()
        {
            return now;
        }
    }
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
        let block_size = protocol::block_size(data.len() as i64);
        let blocks = scanner::blocks(
            &go::context::todo(),
            &mut &data[..],
            block_size,
            data.len() as i64,
            None,
        )
        .unwrap_or_default();

        let mut file = FileInfo {
            name: name.to_string(),
            r#type: ftype,
            version: version.clone(),
            sequence: strictly_monotonic_nanos(),
            local_flags,
            ..Default::default()
        };
        if ftype == protocol::FILE_INFO_TYPE_FILE || ftype == protocol::FILE_INFO_TYPE_DIRECTORY {
            file.modified_s = go::time::now().unix();
            file.permissions = flags;
            if ftype == protocol::FILE_INFO_TYPE_FILE {
                file.size = data.len() as i64;
                file.raw_block_size = block_size as i32;
                file.blocks = blocks;
            }
        } else {
            // Symlink
            file.name = name.to_string();
            file.r#type = ftype;
            file.version = version;
            file.symlink_target = data.to_vec();
            file.no_permissions = true;
        }
        st.files.push(file);

        st.file_data.insert(name.to_string(), data.to_vec());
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
        let mut st = self.mut_.lock();

        if let Some(i) = st.files.iter().position(|fi| fi.name == name) {
            let mut fi = st.files.remove(i);
            fi.deleted = true;
            fi.modified_s = go::time::now().unix();
            fi.version = fi.version.update(self.id.short());
            fi.sequence = strictly_monotonic_nanos();
            fi.blocks = Vec::new();

            st.files.push(fi);
        }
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
    let fc = new_fake_connection(dev, m.model.clone());
    fc.mut_.lock().folder = folder_id.to_string();
    let conn: Arc<dyn protocol::Connection> = fc.clone();
    m.add_connection(conn.clone(), protocol::Hello::default());

    let _ = protocol::Model::cluster_config(
        &*m.model,
        &conn,
        protocol::ClusterConfig {
            folders: vec![protocol::Folder {
                id: folder_id.to_string(),
                devices: vec![
                    protocol::Device {
                        id: *MY_ID,
                        ..Default::default()
                    },
                    protocol::Device {
                        id: dev,
                        ..Default::default()
                    },
                ],
                ..Default::default()
            }],
            ..Default::default()
        },
    );

    fc
}
