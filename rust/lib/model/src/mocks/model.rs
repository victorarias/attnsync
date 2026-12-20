// Conversion of lib/model/mocks/model.go (counterfeiter).
//
// Skeleton: one FakeMethod per method of the Model interface (and of the
// protocol.Model and suture.Service interfaces it embeds); the fillers add
// counterfeiter's accessors (XCalls, XCallCount, XArgsForCall, XReturns,
// XReturnsOnCall) and make each method record and answer through its
// FakeMethod. See ../../NOTES.md for the zero-value question.

use std::collections::HashMap;
use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;

use go::chan::Receiver;
use go::context::Context;
use go::errors::Error;
use go::iter::Seq;
use go::time::Time;
use protocol::mocks::FakeMethod;
use protocol::{
    BlockInfo, ClusterConfig, Connection, DeviceID, DownloadProgress, FileInfo, Hello, Index,
    IndexUpdate, Request, RequestResponse,
};

use crate::{Availability, FileError, FolderCompletion, TreeEntry};

#[derive(Default)]
pub struct Model {
    pub(crate) started: FakeMethod<(), Receiver<Infallible>>,
    pub(crate) add_connection: FakeMethod<(Arc<dyn Connection>, Hello), Receiver<Infallible>>,
    pub(crate) on_hello:
        FakeMethod<(DeviceID, Option<Arc<dyn protocol::Addr>>, Hello), Result<(), Error>>,
    pub(crate) reset_folder: FakeMethod<(String,), Result<(), Error>>,
    pub(crate) delay_scan: FakeMethod<(String, Duration), ()>,
    pub(crate) scan_folder: FakeMethod<(String,), Result<(), Error>>,
    pub(crate) scan_folders: FakeMethod<(), HashMap<String, Error>>,
    pub(crate) scan_folder_subdirs: FakeMethod<(String, Vec<String>), Result<(), Error>>,
    pub(crate) state: FakeMethod<(String,), (String, Time, Option<Error>)>,
    pub(crate) scan_complete: FakeMethod<(String,), Result<bool, Error>>,
    pub(crate) folder_errors: FakeMethod<(String,), Result<Vec<FileError>, Error>>,
    pub(crate) watch_error: FakeMethod<(String,), Option<Error>>,
    pub(crate) r#override: FakeMethod<(String,), ()>,
    pub(crate) revert: FakeMethod<(String,), ()>,
    pub(crate) bring_to_front: FakeMethod<(String, String), ()>,
    pub(crate) load_ignores: FakeMethod<(String,), (Vec<String>, Vec<String>, Option<Error>)>,
    pub(crate) current_ignores: FakeMethod<(String,), (Vec<String>, Vec<String>, Option<Error>)>,
    pub(crate) set_ignores: FakeMethod<(String, Vec<String>), Result<(), Error>>,
    pub(crate) get_folder_versions:
        FakeMethod<(String,), Result<HashMap<String, Vec<versioner::FileVersion>>, Error>>,
    pub(crate) restore_folder_versions:
        FakeMethod<(String, HashMap<String, Time>), Result<HashMap<String, Error>, Error>>,
    /// The fake answers with the items and the error the ErrFn reports; a
    /// Seq is FnOnce and not Send, so it cannot be stored.
    pub(crate) local_files: FakeMethod<(String, DeviceID), (Vec<FileInfo>, Option<Error>)>,
    /// The fake answers with the items and the error the ErrFn reports; a
    /// Seq is FnOnce and not Send, so it cannot be stored.
    pub(crate) local_files_sequenced:
        FakeMethod<(String, DeviceID, i64), (Vec<FileInfo>, Option<Error>)>,
    pub(crate) local_size: FakeMethod<(String, DeviceID), Result<db::Counts, Error>>,
    pub(crate) global_size: FakeMethod<(String,), Result<db::Counts, Error>>,
    pub(crate) need_size: FakeMethod<(String, DeviceID), Result<db::Counts, Error>>,
    pub(crate) receive_only_size: FakeMethod<(String,), Result<db::Counts, Error>>,
    pub(crate) sequence: FakeMethod<(String, DeviceID), Result<i64, Error>>,
    /// The fake answers with the items and the error the ErrFn reports; a
    /// Seq is FnOnce and not Send, so it cannot be stored.
    pub(crate) all_global_files: FakeMethod<(String,), (Vec<db::FileMetadata>, Option<Error>)>,
    pub(crate) remote_sequences: FakeMethod<(String,), Result<HashMap<DeviceID, i64>, Error>>,
    pub(crate) need_folder_files: FakeMethod<
        (String, i64, i64),
        Result<(Vec<FileInfo>, Vec<FileInfo>, Vec<FileInfo>), Error>,
    >,
    pub(crate) remote_need_folder_files:
        FakeMethod<(String, DeviceID, i64, i64), Result<Vec<FileInfo>, Error>>,
    pub(crate) local_changed_folder_files:
        FakeMethod<(String, i64, i64), Result<Vec<FileInfo>, Error>>,
    pub(crate) folder_progress_bytes_completed: FakeMethod<(String,), i64>,
    pub(crate) current_folder_file: FakeMethod<(String, String), Result<Option<FileInfo>, Error>>,
    pub(crate) current_global_file: FakeMethod<(String, String), Result<Option<FileInfo>, Error>>,
    pub(crate) availability:
        FakeMethod<(String, FileInfo, BlockInfo), Result<Vec<Availability>, Error>>,
    pub(crate) completion: FakeMethod<(DeviceID, String), Result<FolderCompletion, Error>>,
    pub(crate) connection_stats: FakeMethod<(), HashMap<String, serde_json::Value>>,
    pub(crate) device_statistics:
        FakeMethod<(), Result<HashMap<DeviceID, stats::DeviceStatistics>, Error>>,
    pub(crate) folder_statistics:
        FakeMethod<(), Result<HashMap<String, stats::FolderStatistics>, Error>>,
    pub(crate) usage_reporting_stats: FakeMethod<(contract::Report, i64, bool), ()>,
    pub(crate) connected_to: FakeMethod<(DeviceID,), bool>,
    pub(crate) pending_devices:
        FakeMethod<(), Result<HashMap<DeviceID, db::ObservedDevice>, Error>>,
    pub(crate) pending_folders:
        FakeMethod<(DeviceID,), Result<HashMap<String, db::PendingFolder>, Error>>,
    pub(crate) dismiss_pending_device: FakeMethod<(DeviceID,), Result<(), Error>>,
    pub(crate) dismiss_pending_folder: FakeMethod<(DeviceID, String), Result<(), Error>>,
    pub(crate) global_directory_tree:
        FakeMethod<(String, String, i64, bool), Result<Vec<TreeEntry>, Error>>,
    pub(crate) request_global: FakeMethod<
        (
            Context,
            DeviceID,
            String,
            String,
            i64,
            i64,
            i64,
            Vec<u8>,
            bool,
        ),
        Result<Vec<u8>, Error>,
    >,
    pub(crate) index: FakeMethod<(Arc<dyn Connection>, Index), Result<(), Error>>,
    pub(crate) index_update: FakeMethod<(Arc<dyn Connection>, IndexUpdate), Result<(), Error>>,
    pub(crate) request:
        FakeMethod<(Arc<dyn Connection>, Request), Result<Arc<dyn RequestResponse>, Error>>,
    pub(crate) cluster_config: FakeMethod<(Arc<dyn Connection>, ClusterConfig), Result<(), Error>>,
    pub(crate) closed: FakeMethod<(Arc<dyn Connection>, Error), ()>,
    pub(crate) download_progress:
        FakeMethod<(Arc<dyn Connection>, DownloadProgress), Result<(), Error>>,
    pub(crate) serve: FakeMethod<(Context,), Result<(), Error>>,
}

impl crate::Model for Model {
    fn started(&self) -> Receiver<Infallible> {
        todo!("mocks/model.go:Model.Started")
    }

    fn add_connection(&self, conn: Arc<dyn Connection>, hello: Hello) -> Receiver<Infallible> {
        let _ = (conn, hello);
        todo!("mocks/model.go:Model.AddConnection")
    }

    fn on_hello(
        &self,
        remote_id: DeviceID,
        addr: Option<Arc<dyn protocol::Addr>>,
        hello: Hello,
    ) -> Result<(), Error> {
        let _ = (remote_id, addr, hello);
        todo!("mocks/model.go:Model.OnHello")
    }

    fn reset_folder(&self, folder: &str) -> Result<(), Error> {
        let _ = (folder,);
        todo!("mocks/model.go:Model.ResetFolder")
    }

    fn delay_scan(&self, folder: &str, next: Duration) {
        let _ = (folder, next);
        todo!("mocks/model.go:Model.DelayScan")
    }

    fn scan_folder(&self, folder: &str) -> Result<(), Error> {
        let _ = (folder,);
        todo!("mocks/model.go:Model.ScanFolder")
    }

    fn scan_folders(&self) -> HashMap<String, Error> {
        todo!("mocks/model.go:Model.ScanFolders")
    }

    fn scan_folder_subdirs(&self, folder: &str, subs: &[String]) -> Result<(), Error> {
        let _ = (folder, subs);
        todo!("mocks/model.go:Model.ScanFolderSubdirs")
    }

    fn state(&self, folder: &str) -> (String, Time, Option<Error>) {
        let _ = (folder,);
        todo!("mocks/model.go:Model.State")
    }

    fn scan_complete(&self, folder: &str) -> Result<bool, Error> {
        let _ = (folder,);
        todo!("mocks/model.go:Model.ScanComplete")
    }

    fn folder_errors(&self, folder: &str) -> Result<Vec<FileError>, Error> {
        let _ = (folder,);
        todo!("mocks/model.go:Model.FolderErrors")
    }

    fn watch_error(&self, folder: &str) -> Option<Error> {
        let _ = (folder,);
        todo!("mocks/model.go:Model.WatchError")
    }

    fn r#override(&self, folder: &str) {
        let _ = (folder,);
        todo!("mocks/model.go:Model.Override")
    }

    fn revert(&self, folder: &str) {
        let _ = (folder,);
        todo!("mocks/model.go:Model.Revert")
    }

    fn bring_to_front(&self, folder: &str, file: &str) {
        let _ = (folder, file);
        todo!("mocks/model.go:Model.BringToFront")
    }

    fn load_ignores(&self, folder: &str) -> (Vec<String>, Vec<String>, Option<Error>) {
        let _ = (folder,);
        todo!("mocks/model.go:Model.LoadIgnores")
    }

    fn current_ignores(&self, folder: &str) -> (Vec<String>, Vec<String>, Option<Error>) {
        let _ = (folder,);
        todo!("mocks/model.go:Model.CurrentIgnores")
    }

    fn set_ignores(&self, folder: &str, content: &[String]) -> Result<(), Error> {
        let _ = (folder, content);
        todo!("mocks/model.go:Model.SetIgnores")
    }

    fn get_folder_versions(
        &self,
        folder: &str,
    ) -> Result<HashMap<String, Vec<versioner::FileVersion>>, Error> {
        let _ = (folder,);
        todo!("mocks/model.go:Model.GetFolderVersions")
    }

    fn restore_folder_versions(
        &self,
        folder: &str,
        versions: &HashMap<String, Time>,
    ) -> Result<HashMap<String, Error>, Error> {
        let _ = (folder, versions);
        todo!("mocks/model.go:Model.RestoreFolderVersions")
    }

    fn local_files(&self, folder: &str, device: DeviceID) -> (Seq<'_, FileInfo>, db::ErrFn<'_>) {
        let _ = (folder, device);
        todo!("mocks/model.go:Model.LocalFiles")
    }

    fn local_files_sequenced(
        &self,
        folder: &str,
        device: DeviceID,
        start_set: i64,
    ) -> (Seq<'_, FileInfo>, db::ErrFn<'_>) {
        let _ = (folder, device, start_set);
        todo!("mocks/model.go:Model.LocalFilesSequenced")
    }

    fn local_size(&self, folder: &str, device: DeviceID) -> Result<db::Counts, Error> {
        let _ = (folder, device);
        todo!("mocks/model.go:Model.LocalSize")
    }

    fn global_size(&self, folder: &str) -> Result<db::Counts, Error> {
        let _ = (folder,);
        todo!("mocks/model.go:Model.GlobalSize")
    }

    fn need_size(&self, folder: &str, device: DeviceID) -> Result<db::Counts, Error> {
        let _ = (folder, device);
        todo!("mocks/model.go:Model.NeedSize")
    }

    fn receive_only_size(&self, folder: &str) -> Result<db::Counts, Error> {
        let _ = (folder,);
        todo!("mocks/model.go:Model.ReceiveOnlySize")
    }

    fn sequence(&self, folder: &str, device: DeviceID) -> Result<i64, Error> {
        let _ = (folder, device);
        todo!("mocks/model.go:Model.Sequence")
    }

    fn all_global_files(&self, folder: &str) -> (Seq<'_, db::FileMetadata>, db::ErrFn<'_>) {
        let _ = (folder,);
        todo!("mocks/model.go:Model.AllGlobalFiles")
    }

    fn remote_sequences(&self, folder: &str) -> Result<HashMap<DeviceID, i64>, Error> {
        let _ = (folder,);
        todo!("mocks/model.go:Model.RemoteSequences")
    }

    fn need_folder_files(
        &self,
        folder: &str,
        page: i64,
        perpage: i64,
    ) -> Result<(Vec<FileInfo>, Vec<FileInfo>, Vec<FileInfo>), Error> {
        let _ = (folder, page, perpage);
        todo!("mocks/model.go:Model.NeedFolderFiles")
    }

    fn remote_need_folder_files(
        &self,
        folder: &str,
        device: DeviceID,
        page: i64,
        perpage: i64,
    ) -> Result<Vec<FileInfo>, Error> {
        let _ = (folder, device, page, perpage);
        todo!("mocks/model.go:Model.RemoteNeedFolderFiles")
    }

    fn local_changed_folder_files(
        &self,
        folder: &str,
        page: i64,
        perpage: i64,
    ) -> Result<Vec<FileInfo>, Error> {
        let _ = (folder, page, perpage);
        todo!("mocks/model.go:Model.LocalChangedFolderFiles")
    }

    fn folder_progress_bytes_completed(&self, folder: &str) -> i64 {
        let _ = (folder,);
        todo!("mocks/model.go:Model.FolderProgressBytesCompleted")
    }

    fn current_folder_file(&self, folder: &str, file: &str) -> Result<Option<FileInfo>, Error> {
        let _ = (folder, file);
        todo!("mocks/model.go:Model.CurrentFolderFile")
    }

    fn current_global_file(&self, folder: &str, file: &str) -> Result<Option<FileInfo>, Error> {
        let _ = (folder, file);
        todo!("mocks/model.go:Model.CurrentGlobalFile")
    }

    fn availability(
        &self,
        folder: &str,
        file: &FileInfo,
        block: &BlockInfo,
    ) -> Result<Vec<Availability>, Error> {
        let _ = (folder, file, block);
        todo!("mocks/model.go:Model.Availability")
    }

    fn completion(&self, device: DeviceID, folder: &str) -> Result<FolderCompletion, Error> {
        let _ = (device, folder);
        todo!("mocks/model.go:Model.Completion")
    }

    fn connection_stats(&self) -> HashMap<String, serde_json::Value> {
        todo!("mocks/model.go:Model.ConnectionStats")
    }

    fn device_statistics(&self) -> Result<HashMap<DeviceID, stats::DeviceStatistics>, Error> {
        todo!("mocks/model.go:Model.DeviceStatistics")
    }

    fn folder_statistics(&self) -> Result<HashMap<String, stats::FolderStatistics>, Error> {
        todo!("mocks/model.go:Model.FolderStatistics")
    }

    fn usage_reporting_stats(&self, report: &mut contract::Report, version: i64, preview: bool) {
        let _ = (report, version, preview);
        todo!("mocks/model.go:Model.UsageReportingStats")
    }

    fn connected_to(&self, remote_id: DeviceID) -> bool {
        let _ = (remote_id,);
        todo!("mocks/model.go:Model.ConnectedTo")
    }

    fn pending_devices(&self) -> Result<HashMap<DeviceID, db::ObservedDevice>, Error> {
        todo!("mocks/model.go:Model.PendingDevices")
    }

    fn pending_folders(
        &self,
        device: DeviceID,
    ) -> Result<HashMap<String, db::PendingFolder>, Error> {
        let _ = (device,);
        todo!("mocks/model.go:Model.PendingFolders")
    }

    fn dismiss_pending_device(&self, device: DeviceID) -> Result<(), Error> {
        let _ = (device,);
        todo!("mocks/model.go:Model.DismissPendingDevice")
    }

    fn dismiss_pending_folder(&self, device: DeviceID, folder: &str) -> Result<(), Error> {
        let _ = (device, folder);
        todo!("mocks/model.go:Model.DismissPendingFolder")
    }

    fn global_directory_tree(
        &self,
        folder: &str,
        prefix: &str,
        levels: i64,
        dirs_only: bool,
    ) -> Result<Vec<TreeEntry>, Error> {
        let _ = (folder, prefix, levels, dirs_only);
        todo!("mocks/model.go:Model.GlobalDirectoryTree")
    }

    fn request_global(
        &self,
        ctx: &Context,
        device_id: DeviceID,
        folder: &str,
        name: &str,
        block_no: i64,
        offset: i64,
        size: i64,
        hash: &[u8],
        from_temporary: bool,
    ) -> Result<Vec<u8>, Error> {
        let _ = (
            ctx,
            device_id,
            folder,
            name,
            block_no,
            offset,
            size,
            hash,
            from_temporary,
        );
        todo!("mocks/model.go:Model.RequestGlobal")
    }
}

impl protocol::Model for Model {
    fn index(&self, conn: &Arc<dyn Connection>, idx: Index) -> Result<(), Error> {
        let _ = (conn, idx);
        todo!("mocks/model.go:Model.Index")
    }

    fn index_update(&self, conn: &Arc<dyn Connection>, idx_up: IndexUpdate) -> Result<(), Error> {
        let _ = (conn, idx_up);
        todo!("mocks/model.go:Model.IndexUpdate")
    }

    fn request(
        &self,
        conn: &Arc<dyn Connection>,
        req: Request,
    ) -> Result<Arc<dyn RequestResponse>, Error> {
        let _ = (conn, req);
        todo!("mocks/model.go:Model.Request")
    }

    fn cluster_config(
        &self,
        conn: &Arc<dyn Connection>,
        config: ClusterConfig,
    ) -> Result<(), Error> {
        let _ = (conn, config);
        todo!("mocks/model.go:Model.ClusterConfig")
    }

    fn closed(&self, conn: &Arc<dyn Connection>, err: Error) {
        let _ = (conn, err);
        todo!("mocks/model.go:Model.Closed")
    }

    fn download_progress(
        &self,
        conn: &Arc<dyn Connection>,
        p: DownloadProgress,
    ) -> Result<(), Error> {
        let _ = (conn, p);
        todo!("mocks/model.go:Model.DownloadProgress")
    }
}

impl suture::Service for Model {
    fn serve(&self, ctx: Context) -> Result<(), Error> {
        let _ = ctx;
        todo!("mocks/model.go:Model.Serve")
    }
}
