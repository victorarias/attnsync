// Copyright (C) 2026 The attn Authors.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at https://mozilla.org/MPL/2.0/.

// Conversion of lib/attnsync/snapshot_order_test.go.

use std::collections::HashMap;
use std::convert::Infallible;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use go::chan::Receiver;
use go::context::Context;
use go::errors::Error;
use go::iter::Seq;
use go::time::Time;
use model::{Availability, FileError, FolderCompletion, TreeEntry};
use protocol::{
    BlockInfo, ClusterConfig, Connection, DeviceID, DownloadProgress, FileInfo, Hello, Index,
    IndexUpdate, Request, RequestResponse,
};

use crate::Engine;

#[derive(Clone, Copy, Debug, Default)]
struct IndexState {
    local: i64,
    peer: i64,
    need: i64,
}

/// changingModel answers each read from before until it has answered changeAfter
/// reads, then from after: one index change landing between two of Snapshot's reads.
/// Go embeds a nil model.Model, so any other call panics; here every other
/// method is unimplemented!().
struct ChangingModel {
    before: IndexState,
    after: IndexState,
    change_after: i64,
    reads: Mutex<i64>,
}

impl ChangingModel {
    fn read(&self) -> IndexState {
        let mut reads = self.reads.lock().unwrap();
        *reads += 1;
        if *reads > self.change_after {
            return self.after;
        }
        self.before
    }
}

impl model::Model for ChangingModel {
    fn started(&self) -> Receiver<Infallible> {
        unimplemented!("Snapshot does not call Started")
    }

    fn add_connection(&self, conn: Arc<dyn Connection>, hello: Hello) -> Receiver<Infallible> {
        let _ = (conn, hello);
        unimplemented!("Snapshot does not call AddConnection")
    }

    fn on_hello(
        &self,
        remote_id: DeviceID,
        addr: Option<Arc<dyn protocol::Addr>>,
        hello: Hello,
    ) -> Result<(), Error> {
        let _ = (remote_id, addr, hello);
        unimplemented!("Snapshot does not call OnHello")
    }

    fn reset_folder(&self, folder: &str) -> Result<(), Error> {
        let _ = (folder,);
        unimplemented!("Snapshot does not call ResetFolder")
    }

    fn delay_scan(&self, folder: &str, next: Duration) {
        let _ = (folder, next);
        unimplemented!("Snapshot does not call DelayScan")
    }

    fn scan_folder(&self, folder: &str) -> Result<(), Error> {
        let _ = (folder,);
        unimplemented!("Snapshot does not call ScanFolder")
    }

    fn scan_folders(&self) -> HashMap<String, Error> {
        unimplemented!("Snapshot does not call ScanFolders")
    }

    fn scan_folder_subdirs(&self, folder: &str, subs: &[String]) -> Result<(), Error> {
        let _ = (folder, subs);
        unimplemented!("Snapshot does not call ScanFolderSubdirs")
    }

    fn state(&self, _: &str) -> (String, Time, Option<Error>) {
        self.read();
        ("idle".to_string(), Time::default(), None)
    }

    fn scan_complete(&self, _: &str) -> Result<bool, Error> {
        self.read();
        Ok(true)
    }

    fn folder_errors(&self, _: &str) -> Result<Vec<FileError>, Error> {
        self.read();
        Ok(Vec::new())
    }

    fn watch_error(&self, folder: &str) -> Option<Error> {
        let _ = (folder,);
        unimplemented!("Snapshot does not call WatchError")
    }

    fn r#override(&self, folder: &str) {
        let _ = (folder,);
        unimplemented!("Snapshot does not call Override")
    }

    fn revert(&self, folder: &str) {
        let _ = (folder,);
        unimplemented!("Snapshot does not call Revert")
    }

    fn bring_to_front(&self, folder: &str, file: &str) {
        let _ = (folder, file);
        unimplemented!("Snapshot does not call BringToFront")
    }

    fn load_ignores(&self, folder: &str) -> (Vec<String>, Vec<String>, Option<Error>) {
        let _ = (folder,);
        unimplemented!("Snapshot does not call LoadIgnores")
    }

    fn current_ignores(&self, folder: &str) -> (Vec<String>, Vec<String>, Option<Error>) {
        let _ = (folder,);
        unimplemented!("Snapshot does not call CurrentIgnores")
    }

    fn set_ignores(&self, folder: &str, content: &[String]) -> Result<(), Error> {
        let _ = (folder, content);
        unimplemented!("Snapshot does not call SetIgnores")
    }

    fn get_folder_versions(
        &self,
        folder: &str,
    ) -> Result<HashMap<String, Vec<versioner::FileVersion>>, Error> {
        let _ = (folder,);
        unimplemented!("Snapshot does not call GetFolderVersions")
    }

    fn restore_folder_versions(
        &self,
        folder: &str,
        versions: &HashMap<String, Time>,
    ) -> Result<HashMap<String, Error>, Error> {
        let _ = (folder, versions);
        unimplemented!("Snapshot does not call RestoreFolderVersions")
    }

    fn local_files(&self, folder: &str, device: DeviceID) -> (Seq<'_, FileInfo>, db::ErrFn<'_>) {
        let _ = (folder, device);
        unimplemented!("Snapshot does not call LocalFiles")
    }

    fn local_files_sequenced(
        &self,
        folder: &str,
        device: DeviceID,
        start_set: i64,
    ) -> (Seq<'_, FileInfo>, db::ErrFn<'_>) {
        let _ = (folder, device, start_set);
        unimplemented!("Snapshot does not call LocalFilesSequenced")
    }

    fn local_size(&self, folder: &str, device: DeviceID) -> Result<db::Counts, Error> {
        let _ = (folder, device);
        unimplemented!("Snapshot does not call LocalSize")
    }

    fn global_size(&self, folder: &str) -> Result<db::Counts, Error> {
        let _ = (folder,);
        unimplemented!("Snapshot does not call GlobalSize")
    }

    fn need_size(&self, _: &str, _: DeviceID) -> Result<db::Counts, Error> {
        Ok(db::Counts {
            files: self.read().need,
            ..Default::default()
        })
    }

    fn receive_only_size(&self, folder: &str) -> Result<db::Counts, Error> {
        let _ = (folder,);
        unimplemented!("Snapshot does not call ReceiveOnlySize")
    }

    fn sequence(&self, _: &str, device: DeviceID) -> Result<i64, Error> {
        let s = self.read();
        if device == protocol::LOCAL_DEVICE_ID {
            return Ok(s.local);
        }
        Ok(s.peer)
    }

    fn all_global_files(&self, folder: &str) -> (Seq<'_, db::FileMetadata>, db::ErrFn<'_>) {
        let _ = (folder,);
        unimplemented!("Snapshot does not call AllGlobalFiles")
    }

    fn remote_sequences(&self, folder: &str) -> Result<HashMap<DeviceID, i64>, Error> {
        let _ = (folder,);
        unimplemented!("Snapshot does not call RemoteSequences")
    }

    fn need_folder_files(
        &self,
        folder: &str,
        page: i64,
        perpage: i64,
    ) -> Result<(Vec<FileInfo>, Vec<FileInfo>, Vec<FileInfo>), Error> {
        let _ = (folder, page, perpage);
        unimplemented!("Snapshot does not call NeedFolderFiles")
    }

    fn remote_need_folder_files(
        &self,
        folder: &str,
        device: DeviceID,
        page: i64,
        perpage: i64,
    ) -> Result<Vec<FileInfo>, Error> {
        let _ = (folder, device, page, perpage);
        unimplemented!("Snapshot does not call RemoteNeedFolderFiles")
    }

    fn local_changed_folder_files(
        &self,
        folder: &str,
        page: i64,
        perpage: i64,
    ) -> Result<Vec<FileInfo>, Error> {
        let _ = (folder, page, perpage);
        unimplemented!("Snapshot does not call LocalChangedFolderFiles")
    }

    fn folder_progress_bytes_completed(&self, folder: &str) -> i64 {
        let _ = (folder,);
        unimplemented!("Snapshot does not call FolderProgressBytesCompleted")
    }

    fn current_folder_file(&self, folder: &str, file: &str) -> Result<Option<FileInfo>, Error> {
        let _ = (folder, file);
        unimplemented!("Snapshot does not call CurrentFolderFile")
    }

    fn current_global_file(&self, folder: &str, file: &str) -> Result<Option<FileInfo>, Error> {
        let _ = (folder, file);
        unimplemented!("Snapshot does not call CurrentGlobalFile")
    }

    fn availability(
        &self,
        folder: &str,
        file: &FileInfo,
        block: &BlockInfo,
    ) -> Result<Vec<Availability>, Error> {
        let _ = (folder, file, block);
        unimplemented!("Snapshot does not call Availability")
    }

    fn completion(&self, _: DeviceID, _: &str) -> Result<FolderCompletion, Error> {
        Ok(FolderCompletion {
            need_items: self.read().need,
            ..Default::default()
        })
    }

    fn connection_stats(&self) -> HashMap<String, serde_json::Value> {
        unimplemented!("Snapshot does not call ConnectionStats")
    }

    fn device_statistics(&self) -> Result<HashMap<DeviceID, stats::DeviceStatistics>, Error> {
        unimplemented!("Snapshot does not call DeviceStatistics")
    }

    fn folder_statistics(&self) -> Result<HashMap<String, stats::FolderStatistics>, Error> {
        unimplemented!("Snapshot does not call FolderStatistics")
    }

    fn usage_reporting_stats(&self, report: &mut contract::Report, version: i64, preview: bool) {
        let _ = (report, version, preview);
        unimplemented!("Snapshot does not call UsageReportingStats")
    }

    fn connected_to(&self, remote_id: DeviceID) -> bool {
        let _ = (remote_id,);
        unimplemented!("Snapshot does not call ConnectedTo")
    }

    fn pending_devices(&self) -> Result<HashMap<DeviceID, db::ObservedDevice>, Error> {
        unimplemented!("Snapshot does not call PendingDevices")
    }

    fn pending_folders(
        &self,
        device: DeviceID,
    ) -> Result<HashMap<String, db::PendingFolder>, Error> {
        let _ = (device,);
        unimplemented!("Snapshot does not call PendingFolders")
    }

    fn dismiss_pending_device(&self, device: DeviceID) -> Result<(), Error> {
        let _ = (device,);
        unimplemented!("Snapshot does not call DismissPendingDevice")
    }

    fn dismiss_pending_folder(&self, device: DeviceID, folder: &str) -> Result<(), Error> {
        let _ = (device, folder);
        unimplemented!("Snapshot does not call DismissPendingFolder")
    }

    fn global_directory_tree(
        &self,
        folder: &str,
        prefix: &str,
        levels: i64,
        dirs_only: bool,
    ) -> Result<Vec<TreeEntry>, Error> {
        let _ = (folder, prefix, levels, dirs_only);
        unimplemented!("Snapshot does not call GlobalDirectoryTree")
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
        unimplemented!("Snapshot does not call RequestGlobal")
    }
}

impl protocol::Model for ChangingModel {
    fn index(&self, conn: &Arc<dyn Connection>, idx: Index) -> Result<(), Error> {
        let _ = (conn, idx);
        unimplemented!("Snapshot does not call Index")
    }

    fn index_update(&self, conn: &Arc<dyn Connection>, idx_up: IndexUpdate) -> Result<(), Error> {
        let _ = (conn, idx_up);
        unimplemented!("Snapshot does not call IndexUpdate")
    }

    fn request(
        &self,
        conn: &Arc<dyn Connection>,
        req: Request,
    ) -> Result<Arc<dyn RequestResponse>, Error> {
        let _ = (conn, req);
        unimplemented!("Snapshot does not call Request")
    }

    fn cluster_config(
        &self,
        conn: &Arc<dyn Connection>,
        config: ClusterConfig,
    ) -> Result<(), Error> {
        let _ = (conn, config);
        unimplemented!("Snapshot does not call ClusterConfig")
    }

    fn closed(&self, conn: &Arc<dyn Connection>, err: Error) {
        let _ = (conn, err);
        unimplemented!("Snapshot does not call Closed")
    }

    fn download_progress(
        &self,
        conn: &Arc<dyn Connection>,
        p: DownloadProgress,
    ) -> Result<(), Error> {
        let _ = (conn, p);
        unimplemented!("Snapshot does not call DownloadProgress")
    }
}

impl suture::Service for ChangingModel {
    fn serve(&self, ctx: Context) -> Result<(), Error> {
        let _ = ctx;
        unimplemented!("Snapshot does not call Serve")
    }
}

/// Go's `&Engine{ID: id, model: m}`: the other fields are real but unused.
fn engine_with(id: DeviceID, m: Arc<dyn model::Model>, dir: &tempfile::TempDir) -> Engine {
    let logger = slogutil::logger(None);
    let ev = events::new_logger(None);
    Engine {
        id,
        cfg: config::wrap("", config::new(id), id, ev.clone(), None),
        model: m,
        database: sqlite::open(dir.path().to_str().unwrap(), &[]).unwrap(),
        keys: protocol::new_key_generator(),
        events: ev,
        logger,
        supervisor: suture::new_simple("snapshot-order"),
    }
}

#[test]
fn test_snapshot_never_pairs_a_need_with_a_sequence_it_did_not_count() {
    let (id, peer) = (
        protocol::new_device_id(b"order-local"),
        protocol::new_device_id(b"order-peer"),
    );
    let changes = [
        (
            "the folder records the files it pulled",
            IndexState {
                local: 0,
                peer: 16,
                need: 16,
            },
            IndexState {
                local: 32,
                peer: 16,
                need: 0,
            },
        ),
        (
            "the peer's index arrives",
            IndexState {
                local: 0,
                peer: 0,
                need: 0,
            },
            IndexState {
                local: 0,
                peer: 16,
                need: 16,
            },
        ),
    ];
    let dir = tempfile::tempdir().unwrap();
    for (name, before, after) in changes {
        let mut reads = 0;
        let mut change_after = 0;
        while change_after == 0 || change_after <= reads {
            let case = format!("{name} after read {change_after}");
            let m = Arc::new(ChangingModel {
                before,
                after,
                change_after,
                reads: Mutex::new(0),
            });
            let engine = engine_with(id, m.clone(), &dir);
            let snapshot = engine
                .snapshot("notebook", peer)
                .unwrap_or_else(|err| panic!("{case}: {err}"));
            reads = *m.reads.lock().unwrap();
            let mut counted = after;
            if snapshot.need_items == before.need {
                counted = before;
            }
            if snapshot.local_sequence < counted.local || snapshot.peer_sequence > counted.peer {
                panic!(
                    "{case}: snapshot local {}, peer {}, need {}; the need was read from local {}, peer {}",
                    snapshot.local_sequence,
                    snapshot.peer_sequence,
                    snapshot.need_items,
                    counted.local,
                    counted.peer
                );
            }
            change_after += 1;
        }
    }
}
