use std::collections::BTreeMap;
use std::ffi::{OsString, c_int};
use std::io;
use std::os::unix::ffi::OsStrExt;
use std::panic::resume_unwind;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, UNIX_EPOCH};

use rusqlite::config::DbConfig;
use rusqlite::{
    Connection, ErrorCode, InterruptHandle, OpenFlags, OptionalExtension, Row, Transaction,
    TransactionBehavior, params,
};
use tokio::sync::{mpsc, oneshot};
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;
use tokio_util::task::task_tracker::TaskTrackerToken;

use crate::panics::catch;
use crate::schema::{CURRENT_SCHEMA_VERSION, init_schema_v1, verify_existing_schema};
use crate::types::{
    AcceptedOp, AgreedBatch, AgreedRow, AgreedStamp, AgreedTermMode, EntryKind, FolderMeta, Frozen,
    Hash, Intent, IntentCompletion, IntentOp, NewIntent, NfcPath, NotedOffer, OfferedChange,
    PathRow, Role, StoreError, Written, ordered_i64_to_u64, parts_to_system_time,
    system_time_to_parts, u64_to_ordered_i64,
};
use crate::vfs::{ActiveVfsGuard, DbBackend, VFS_NAME, VfsAccess, VfsDisk, VfsFile, VfsSlot};

// Bounded backpressure queue for Native's single-folder SQLite thread. One
// folder runs a serialized actor plus at most a handful of concurrent readers
// (snapshot/conflicts); 64 provides > 10× headroom and backpressures instead
// of failing.
const NATIVE_QUEUE_CAPACITY: usize = 64;

// Explicit checked WAL checkpoint threshold (with `PRAGMA wal_autocheckpoint = 0`).
// Measured on ai-sandbox btrfs (10 trials each, `synchronous = FULL`,
// `locking_mode = EXCLUSIVE`, 4 KiB pages):
// - 128 pages (~0.5 MiB WAL): p50 = 15.6 ms, max = 31.2 ms
// - 256 pages (~1.0 MiB WAL): p50 = 12.4 ms, max = 814.9 ms (single btrfs flush)
// - 512 pages (~2.1 MiB WAL): p50 = 10.8 ms, max = 16.7 ms
// - 1000 pages (~4.1 MiB WAL): p50 = 29.0 ms, max = 52.8 ms
// 512 pages (~2 MiB) keeps WAL overhead bounded while staying at ~11 ms p50.
const WAL_CHECKPOINT_PAGES: u32 = 512;

/// How many ended terms a home remembers. An outpost that agreed in an older one compares
/// by content. A term begins when the folder opens. A healthy one does that when the program
/// starts: this is a year of 27 starts a day. The worst that the engine's pauses let through
/// is a folder that holds for a minute, fails four times in a row, and so on: five in 91 s,
/// for 50 hours. Receipt: they take 450 KB, and a look for one that is not there 0.5 ms
/// (ai-sandbox, 2026-12-24).
const FOLLOWS_KEPT: i64 = 10_000;

static INIT_SEQ: AtomicU64 = AtomicU64::new(1);

/// Per-folder SQLite store.
///
/// On [`DbBackend::Native`], owns one dedicated OS thread running SQLite's
/// native OS VFS (`WAL`, `locking_mode = EXCLUSIVE`, `synchronous = FULL`,
/// `wal_autocheckpoint = 0` with checked checkpoints, plus `fullfsync = ON` on
/// macOS). On [`DbBackend::Vfs`], runs zero OS threads: each async call awaits
/// `VfsDisk::delay()` and executes inline on the simulation runtime thread
/// through the `"attnsync_disk"` VFS (`sqlite3_io_methods.iVersion = 1`).
///
/// Cancellation, drop, and error semantics (matching `attnsync_disk::Disk`):
/// - Dropping the future of a mutating `Store` call does **not** guarantee
///   rollback — an in-flight write may or may not have committed. Both `Native`
///   and `Vfs` exercise this contract (`Vfs` draws from the simulation seed).
/// - Cooperative cancellation via the `CancellationToken` passed to
///   [`Store::open`] aborts queued and in-flight work cleanly without poisoning
///   the store, and returns `Ok(val)` if a write had already committed (even if
///   cancellation arrives during the post-commit WAL checkpoint).
/// - [`StoreError::Io`] means the write's durability outcome is **unknown**:
///   a failed post-commit checkpoint returns `Io` even though the transaction
///   is already durable in `-wal`. Because `Io` poisons the store, the caller
///   must reopen a fresh `Store` and read back committed state.
pub struct Store {
    inner: StoreInner,
    poisoned: Arc<AtomicBool>,
    cancel: CancellationToken,
}

enum StoreInner {
    Native {
        tx: Option<mpsc::Sender<NativeCmd>>,
        interrupt: InterruptHandle,
        interrupted: Arc<AtomicBool>,
        shutdown: Arc<AtomicBool>,
        thread: Option<JoinHandle<()>>,
    },
    Vfs(Mutex<Option<VfsConn>>),
}

struct ConnState {
    conn: Option<Connection>,
    wal_path: PathBuf,
    wal_pages: Arc<AtomicU32>,
    rolling_back: Arc<AtomicBool>,
}

struct VfsConn {
    // Field order matters: `state.conn` MUST drop before `slot` so SQLite's
    // `xClose` and `xDelete` can still resolve `slot` in `VfsRegistry`.
    state: ConnState,
    slot: VfsSlot,
}

impl Drop for VfsConn {
    fn drop(&mut self) {
        if let Some(conn) = self.state.conn.take() {
            // Unclosed drops never run a silent un-delayed WAL checkpoint;
            // committed transactions are already durable in `-wal`.
            let _guard = ActiveVfsGuard::enter(self.slot.vfs().clone());
            disable_ckpt_on_close(&conn);
            drop(conn);
        }
    }
}

struct StopCheck<'a> {
    cancel: &'a CancellationToken,
    shutdown: &'a AtomicBool,
}

impl StopCheck<'_> {
    fn check(&self) -> Result<(), StoreError> {
        if self.shutdown.load(Ordering::Acquire) {
            Err(StoreError::Closed)
        } else if self.cancel.is_cancelled() {
            Err(StoreError::Cancelled)
        } else {
            Ok(())
        }
    }
}

type NativeJob = Box<dyn FnOnce(&mut ConnState, &AtomicBool, &StopCheck<'_>) + Send>;

enum NativeCmd {
    Exec {
        job: NativeJob,
        on_abort: Box<dyn FnOnce(StoreError) + Send>,
    },
    Close {
        reply: oneshot::Sender<Result<(), StoreError>>,
    },
}

impl Store {
    /// Opens or initializes a folder database at `path`.
    ///
    /// `path` must not traverse any symlink (callers pass a path inside a
    /// directory canonicalized via `Disk::resolve_root`; `SQLITE_OPEN_NOFOLLOW`
    /// rejects symlink components on `Native`, and `MemDisk` rejects symlinks
    /// on `Vfs`).
    ///
    /// Opening never unlinks `path`: a new database is initialized,
    /// checkpointed, and synced under a unique temporary name in the same
    /// directory, then published atomically with `rename_noreplace`.
    ///
    /// `initial_role` is written only when creating a fresh database; existing
    /// databases preserve their stored role.
    pub async fn open(
        path: &Path,
        backend: DbBackend,
        initial_role: Role,
        cancel: CancellationToken,
    ) -> Result<Self, StoreError> {
        let tracker = TaskTracker::new();
        Self::open_tracked(path, backend, initial_role, cancel, &tracker).await
    }

    /// [`Self::open`], with the store's thread on `tracker`. Once the tracker is
    /// empty the database is closed, also if this call or the store was dropped.
    pub async fn open_tracked(
        path: &Path,
        backend: DbBackend,
        initial_role: Role,
        cancel: CancellationToken,
        tracker: &TaskTracker,
    ) -> Result<Self, StoreError> {
        if cancel.is_cancelled() {
            return Err(StoreError::Cancelled);
        }
        if path.as_os_str().as_bytes().contains(&0) {
            return Err(StoreError::InvalidArgument("DB path contains NUL".into()));
        }
        let poisoned = Arc::new(AtomicBool::new(false));
        match backend {
            DbBackend::Native => {
                Self::open_native(path, initial_role, poisoned, cancel, tracker.token()).await
            }
            DbBackend::Vfs(vfs) => Self::open_vfs(path, vfs, initial_role, poisoned, cancel).await,
        }
    }

    async fn open_native(
        path: &Path,
        initial_role: Role,
        poisoned: Arc<AtomicBool>,
        cancel: CancellationToken,
        on_tracker: TaskTrackerToken,
    ) -> Result<Self, StoreError> {
        let db_path = path.to_path_buf();
        let (tx, mut rx) = mpsc::channel::<NativeCmd>(NATIVE_QUEUE_CAPACITY);
        let (ready_tx, ready_rx) = oneshot::channel::<Result<InterruptHandle, StoreError>>();
        let poisoned_thread = poisoned.clone();
        let cancel_thread = cancel.clone();
        let shutdown = Arc::new(AtomicBool::new(false));
        let shutdown_thread = shutdown.clone();
        let closing = Arc::new(AtomicBool::new(false));
        let closing_thread = closing.clone();

        #[expect(
            clippy::disallowed_methods,
            reason = "RealDisk/Native SQLite uses one dedicated OS thread per folder (F10)"
        )]
        let thread = std::thread::Builder::new()
            .name("attnsync-store".into())
            .spawn(move || {
                // Dropped last, after the connection.
                let _on_tracker = on_tracker;
                // Whoever waits for this thread then hears that the table is closed.
                let _ = catch(move || {
                    let rolling_back = Arc::new(AtomicBool::new(false));
                    let mut state =
                        match open_connection(&db_path, None, initial_role, rolling_back) {
                            Ok(mut st) => {
                                let conn = st.conn.as_mut().expect("opened connection");
                                let cancel_prog = cancel_thread.clone();
                                let shutdown_prog = shutdown_thread.clone();
                                let closing_prog = closing_thread.clone();
                                let rb_prog = st.rolling_back.clone();
                                if let Err(e) = conn.progress_handler(
                                    100,
                                    Some(move || {
                                        !closing_prog.load(Ordering::Acquire)
                                            && !rb_prog.load(Ordering::Acquire)
                                            && (shutdown_prog.load(Ordering::Acquire)
                                                || cancel_prog.is_cancelled())
                                    }),
                                ) {
                                    disable_ckpt_on_close(conn);
                                    drop(st.conn.take());
                                    let _ = ready_tx.send(Err(map_sqlite_err(e)));
                                    return;
                                }
                                let ih = conn.get_interrupt_handle();
                                let _ = ready_tx.send(Ok(ih));
                                st
                            }
                            Err(e) => {
                                let _ = ready_tx.send(Err(e));
                                return;
                            }
                        };
                    let stop = StopCheck {
                        cancel: &cancel_thread,
                        shutdown: &shutdown_thread,
                    };
                    while let Some(cmd) = rx.blocking_recv() {
                        match cmd {
                            NativeCmd::Exec { job, on_abort } => {
                                if let Err(err) = stop.check() {
                                    on_abort(err);
                                    continue;
                                }
                                job(&mut state, &poisoned_thread, &stop);
                            }
                            NativeCmd::Close { reply } => {
                                closing_thread.store(true, Ordering::Release);
                                let res = close_conn(&mut state, &poisoned_thread, None);
                                let _ = reply.send(res);
                                break;
                            }
                        }
                    }
                    // Unclosed drops never run a silent checkpoint; committed data
                    // is already durable in `-wal`.
                    if let Some(c) = state.conn.take() {
                        disable_ckpt_on_close(&c);
                        drop(c);
                    }
                });
            })
            .map_err(StoreError::Io)?;

        match ready_rx.await {
            Ok(Ok(interrupt)) => {
                let store = Self {
                    inner: StoreInner::Native {
                        tx: Some(tx),
                        interrupt,
                        interrupted: Arc::new(AtomicBool::new(false)),
                        shutdown,
                        thread: Some(thread),
                    },
                    poisoned,
                    cancel: cancel.clone(),
                };
                if cancel.is_cancelled() {
                    drop(store);
                    return Err(StoreError::Cancelled);
                }
                Ok(store)
            }
            Ok(Err(e)) => {
                let _ = thread.join();
                Err(e)
            }
            Err(_) => {
                let _ = thread.join();
                Err(StoreError::Closed)
            }
        }
    }

    async fn open_vfs(
        path: &Path,
        vfs: Arc<dyn VfsDisk>,
        initial_role: Role,
        poisoned: Arc<AtomicBool>,
        cancel: CancellationToken,
    ) -> Result<Self, StoreError> {
        tokio::select! {
            biased;
            () = cancel.cancelled() => return Err(StoreError::Cancelled),
            () = vfs.delay() => {}
        }
        if cancel.is_cancelled() {
            return Err(StoreError::Cancelled);
        }
        let slot = VfsSlot::register(vfs.clone(), path)?;
        let _guard = ActiveVfsGuard::enter(vfs.clone());
        let state = open_connection(
            path,
            Some((&slot, &*vfs)),
            initial_role,
            Arc::new(AtomicBool::new(false)),
        )?;
        drop(_guard);
        Ok(Self {
            inner: StoreInner::Vfs(Mutex::new(Some(VfsConn { state, slot }))),
            poisoned,
            cancel,
        })
    }

    /// Returns `true` if a prior I/O or write failure poisoned this store.
    pub fn is_poisoned(&self) -> bool {
        self.poisoned.load(Ordering::Acquire)
    }

    fn check_ready(&self) -> Result<(), StoreError> {
        if self.is_poisoned() {
            return Err(StoreError::Poisoned);
        }
        if self.cancel.is_cancelled() {
            return Err(StoreError::Cancelled);
        }
        Ok(())
    }

    /// Cleanly closes the database: checkpoints WAL (`TRUNCATE`) unless
    /// poisoned, closes the connection, and joins the OS thread (Native) or
    /// unregisters the VFS slot (Vfs). Bypasses `cancel` so shutdown always
    /// completes cleanly.
    pub async fn close(mut self) -> Result<(), StoreError> {
        match &mut self.inner {
            StoreInner::Native { tx, thread, .. } => {
                let res = if let Some(sender) = tx.take() {
                    let (reply_tx, reply_rx) = oneshot::channel();
                    if sender
                        .send(NativeCmd::Close { reply: reply_tx })
                        .await
                        .is_ok()
                    {
                        reply_rx.await.unwrap_or(Err(StoreError::Closed))
                    } else {
                        Ok(())
                    }
                } else {
                    Ok(())
                };
                if let Some(handle) = thread.take() {
                    let _ = handle.join();
                }
                res
            }
            StoreInner::Vfs(cell) => {
                let vfs_opt = {
                    let guard = cell.get_mut().expect("vfs store lock");
                    guard.as_ref().map(|vc| vc.slot.vfs().clone())
                };
                if let Some(vfs) = vfs_opt {
                    vfs.delay().await;
                }
                let guard = cell.get_mut().expect("vfs store lock");
                let Some(mut vc) = guard.take() else {
                    return Ok(());
                };
                let _vfs_guard = ActiveVfsGuard::enter(vc.slot.vfs().clone());
                let res = close_conn(&mut vc.state, &self.poisoned, Some(&**vc.slot.vfs()));
                drop(vc);
                res
            }
        }
    }

    async fn exec<T, F>(&self, mutating: bool, f: F) -> Result<T, StoreError>
    where
        T: Send + 'static,
        F: FnOnce(&mut Connection, &StopCheck<'_>, &AtomicBool) -> Result<T, StoreError>
            + Send
            + 'static,
    {
        self.check_ready()?;
        match &self.inner {
            StoreInner::Native {
                tx,
                interrupt,
                interrupted,
                ..
            } => {
                let sender = tx.as_ref().ok_or(StoreError::Closed)?;
                let (reply_tx, mut reply_rx) =
                    oneshot::channel::<std::thread::Result<Result<T, StoreError>>>();
                let reply_tx = Arc::new(Mutex::new(Some(reply_tx)));
                let reply_abort = reply_tx.clone();
                let cmd = NativeCmd::Exec {
                    job: Box::new(move |state, poisoned, stop| {
                        let res = catch(|| {
                            run_on_conn(state, poisoned, mutating, None, |conn, rb| {
                                f(conn, stop, rb)
                            })
                        });
                        if res.is_err() {
                            // As after a crash: nobody knows what the work left in the middle.
                            poisoned.store(true, Ordering::Release);
                            if let Some(conn) = state.conn.take() {
                                disable_ckpt_on_close(&conn);
                            }
                        }
                        if let Some(tx) = reply_tx.lock().expect("reply lock").take() {
                            let _ = tx.send(res);
                        }
                    }),
                    on_abort: Box::new(move |err| {
                        if let Some(tx) = reply_abort.lock().expect("reply lock").take() {
                            let _ = tx.send(Ok(Err(err)));
                        }
                    }),
                };
                tokio::select! {
                    biased;
                    () = self.cancel.cancelled() => return Err(StoreError::Cancelled),
                    sent = sender.send(cmd) => {
                        if sent.is_err() {
                            return Err(StoreError::Closed);
                        }
                    }
                }
                let done = tokio::select! {
                    biased;
                    res = &mut reply_rx => res,
                    () = self.cancel.cancelled() => {
                        // Signal `sqlite3_interrupt` at most once so concurrent
                        // waiters cannot interrupt an in-flight `ROLLBACK`.
                        if !interrupted.swap(true, Ordering::AcqRel) {
                            interrupt.interrupt();
                        }
                        // Return the worker's actual outcome: if the write had
                        // already committed before `cancel`, return `Ok(val)`
                        // rather than discarding the committed result.
                        reply_rx.await
                    }
                };
                // Who waits for the work panics in place of the thread.
                done.map_err(|_| StoreError::Closed)?
                    .unwrap_or_else(|panic| resume_unwind(panic))
            }
            StoreInner::Vfs(cell) => {
                let vfs = {
                    let guard = cell.lock().expect("vfs store lock");
                    guard.as_ref().ok_or(StoreError::Closed)?.slot.vfs().clone()
                };

                // If a mutating future is dropped mid-delay, draw from the seed
                // whether the write still commits (matching `Native`'s worker
                // thread committing an already-queued mutation when the caller
                // drops its future, and matching `MemDisk`'s `CancelApply`).
                struct CancelApply<'a, F, T>
                where
                    F: FnOnce(
                        &mut Connection,
                        &StopCheck<'_>,
                        &AtomicBool,
                    ) -> Result<T, StoreError>,
                {
                    store: &'a Store,
                    cell: &'a Mutex<Option<VfsConn>>,
                    vfs: Arc<dyn VfsDisk>,
                    mutating: bool,
                    f: Option<F>,
                }
                impl<F, T> Drop for CancelApply<'_, F, T>
                where
                    F: FnOnce(
                        &mut Connection,
                        &StopCheck<'_>,
                        &AtomicBool,
                    ) -> Result<T, StoreError>,
                {
                    fn drop(&mut self) {
                        if !self.mutating {
                            return;
                        }
                        let Some(f) = self.f.take() else {
                            return;
                        };
                        if self.store.is_poisoned()
                            || self.store.cancel.is_cancelled()
                            || !self.vfs.drop_should_apply()
                        {
                            return;
                        }
                        if let Ok(mut guard) = self.cell.lock()
                            && let Some(vc) = guard.as_mut()
                        {
                            let _vfs_guard = ActiveVfsGuard::enter(self.vfs.clone());
                            let never_shutdown = AtomicBool::new(false);
                            let stop = StopCheck {
                                cancel: &self.store.cancel,
                                shutdown: &never_shutdown,
                            };
                            let _ = run_on_conn(
                                &mut vc.state,
                                &self.store.poisoned,
                                true,
                                Some(&*self.vfs),
                                |conn, rb| f(conn, &stop, rb),
                            );
                            if self.store.is_poisoned() {
                                *guard = None;
                            }
                        }
                    }
                }

                let mut cancel_apply = CancelApply {
                    store: self,
                    cell,
                    vfs: vfs.clone(),
                    mutating,
                    f: Some(f),
                };

                tokio::select! {
                    biased;
                    () = self.cancel.cancelled() => {
                        cancel_apply.f.take();
                        return Err(StoreError::Cancelled);
                    }
                    () = vfs.delay() => {}
                }
                let f = cancel_apply.f.take().expect("not dropped");
                self.check_ready()?;
                let mut guard = cell.lock().expect("vfs store lock");
                let vc = guard.as_mut().ok_or(StoreError::Closed)?;
                let _vfs_guard = ActiveVfsGuard::enter(vfs);
                let never_shutdown = AtomicBool::new(false);
                let stop = StopCheck {
                    cancel: &self.cancel,
                    shutdown: &never_shutdown,
                };
                let res = run_on_conn(
                    &mut vc.state,
                    &self.poisoned,
                    mutating,
                    Some(&*vc.slot.vfs().clone()),
                    |conn, rb| f(conn, &stop, rb),
                );
                if self.is_poisoned() {
                    // Drop `VfsSlot` immediately on poison (matching Native's
                    // immediate exclusive-lock release on `conn` drop).
                    *guard = None;
                }
                res
            }
        }
    }

    // ------------------------------------------------------------------
    // Paths
    // ------------------------------------------------------------------

    pub async fn get_path(&self, path: &NfcPath) -> Result<Option<PathRow>, StoreError> {
        let key = path.as_str().to_owned();
        self.exec(false, move |conn, _stop, _rb| {
            conn.query_row(
                "SELECT path, kind, hash, target, exec, size, mtime_sec, mtime_nsec,
                        ctime_sec, ctime_nsec, racy, inode, device, is_conflict, original
                 FROM paths WHERE path = ?1",
                [&key],
                row_to_path_row,
            )
            .optional()
            .map_err(map_sqlite_err)?
            .transpose()
        })
        .await
    }

    /// Lists paths in deterministic `ORDER BY path ASC` order.
    ///
    /// When `prefix` is `Some(p)`, returns `p` itself (if present) and every
    /// descendant under `"{p}/"`, using an exact binary range (`>= "{p}/" AND
    /// < "{p}0"`), never `LIKE`.
    pub async fn list_paths(&self, prefix: Option<&NfcPath>) -> Result<Vec<PathRow>, StoreError> {
        let prefix = prefix.map(|p| p.as_str().to_owned());
        self.exec(false, move |conn, _stop, _rb| match prefix {
            None => query_all_paths(conn),
            Some(p) => {
                let lo = format!("{p}/");
                let hi = format!("{p}0");
                let mut stmt = conn
                    .prepare(
                        "SELECT path, kind, hash, target, exec, size, mtime_sec, mtime_nsec,
                                ctime_sec, ctime_nsec, racy, inode, device, is_conflict, original
                         FROM paths
                         WHERE path = ?1 OR (path >= ?2 AND path < ?3)
                         ORDER BY path ASC",
                    )
                    .map_err(map_sqlite_err)?;
                let rows = stmt
                    .query_map(params![p, lo, hi], row_to_path_row)
                    .map_err(map_sqlite_err)?;
                collect_rows(rows)
            }
        })
        .await
    }

    /// Index-only scan over `idx_paths_conflicts` in deterministic `ORDER BY path ASC`.
    pub async fn list_conflicts(&self) -> Result<Vec<(NfcPath, Option<NfcPath>)>, StoreError> {
        self.exec(false, |conn, _stop, _rb| {
            let mut stmt = conn
                .prepare("SELECT path, original FROM paths WHERE is_conflict = 1 ORDER BY path ASC")
                .map_err(map_sqlite_err)?;
            let rows = stmt
                .query_map([], |r| {
                    let path: String = r.get(0)?;
                    let original: Option<String> = r.get(1)?;
                    Ok((path, original))
                })
                .map_err(map_sqlite_err)?;
            let mut out = Vec::new();
            for item in rows {
                let (p, orig) = item.map_err(map_sqlite_err)?;
                let path = parse_db_path(p)?;
                let original = orig.map(parse_db_path).transpose()?;
                out.push((path, original));
            }
            Ok(out)
        })
        .await
    }

    /// Single read transaction returning `(meta, all local paths)` ordered by
    /// `path ASC` for Home's List snapshot.
    pub async fn snapshot(&self) -> Result<(FolderMeta, Vec<PathRow>), StoreError> {
        self.exec(false, |conn, stop, rb| {
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Deferred)
                .map_err(map_sqlite_err)?;
            let res = (|| {
                let meta = read_meta(&tx)?;
                stop.check()?;
                let paths = query_all_paths(&tx)?;
                Ok((meta, paths))
            })();
            match res {
                Ok(val) => {
                    tx.commit().map_err(map_sqlite_err)?;
                    Ok(val)
                }
                Err(err) => {
                    rb.store(true, Ordering::Release);
                    let r = tx.rollback();
                    finish_rollback(r, conn, rb)?;
                    Err(err)
                }
            }
        })
        .await
    }

    /// What SQLite finds wrong with the table, or None. It reads all of it, so the
    /// simulation and the tests use this, and the engine does not.
    pub async fn damage(&self) -> Result<Option<String>, StoreError> {
        self.exec(false, |conn, _stop, _rb| {
            let mut stmt = conn
                .prepare("PRAGMA integrity_check;")
                .map_err(map_sqlite_err)?;
            let found = stmt
                .query_map([], |r| r.get(0))
                .and_then(Iterator::collect::<rusqlite::Result<Vec<String>>>)
                .map_err(map_sqlite_err)?;
            Ok((found != ["ok"]).then(|| found.join(", ")))
        })
        .await
    }

    /// Single read transaction returning `(meta, paths, agreed)` ordered by
    /// `path ASC`.
    pub async fn full_snapshot(
        &self,
    ) -> Result<(FolderMeta, Vec<PathRow>, Vec<AgreedRow>), StoreError> {
        self.exec(false, |conn, stop, rb| {
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Deferred)
                .map_err(map_sqlite_err)?;
            let res = (|| {
                let meta = read_meta(&tx)?;
                stop.check()?;
                let paths = query_all_paths(&tx)?;
                stop.check()?;
                let agreed = query_all_agreed(&tx)?;
                Ok((meta, paths, agreed))
            })();
            match res {
                Ok(val) => {
                    tx.commit().map_err(map_sqlite_err)?;
                    Ok(val)
                }
                Err(err) => {
                    rb.store(true, Ordering::Release);
                    let r = tx.rollback();
                    finish_rollback(r, conn, rb)?;
                    Err(err)
                }
            }
        })
        .await
    }

    /// Applies a scan diff in one transaction (deletes first, then upserts).
    ///
    /// Refuses (`StoreError::InvalidArgument`, without poisoning) if any path
    /// appears in both `upserts` and `deletes`, or if any intent is pending
    /// (scans and swap intents must never overlap). When `upserts` and
    /// `deletes` are both empty, performs ZERO SQLite writes and returns the
    /// current `meta.counter`.
    pub async fn apply_scan_batch(
        &self,
        upserts: Vec<PathRow>,
        deletes: Vec<NfcPath>,
        bump_counter: bool,
    ) -> Result<u64, StoreError> {
        self.check_ready()?;
        check_no_batch_overlap(upserts.iter().map(|r| &r.path), &deletes, "paths")?;
        if upserts.is_empty() && deletes.is_empty() {
            return self
                .exec(false, |conn, _stop, _rb| {
                    check_no_pending_intents(conn, "apply scan batch")?;
                    read_counter(conn)
                })
                .await;
        }
        self.exec(true, move |conn, stop, rb| {
            with_write_tx(conn, stop, rb, |tx| {
                check_no_pending_intents(tx, "apply scan batch")?;
                if !deletes.is_empty() {
                    let mut del_stmt = tx
                        .prepare("DELETE FROM paths WHERE path = ?1")
                        .map_err(map_sqlite_err)?;
                    for path in &deletes {
                        stop.check()?;
                        del_stmt.execute([path.as_str()]).map_err(map_sqlite_err)?;
                    }
                }
                if !upserts.is_empty() {
                    let mut up_stmt = prepare_upsert_path(tx)?;
                    for row in &upserts {
                        stop.check()?;
                        exec_upsert_path(&mut up_stmt, row)?;
                    }
                }
                stop.check()?;
                if bump_counter {
                    bump_meta_counter(tx)
                } else {
                    read_counter(tx)
                }
            })
        })
        .await
    }

    // ------------------------------------------------------------------
    // Intents + atomic completion
    // ------------------------------------------------------------------

    pub async fn insert_intent(&self, intent: NewIntent) -> Result<i64, StoreError> {
        Ok(self.insert_intents(vec![intent]).await?[0])
    }

    /// Notes all of `intents` or none, and only if no other is open. They may not depend on
    /// each other. Returns their ids.
    pub async fn insert_intents(&self, intents: Vec<NewIntent>) -> Result<Vec<i64>, StoreError> {
        self.check_ready()?;
        intents.iter().try_for_each(check_intent)?;
        self.exec(true, move |conn, stop, rb| {
            with_write_tx(conn, stop, rb, |tx| {
                check_no_pending_intents(tx, "insert intent")?;
                intents
                    .iter()
                    .map(|intent| insert_intent(tx, intent))
                    .collect()
            })
        })
        .await
    }

    pub async fn list_intents(&self) -> Result<Vec<Intent>, StoreError> {
        self.exec(false, |conn, _stop, _rb| {
            let mut stmt = conn
                .prepare(
                    "SELECT id, op, path, to_path, stage_path, stage_inode, parent_was_ro, target_was_ro,
                            expected_kind, expected_hash, expected_target, expected_exec,
                            new_kind, new_hash, new_target, new_exec,
                            agreed_from, agreed_term, agreed_counter,
                            accepted_outpost, accepted_op_id, bump_counter, original,
                            new_size, new_mtime_sec, new_mtime_nsec
                     FROM intents ORDER BY id ASC",
                )
                .map_err(map_sqlite_err)?;
            let rows = stmt.query_map([], row_to_intent).map_err(map_sqlite_err)?;
            collect_rows(rows)
        })
        .await
    }

    /// Atomically deletes non-rename intent `id` (verifying 1 row existed) and
    /// applies `completion` (deletes before upserts) in one SQLite transaction.
    /// Rows below a path that is no folder any more go too, and a folder above an
    /// upsert gets its row if it has none. Both count as a change. So a row always
    /// has the row of its folder, except on an ignored path: a scan keeps the rows
    /// there, also when it deletes their folder's.
    ///
    /// The `agreed_stamp`, `accepted` op (`outpost`, `op_id`, `path`,
    /// `new_entry`), and `bump_counter` are taken directly from the stored
    /// intent row so caller and persisted intent can never disagree.
    pub async fn complete_intent(
        &self,
        id: i64,
        completion: IntentCompletion,
    ) -> Result<u64, StoreError> {
        Ok(self.complete_intents(vec![(id, completion)]).await?[0])
    }

    /// [`Self::complete_intent`] for several, all or none. Returns the counter after each.
    pub async fn complete_intents(
        &self,
        completions: Vec<(i64, IntentCompletion)>,
    ) -> Result<Vec<u64>, StoreError> {
        self.check_ready()?;
        for (_, completion) in &completions {
            check_no_batch_overlap(
                completion.path_upserts.iter().map(|r| &r.path),
                &completion.path_deletes,
                "paths",
            )?;
            check_no_batch_overlap(
                completion.agreed_upserts.iter().map(|r| &r.path),
                &completion.agreed_deletes,
                "agreed",
            )?;
        }
        self.exec(true, move |conn, stop, rb| {
            with_write_tx(conn, stop, rb, |tx| {
                let each = completions.into_iter();
                each.map(|(id, completion)| complete_intent(tx, stop, id, &completion))
                    .collect()
            })
        })
        .await
    }

    /// Atomically verifies and deletes a `Rename` or `ConflictCopy` intent `id`, renames
    /// `intent.path -> intent.to_path` across `paths` (and conflict `original`
    /// pointers), renames `agreed_from -> to_path` in `agreed` + stamps
    /// `agreed_counter` (`MAX`) when the stored intent carries `agreed_stamp`,
    /// records `accepted` when the stored intent carries `accepted`, and bumps
    /// `counter` if `intent.bump_counter` is true or if it deleted rows that were
    /// still at `to_path`.
    ///
    /// For a `ConflictCopy`, the row at `to_path` becomes a conflict copy of
    /// `intent.original`. Other copies of `intent.path` stay copies of it. With an
    /// `agreed_stamp`, nothing at or below `intent.path` is agreed any more.
    ///
    /// Every field (`from`, `to`, `agreed_from`, `agreed_stamp`, `accepted`,
    /// `bump_counter`) comes directly from the stored intent row; non-overlap
    /// with other pending intents is enforced at [`Store::insert_intent`].
    pub async fn complete_rename_intent(
        &self,
        id: i64,
        accepted_keep_last: usize,
    ) -> Result<u64, StoreError> {
        self.check_ready()?;
        self.exec(true, move |conn, stop, rb| {
            with_write_tx(conn, stop, rb, |tx| {
                let intent = read_intent_by_id(tx, id)?;
                if !intent.op.moves() {
                    return Err(StoreError::InvalidArgument(format!(
                        "intent {id} is {:?} and moves nothing",
                        intent.op
                    )));
                }
                let from = intent.path;
                let to = intent.to_path.ok_or_else(|| {
                    StoreError::Sqlite(format!("rename intent {id} missing to_path"))
                })?;
                if from == to || to.starts_with_dir(&from) || from.starts_with_dir(&to) {
                    return Err(StoreError::InvalidArgument(format!(
                        "invalid rename intent prefix {from} -> {to}"
                    )));
                }

                tx.execute("DELETE FROM intents WHERE id = ?1", [id])
                    .map_err(map_sqlite_err)?;

                // The disk has made the rename, so a row at `to` is of an entry that
                // was gone before, and that no scan has deleted yet.
                let also_changed = clear_rename_target(tx, "paths", &from, &to)?;
                if intent.op == IntentOp::ConflictCopy {
                    move_paths_aside(tx, &from, &to, intent.original.as_ref())?;
                } else {
                    rename_paths_in_tx(tx, &from, &to)?;
                }
                if let Some(ref stamp) = intent.agreed_stamp {
                    let c_i64 = u64_to_ordered_i64(stamp.counter, "agreed_counter")?;
                    apply_agreed_stamp(tx, stamp, c_i64)?;
                    if intent.op == IntentOp::ConflictCopy {
                        write_agreed(tx, stop, &[], std::slice::from_ref(&from))?;
                    } else {
                        move_agreed(tx, intent.agreed_from.as_ref().unwrap_or(&from), &to)?;
                    }
                }
                if let Some((outpost, op_id)) = intent.accepted {
                    let accepted_op = AcceptedOp {
                        outpost,
                        op_id,
                        path: to,
                        kind: intent.new_entry,
                    };
                    upsert_accepted(tx, &accepted_op, accepted_keep_last)?;
                }
                stop.check()?;
                if intent.bump_counter || also_changed > 0 {
                    bump_meta_counter(tx)
                } else {
                    read_counter(tx)
                }
            })
        })
        .await
    }

    pub async fn clear_intent(&self, id: i64) -> Result<(), StoreError> {
        self.exec(true, move |conn, stop, rb| {
            with_write_tx(conn, stop, rb, |tx| {
                tx.execute("DELETE FROM intents WHERE id = ?1", [id])
                    .map_err(map_sqlite_err)?;
                Ok(())
            })
        })
        .await
    }

    // ------------------------------------------------------------------
    // Agreed list
    // ------------------------------------------------------------------

    pub async fn list_agreed(&self) -> Result<Vec<AgreedRow>, StoreError> {
        self.exec(false, |conn, _stop, _rb| query_all_agreed(conn))
            .await
    }

    /// Atomically transitions `meta.agreed_term` to `new_term` and sets
    /// `meta.agreed_counter = initial_counter`, either keeping existing
    /// `agreed` rows ([`AgreedTermMode::KeepRows`]) or deleting all of them, and
    /// all noted offers, in the same transaction ([`AgreedTermMode::DiscardRows`]).
    ///
    /// Refuses (`StoreError::InvalidArgument`, without poisoning) if `new_term`
    /// is empty, or if `mode == AgreedTermMode::KeepRows` with
    /// `new_term == current.agreed_term` and `initial_counter < current.agreed_counter`.
    /// When `mode == AgreedTermMode::DiscardRows`, all `agreed` rows are deleted
    /// in the same transaction, so resetting `agreed_counter` (e.g. after a Home
    /// snapshot rollback on the same term) is always conservative and allowed.
    ///
    /// A home that has frozen meets the next one here, and is an outpost from then on.
    pub async fn switch_agreed_term(
        &self,
        new_term: String,
        initial_counter: u64,
        mode: AgreedTermMode,
    ) -> Result<FolderMeta, StoreError> {
        self.check_ready()?;
        if new_term.is_empty() {
            return Err(StoreError::InvalidArgument(
                "agreed_term must not be empty".into(),
            ));
        }
        let initial_i64 = u64_to_ordered_i64(initial_counter, "agreed_counter")?;
        self.exec(true, move |conn, stop, rb| {
            with_write_tx(conn, stop, rb, |tx| {
                check_no_pending_intents(tx, "switch agreed term")?;
                let (cur_term, cur_counter): (String, i64) = tx
                    .query_row(
                        "SELECT agreed_term, agreed_counter FROM meta WHERE id = 1",
                        [],
                        |r| Ok((r.get(0)?, r.get(1)?)),
                    )
                    .map_err(map_sqlite_err)?;
                if mode == AgreedTermMode::KeepRows
                    && new_term == cur_term
                    && initial_i64 < cur_counter
                {
                    return Err(StoreError::InvalidArgument(format!(
                        "agreed_counter {initial_counter} is lower than current {cur_counter} for term {cur_term:?}"
                    )));
                }
                if mode == AgreedTermMode::DiscardRows {
                    for table in ["agreed", "offers"] {
                        tx.execute(&format!("DELETE FROM {table}"), [])
                            .map_err(map_sqlite_err)?;
                    }
                }
                tx.execute(
                    "UPDATE meta SET agreed_term = ?1, agreed_counter = ?2,
                         role = CASE role WHEN 'frozen' THEN 'outpost' ELSE role END
                     WHERE id = 1",
                    params![new_term, initial_i64],
                )
                .map_err(map_sqlite_err)?;
                read_meta(tx)
            })
        })
        .await
    }

    /// Atomically updates `agreed` rows and advances `meta.agreed_counter` via
    /// `MAX(agreed_counter, batch.stamp.counter)`.
    ///
    /// Refuses (`StoreError::InvalidArgument`, without poisoning) if
    /// `batch.stamp.term != current.agreed_term` (changing term requires
    /// [`Store::switch_agreed_term`] first).
    pub async fn record_agreed_batch(&self, batch: AgreedBatch) -> Result<(), StoreError> {
        self.check_ready()?;
        check_no_batch_overlap(
            batch.upserts.iter().map(|r| &r.path),
            &batch.deletes,
            "agreed",
        )?;
        let agreed_counter_i64 = u64_to_ordered_i64(batch.stamp.counter, "agreed_counter")?;
        self.exec(true, move |conn, stop, rb| {
            with_write_tx(conn, stop, rb, |tx| {
                apply_agreed_stamp(tx, &batch.stamp, agreed_counter_i64)?;
                write_agreed(tx, stop, &batch.upserts, &batch.deletes)
            })
        })
        .await
    }

    // ------------------------------------------------------------------
    // Offers without an answer
    // ------------------------------------------------------------------

    /// Notes what is about to be offered to the home, so that an answer that
    /// comes after a restart still means something.
    pub async fn note_offers(&self, offers: Vec<NotedOffer>) -> Result<(), StoreError> {
        self.check_ready()?;
        for offer in &offers {
            u64_to_ordered_i64(offer.op_id, "op_id")?;
        }
        self.exec(true, move |conn, stop, rb| {
            with_write_tx(conn, stop, rb, |tx| {
                for offer in &offers {
                    stop.check()?;
                    insert_offer(tx, offer)?;
                }
                Ok(())
            })
        })
        .await
    }

    /// The offers without an answer, oldest first.
    pub async fn list_offers(&self) -> Result<Vec<NotedOffer>, StoreError> {
        self.exec(false, |conn, _stop, _rb| query_offers(conn))
            .await
    }

    /// Takes in the home's answers in one commit: what it accepted is agreed from
    /// now on, and every offer in `accepted` or `refused` is forgotten. An id that
    /// is not noted (any more) does nothing.
    ///
    /// The order in which the offers were noted counts, not the order of the ids: a
    /// folder is offered before what is in it.
    pub async fn settle_offers(
        &self,
        accepted: Vec<u64>,
        refused: Vec<u64>,
        stamp: AgreedStamp,
    ) -> Result<(), StoreError> {
        self.check_ready()?;
        let counter = u64_to_ordered_i64(stamp.counter, "agreed_counter")?;
        self.exec(true, move |conn, stop, rb| {
            with_write_tx(conn, stop, rb, |tx| {
                apply_agreed_stamp(tx, &stamp, counter)?;
                for op_id in refused {
                    stop.check()?;
                    take_offer(tx, op_id)?;
                }
                let mut noted = BTreeMap::new();
                for op_id in accepted {
                    stop.check()?;
                    noted.extend(take_offer(tx, op_id)?);
                }
                for offer in noted.into_values() {
                    stop.check()?;
                    match offer.change {
                        // Agreement on what is in a folder ends with that on the folder.
                        // An error would lose the other answers too, each time anew.
                        OfferedChange::Put(row) if !is_folder_agreed(tx, &row.path)? => {}
                        OfferedChange::Put(row) => write_agreed(tx, stop, &[row], &[])?,
                        OfferedChange::Delete(path) => write_agreed(tx, stop, &[], &[path])?,
                        OfferedChange::RenameCase { from, to } => {
                            move_agreed(tx, &from, &to)?;
                        }
                    }
                }
                Ok(())
            })
        })
        .await
    }

    // ------------------------------------------------------------------
    // Meta & accepted
    // ------------------------------------------------------------------

    pub async fn meta(&self) -> Result<FolderMeta, StoreError> {
        self.exec(false, |conn, _stop, _rb| {
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Deferred)
                .map_err(map_sqlite_err)?;
            let meta = read_meta(&tx)?;
            tx.commit().map_err(map_sqlite_err)?;
            Ok(meta)
        })
        .await
    }

    /// The id of the folder that this table describes. A new table has none.
    pub async fn folder_id(&self) -> Result<Option<String>, StoreError> {
        self.exec(false, |conn, _stop, _rb| {
            let id: String = conn
                .query_row("SELECT folder_id FROM meta WHERE id = 1", [], |r| r.get(0))
                .map_err(map_sqlite_err)?;
            Ok(Some(id).filter(|id| !id.is_empty()))
        })
        .await
    }

    /// Makes this the table of the folder `id`. A table never changes its folder.
    pub async fn set_folder_id(&self, id: &str) -> Result<(), StoreError> {
        let id = id.to_owned();
        self.exec(true, move |conn, stop, rb| {
            with_write_tx(conn, stop, rb, |tx| {
                let set = tx
                    .execute(
                        "UPDATE meta SET folder_id = ?1 WHERE id = 1 AND folder_id IN ('', ?1)",
                        [&id],
                    )
                    .map_err(map_sqlite_err)?;
                if set == 0 {
                    let why = format!("the table is not of the folder {id}");
                    return Err(StoreError::InvalidArgument(why));
                }
                Ok(())
            })
        })
        .await
    }

    /// The home's table was opened: a new term begins, and the one before ends at the
    /// present counter. The counter goes on.
    ///
    /// Intents may be open. Those of a home name no term, and what their recovery changes
    /// belongs to the new one.
    ///
    /// `after` is the term of the engine before this one, for a home that never had a term.
    pub async fn begin_term(&self, new: String, after: Option<String>) -> Result<(), StoreError> {
        self.check_ready()?;
        self.exec(true, move |conn, stop, rb| {
            with_write_tx(conn, stop, rb, |tx| {
                let FolderMeta { role, term, .. } = read_meta(tx)?;
                if role != Role::Home || new.is_empty() || new == term {
                    let why = format!("a term {new:?} after {term:?}, of the role {role:?}");
                    return Err(StoreError::InvalidArgument(why));
                }
                end_term(tx)?;
                tx.execute(
                    "INSERT INTO follows (term, end_counter)
                     SELECT ?1, 0 WHERE ?1 IS NOT NULL AND NOT EXISTS (SELECT 1 FROM follows)",
                    [after],
                )
                .map_err(map_sqlite_err)?;
                tx.execute("UPDATE meta SET term = ?1 WHERE id = 1", [new])
                    .map_err(map_sqlite_err)?;
                Ok(())
            })
        })
        .await
    }

    /// Whether what was agreed on at `(term, counter)` is from this home's past: from the
    /// present term and not past the counter, or from one before and not past its end. More
    /// than that comes from a table that was lost.
    pub async fn trusts(&self, term: &str, counter: u64) -> Result<bool, StoreError> {
        let term = term.to_owned();
        // No counter here is past it.
        let Ok(counter) = i64::try_from(counter) else {
            return Ok(false);
        };
        self.exec(false, move |conn, _stop, _rb| {
            conn.query_row(
                "SELECT EXISTS (SELECT 1 FROM meta WHERE term = ?1 AND counter >= ?2)
                     OR EXISTS (SELECT 1 FROM follows WHERE term = ?1 AND end_counter >= ?2)",
                params![term, counter],
                |r| r.get(0),
            )
            .map_err(map_sqlite_err)
        })
        .await
    }

    /// Notes what this outpost and the home had agreed on before this engine. Refused once
    /// there is an agreed list.
    pub async fn begin_agreed(&self, term: String, rows: Vec<AgreedRow>) -> Result<(), StoreError> {
        self.check_ready()?;
        self.exec(true, move |conn, stop, rb| {
            with_write_tx(conn, stop, rb, |tx| {
                let meta = read_meta(tx)?;
                if meta.role != Role::Outpost || !meta.agreed_term.is_empty() || term.is_empty() {
                    let why = format!("an agreed list {term:?} after {:?}", meta.agreed_term);
                    return Err(StoreError::InvalidArgument(why));
                }
                write_agreed(tx, stop, &rows, &[])?;
                tx.execute(
                    "UPDATE meta SET agreed_term = ?1, agreed_counter = 0 WHERE id = 1",
                    [term],
                )
                .map_err(map_sqlite_err)?;
                Ok(())
            })
        })
        .await
    }

    /// Ends the home's role, if its table is still at the counter `at`. None if it has changed
    /// since. `agreed` is what this home and the next one both have then.
    ///
    /// `proof` is for whoever takes over, and comes back in [`Frozen::proof`]. What this home
    /// accepted stays, for [`Store::resume_home`].
    pub async fn freeze(
        &self,
        at: u64,
        agreed: Vec<AgreedRow>,
        proof: Vec<u8>,
    ) -> Result<Option<Frozen>, StoreError> {
        self.check_ready()?;
        self.exec(true, move |conn, stop, rb| {
            with_write_tx(conn, stop, rb, |tx| {
                check_no_pending_intents(tx, "freeze")?;
                let meta = read_meta(tx)?;
                if meta.role != Role::Home || meta.term.is_empty() {
                    return Err(wrong_role("freeze", &meta));
                }
                if meta.counter != at {
                    return Ok(None);
                }
                for table in ["agreed", "offers"] {
                    tx.execute(&format!("DELETE FROM {table}"), [])
                        .map_err(map_sqlite_err)?;
                }
                write_agreed(tx, stop, &agreed, &[])?;
                end_term(tx)?;
                tx.execute(
                    "UPDATE meta SET role = 'frozen', term = '', agreed_term = term,
                         agreed_counter = counter, frozen_proof = ?1 WHERE id = 1",
                    [&proof],
                )
                .map_err(map_sqlite_err)?;
                read_frozen(tx)
            })
        })
        .await
    }

    /// What [`Store::freeze`] answered, for someone who lost it. None if the table is not
    /// frozen, or no longer.
    pub async fn frozen(&self) -> Result<Option<Frozen>, StoreError> {
        self.exec(false, |conn, _stop, _rb| read_frozen(conn)).await
    }

    /// This outpost becomes the home that follows `frozen`. Its own agreed list stays as it
    /// is, for [`Store::give_back`]. The caller has made sure that the list is the one that
    /// the last home froze. A home that has followed `frozen` already stays as it is.
    pub async fn take_over(&self, frozen: Frozen) -> Result<(), StoreError> {
        self.check_ready()?;
        self.exec(true, move |conn, stop, rb| {
            with_write_tx(conn, stop, rb, |tx| {
                let meta = read_meta(tx)?;
                if meta.role == Role::Home && has_followed(tx, &frozen)? {
                    return Ok(());
                }
                if meta.role != Role::Outpost {
                    return Err(wrong_role("take over", &meta));
                }
                // The intent of an outpost would write the agreed list of a home.
                check_no_pending_intents(tx, "take over")?;
                for table in ["follows", "accepted"] {
                    tx.execute(&format!("DELETE FROM {table}"), [])
                        .map_err(map_sqlite_err)?;
                }
                for (term, end) in &frozen.follows {
                    stop.check()?;
                    let end = u64_to_ordered_i64(*end, "follows.end_counter")?;
                    tx.execute(
                        "INSERT INTO follows (term, end_counter) VALUES (?1, ?2)",
                        params![term, end],
                    )
                    .map_err(map_sqlite_err)?;
                }
                for op in &frozen.accepted {
                    stop.check()?;
                    insert_accepted(tx, op)?;
                }
                set_role(tx, Role::Home)
            })
        })
        .await
    }

    /// The last home goes on, because the next one has not. Refused once it has met the next
    /// one: then this is an outpost, and the way back is another move.
    pub async fn resume_home(&self) -> Result<(), StoreError> {
        self.change_role("resume", Role::Frozen, Role::Home).await
    }

    /// The home is an outpost again, with the agreed list that it had before. An open intent
    /// stays: a home's names no agreed state, so its recovery writes none.
    pub async fn give_back(&self) -> Result<(), StoreError> {
        self.change_role("give the home back", Role::Home, Role::Outpost)
            .await
    }

    async fn change_role(
        &self,
        what: &'static str,
        from: Role,
        to: Role,
    ) -> Result<(), StoreError> {
        self.check_ready()?;
        self.exec(true, move |conn, stop, rb| {
            with_write_tx(conn, stop, rb, |tx| {
                let meta = read_meta(tx)?;
                if meta.role == to {
                    return Ok(());
                }
                if meta.role != from {
                    return Err(wrong_role(what, &meta));
                }
                set_role(tx, to)
            })
        })
        .await
    }

    pub async fn list_accepted(
        &self,
        outpost: &str,
        op_ids: &[u64],
    ) -> Result<Vec<AcceptedOp>, StoreError> {
        self.check_ready()?;
        if op_ids.is_empty() {
            return Ok(Vec::new());
        }
        let outpost = outpost.to_owned();
        let mut ids: Vec<i64> = Vec::with_capacity(op_ids.len());
        for &id in op_ids {
            ids.push(u64_to_ordered_i64(id, "op_id")?);
        }
        ids.sort_unstable();
        ids.dedup();
        self.exec(false, move |conn, stop, _rb| {
            let mut out = Vec::new();
            // Chunk by 500 to stay well below SQLite's variable limit (999/32766).
            // Because `ids` is already sorted and deduped and each chunk query
            // uses `ORDER BY op_id ASC`, `out` is already globally ordered.
            for chunk in ids.chunks(500) {
                stop.check()?;
                let mut sql = String::from(
                    "SELECT outpost, op_id, path, kind, hash, target, exec
                     FROM accepted WHERE outpost = ? AND op_id IN (",
                );
                for idx in 0..chunk.len() {
                    if idx > 0 {
                        sql.push(',');
                    }
                    sql.push('?');
                }
                sql.push_str(") ORDER BY op_id ASC");

                let mut stmt = conn.prepare(&sql).map_err(map_sqlite_err)?;
                let mut bind: Vec<rusqlite::types::Value> = Vec::with_capacity(chunk.len() + 1);
                bind.push(rusqlite::types::Value::Text(outpost.clone()));
                for &id in chunk {
                    bind.push(rusqlite::types::Value::Integer(id));
                }
                let rows = stmt
                    .query_map(rusqlite::params_from_iter(bind), row_to_accepted)
                    .map_err(map_sqlite_err)?;
                out.extend(collect_rows(rows)?);
            }
            Ok(out)
        })
        .await
    }
}

impl Drop for Store {
    fn drop(&mut self) {
        if let StoreInner::Native {
            tx,
            interrupt,
            interrupted,
            shutdown,
            thread,
        } = &mut self.inner
        {
            shutdown.store(true, Ordering::Release);
            if !interrupted.swap(true, Ordering::AcqRel) {
                interrupt.interrupt();
            }
            tx.take();
            if let Some(handle) = thread.take() {
                let _ = handle.join();
            }
        }
    }
}

// ----------------------------------------------------------------------
// Connection lifecycle & durability helpers
// ----------------------------------------------------------------------

fn disable_ckpt_on_close(conn: &Connection) {
    let _ = conn.set_db_config(DbConfig::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE, true);
}

fn open_connection(
    real_path: &Path,
    vfs_info: Option<(&VfsSlot, &dyn VfsDisk)>,
    initial_role: Role,
    rolling_back: Arc<AtomicBool>,
) -> Result<ConnState, StoreError> {
    let exists = path_exists_nofollow(real_path, vfs_info.map(|(_, v)| v))?;
    if !exists {
        publish_fresh_db(real_path, vfs_info, initial_role)?;
    }
    open_existing_connection(real_path, vfs_info, rolling_back)
}

fn path_exists_nofollow(real_path: &Path, vfs: Option<&dyn VfsDisk>) -> Result<bool, StoreError> {
    match vfs {
        Some(v) => v
            .access(real_path, VfsAccess::Exists)
            .map_err(StoreError::Io),
        None => {
            use rustix::fs::{AtFlags, CWD, statat};
            use rustix::io::Errno;
            match statat(CWD, real_path, AtFlags::SYMLINK_NOFOLLOW) {
                Ok(_) => Ok(true),
                Err(Errno::NOENT) => Ok(false),
                Err(e) => Err(StoreError::Io(io::Error::from(e))),
            }
        }
    }
}

/// Builds a fresh schema-v1 database under a unique temporary filename in
/// `real_path`'s parent directory, checkpoints & closes it cleanly, and
/// publishes it to `real_path` with `rename_noreplace` + `sync_dir`.
///
/// Never unlinks or modifies `real_path`. If another opener wins the race
/// (`AlreadyExists`), removes only our own temp file and returns `Ok(())` so
/// the caller opens the published database.
fn publish_fresh_db(
    real_path: &Path,
    vfs_info: Option<(&VfsSlot, &dyn VfsDisk)>,
    initial_role: Role,
) -> Result<(), StoreError> {
    let parent = db_parent(real_path);
    let fname = real_path.file_name().ok_or_else(|| {
        StoreError::InvalidArgument(format!("DB path has no filename: {}", real_path.display()))
    })?;

    // Allocate a unique temporary file exclusively (`O_CREAT | O_EXCL`), trying
    // the next sequence number on collision (e.g. reused PID after `kill -9`).
    let (tmp_name, tmp_path) = create_exclusive_init_file(parent, fname, vfs_info)?;

    let flags = OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NOFOLLOW;
    let mut tmp_conn = match match vfs_info {
        Some((slot, _)) => {
            let vpath = slot.virtual_path_for(&tmp_path)?;
            Connection::open_with_flags_and_vfs(&vpath, flags, VFS_NAME)
        }
        None => Connection::open_with_flags(&tmp_path, flags),
    } {
        Ok(c) => c,
        Err(e) => {
            cleanup_temp_db(&tmp_path, vfs_info.map(|(_, v)| v));
            if path_exists_nofollow(real_path, vfs_info.map(|(_, v)| v)).unwrap_or(false) {
                return Ok(());
            }
            return Err(map_sqlite_err(e));
        }
    };

    let build_res = (|| -> Result<(), StoreError> {
        apply_base_pragmas(&tmp_conn, vfs_info.is_none())?;
        enable_wal_verified(&tmp_conn)?;
        tmp_conn
            .pragma_update(None, "foreign_keys", "ON")
            .map_err(map_sqlite_err)?;
        init_schema_v1(&mut tmp_conn, initial_role).map_err(map_sqlite_err)?;
        let tmp_wal = wal_path_for(&tmp_path);
        run_wal_checkpoint_truncate(&tmp_conn, &tmp_wal, vfs_info.map(|(_, v)| v))?;
        Ok(())
    })();

    if let Err(err) = build_res {
        disable_ckpt_on_close(&tmp_conn);
        drop(tmp_conn);
        cleanup_temp_db(&tmp_path, vfs_info.map(|(_, v)| v));
        if path_exists_nofollow(real_path, vfs_info.map(|(_, v)| v)).unwrap_or(false) {
            return Ok(());
        }
        return Err(err);
    }

    // Close cleanly (after `wal_checkpoint(TRUNCATE)`) so `-wal`/`-shm` are
    // gone and `tmp_path` is completely self-contained before rename.
    drop(tmp_conn);

    let rename_res = match vfs_info {
        Some((_, vfs)) => vfs.rename_noreplace(&tmp_path, real_path),
        None => native_rename_noreplace(parent, &tmp_name, fname),
    };
    match rename_res {
        Ok(()) => {
            match vfs_info {
                Some((_, vfs)) => vfs.sync_dir(parent).map_err(StoreError::Io)?,
                None => native_sync_dir(parent).map_err(StoreError::Io)?,
            }
            Ok(())
        }
        Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
            cleanup_temp_db(&tmp_path, vfs_info.map(|(_, v)| v));
            Ok(())
        }
        Err(e)
            if e.kind() == io::ErrorKind::NotFound
                && path_exists_nofollow(real_path, vfs_info.map(|(_, v)| v)).unwrap_or(false) =>
        {
            // Another opener already published `real_path` and swept leftovers.
            cleanup_temp_db(&tmp_path, vfs_info.map(|(_, v)| v));
            Ok(())
        }
        Err(e) => {
            cleanup_temp_db(&tmp_path, vfs_info.map(|(_, v)| v));
            Err(StoreError::Io(e))
        }
    }
}

fn create_exclusive_init_file(
    parent: &Path,
    fname: &std::ffi::OsStr,
    vfs_info: Option<(&VfsSlot, &dyn VfsDisk)>,
) -> Result<(OsString, PathBuf), StoreError> {
    // 1024 attempts easily outlives any leftover `.init-*` files from prior crashes.
    for _ in 0..1024 {
        let mut tmp_name = OsString::from(".");
        tmp_name.push(fname);
        match vfs_info {
            Some((_, vfs)) => tmp_name.push(format!(".init-{}", vfs.next_init_id())),
            None => {
                let pid = std::process::id();
                let seq = INIT_SEQ.fetch_add(1, Ordering::Relaxed);
                tmp_name.push(format!(".init-{pid}-{seq}"));
            }
        }
        let tmp_path = parent.join(&tmp_name);
        let res = match vfs_info {
            Some((_, vfs)) => vfs.open_file(&tmp_path, true, true, false).map(|_| ()),
            None => native_create_exclusive(parent, &tmp_name),
        };
        match res {
            Ok(()) => return Ok((tmp_name, tmp_path)),
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => continue,
            Err(e) => return Err(StoreError::Io(e)),
        }
    }
    Err(StoreError::Io(io::Error::new(
        io::ErrorKind::AlreadyExists,
        "failed to allocate unique database init temp file",
    )))
}

fn open_native_dir(dir: &Path) -> io::Result<rustix::fd::OwnedFd> {
    use rustix::fs::{Mode, OFlags, open};

    // On macOS, XNU rejects `O_NOFOLLOW | O_NOFOLLOW_ANY` with EINVAL;
    // `O_NOFOLLOW_ANY` alone refuses symlinks at every component.
    #[cfg(target_os = "macos")]
    let flags = if dir == Path::new("/") {
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC
    } else {
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW_ANY | OFlags::CLOEXEC
    };
    #[cfg(not(target_os = "macos"))]
    let flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC;

    open(dir, flags, Mode::empty()).map_err(io::Error::from)
}

fn native_create_exclusive(parent: &Path, name: &std::ffi::OsStr) -> io::Result<()> {
    use rustix::fs::{Mode, OFlags, openat};

    let parent_fd = open_native_dir(parent)?;
    let _fd = openat(
        &parent_fd,
        name,
        OFlags::RDWR | OFlags::CREATE | OFlags::EXCL | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::from_raw_mode(0o600),
    )
    .map_err(io::Error::from)?;
    Ok(())
}

/// Connects to a database that exists, and holds its lock from then on.
fn connect(
    real_path: &Path,
    vfs_info: Option<(&VfsSlot, &dyn VfsDisk)>,
) -> Result<Connection, StoreError> {
    // Open WITHOUT `SQLITE_OPEN_CREATE` and WITHOUT `SQLITE_OPEN_URI`.
    let flags = OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NOFOLLOW;
    let conn = match vfs_info {
        Some((slot, _)) => {
            Connection::open_with_flags_and_vfs(slot.virtual_path(), flags, VFS_NAME)
        }
        None => Connection::open_with_flags(real_path, flags),
    }
    .map_err(map_sqlite_err)?;

    let checked = (|| -> Result<(), StoreError> {
        apply_base_pragmas(&conn, vfs_info.is_none())?;

        // Check `user_version` BEFORE switching to WAL or mutating the DB, so
        // an unsupported newer or foreign (`user_version == 0`) database is
        // never modified or deleted.
        let version: u32 = conn
            .pragma_query_value(None, "user_version", |r| r.get(0))
            .map_err(map_sqlite_err)?;
        if version > CURRENT_SCHEMA_VERSION {
            return Err(StoreError::UnsupportedSchema(version));
        }
        if version == 0 {
            return Err(StoreError::Sqlite(
                "existing database has user_version 0 (uninitialized or foreign)".into(),
            ));
        }
        Ok(())
    })();
    if let Err(err) = checked {
        disable_ckpt_on_close(&conn);
        return Err(err);
    }
    Ok(conn)
}

fn open_existing_connection(
    real_path: &Path,
    vfs_info: Option<(&VfsSlot, &dyn VfsDisk)>,
    rolling_back: Arc<AtomicBool>,
) -> Result<ConnState, StoreError> {
    let mut conn = connect(real_path, vfs_info)?;
    let wal_path = wal_path_for(real_path);
    // Under the lock, so nobody else writes the `-wal` meanwhile.
    let written_again = write_wal_again(&wal_path, vfs_info.map(|(_, v)| v));
    if !matches!(written_again, Ok(false)) {
        disable_ckpt_on_close(&conn);
        drop(conn);
        written_again.map_err(StoreError::Io)?;
        // This connection read the `-wal` before it was durable, and may have seen
        // commits in it that are gone by now. The next one reads what is durable.
        conn = connect(real_path, vfs_info)?;
    }

    let wal_pages = Arc::new(AtomicU32::new(0));
    let init_res = (|| -> Result<(), StoreError> {
        enable_wal_verified(&conn)?;
        conn.pragma_update(None, "foreign_keys", "ON")
            .map_err(map_sqlite_err)?;
        verify_existing_schema(&conn, map_sqlite_err)?;

        // Checkpoint & truncate `-wal` on open, then fsync `-wal` so the
        // truncation itself is durable before handing out `Store`. Without
        // syncing `-wal`, a power loss before the next commit can revert the
        // truncation while the main DB retains the checkpointed frames, leaving
        // the database malformed.
        run_wal_checkpoint_truncate(&conn, &wal_path, vfs_info.map(|(_, v)| v))?;

        let wal_pages_hook = wal_pages.clone();
        conn.wal_hook(Some(
            move |_wal: &mut rusqlite::hooks::Wal, pages: c_int| {
                wal_pages_hook.store(pages.max(0) as u32, Ordering::Relaxed);
                Ok(())
            },
        ))
        .map_err(map_sqlite_err)?;

        let parent = db_parent(real_path);
        // Now that `real_path` is open under its exclusive lock, sweep any
        // leftover `.init-*` temp files from prior crashes (best-effort).
        if let Some(fname) = real_path.file_name() {
            sweep_leftover_init_files(parent, fname, vfs_info.map(|(_, v)| v));
        }
        match vfs_info {
            Some((_, vfs)) => vfs.sync_dir(parent).map_err(StoreError::Io)?,
            None => native_sync_dir(parent).map_err(StoreError::Io)?,
        }
        Ok(())
    })();

    if let Err(err) = init_res {
        disable_ckpt_on_close(&conn);
        drop(conn);
        return Err(err);
    }

    Ok(ConnState {
        conn: Some(conn),
        wal_path,
        wal_pages,
        rolling_back,
    })
}

fn apply_base_pragmas(conn: &Connection, is_native: bool) -> Result<(), StoreError> {
    // rusqlite installs a 5 s default busy_timeout; clear it so unexpected
    // lock contention surfaces immediately as `StoreError::Locked`.
    conn.busy_timeout(Duration::ZERO).map_err(map_sqlite_err)?;

    // Identical pragma sequence on BOTH Native and Vfs. Disable SQLite's
    // silent auto-checkpoint (`wal_autocheckpoint = 0`) so checkpoint errors
    // are never swallowed inside `COMMIT`; `Store` runs checked checkpoints
    // explicitly at `WAL_CHECKPOINT_PAGES`.
    conn.execute_batch(
        "PRAGMA locking_mode = EXCLUSIVE;
         PRAGMA temp_store = MEMORY;
         PRAGMA synchronous = FULL;
         PRAGMA wal_autocheckpoint = 0;",
    )
    .map_err(map_sqlite_err)?;

    #[cfg(target_os = "macos")]
    if is_native {
        conn.execute_batch(
            "PRAGMA fullfsync = ON;
             PRAGMA checkpoint_fullfsync = ON;",
        )
        .map_err(map_sqlite_err)?;
    }
    #[cfg(not(target_os = "macos"))]
    let _ = is_native;

    Ok(())
}

fn enable_wal_verified(conn: &Connection) -> Result<(), StoreError> {
    // Do NOT use `pragma_update_and_check` / `query_row` here: `OP_JournalMode`
    // yields `"wal"` at `OP_ResultRow` *before* autocommit finishes at `OP_Halt`,
    // so `query_row` drops the statement without checking `SQLITE_DONE` and
    // swallows an I/O error during the rollback-journal commit that writes the
    // WAL header. Step to `SQLITE_DONE` and finalize explicitly, then re-read.
    let mut stmt = conn
        .prepare("PRAGMA journal_mode = WAL;")
        .map_err(map_sqlite_err)?;
    let mut rows = stmt.query([]).map_err(map_sqlite_err)?;
    let mut journal_mode = String::new();
    while let Some(row) = rows.next().map_err(map_sqlite_err)? {
        journal_mode = row.get(0).map_err(map_sqlite_err)?;
    }
    drop(rows);
    stmt.finalize().map_err(map_sqlite_err)?;
    if !journal_mode.eq_ignore_ascii_case("wal") {
        return Err(StoreError::Sqlite(format!(
            "failed to enable WAL mode, got {journal_mode:?}"
        )));
    }
    let verified_mode: String = conn
        .pragma_query_value(None, "journal_mode", |r| r.get(0))
        .map_err(map_sqlite_err)?;
    if !verified_mode.eq_ignore_ascii_case("wal") {
        return Err(StoreError::Sqlite(format!(
            "journal_mode did not persist as WAL, got {verified_mode:?}"
        )));
    }
    Ok(())
}

fn db_parent(path: &Path) -> &Path {
    path.parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."))
}

fn cleanup_temp_db(tmp_path: &Path, vfs: Option<&dyn VfsDisk>) {
    let mut wal = tmp_path.as_os_str().to_os_string();
    wal.push("-wal");
    let mut journal = tmp_path.as_os_str().to_os_string();
    journal.push("-journal");
    let mut shm = tmp_path.as_os_str().to_os_string();
    shm.push("-shm");
    let targets = [
        tmp_path.to_path_buf(),
        PathBuf::from(wal),
        PathBuf::from(journal),
        PathBuf::from(shm),
    ];
    for p in &targets {
        match vfs {
            Some(v) => {
                let _ = v.delete_file(p);
            }
            None => {
                #[expect(
                    clippy::disallowed_methods,
                    reason = "Native SQLite cleanup removes only our own unique `.init-*` temp file"
                )]
                let _ = std::fs::remove_file(p);
            }
        }
    }
}

fn native_rename_noreplace(
    parent: &Path,
    from_name: &std::ffi::OsStr,
    to_name: &std::ffi::OsStr,
) -> io::Result<()> {
    use rustix::fs::{RenameFlags, renameat_with};

    let parent_fd = open_native_dir(parent)?;

    // `rustix` maps `RenameFlags::NOREPLACE` to `RENAME_NOREPLACE` on Linux
    // and `RENAME_EXCL` on macOS.
    match renameat_with(
        &parent_fd,
        from_name,
        &parent_fd,
        to_name,
        RenameFlags::NOREPLACE,
    ) {
        Ok(()) => Ok(()),
        Err(rustix::io::Errno::NOSYS | rustix::io::Errno::NOTSUP | rustix::io::Errno::INVAL) => {
            Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "filesystem does not support atomic rename without replace (RENAME_NOREPLACE / RENAME_EXCL)",
            ))
        }
        Err(e) => Err(io::Error::from(e)),
    }
}

fn sweep_leftover_init_files(parent: &Path, fname: &std::ffi::OsStr, vfs: Option<&dyn VfsDisk>) {
    let mut prefix = Vec::with_capacity(fname.as_bytes().len() + 7);
    prefix.push(b'.');
    prefix.extend_from_slice(fname.as_bytes());
    prefix.extend_from_slice(b".init-");

    match vfs {
        Some(v) => {
            if let Ok(names) = v.list_dir_names(parent) {
                for name in names {
                    if name.as_bytes().starts_with(&prefix) {
                        let _ = v.delete_file(&parent.join(name));
                    }
                }
            }
        }
        None =>
        {
            #[expect(
                clippy::disallowed_methods,
                reason = "Native SQLite sweeps leftover `.init-*` temp files under exclusive DB lock"
            )]
            if let Ok(rd) = std::fs::read_dir(parent) {
                for entry in rd.flatten() {
                    let name = entry.file_name();
                    if name.as_bytes().starts_with(&prefix) {
                        #[expect(
                            clippy::disallowed_methods,
                            reason = "Native SQLite removes leftover `.init-*` temp files under exclusive DB lock"
                        )]
                        let _ = std::fs::remove_file(entry.path());
                    }
                }
            }
        }
    }
}

fn wal_path_for(db_path: &Path) -> PathBuf {
    let mut wal = db_path.as_os_str().to_os_string();
    wal.push("-wal");
    PathBuf::from(wal)
}

/// The `-wal`, opened beside SQLite. Never the main file: on POSIX, closing any
/// handle to that one gives up SQLite's lock on it.
enum WalFile {
    Vfs(Box<dyn VfsFile>),
    Native(rustix::fd::OwnedFd),
}

impl WalFile {
    fn open(path: &Path, vfs: Option<&dyn VfsDisk>) -> io::Result<Option<Self>> {
        let opened = match vfs {
            Some(v) => (v.open_file(path, false, false, false)).map(|(file, _)| Self::Vfs(file)),
            None => native_open_file(path).map(Self::Native),
        };
        match opened {
            Ok(file) => Ok(Some(file)),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// How many bytes it read. None at the end of the file.
    fn read_at(&mut self, offset: u64, buf: &mut [u8]) -> io::Result<usize> {
        match self {
            Self::Vfs(file) => file.read_at(offset, buf),
            Self::Native(fd) => Ok(rustix::io::pread(fd, buf, offset)?),
        }
    }

    fn write_at(&mut self, mut offset: u64, mut bytes: &[u8]) -> io::Result<()> {
        match self {
            Self::Vfs(file) => file.write_at(offset, bytes),
            Self::Native(fd) => {
                while !bytes.is_empty() {
                    let written = rustix::io::pwrite(&*fd, bytes, offset)?;
                    offset += written as u64;
                    bytes = &bytes[written..];
                }
                Ok(())
            }
        }
    }

    fn sync(&mut self) -> io::Result<()> {
        match self {
            Self::Vfs(file) => file.sync(),
            Self::Native(fd) => native_fsync_fd(fd),
        }
    }
}

fn sync_wal_file(wal_path: &Path, vfs: Option<&dyn VfsDisk>) -> Result<(), StoreError> {
    match WalFile::open(wal_path, vfs).map_err(StoreError::Io)? {
        Some(mut wal) => wal.sync().map_err(StoreError::Io),
        None => Ok(()),
    }
}

/// Writes what is in the `-wal` once more, in place, and syncs it. Whether there was
/// anything in it. After a clean close there is not.
///
/// When an fsync fails, Linux takes the pages for written all the same. A program still
/// reads the new bytes, and the next fsync says that all is well, but they are not on the
/// disk. SQLite would take the commit that failed for a good one and copy it into the
/// main file. A power loss halfway would leave the main file in pieces, and nothing in
/// the `-wal` to mend it. Bytes that are written again are on the disk after the sync.
fn write_wal_again(wal_path: &Path, vfs: Option<&dyn VfsDisk>) -> io::Result<bool> {
    let Some(mut wal) = WalFile::open(wal_path, vfs)? else {
        return Ok(false);
    };
    let mut buf = vec![0; 1 << 20];
    let mut offset = 0;
    loop {
        let read = wal.read_at(offset, &mut buf)?;
        if read == 0 {
            break;
        }
        wal.write_at(offset, &buf[..read])?;
        offset += read as u64;
    }
    if offset > 0 {
        wal.sync()?;
    }
    Ok(offset > 0)
}

fn run_wal_checkpoint_truncate(
    conn: &Connection,
    wal_path: &Path,
    vfs: Option<&dyn VfsDisk>,
) -> Result<(), StoreError> {
    let mut stmt = conn
        .prepare("PRAGMA wal_checkpoint(TRUNCATE);")
        .map_err(map_sqlite_err)?;
    let mut rows = stmt.query([]).map_err(map_sqlite_err)?;
    let mut result = None;
    while let Some(r) = rows.next().map_err(map_sqlite_err)? {
        let busy: i64 = r.get(0).map_err(map_sqlite_err)?;
        let log: i64 = r.get(1).map_err(map_sqlite_err)?;
        let checkpointed: i64 = r.get(2).map_err(map_sqlite_err)?;
        result = Some((busy, log, checkpointed));
    }
    drop(rows);
    stmt.finalize().map_err(map_sqlite_err)?;
    let Some((busy, log, checkpointed)) = result else {
        return Err(StoreError::Sqlite(
            "wal_checkpoint(TRUNCATE) returned no row".into(),
        ));
    };
    if busy != 0 {
        return Err(StoreError::Sqlite(format!(
            "wal_checkpoint(TRUNCATE) incomplete: busy={busy} log={log} checkpointed={checkpointed}"
        )));
    }
    // SQLite's `wal_checkpoint(TRUNCATE)` syncs the main DB and truncates
    // `-wal` to 0 bytes, but does NOT fsync `-wal` after truncation. Sync
    // `-wal` explicitly so a power loss before the next commit cannot revert
    // the truncation over the checkpointed main DB.
    sync_wal_file(wal_path, vfs)?;
    Ok(())
}

fn native_fsync_fd(fd: &rustix::fd::OwnedFd) -> io::Result<()> {
    #[cfg(target_os = "macos")]
    {
        match rustix::fs::fcntl_fullfsync(fd) {
            Ok(()) => Ok(()),
            Err(rustix::io::Errno::NOTSUP | rustix::io::Errno::INVAL) => {
                rustix::fs::fsync(fd).map_err(io::Error::from)
            }
            Err(e) => Err(io::Error::from(e)),
        }
    }
    #[cfg(not(target_os = "macos"))]
    {
        rustix::fs::fsync(fd).map_err(io::Error::from)
    }
}

fn native_sync_dir(dir: &Path) -> io::Result<()> {
    let fd = open_native_dir(dir)?;
    native_fsync_fd(&fd)
}

fn native_open_file(path: &Path) -> io::Result<rustix::fd::OwnedFd> {
    use rustix::fs::{Mode, OFlags, openat};

    let fname = path
        .file_name()
        .ok_or_else(|| io::Error::from(io::ErrorKind::NotFound))?;
    let parent_fd = open_native_dir(db_parent(path))?;
    let flags = OFlags::RDWR | OFlags::NOFOLLOW | OFlags::CLOEXEC;
    Ok(openat(&parent_fd, fname, flags, Mode::empty())?)
}

fn with_write_tx<T>(
    conn: &mut Connection,
    stop: &StopCheck<'_>,
    rolling_back: &AtomicBool,
    f: impl FnOnce(&Transaction<'_>) -> Result<T, StoreError>,
) -> Result<T, StoreError> {
    let tx = conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(map_sqlite_err)?;
    match f(&tx) {
        Ok(val) => {
            if let Err(err) = stop.check() {
                rolling_back.store(true, Ordering::Release);
                let rb = tx.rollback();
                finish_rollback(rb, conn, rolling_back)?;
                return Err(err);
            }
            match tx.commit() {
                Ok(()) => Ok(val),
                Err(e) => {
                    if !conn.is_autocommit() {
                        rolling_back.store(true, Ordering::Release);
                        let rb = conn.execute_batch("ROLLBACK");
                        rolling_back.store(false, Ordering::Release);
                        if rb.is_err() || !conn.is_autocommit() {
                            return Err(StoreError::Io(io::Error::other(format!(
                                "commit failed ({e}) and rollback failed"
                            ))));
                        }
                    }
                    Err(map_sqlite_err(e))
                }
            }
        }
        Err(err) => {
            rolling_back.store(true, Ordering::Release);
            let rb = tx.rollback();
            finish_rollback(rb, conn, rolling_back)?;
            Err(err)
        }
    }
}

fn finish_rollback(
    rb: rusqlite::Result<()>,
    conn: &mut Connection,
    rolling_back: &AtomicBool,
) -> Result<(), StoreError> {
    // SQLite may have already rolled back automatically on `SQLITE_INTERRUPT`
    // or `SQLITE_FULL` (leaving `conn.is_autocommit() == true`), in which case
    // `tx.rollback()` returns "cannot rollback - no transaction is active".
    // If a transaction is STILL active (e.g. a one-shot `sqlite3_interrupt()`
    // landed right as `tx.rollback()` started), retry `ROLLBACK` once with
    // `rolling_back = true` (progress_handler suppressed) before poisoning.
    let final_rb = match rb {
        Ok(()) => Ok(()),
        Err(_) if conn.is_autocommit() => Ok(()),
        Err(_) => conn.execute_batch("ROLLBACK"),
    };
    rolling_back.store(false, Ordering::Release);
    if let Err(e) = final_rb {
        return Err(StoreError::Io(io::Error::other(format!(
            "transaction rollback failed: {e}"
        ))));
    }
    if !conn.is_autocommit() {
        return Err(StoreError::Io(io::Error::other(
            "connection remained in open transaction after rollback",
        )));
    }
    Ok(())
}

fn run_on_conn<T>(
    state: &mut ConnState,
    poisoned: &AtomicBool,
    mutating: bool,
    vfs_opt: Option<&dyn VfsDisk>,
    f: impl FnOnce(&mut Connection, &AtomicBool) -> Result<T, StoreError>,
) -> Result<T, StoreError> {
    if poisoned.load(Ordering::Acquire) {
        return Err(StoreError::Poisoned);
    }
    let Some(conn) = state.conn.as_mut() else {
        return Err(StoreError::Closed);
    };
    let mut res = f(conn, &state.rolling_back);

    // Checked periodic WAL checkpoint (replaces SQLite's silent autocheckpoint).
    // If cancellation arrives during this post-commit checkpoint, keep the
    // already-committed `Ok(val)` — the transaction is durable in `-wal`.
    if res.is_ok() && mutating && state.wal_pages.load(Ordering::Relaxed) >= WAL_CHECKPOINT_PAGES {
        let ckpt_res = if vfs_opt.is_some_and(|v| v.checkpoint_should_cancel()) {
            Err(StoreError::Cancelled)
        } else {
            run_wal_checkpoint_truncate(conn, &state.wal_path, vfs_opt)
        };
        match ckpt_res {
            Ok(()) => state.wal_pages.store(0, Ordering::Relaxed),
            Err(StoreError::Cancelled) => {
                // Keep `res = Ok(val)`; leave `wal_pages` nonzero so the next
                // commit or `close()` retries the checkpoint.
            }
            Err(err) => res = Err(err),
        }
    }

    // Never allow a connection to escape `run_on_conn` with an open transaction
    // (e.g. from an interrupted or failed rollback): poison and drop immediately.
    let leaked_tx = state.conn.as_ref().is_some_and(|c| !c.is_autocommit());
    if leaked_tx {
        poisoned.store(true, Ordering::Release);
        if let Some(c) = state.conn.take() {
            disable_ckpt_on_close(&c);
            drop(c);
        }
        return Err(StoreError::Io(io::Error::other(
            "connection left an open transaction after operation",
        )));
    }

    if let Err(ref err) = res
        && should_poison(err, mutating)
    {
        poisoned.store(true, Ordering::Release);
        if let Some(c) = state.conn.take() {
            disable_ckpt_on_close(&c);
            drop(c);
        }
    }
    res
}

fn close_conn(
    state: &mut ConnState,
    poisoned: &AtomicBool,
    vfs_opt: Option<&dyn VfsDisk>,
) -> Result<(), StoreError> {
    let Some(conn) = state.conn.take() else {
        return Ok(());
    };
    if poisoned.load(Ordering::Acquire) {
        disable_ckpt_on_close(&conn);
        drop(conn);
        return Ok(());
    }
    match run_wal_checkpoint_truncate(&conn, &state.wal_path, vfs_opt) {
        Ok(()) => {
            drop(conn);
            Ok(())
        }
        Err(err) => {
            disable_ckpt_on_close(&conn);
            drop(conn);
            Err(err)
        }
    }
}

fn should_poison(err: &StoreError, mutating: bool) -> bool {
    match err {
        StoreError::Cancelled | StoreError::InvalidArgument(_) | StoreError::Locked => false,
        StoreError::Io(_) | StoreError::Poisoned => true,
        StoreError::Sqlite(_) => mutating,
        StoreError::UnsupportedSchema(_) | StoreError::Closed => false,
    }
}

fn map_rename_err(err: rusqlite::Error) -> StoreError {
    if let rusqlite::Error::SqliteFailure(ffi_err, _) = &err
        && ffi_err.code == ErrorCode::ConstraintViolation
    {
        return StoreError::InvalidArgument(format!("rename destination collides: {err}"));
    }
    map_sqlite_err(err)
}

pub(crate) fn map_sqlite_err(err: rusqlite::Error) -> StoreError {
    if let rusqlite::Error::SqliteFailure(ffi_err, ref msg) = err {
        match ffi_err.code {
            ErrorCode::OperationInterrupted => return StoreError::Cancelled,
            ErrorCode::DatabaseBusy | ErrorCode::DatabaseLocked => return StoreError::Locked,
            ErrorCode::DiskFull => {
                return StoreError::Io(io::Error::new(
                    io::ErrorKind::StorageFull,
                    msg.clone().unwrap_or_else(|| err.to_string()),
                ));
            }
            ErrorCode::ReadOnly => {
                return StoreError::Io(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    msg.clone().unwrap_or_else(|| err.to_string()),
                ));
            }
            ErrorCode::SystemIoFailure | ErrorCode::CannotOpen => {
                return StoreError::Io(io::Error::other(
                    msg.clone().unwrap_or_else(|| err.to_string()),
                ));
            }
            _ => {}
        }
    }
    StoreError::Sqlite(err.to_string())
}

// ----------------------------------------------------------------------
// SQL row & write helpers
// ----------------------------------------------------------------------

fn parse_db_path(raw: String) -> Result<NfcPath, StoreError> {
    NfcPath::parse(raw).map_err(|e| StoreError::Sqlite(format!("corrupt path in database: {e}")))
}

fn parse_db_hash(bytes: &[u8]) -> Result<Hash, StoreError> {
    Hash::from_slice(bytes)
        .map_err(|e| StoreError::Sqlite(format!("corrupt hash in database: {e}")))
}

fn split_entry(kind: &EntryKind) -> (i64, Option<&[u8]>, Option<&str>, i64) {
    match kind {
        EntryKind::File { hash, exec } => (0, Some(hash.as_bytes()), None, i64::from(*exec)),
        EntryKind::Folder => (1, None, None, 0),
        EntryKind::Symlink { target } => (2, None, Some(target.as_str()), 0),
    }
}

fn parse_entry(
    kind: i64,
    hash: Option<Vec<u8>>,
    target: Option<String>,
    exec: i64,
) -> Result<EntryKind, StoreError> {
    match kind {
        0 => {
            let bytes = hash.ok_or_else(|| StoreError::Sqlite("file row missing hash".into()))?;
            Ok(EntryKind::File {
                hash: parse_db_hash(&bytes)?,
                exec: exec != 0,
            })
        }
        1 => Ok(EntryKind::Folder),
        2 => {
            let target =
                target.ok_or_else(|| StoreError::Sqlite("symlink row missing target".into()))?;
            Ok(EntryKind::Symlink { target })
        }
        other => Err(StoreError::Sqlite(format!("invalid entry kind {other}"))),
    }
}

fn row_to_path_row(r: &Row<'_>) -> rusqlite::Result<Result<PathRow, StoreError>> {
    let path_s: String = r.get(0)?;
    let kind_i: i64 = r.get(1)?;
    let hash: Option<Vec<u8>> = r.get(2)?;
    let target: Option<String> = r.get(3)?;
    let exec: i64 = r.get(4)?;
    let size_i: i64 = r.get(5)?;
    let mtime_sec: i64 = r.get(6)?;
    let mtime_nsec: i64 = r.get(7)?;
    let ctime_sec: i64 = r.get(8)?;
    let ctime_nsec: i64 = r.get(9)?;
    let racy_i: i64 = r.get(10)?;
    let inode_i: i64 = r.get(11)?;
    let device_i: i64 = r.get(12)?;
    let is_conflict_i: i64 = r.get(13)?;
    let original_s: Option<String> = r.get(14)?;

    Ok((|| {
        Ok(PathRow {
            path: parse_db_path(path_s)?,
            kind: parse_entry(kind_i, hash, target, exec)?,
            size: ordered_i64_to_u64(size_i, "size")?,
            mtime: parts_to_system_time(mtime_sec, mtime_nsec, "mtime")?,
            ctime: parts_to_system_time(ctime_sec, ctime_nsec, "ctime")?,
            racy: racy_i != 0,
            inode: inode_i as u64,
            device: device_i as u64,
            is_conflict: is_conflict_i != 0,
            original: original_s.map(parse_db_path).transpose()?,
        })
    })())
}

fn row_to_agreed(r: &Row<'_>) -> rusqlite::Result<Result<AgreedRow, StoreError>> {
    let path_s: String = r.get(0)?;
    let kind_i: i64 = r.get(1)?;
    let hash: Option<Vec<u8>> = r.get(2)?;
    let target: Option<String> = r.get(3)?;
    let exec: i64 = r.get(4)?;
    Ok((|| {
        Ok(AgreedRow {
            path: parse_db_path(path_s)?,
            kind: parse_entry(kind_i, hash, target, exec)?,
        })
    })())
}

fn row_to_intent(r: &Row<'_>) -> rusqlite::Result<Result<Intent, StoreError>> {
    let id: i64 = r.get(0)?;
    let op_s: String = r.get(1)?;
    let path_s: String = r.get(2)?;
    let to_path_s: Option<String> = r.get(3)?;
    let stage_path: String = r.get(4)?;
    let stage_inode_i: i64 = r.get(5)?;
    let parent_was_ro_i: i64 = r.get(6)?;
    let target_was_ro_i: i64 = r.get(7)?;
    let exp_kind: Option<i64> = r.get(8)?;
    let exp_hash: Option<Vec<u8>> = r.get(9)?;
    let exp_target: Option<String> = r.get(10)?;
    let exp_exec: Option<i64> = r.get(11)?;
    let new_kind: Option<i64> = r.get(12)?;
    let new_hash: Option<Vec<u8>> = r.get(13)?;
    let new_target: Option<String> = r.get(14)?;
    let new_exec: Option<i64> = r.get(15)?;
    let agreed_from_s: Option<String> = r.get(16)?;
    let agreed_term: Option<String> = r.get(17)?;
    let agreed_counter_i: Option<i64> = r.get(18)?;
    let acc_outpost: Option<String> = r.get(19)?;
    let acc_op_id: Option<i64> = r.get(20)?;
    let bump_counter_i: i64 = r.get(21)?;
    let original_s: Option<String> = r.get(22)?;
    let new_size: Option<i64> = r.get(23)?;
    let new_mtime_sec: Option<i64> = r.get(24)?;
    let new_mtime_nsec: Option<i64> = r.get(25)?;

    Ok((|| {
        let written = match (new_size, new_mtime_sec, new_mtime_nsec) {
            (Some(size), Some(sec), Some(nsec)) => Some(Written {
                size: ordered_i64_to_u64(size, "new_size")?,
                mtime: parts_to_system_time(sec, nsec, "new_mtime")?,
            }),
            _ => None,
        };
        let expected = match exp_kind {
            Some(k) => Some(parse_entry(k, exp_hash, exp_target, exp_exec.unwrap_or(0))?),
            None => None,
        };
        let new_entry = match new_kind {
            Some(k) => Some(parse_entry(k, new_hash, new_target, new_exec.unwrap_or(0))?),
            None => None,
        };
        let agreed_from = agreed_from_s.map(parse_db_path).transpose()?;
        let agreed_stamp = match (agreed_term, agreed_counter_i) {
            (Some(term), Some(c_i)) if !term.is_empty() => Some(AgreedStamp {
                term,
                counter: ordered_i64_to_u64(c_i, "agreed_counter")?,
            }),
            (None, None) => None,
            _ => {
                return Err(StoreError::Sqlite(
                    "intent has invalid or partial agreed_term/agreed_counter".into(),
                ));
            }
        };
        let accepted = match (acc_outpost, acc_op_id) {
            (Some(o), Some(id_i)) => Some((o, ordered_i64_to_u64(id_i, "accepted_op_id")?)),
            (None, None) => None,
            _ => {
                return Err(StoreError::Sqlite(
                    "intent has partial accepted_outpost/accepted_op_id".into(),
                ));
            }
        };
        let op = IntentOp::from_str(&op_s)?;
        let to_path = to_path_s.map(parse_db_path).transpose()?;
        if op.moves() != to_path.is_some() {
            return Err(StoreError::Sqlite(
                "intent op/to_path invariant violated".into(),
            ));
        }
        Ok(Intent {
            id,
            op,
            path: parse_db_path(path_s)?,
            to_path,
            stage_path,
            stage_inode: stage_inode_i as u64,
            parent_was_ro: parent_was_ro_i != 0,
            target_was_ro: target_was_ro_i != 0,
            expected,
            new_entry,
            written,
            original: original_s.map(parse_db_path).transpose()?,
            agreed_from,
            agreed_stamp,
            accepted,
            bump_counter: bump_counter_i != 0,
        })
    })())
}

/// All of them, those of one outpost in the order in which they were accepted.
fn query_all_accepted(conn: &Connection) -> Result<Vec<AcceptedOp>, StoreError> {
    let mut stmt = conn
        .prepare(
            "SELECT outpost, op_id, path, kind, hash, target, exec
             FROM accepted ORDER BY outpost, seq",
        )
        .map_err(map_sqlite_err)?;
    let rows = stmt
        .query_map([], row_to_accepted)
        .map_err(map_sqlite_err)?;
    collect_rows(rows)
}

fn row_to_accepted(r: &Row<'_>) -> rusqlite::Result<Result<AcceptedOp, StoreError>> {
    let outpost: String = r.get(0)?;
    let op_id_i: i64 = r.get(1)?;
    let path_s: String = r.get(2)?;
    let kind_opt: Option<i64> = r.get(3)?;
    let hash: Option<Vec<u8>> = r.get(4)?;
    let target: Option<String> = r.get(5)?;
    let exec: i64 = r.get(6)?;
    Ok((|| {
        let kind = match kind_opt {
            Some(k) => Some(parse_entry(k, hash, target, exec)?),
            None => None,
        };
        Ok(AcceptedOp {
            outpost,
            op_id: ordered_i64_to_u64(op_id_i, "op_id")?,
            path: parse_db_path(path_s)?,
            kind,
        })
    })())
}

fn collect_rows<T>(
    rows: impl Iterator<Item = rusqlite::Result<Result<T, StoreError>>>,
) -> Result<Vec<T>, StoreError> {
    let mut out = Vec::new();
    for item in rows {
        out.push(item.map_err(map_sqlite_err)??);
    }
    Ok(out)
}

fn query_all_paths(conn: &Connection) -> Result<Vec<PathRow>, StoreError> {
    let mut stmt = conn
        .prepare(
            "SELECT path, kind, hash, target, exec, size, mtime_sec, mtime_nsec,
                    ctime_sec, ctime_nsec, racy, inode, device, is_conflict, original
             FROM paths ORDER BY path ASC",
        )
        .map_err(map_sqlite_err)?;
    let rows = stmt
        .query_map([], row_to_path_row)
        .map_err(map_sqlite_err)?;
    collect_rows(rows)
}

fn query_all_agreed(conn: &Connection) -> Result<Vec<AgreedRow>, StoreError> {
    let mut stmt = conn
        .prepare("SELECT path, kind, hash, target, exec FROM agreed ORDER BY path ASC")
        .map_err(map_sqlite_err)?;
    let rows = stmt.query_map([], row_to_agreed).map_err(map_sqlite_err)?;
    collect_rows(rows)
}

fn check_no_batch_overlap<'a>(
    upserts: impl Iterator<Item = &'a NfcPath>,
    deletes: &[NfcPath],
    table: &str,
) -> Result<(), StoreError> {
    if deletes.is_empty() {
        return Ok(());
    }
    let del_set: std::collections::BTreeSet<&str> = deletes.iter().map(NfcPath::as_str).collect();
    for p in upserts {
        if del_set.contains(p.as_str()) {
            return Err(StoreError::InvalidArgument(format!(
                "path {p} appears in both upserts and deletes for {table}"
            )));
        }
    }
    Ok(())
}

/// What can be said of an intent without the table.
fn check_intent(intent: &NewIntent) -> Result<(), StoreError> {
    let is_rename = intent.op == IntentOp::Rename;
    if intent.op.moves() != intent.to_path.is_some() {
        return Err(StoreError::InvalidArgument(
            "an intent has a to_path if it moves an entry, and only then".into(),
        ));
    }
    if intent.op.moves() && !intent.stage_path.is_empty() {
        return Err(StoreError::InvalidArgument(
            "an intent that moves an entry has no stage_path".into(),
        ));
    }
    if intent.op == IntentOp::ConflictCopy && intent.original.is_none() {
        return Err(StoreError::InvalidArgument(
            "a conflict copy needs its original".into(),
        ));
    }
    if let Some(ref to) = intent.to_path
        && (&intent.path == to
            || to.starts_with_dir(&intent.path)
            || intent.path.starts_with_dir(to))
    {
        return Err(StoreError::InvalidArgument(format!(
            "invalid rename intent prefix {} -> {to}",
            intent.path
        )));
    }
    if let Some(ref stamp) = intent.agreed_stamp
        && stamp.term.is_empty()
    {
        return Err(StoreError::InvalidArgument(
            "agreed_term must not be empty".into(),
        ));
    }
    if let Some(ref af) = intent.agreed_from {
        if !is_rename || intent.agreed_stamp.is_none() {
            return Err(StoreError::InvalidArgument(
                "agreed_from is only valid on a Rename intent with agreed_stamp".into(),
            ));
        }
        if let Some(ref to) = intent.to_path
            && af != to
            && (to.starts_with_dir(af) || af.starts_with_dir(to))
        {
            return Err(StoreError::InvalidArgument(format!(
                "overlapping agreed_from prefix {af} -> {to}"
            )));
        }
    }
    Ok(())
}

fn insert_intent(tx: &Transaction<'_>, intent: &NewIntent) -> Result<i64, StoreError> {
    let acc_op_id = intent
        .accepted
        .as_ref()
        .map(|(_, id)| u64_to_ordered_i64(*id, "accepted_op_id"))
        .transpose()?;
    let agreed_counter_i64 = intent
        .agreed_stamp
        .as_ref()
        .map(|s| u64_to_ordered_i64(s.counter, "agreed_counter"))
        .transpose()?;

    let (exp_kind, exp_hash, exp_target, exp_exec) = match intent.expected.as_ref() {
        Some(k) => {
            let (ki, h, t, e) = split_entry(k);
            (Some(ki), h, t, Some(e))
        }
        None => (None, None, None, None),
    };
    let (new_size, new_mtime_sec, new_mtime_nsec) = match intent.written {
        Some(written) => {
            let (sec, nsec) = system_time_to_parts(written.mtime, "new_mtime")?;
            let size = u64_to_ordered_i64(written.size, "new_size")?;
            (Some(size), Some(sec), Some(nsec))
        }
        None => (None, None, None),
    };
    let (new_kind, new_hash, new_target, new_exec) = match intent.new_entry.as_ref() {
        Some(k) => {
            let (ki, h, t, e) = split_entry(k);
            (Some(ki), h, t, Some(e))
        }
        None => (None, None, None, None),
    };
    let agreed_from = intent.agreed_from.as_ref().map(NfcPath::as_str);
    let agreed_term = intent.agreed_stamp.as_ref().map(|s| s.term.as_str());
    let acc_outpost = intent.accepted.as_ref().map(|(o, _)| o.as_str());
    let to_path = intent.to_path.as_ref().map(NfcPath::as_str);
    let original = intent.original.as_ref().map(NfcPath::as_str);

    if let Some(term) = agreed_term {
        let cur_term: String = tx
            .query_row("SELECT agreed_term FROM meta WHERE id = 1", [], |r| {
                r.get(0)
            })
            .map_err(map_sqlite_err)?;
        if term != cur_term {
            return Err(StoreError::InvalidArgument(format!(
                "agreed_term mismatch on intent: got {term:?}, current is {cur_term:?} (call switch_agreed_term first)"
            )));
        }
        // Checked now, because the disk changes before the commit that
        // writes the row.
        match intent.op {
            IntentOp::Replace | IntentOp::Create => {
                check_agreed_folder(tx, &intent.path)?;
            }
            IntentOp::Rename => {
                let from = intent.agreed_from.as_ref().unwrap_or(&intent.path);
                if let Some(to) = &intent.to_path
                    && has_agreed_row(tx, from)?
                {
                    check_agreed_folder(tx, to)?;
                }
            }
            IntentOp::Delete | IntentOp::ConflictCopy => {}
        }
    }
    tx.execute(
        "INSERT INTO intents (
            op, path, to_path, stage_path, stage_inode, parent_was_ro, target_was_ro,
            expected_kind, expected_hash, expected_target, expected_exec,
            new_kind, new_hash, new_target, new_exec,
            agreed_from, agreed_term, agreed_counter,
            accepted_outpost, accepted_op_id, bump_counter, original,
            new_size, new_mtime_sec, new_mtime_nsec
        ) VALUES (
            ?1, ?2, ?3, ?4, ?5, ?6, ?7,
            ?8, ?9, ?10, ?11,
            ?12, ?13, ?14, ?15,
            ?16, ?17, ?18,
            ?19, ?20, ?21, ?22,
            ?23, ?24, ?25
        )",
        params![
            intent.op.as_str(),
            intent.path.as_str(),
            to_path,
            intent.stage_path,
            intent.stage_inode as i64,
            i64::from(intent.parent_was_ro),
            i64::from(intent.target_was_ro),
            exp_kind,
            exp_hash,
            exp_target,
            exp_exec,
            new_kind,
            new_hash,
            new_target,
            new_exec,
            agreed_from,
            agreed_term,
            agreed_counter_i64,
            acc_outpost,
            acc_op_id,
            i64::from(intent.bump_counter),
            original,
            new_size,
            new_mtime_sec,
            new_mtime_nsec,
        ],
    )
    .map_err(map_sqlite_err)?;
    Ok(tx.last_insert_rowid())
}

fn complete_intent(
    tx: &Transaction<'_>,
    stop: &StopCheck<'_>,
    id: i64,
    completion: &IntentCompletion,
) -> Result<u64, StoreError> {
    let intent = read_intent_by_id(tx, id)?;
    if intent.op.moves() {
        return Err(StoreError::InvalidArgument(format!(
            "intent {id} moves an entry; use complete_rename_intent"
        )));
    }
    if intent.agreed_stamp.is_none()
        && (!completion.agreed_upserts.is_empty() || !completion.agreed_deletes.is_empty())
    {
        return Err(StoreError::InvalidArgument(format!(
            "intent {id} has no agreed_stamp; cannot mutate agreed"
        )));
    }
    tx.execute("DELETE FROM intents WHERE id = ?1", [id])
        .map_err(map_sqlite_err)?;

    // What is no folder any more has nothing below it. Rows still there
    // are of entries that a scan has missed and not yet deleted.
    let no_folder = completion.path_upserts.iter();
    let no_folder = no_folder
        .filter(|row| row.kind != EntryKind::Folder)
        .map(|row| &row.path)
        .chain(&completion.path_deletes);
    let mut also_changed = 0;
    for p in no_folder {
        stop.check()?;
        let (first, end) = (format!("{p}/"), format!("{p}0"));
        also_changed += tx
            .execute(
                "DELETE FROM paths WHERE path >= ?1 AND path < ?2",
                [first, end],
            )
            .map_err(map_sqlite_err)?;
    }
    for p in &completion.path_deletes {
        stop.check()?;
        tx.execute("DELETE FROM paths WHERE path = ?1", [p.as_str()])
            .map_err(map_sqlite_err)?;
    }
    if !completion.path_upserts.is_empty() {
        let mut up_stmt = prepare_upsert_path(tx)?;
        for row in &completion.path_upserts {
            stop.check()?;
            exec_upsert_path(&mut up_stmt, row)?;
        }
        // What was just written has a folder. No scan may have seen
        // that yet, if someone has only now made it.
        for row in &completion.path_upserts {
            also_changed += add_folders_above(tx, &mut up_stmt, &row.path)?;
        }
    }
    if let Some(ref stamp) = intent.agreed_stamp {
        let counter_i64 = u64_to_ordered_i64(stamp.counter, "agreed_counter")?;
        apply_agreed_stamp(tx, stamp, counter_i64)?;
        let (upserts, deletes) = (&completion.agreed_upserts, &completion.agreed_deletes);
        write_agreed(tx, stop, upserts, deletes)?;
    }
    if let Some((outpost, op_id)) = intent.accepted {
        let accepted_op = AcceptedOp {
            outpost,
            op_id,
            path: intent.path,
            kind: intent.new_entry,
        };
        upsert_accepted(tx, &accepted_op, completion.accepted_keep_last)?;
    }
    stop.check()?;
    if intent.bump_counter || also_changed > 0 {
        bump_meta_counter(tx)
    } else {
        read_counter(tx)
    }
}

fn check_no_pending_intents(conn: &Connection, action: &str) -> Result<(), StoreError> {
    let has_pending: i64 = conn
        .query_row("SELECT EXISTS(SELECT 1 FROM intents)", [], |r| r.get(0))
        .map_err(map_sqlite_err)?;
    if has_pending != 0 {
        return Err(StoreError::InvalidArgument(format!(
            "cannot {action} while intents are pending"
        )));
    }
    Ok(())
}

fn read_intent_by_id(conn: &Connection, id: i64) -> Result<Intent, StoreError> {
    let row = conn
        .query_row(
            "SELECT id, op, path, to_path, stage_path, stage_inode, parent_was_ro, target_was_ro,
                    expected_kind, expected_hash, expected_target, expected_exec,
                    new_kind, new_hash, new_target, new_exec,
                    agreed_from, agreed_term, agreed_counter,
                    accepted_outpost, accepted_op_id, bump_counter, original,
                    new_size, new_mtime_sec, new_mtime_nsec
             FROM intents WHERE id = ?1",
            [id],
            row_to_intent,
        )
        .optional()
        .map_err(map_sqlite_err)?;
    match row {
        Some(parsed) => parsed,
        None => Err(StoreError::InvalidArgument(format!(
            "intent {id} not found"
        ))),
    }
}

fn apply_agreed_stamp(
    conn: &Connection,
    stamp: &AgreedStamp,
    counter_i64: i64,
) -> Result<(), StoreError> {
    if stamp.term.is_empty() {
        return Err(StoreError::InvalidArgument(
            "agreed_term must not be empty (call switch_agreed_term first)".into(),
        ));
    }
    let cur_term: String = conn
        .query_row("SELECT agreed_term FROM meta WHERE id = 1", [], |r| {
            r.get(0)
        })
        .map_err(map_sqlite_err)?;
    if stamp.term != cur_term {
        return Err(StoreError::InvalidArgument(format!(
            "agreed_term mismatch: got {:?}, current is {:?} (call switch_agreed_term first)",
            stamp.term, cur_term
        )));
    }
    conn.execute(
        "UPDATE meta SET agreed_counter = MAX(agreed_counter, ?1) WHERE id = 1",
        [counter_i64],
    )
    .map_err(map_sqlite_err)?;
    Ok(())
}

fn rename_paths_in_tx(
    tx: &Transaction<'_>,
    from: &NfcPath,
    to: &NfcPath,
) -> Result<usize, StoreError> {
    let from_s = from.as_str();
    let to_s = to.as_str();
    let substr_start = i64::try_from(from_s.chars().count() + 1)
        .map_err(|_| StoreError::InvalidArgument("prefix length overflow".into()))?;
    let lo = format!("{from_s}/");
    let hi = format!("{from_s}0");
    let mut changed = 0usize;
    changed += tx
        .execute(
            "UPDATE paths SET path = ?1 WHERE path = ?2",
            params![to_s, from_s],
        )
        .map_err(map_rename_err)?;
    changed += tx
        .execute(
            "UPDATE paths
             SET path = ?1 || substr(path, ?2)
             WHERE path >= ?3 AND path < ?4",
            params![to_s, substr_start, lo, hi],
        )
        .map_err(map_rename_err)?;
    changed += tx
        .execute(
            "UPDATE paths SET original = ?1 WHERE original = ?2",
            params![to_s, from_s],
        )
        .map_err(map_sqlite_err)?;
    changed += tx
        .execute(
            "UPDATE paths
             SET original = ?1 || substr(original, ?2)
             WHERE original >= ?3 AND original < ?4",
            params![to_s, substr_start, lo, hi],
        )
        .map_err(map_sqlite_err)?;
    Ok(changed)
}

/// Deletes the rows at and below `to` in `table`, if a row at `from` is about to
/// take their place. Returns how many it deleted.
fn clear_rename_target(
    tx: &Transaction<'_>,
    table: &str,
    from: &NfcPath,
    to: &NfcPath,
) -> Result<usize, StoreError> {
    tx.execute(
        &format!(
            "DELETE FROM {table}
             WHERE (path = ?1 OR (path >= ?2 AND path < ?3))
               AND EXISTS (SELECT 1 FROM {table} WHERE path = ?4)"
        ),
        [
            to.as_str(),
            &format!("{to}/"),
            &format!("{to}0"),
            from.as_str(),
        ],
    )
    .map_err(map_sqlite_err)
}

fn rename_agreed_in_tx(
    tx: &Transaction<'_>,
    agreed_from: &NfcPath,
    to: &NfcPath,
) -> Result<(), StoreError> {
    let from_s = agreed_from.as_str();
    let to_s = to.as_str();
    // Compute character offset from `agreed_from` itself (Unicode case-folded
    // equivalents such as `ß` [1 char] vs `SS` [2 chars] can differ in length).
    let substr_start = i64::try_from(from_s.chars().count() + 1)
        .map_err(|_| StoreError::InvalidArgument("agreed prefix length overflow".into()))?;
    let lo = format!("{from_s}/");
    let hi = format!("{from_s}0");
    tx.execute(
        "UPDATE agreed SET path = ?1 WHERE path = ?2",
        params![to_s, from_s],
    )
    .map_err(map_rename_err)?;
    tx.execute(
        "UPDATE agreed
         SET path = ?1 || substr(path, ?2)
         WHERE path >= ?3 AND path < ?4",
        params![to_s, substr_start, lo, hi],
    )
    .map_err(map_rename_err)?;
    Ok(())
}

/// [`rename_paths_in_tx`] for a conflict copy. The row at `to` becomes a copy of
/// `original`. A copy that is in the folder `from` moves with it and names its
/// original there. Every other copy keeps the one that it has: the name `from`
/// is free now, and will hold the home's version.
fn move_paths_aside(
    tx: &Transaction<'_>,
    from: &NfcPath,
    to: &NfcPath,
    original: Option<&NfcPath>,
) -> Result<(), StoreError> {
    let overflow = |_| StoreError::InvalidArgument("prefix length overflow".into());
    let rest = i64::try_from(from.as_str().chars().count() + 1).map_err(overflow)?;
    let (first, end) = (format!("{from}/"), format!("{from}0"));
    tx.execute(
        "UPDATE paths
         SET path = ?1 || substr(path, ?2),
             original = CASE WHEN original >= ?3 AND original < ?4
                             THEN ?1 || substr(original, ?2)
                             ELSE original END
         WHERE path >= ?3 AND path < ?4",
        params![to.as_str(), rest, first, end],
    )
    .map_err(map_rename_err)?;
    tx.execute(
        "UPDATE paths SET path = ?1, is_conflict = 1, original = ?2 WHERE path = ?3",
        params![to.as_str(), original.map(NfcPath::as_str), from.as_str()],
    )
    .map_err(map_rename_err)?;
    Ok(())
}

/// Deletes and then writes agreed rows. Below a path that is no folder any more,
/// nothing is agreed.
fn write_agreed(
    tx: &Transaction<'_>,
    stop: &StopCheck<'_>,
    upserts: &[AgreedRow],
    deletes: &[NfcPath],
) -> Result<(), StoreError> {
    let mut below = tx
        .prepare("DELETE FROM agreed WHERE path >= ?1 AND path < ?2")
        .map_err(map_sqlite_err)?;
    let mut delete = tx
        .prepare("DELETE FROM agreed WHERE path = ?1")
        .map_err(map_sqlite_err)?;
    let leaves = upserts.iter().filter(|r| r.kind != EntryKind::Folder);
    for path in leaves.map(|r| &r.path).chain(deletes) {
        stop.check()?;
        below
            .execute([format!("{path}/"), format!("{path}0")])
            .map_err(map_sqlite_err)?;
    }
    for path in deletes {
        stop.check()?;
        delete.execute([path.as_str()]).map_err(map_sqlite_err)?;
    }
    let mut upsert = prepare_upsert_agreed(tx)?;
    for row in upserts {
        stop.check()?;
        exec_upsert_agreed(&mut upsert, row)?;
    }
    // Only now, because a batch may hold a folder after what is in it.
    for row in upserts {
        stop.check()?;
        check_agreed_folder(tx, &row.path)?;
    }
    Ok(())
}

/// Moves the agreed rows at and below `from` to `to`.
fn move_agreed(tx: &Transaction<'_>, from: &NfcPath, to: &NfcPath) -> Result<(), StoreError> {
    if from == to {
        return Ok(());
    }
    if to.starts_with_dir(from) || from.starts_with_dir(to) {
        return Err(StoreError::InvalidArgument(format!(
            "invalid agreed rename prefix {from} -> {to}"
        )));
    }
    if !has_agreed_row(tx, from)? {
        return Ok(());
    }
    clear_rename_target(tx, "agreed", from, to)?;
    rename_agreed_in_tx(tx, from, to)?;
    check_agreed_folder(tx, to)
}

fn has_agreed_row(conn: &Connection, path: &NfcPath) -> Result<bool, StoreError> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM agreed WHERE path = ?1)",
        [path.as_str()],
        |r| r.get(0),
    )
    .map_err(map_sqlite_err)
}

/// Refuses an agreed row at `path` if its folder has none. No comparison would
/// ever clear such a row up.
fn check_agreed_folder(conn: &Connection, path: &NfcPath) -> Result<(), StoreError> {
    if !is_folder_agreed(conn, path)? {
        return Err(StoreError::InvalidArgument(format!(
            "{path} cannot be agreed: its folder is not"
        )));
    }
    Ok(())
}

/// Whether the folder that `path` is in has an agreed row. The root needs none.
fn is_folder_agreed(conn: &Connection, path: &NfcPath) -> Result<bool, StoreError> {
    let Some(dir) = path.parent() else {
        return Ok(true);
    };
    let (folder, ..) = split_entry(&EntryKind::Folder);
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM agreed WHERE path = ?1 AND kind = ?2)",
        params![dir.as_str(), folder],
        |r| r.get(0),
    )
    .map_err(map_sqlite_err)
}

fn insert_offer(tx: &Transaction<'_>, offer: &NotedOffer) -> Result<(), StoreError> {
    let (path, to, new) = match &offer.change {
        OfferedChange::Put(row) => (&row.path, None, Some(split_entry(&row.kind))),
        OfferedChange::Delete(path) => (path, None, None),
        OfferedChange::RenameCase { from, to } => (from, Some(to), None),
    };
    let (kind, hash, target, exec) = match new {
        Some((kind, hash, target, exec)) => (Some(kind), hash, target, Some(exec)),
        None => (None, None, None, None),
    };
    tx.execute(
        "INSERT INTO offers (op_id, path, to_path, kind, hash, target, exec)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
        params![
            u64_to_ordered_i64(offer.op_id, "op_id")?,
            path.as_str(),
            to.map(NfcPath::as_str),
            kind,
            hash,
            target,
            exec
        ],
    )
    .map_err(map_sqlite_err)?;
    Ok(())
}

fn query_offers(conn: &Connection) -> Result<Vec<NotedOffer>, StoreError> {
    let mut stmt = conn
        .prepare("SELECT op_id, path, to_path, kind, hash, target, exec FROM offers ORDER BY seq")
        .map_err(map_sqlite_err)?;
    let rows = stmt.query_map([], row_to_offer).map_err(map_sqlite_err)?;
    collect_rows(rows)
}

/// Forgets an offer. The answer is what it was, and its place in the order in
/// which the offers were noted.
fn take_offer(tx: &Transaction<'_>, op_id: u64) -> Result<Option<(i64, NotedOffer)>, StoreError> {
    let taken = tx
        .query_row(
            "DELETE FROM offers WHERE op_id = ?1
             RETURNING op_id, path, to_path, kind, hash, target, exec, seq",
            [u64_to_ordered_i64(op_id, "op_id")?],
            |r| Ok((r.get(7)?, row_to_offer(r)?)),
        )
        .optional()
        .map_err(map_sqlite_err)?;
    taken.map(|(seq, offer)| Ok((seq, offer?))).transpose()
}

fn row_to_offer(r: &Row<'_>) -> rusqlite::Result<Result<NotedOffer, StoreError>> {
    let op_id: i64 = r.get(0)?;
    let path: String = r.get(1)?;
    let to: Option<String> = r.get(2)?;
    let kind: Option<i64> = r.get(3)?;
    let hash: Option<Vec<u8>> = r.get(4)?;
    let target: Option<String> = r.get(5)?;
    let exec: Option<i64> = r.get(6)?;
    Ok((|| {
        let path = parse_db_path(path)?;
        let change = match (to, kind) {
            (Some(to), _) => OfferedChange::RenameCase {
                from: path,
                to: parse_db_path(to)?,
            },
            (None, Some(kind)) => {
                let kind = parse_entry(kind, hash, target, exec.unwrap_or(0))?;
                OfferedChange::Put(AgreedRow { path, kind })
            }
            (None, None) => OfferedChange::Delete(path),
        };
        Ok(NotedOffer {
            op_id: ordered_i64_to_u64(op_id, "op_id")?,
            change,
        })
    })())
}

fn prepare_upsert_path(conn: &Connection) -> Result<rusqlite::Statement<'_>, StoreError> {
    conn.prepare(
        "INSERT INTO paths (
            path, kind, hash, target, exec, size, mtime_sec, mtime_nsec,
            ctime_sec, ctime_nsec, racy, inode, device, is_conflict, original
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15)
         ON CONFLICT(path) DO UPDATE SET
            kind = excluded.kind,
            hash = excluded.hash,
            target = excluded.target,
            exec = excluded.exec,
            size = excluded.size,
            mtime_sec = excluded.mtime_sec,
            mtime_nsec = excluded.mtime_nsec,
            ctime_sec = excluded.ctime_sec,
            ctime_nsec = excluded.ctime_nsec,
            racy = excluded.racy,
            inode = excluded.inode,
            device = excluded.device,
            is_conflict = excluded.is_conflict,
            original = excluded.original",
    )
    .map_err(map_sqlite_err)
}

fn exec_upsert_path(stmt: &mut rusqlite::Statement<'_>, row: &PathRow) -> Result<(), StoreError> {
    let (kind, hash, target, exec) = split_entry(&row.kind);
    let size = u64_to_ordered_i64(row.size, "size")?;
    let (mtime_sec, mtime_nsec) = system_time_to_parts(row.mtime, "mtime")?;
    let (ctime_sec, ctime_nsec) = system_time_to_parts(row.ctime, "ctime")?;
    let racy = i64::from(row.racy);
    let inode = row.inode as i64;
    let device = row.device as i64;
    let is_conflict = i64::from(row.is_conflict);
    let original = row.original.as_ref().map(NfcPath::as_str);

    stmt.execute(params![
        row.path.as_str(),
        kind,
        hash,
        target,
        exec,
        size,
        mtime_sec,
        mtime_nsec,
        ctime_sec,
        ctime_nsec,
        racy,
        inode,
        device,
        is_conflict,
        original,
    ])
    .map_err(map_sqlite_err)?;
    Ok(())
}

/// Gives every folder above `path` a row, up to the first that has one. The next
/// scan fills in the rest of it. Returns how many it wrote.
fn add_folders_above(
    tx: &Transaction<'_>,
    upsert: &mut rusqlite::Statement<'_>,
    path: &NfcPath,
) -> Result<usize, StoreError> {
    let (folder, ..) = split_entry(&EntryKind::Folder);
    let mut added = 0;
    let mut above = path.parent();
    while let Some(dir) = above {
        let kind: Option<i64> = tx
            .query_row(
                "SELECT kind FROM paths WHERE path = ?1",
                [dir.as_str()],
                |r| r.get(0),
            )
            .optional()
            .map_err(map_sqlite_err)?;
        if kind == Some(folder) {
            break;
        }
        above = dir.parent();
        let row = PathRow {
            path: dir,
            kind: EntryKind::Folder,
            size: 0,
            mtime: UNIX_EPOCH,
            ctime: UNIX_EPOCH,
            racy: true,
            inode: 0,
            device: 0,
            is_conflict: false,
            original: None,
        };
        exec_upsert_path(upsert, &row)?;
        added += 1;
    }
    Ok(added)
}

#[cfg(test)]
fn upsert_path(conn: &Connection, row: &PathRow) -> Result<(), StoreError> {
    let mut stmt = prepare_upsert_path(conn)?;
    exec_upsert_path(&mut stmt, row)
}

fn prepare_upsert_agreed(conn: &Connection) -> Result<rusqlite::Statement<'_>, StoreError> {
    conn.prepare(
        "INSERT INTO agreed (path, kind, hash, target, exec)
         VALUES (?1, ?2, ?3, ?4, ?5)
         ON CONFLICT(path) DO UPDATE SET
            kind = excluded.kind,
            hash = excluded.hash,
            target = excluded.target,
            exec = excluded.exec",
    )
    .map_err(map_sqlite_err)
}

fn exec_upsert_agreed(
    stmt: &mut rusqlite::Statement<'_>,
    row: &AgreedRow,
) -> Result<(), StoreError> {
    let (kind, hash, target, exec) = split_entry(&row.kind);
    stmt.execute(params![row.path.as_str(), kind, hash, target, exec])
        .map_err(map_sqlite_err)?;
    Ok(())
}

fn upsert_accepted(conn: &Connection, op: &AcceptedOp, keep_last: usize) -> Result<(), StoreError> {
    insert_accepted(conn, op)?;
    let keep_i64 = i64::try_from(keep_last)
        .map_err(|_| StoreError::InvalidArgument("keep_last exceeds i64::MAX".into()))?;
    conn.execute(
        "DELETE FROM accepted
         WHERE outpost = ?1
           AND op_id NOT IN (
               SELECT op_id FROM accepted
               WHERE outpost = ?1
               ORDER BY seq DESC
               LIMIT ?2
           )",
        params![op.outpost, keep_i64],
    )
    .map_err(map_sqlite_err)?;
    Ok(())
}

fn insert_accepted(conn: &Connection, op: &AcceptedOp) -> Result<(), StoreError> {
    let op_id = u64_to_ordered_i64(op.op_id, "op_id")?;
    let (kind, hash, target, exec) = match &op.kind {
        Some(k) => {
            let (ki, h, t, e) = split_entry(k);
            (Some(ki), h, t, e)
        }
        None => (None, None, None, 0),
    };
    let next_seq: i64 = conn
        .query_row(
            "SELECT COALESCE(MAX(seq), 0) + 1 FROM accepted WHERE outpost = ?1",
            [&op.outpost],
            |r| r.get(0),
        )
        .map_err(map_sqlite_err)?;
    conn.execute(
        "INSERT INTO accepted (outpost, op_id, seq, path, kind, hash, target, exec)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
         ON CONFLICT(outpost, op_id) DO UPDATE SET
            seq = excluded.seq,
            path = excluded.path,
            kind = excluded.kind,
            hash = excluded.hash,
            target = excluded.target,
            exec = excluded.exec",
        params![
            op.outpost,
            op_id,
            next_seq,
            op.path.as_str(),
            kind,
            hash,
            target,
            exec
        ],
    )
    .map_err(map_sqlite_err)?;
    Ok(())
}

/// Notes that the home's term, if it has one, ends at the present counter.
fn end_term(tx: &Transaction<'_>) -> Result<(), StoreError> {
    tx.execute(
        "INSERT INTO follows (term, end_counter)
         SELECT term, counter FROM meta WHERE id = 1 AND term != ''",
        [],
    )
    .map_err(map_sqlite_err)?;
    tx.execute(
        "DELETE FROM follows WHERE seq <= (SELECT MAX(seq) FROM follows) - ?1",
        [FOLLOWS_KEPT],
    )
    .map_err(map_sqlite_err)?;
    Ok(())
}

/// Whether this home's past has the state in it that `frozen` was made at.
fn has_followed(tx: &Transaction<'_>, frozen: &Frozen) -> Result<bool, StoreError> {
    let Some((term, end)) = frozen.follows.last() else {
        return Ok(false);
    };
    let end = u64_to_ordered_i64(*end, "follows.end_counter")?;
    tx.query_row(
        "SELECT EXISTS (SELECT 1 FROM follows WHERE term = ?1 AND end_counter = ?2)",
        params![term, end],
        |r| r.get(0),
    )
    .map_err(map_sqlite_err)
}

/// The role changes while no term runs: the next one begins when the folder opens.
fn set_role(tx: &Transaction<'_>, role: Role) -> Result<(), StoreError> {
    tx.execute(
        "UPDATE meta SET role = ?1, term = '' WHERE id = 1",
        [role.as_str()],
    )
    .map_err(map_sqlite_err)?;
    Ok(())
}

fn wrong_role(what: &str, meta: &FolderMeta) -> StoreError {
    let why = format!("cannot {what}: the table is the one of {}", meta.role);
    StoreError::InvalidArgument(why)
}

fn read_frozen(conn: &Connection) -> Result<Option<Frozen>, StoreError> {
    let meta = read_meta(conn)?;
    if meta.role != Role::Frozen {
        return Ok(None);
    }
    let mut stmt = conn
        .prepare("SELECT term, end_counter FROM follows ORDER BY seq")
        .map_err(map_sqlite_err)?;
    let rows = stmt
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
        .map_err(map_sqlite_err)?;
    let mut follows = Vec::new();
    for row in rows {
        let (term, end): (String, i64) = row.map_err(map_sqlite_err)?;
        follows.push((term, ordered_i64_to_u64(end, "follows.end_counter")?));
    }
    let proof = conn
        .query_row("SELECT frozen_proof FROM meta WHERE id = 1", [], |r| {
            r.get(0)
        })
        .map_err(map_sqlite_err)?;
    Ok(Some(Frozen {
        follows,
        accepted: query_all_accepted(conn)?,
        proof,
    }))
}

fn read_meta(conn: &Connection) -> Result<FolderMeta, StoreError> {
    let (role_s, term, counter_i, agreed_term, agreed_counter_i): (
        String,
        String,
        i64,
        String,
        i64,
    ) = conn
        .query_row(
            "SELECT role, term, counter, agreed_term, agreed_counter
             FROM meta WHERE id = 1",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
        )
        .map_err(map_sqlite_err)?;

    Ok(FolderMeta {
        role: Role::from_str(&role_s)?,
        term,
        counter: ordered_i64_to_u64(counter_i, "counter")?,
        agreed_term,
        agreed_counter: ordered_i64_to_u64(agreed_counter_i, "agreed_counter")?,
    })
}

fn read_counter(conn: &Connection) -> Result<u64, StoreError> {
    let c: i64 = conn
        .query_row("SELECT counter FROM meta WHERE id = 1", [], |r| r.get(0))
        .map_err(map_sqlite_err)?;
    ordered_i64_to_u64(c, "counter")
}

fn bump_meta_counter(conn: &Connection) -> Result<u64, StoreError> {
    let cur = read_counter(conn)?;
    let next = cur
        .checked_add(1)
        .ok_or_else(|| StoreError::InvalidArgument("counter overflow".into()))?;
    let next_i64 = u64_to_ordered_i64(next, "counter")?;
    conn.execute("UPDATE meta SET counter = ?1 WHERE id = 1", [next_i64])
        .map_err(map_sqlite_err)?;
    Ok(next)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::panics::{catch_in, panic_message};
    use tempfile::TempDir;

    #[tokio::test]
    #[expect(clippy::disallowed_methods, reason = "the test builds a runtime")]
    async fn a_panic_in_the_middle_of_a_write_leaves_the_table_as_a_crash_does() {
        let tmp = TempDir::new().unwrap();
        let path = tmp.path().join("panic.db");
        let open = || {
            Store::open(
                &path,
                DbBackend::Native,
                Role::Home,
                CancellationToken::new(),
            )
        };
        let store = open().await.unwrap();
        store.set_folder_id("before").await.unwrap();
        let panics = store.exec(true, |conn, _, _| -> Result<(), StoreError> {
            conn.execute_batch("BEGIN IMMEDIATE; DELETE FROM meta;")
                .unwrap();
            panic!("a fault of ours")
        });
        let panic = catch_in(panics).await.expect_err("it panics");
        assert_eq!(panic_message(&*panic), "a fault of ours");
        let after = store.folder_id().await;
        assert!(matches!(after, Err(StoreError::Poisoned)), "{after:?}");
        drop(store);
        let store = open().await.unwrap();
        assert_eq!(store.folder_id().await.unwrap().as_deref(), Some("before"));
    }

    #[test]
    fn native_open_connection_sets_effective_durability_pragmas() {
        let tmp = TempDir::new().unwrap();
        #[expect(clippy::disallowed_methods, reason = "unit test canonicalizes TempDir")]
        let root = std::fs::canonicalize(tmp.path()).unwrap();
        let db = root.join("pragmas.db");
        let state = open_connection(&db, None, Role::Home, Arc::new(AtomicBool::new(false)))
            .expect("open_connection");
        let conn = state.conn.as_ref().unwrap();

        let jm: String = conn
            .pragma_query_value(None, "journal_mode", |r| r.get(0))
            .unwrap();
        assert_eq!(jm.to_ascii_lowercase(), "wal");

        let lm: String = conn
            .pragma_query_value(None, "locking_mode", |r| r.get(0))
            .unwrap();
        assert_eq!(lm.to_ascii_lowercase(), "exclusive");

        let sync: i64 = conn
            .pragma_query_value(None, "synchronous", |r| r.get(0))
            .unwrap();
        assert_eq!(sync, 2, "synchronous must be FULL (2)");

        let temp: i64 = conn
            .pragma_query_value(None, "temp_store", |r| r.get(0))
            .unwrap();
        assert_eq!(temp, 2, "temp_store must be MEMORY (2)");

        let fk: i64 = conn
            .pragma_query_value(None, "foreign_keys", |r| r.get(0))
            .unwrap();
        assert_eq!(fk, 1, "foreign_keys must be ON (1)");

        let auto_ckpt: i64 = conn
            .pragma_query_value(None, "wal_autocheckpoint", |r| r.get(0))
            .unwrap();
        assert_eq!(auto_ckpt, 0, "wal_autocheckpoint must be disabled (0)");

        let busy_ms: i64 = conn
            .pragma_query_value(None, "busy_timeout", |r| r.get(0))
            .unwrap();
        assert_eq!(busy_ms, 0, "busy_timeout must be 0");

        #[cfg(target_os = "macos")]
        {
            let fullfsync: i64 = conn
                .pragma_query_value(None, "fullfsync", |r| r.get(0))
                .unwrap();
            let ckpt_fullfsync: i64 = conn
                .pragma_query_value(None, "checkpoint_fullfsync", |r| r.get(0))
                .unwrap();
            assert_eq!(fullfsync, 1);
            assert_eq!(ckpt_fullfsync, 1);
        }
    }

    /// Deterministic point-based cancellation tests (zero wall-clock spinning):
    /// 1. Before the call
    /// 2. Inside a statement (via SQLite `update_hook` on row 5)
    /// 3. At `COMMIT` (via SQLite `commit_hook`)
    /// 4. During the post-commit WAL checkpoint (proves committed `Ok` is kept,
    ///    never converted to `Cancelled`)
    #[test]
    fn deterministic_cancel_before_statement_commit_and_checkpoint() {
        use std::sync::atomic::AtomicUsize;
        use std::time::UNIX_EPOCH;

        let tmp = TempDir::new().unwrap();
        #[expect(clippy::disallowed_methods, reason = "unit test canonicalizes TempDir")]
        let root = std::fs::canonicalize(tmp.path()).unwrap();

        let make_row = |i: usize| PathRow {
            path: NfcPath::parse(format!("p/f-{i:04}")).unwrap(),
            kind: EntryKind::File {
                hash: Hash([(i % 251) as u8; 32]),
                exec: false,
            },
            size: i as u64,
            mtime: UNIX_EPOCH,
            ctime: UNIX_EPOCH,
            racy: false,
            inode: i as u64,
            device: 1,
            is_conflict: false,
            original: None,
        };

        let install_progress =
            |conn: &mut Connection, cancel: &CancellationToken, rb: &Arc<AtomicBool>| {
                let c = cancel.clone();
                let r = rb.clone();
                conn.progress_handler(
                    1,
                    Some(move || !r.load(Ordering::Acquire) && c.is_cancelled()),
                )
                .unwrap();
            };

        // 1. Cancel BEFORE the call.
        {
            let db = root.join("c_before.db");
            let rb = Arc::new(AtomicBool::new(false));
            let mut st = open_connection(&db, None, Role::Home, rb.clone()).unwrap();
            let cancel = CancellationToken::new();
            let shutdown = AtomicBool::new(false);
            let poisoned = AtomicBool::new(false);
            install_progress(st.conn.as_mut().unwrap(), &cancel, &rb);
            cancel.cancel();
            let stop = StopCheck {
                cancel: &cancel,
                shutdown: &shutdown,
            };
            let res = run_on_conn(&mut st, &poisoned, true, None, |conn, rb| {
                with_write_tx(conn, &stop, rb, |tx| {
                    stop.check()?;
                    upsert_path(tx, &make_row(0))?;
                    bump_meta_counter(tx)
                })
            });
            assert!(matches!(res, Err(StoreError::Cancelled)));
            assert!(!poisoned.load(Ordering::Acquire));
            assert!(st.conn.as_ref().unwrap().is_autocommit());
            st.conn
                .as_mut()
                .unwrap()
                .progress_handler(0, None::<fn() -> bool>)
                .unwrap();
            close_conn(&mut st, &poisoned, None).unwrap();
        }

        // 2. Cancel INSIDE a statement (update_hook cancels on 5th row of a 20-row batch).
        {
            let db = root.join("c_stmt.db");
            let rb = Arc::new(AtomicBool::new(false));
            let mut st = open_connection(&db, None, Role::Home, rb.clone()).unwrap();
            let cancel = CancellationToken::new();
            let shutdown = AtomicBool::new(false);
            let poisoned = AtomicBool::new(false);
            install_progress(st.conn.as_mut().unwrap(), &cancel, &rb);
            let seen = Arc::new(AtomicUsize::new(0));
            let seen_hook = seen.clone();
            let cancel_hook = cancel.clone();
            st.conn
                .as_mut()
                .unwrap()
                .update_hook(Some(
                    move |_action: rusqlite::hooks::Action,
                          _db: &str,
                          _table: &str,
                          _rowid: i64| {
                        if seen_hook.fetch_add(1, Ordering::Relaxed) + 1 == 5 {
                            cancel_hook.cancel();
                        }
                    },
                ))
                .unwrap();
            let stop = StopCheck {
                cancel: &cancel,
                shutdown: &shutdown,
            };
            let rows: Vec<PathRow> = (0..20).map(&make_row).collect();
            let res = run_on_conn(&mut st, &poisoned, true, None, |conn, rb| {
                with_write_tx(conn, &stop, rb, |tx| {
                    for r in &rows {
                        stop.check()?;
                        upsert_path(tx, r)?;
                    }
                    bump_meta_counter(tx)
                })
            });
            assert!(matches!(res, Err(StoreError::Cancelled)));
            assert!(!poisoned.load(Ordering::Acquire));
            assert!(st.conn.as_ref().unwrap().is_autocommit());
            // Disable cancel before reading back / closing (Store::close bypasses progress_handler).
            st.conn
                .as_mut()
                .unwrap()
                .progress_handler(0, None::<fn() -> bool>)
                .unwrap();
            assert_eq!(query_all_paths(st.conn.as_ref().unwrap()).unwrap().len(), 0);
            close_conn(&mut st, &poisoned, None).unwrap();
        }

        // 3. Cancel AT COMMIT (commit_hook cancels and aborts commit cleanly).
        {
            let db = root.join("c_commit.db");
            let rb = Arc::new(AtomicBool::new(false));
            let mut st = open_connection(&db, None, Role::Home, rb.clone()).unwrap();
            let cancel = CancellationToken::new();
            let shutdown = AtomicBool::new(false);
            let poisoned = AtomicBool::new(false);
            install_progress(st.conn.as_mut().unwrap(), &cancel, &rb);
            let cancel_hook = cancel.clone();
            st.conn
                .as_mut()
                .unwrap()
                .commit_hook(Some(move || {
                    cancel_hook.cancel();
                    true // abort commit -> SQLITE_CONSTRAINT_COMMITHOOK / rollback
                }))
                .unwrap();
            let stop = StopCheck {
                cancel: &cancel,
                shutdown: &shutdown,
            };
            let res = run_on_conn(&mut st, &poisoned, true, None, |conn, rb| {
                with_write_tx(conn, &stop, rb, |tx| {
                    upsert_path(tx, &make_row(1))?;
                    bump_meta_counter(tx)
                })
            });
            assert!(res.is_err());
            assert!(st.conn.as_ref().is_none_or(|c| c.is_autocommit()));
            if let Some(c) = st.conn.as_mut() {
                c.progress_handler(0, None::<fn() -> bool>).unwrap();
                assert_eq!(query_all_paths(c).unwrap().len(), 0);
            }
            close_conn(&mut st, &poisoned, None).unwrap();
        }

        // 4. Cancel DURING POST-COMMIT CHECKPOINT: commit succeeds durably in
        //    `-wal`, `wal_hook` sees >= WAL_CHECKPOINT_PAGES and fires `cancel`
        //    right before `run_wal_checkpoint_truncate` runs -> `run_on_conn`
        //    MUST return `Ok(counter)` (NOT `Cancelled`) with all rows intact!
        {
            let db = root.join("c_ckpt.db");
            let rb = Arc::new(AtomicBool::new(false));
            let mut st = open_connection(&db, None, Role::Home, rb.clone()).unwrap();
            let cancel = CancellationToken::new();
            let shutdown = AtomicBool::new(false);
            let poisoned = AtomicBool::new(false);
            install_progress(st.conn.as_mut().unwrap(), &cancel, &rb);

            // Force post-commit checkpoint to trigger on this commit, and
            // cancel inside wal_hook right after commit finishes.
            let wal_pages = st.wal_pages.clone();
            let cancel_wal = cancel.clone();
            st.conn
                .as_mut()
                .unwrap()
                .wal_hook(Some(
                    move |_wal: &mut rusqlite::hooks::Wal, _pages: c_int| {
                        wal_pages.store(WAL_CHECKPOINT_PAGES, Ordering::Relaxed);
                        cancel_wal.cancel();
                        Ok(())
                    },
                ))
                .unwrap();

            let stop = StopCheck {
                cancel: &cancel,
                shutdown: &shutdown,
            };
            let rows: Vec<PathRow> = (0..100).map(&make_row).collect();
            let res = run_on_conn(&mut st, &poisoned, true, None, |conn, rb| {
                with_write_tx(conn, &stop, rb, |tx| {
                    for r in &rows {
                        upsert_path(tx, r)?;
                    }
                    bump_meta_counter(tx)
                })
            });
            assert_eq!(
                res.expect("cancel during post-commit checkpoint must keep committed Ok"),
                1
            );
            assert!(!poisoned.load(Ordering::Acquire));
            st.conn
                .as_mut()
                .unwrap()
                .progress_handler(0, None::<fn() -> bool>)
                .unwrap();
            assert_eq!(
                query_all_paths(st.conn.as_ref().unwrap()).unwrap().len(),
                100
            );
            close_conn(&mut st, &poisoned, None).unwrap();
        }
    }
}
