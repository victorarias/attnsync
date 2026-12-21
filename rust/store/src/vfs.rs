//! Minimal SQLite VFS (`sqlite3_vfs.iVersion = 2`,
//! `sqlite3_io_methods.iVersion = 1`) over [`VfsDisk`] for deterministic
//! simulation.
//!
//! Logical SQLite state, I/O counts, offsets, faults, and `MemDisk` traces are
//! seed-deterministic. Raw WAL header salt bytes come from SQLite's
//! process-global `sqlite3_randomness()` (initialized from the OS default VFS).
//!
//! This module is the **only** place in the workspace that uses `unsafe_code`,
//! strictly to cross SQLite's C VFS callback boundary via `rusqlite::ffi`.

#![expect(unsafe_code, reason = "SQLite C VFS boundary")]

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::ffi::{CStr, CString, c_char, c_int, c_void};
use std::future::Future;
use std::io;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::ptr;
use std::slice;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{SystemTime, UNIX_EPOCH};

use rusqlite::ffi;

use crate::types::StoreError;

pub(crate) const VFS_NAME: &str = "attnsync_disk";
const VFS_NAME_C: &CStr = c"attnsync_disk";
const SECTOR_SIZE: c_int = 4096;
const MAX_PATHNAME: c_int = 4096;

/// How a [`crate::Store`] reaches SQLite storage.
#[derive(Clone)]
pub enum DbBackend {
    /// Real disk: SQLite's native OS VFS on one dedicated OS thread per folder.
    Native,
    /// Simulated disk: runs synchronously inline on the simulation's runtime
    /// thread through the `"attnsync_disk"` VFS (`sqlite3_io_methods.iVersion = 1`).
    Vfs(Arc<dyn VfsDisk>),
}

/// Access mode queried by SQLite's `xAccess`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VfsAccess {
    /// Entry exists (`SQLITE_ACCESS_EXISTS`).
    Exists,
    /// Regular file exists and is readable (`SQLITE_ACCESS_READ`).
    Read,
    /// Regular file exists and is readable and owner-writable (`SQLITE_ACCESS_READWRITE`).
    ReadWrite,
}

/// Synchronous file-level VFS operations implemented by the simulation's
/// `MemDisk` so SQLite writes, syncs, truncates, deletes, and directory syncs
/// flow through the exact same durability and fault-injection model.
pub trait VfsDisk: Send + Sync + 'static {
    /// Simulated async latency matching `MemDisk::delay()`, awaited before
    /// running each inline SQLite operation.
    fn delay(&self) -> Pin<Box<dyn Future<Output = ()> + Send + '_>>;

    /// Unique identity for the underlying machine storage (scopes double-open
    /// refusal across parallel tests).
    fn storage_id(&self) -> u64;

    /// Whether this disk's machine life is still alive.
    fn is_alive(&self) -> bool;

    /// Canonicalizes/folds a path according to the disk's case/normalization
    /// rules for exclusive double-open detection.
    fn lock_key(&self, path: &Path) -> io::Result<String>;

    /// Current simulated wall-clock time (used by SQLite's `xCurrentTime*`).
    fn now(&self) -> SystemTime;

    /// Opens or creates a regular file. Never follows symlinks. Returns the
    /// file handle and whether the file was newly created.
    fn open_file(
        &self,
        path: &Path,
        create: bool,
        excl: bool,
        read_only: bool,
    ) -> io::Result<(Box<dyn VfsFile>, bool)>;

    /// Unlinks a file.
    fn delete_file(&self, path: &Path) -> io::Result<()>;

    /// Checks whether `path` satisfies `mode` (`Exists`, `Read`, `ReadWrite`).
    fn access(&self, path: &Path, mode: VfsAccess) -> io::Result<bool>;

    /// Syncs a directory's entries durably.
    fn sync_dir(&self, path: &Path) -> io::Result<()>;

    /// Atomically renames `from` to `to`, failing with `AlreadyExists` if `to`
    /// already exists (used to publish a newly initialized database without
    /// ever overwriting or unlinking an existing database).
    fn rename_noreplace(&self, from: &Path, to: &Path) -> io::Result<()>;

    /// Draws from the simulation seed whether a mutating `Store` future dropped
    /// mid-delay still applies its commit (modeling `Native`'s worker thread
    /// committing a queued operation after its caller drops the future).
    fn drop_should_apply(&self) -> bool;

    /// Returns a deterministic, per-storage unique id for temporary init files
    /// so identical seeds produce identical temp filenames and I/O traces.
    fn next_init_id(&self) -> u64;

    /// Lists entry names inside `dir` (for cleaning up leftover `.init-*` files
    /// once the database is open under its exclusive lock).
    fn list_dir_names(&self, dir: &Path) -> io::Result<Vec<String>>;

    /// Draws from the simulation seed whether a post-commit WAL checkpoint
    /// should be cancelled mid-flight (exercising the same path as an async
    /// `CancellationToken` arriving during `Native`'s post-commit checkpoint).
    fn checkpoint_should_cancel(&self) -> bool;
}

/// Synchronous file handle used by SQLite's `sqlite3_io_methods`.
pub trait VfsFile: Send {
    fn read_at(&mut self, offset: u64, buf: &mut [u8]) -> io::Result<usize>;
    fn write_at(&mut self, offset: u64, data: &[u8]) -> io::Result<()>;
    fn set_len(&mut self, len: u64) -> io::Result<()>;
    fn file_size(&mut self) -> io::Result<u64>;
    fn sync(&mut self) -> io::Result<()>;
}

struct Registry {
    state: Mutex<RegistryState>,
}

struct RegistryState {
    next_id: u64,
    slots: BTreeMap<u64, SlotEntry>,
    /// Active open main-DB locks keyed by `(storage_id, folded_path) -> slot_id`.
    locks: BTreeMap<(u64, String), u64>,
}

struct SlotEntry {
    vfs: Arc<dyn VfsDisk>,
    lock_key: (u64, String),
}

static REGISTRY: OnceLock<Result<&'static Registry, String>> = OnceLock::new();

thread_local! {
    static ACTIVE_VFS: RefCell<Option<Arc<dyn VfsDisk>>> = const { RefCell::new(None) };
}

pub(crate) struct ActiveVfsGuard {
    prev: Option<Arc<dyn VfsDisk>>,
}

impl ActiveVfsGuard {
    pub(crate) fn enter(vfs: Arc<dyn VfsDisk>) -> Self {
        let prev = ACTIVE_VFS.with(|cell| cell.borrow_mut().replace(vfs));
        Self { prev }
    }
}

impl Drop for ActiveVfsGuard {
    fn drop(&mut self) {
        ACTIVE_VFS.with(|cell| {
            *cell.borrow_mut() = self.prev.take();
        });
    }
}

pub(crate) struct VfsSlot {
    id: u64,
    virtual_path: String,
    vfs: Arc<dyn VfsDisk>,
}

impl VfsSlot {
    pub(crate) fn register(vfs: Arc<dyn VfsDisk>, real_path: &Path) -> Result<Self, StoreError> {
        if !real_path.is_absolute() {
            return Err(StoreError::InvalidArgument(format!(
                "VFS DB path must be absolute: {}",
                real_path.display()
            )));
        }
        let path_str = real_path.to_str().ok_or_else(|| {
            StoreError::InvalidArgument(format!("non-UTF-8 DB path: {}", real_path.display()))
        })?;
        CString::new(path_str)
            .map_err(|_| StoreError::InvalidArgument("DB path contains NUL".into()))?;

        let reg = ensure_registered()?;
        let folded = vfs.lock_key(real_path).map_err(StoreError::Io)?;
        let lock_key = (vfs.storage_id(), folded);

        let mut st = reg.state.lock().expect("vfs registry lock");
        if let Some(&existing_id) = st.locks.get(&lock_key) {
            let still_alive = st
                .slots
                .get(&existing_id)
                .is_some_and(|entry| entry.vfs.is_alive());
            if still_alive {
                return Err(StoreError::Locked);
            }
            // Previous holder belonged to a dead life and has not been dropped yet.
            st.locks.remove(&lock_key);
        }

        st.next_id += 1;
        let id = st.next_id;
        let virtual_path = format!("/{id}{path_str}");
        if virtual_path.len() + 1 > MAX_PATHNAME as usize {
            return Err(StoreError::InvalidArgument(
                "DB path exceeds VFS limit".into(),
            ));
        }

        st.locks.insert(lock_key.clone(), id);
        st.slots.insert(
            id,
            SlotEntry {
                vfs: vfs.clone(),
                lock_key,
            },
        );
        Ok(Self {
            id,
            virtual_path,
            vfs,
        })
    }

    pub(crate) fn virtual_path(&self) -> &str {
        &self.virtual_path
    }

    pub(crate) fn virtual_path_for(&self, real_path: &Path) -> Result<String, StoreError> {
        let path_str = real_path.to_str().ok_or_else(|| {
            StoreError::InvalidArgument(format!("non-UTF-8 DB path: {}", real_path.display()))
        })?;
        if !real_path.is_absolute() {
            return Err(StoreError::InvalidArgument(format!(
                "VFS DB path must be absolute: {}",
                real_path.display()
            )));
        }
        let vpath = format!("/{}{path_str}", self.id);
        if vpath.len() + 1 > MAX_PATHNAME as usize {
            return Err(StoreError::InvalidArgument(
                "DB path exceeds VFS limit".into(),
            ));
        }
        Ok(vpath)
    }

    pub(crate) fn vfs(&self) -> &Arc<dyn VfsDisk> {
        &self.vfs
    }
}

impl Drop for VfsSlot {
    fn drop(&mut self) {
        if let Some(Ok(reg)) = REGISTRY.get() {
            let mut st = reg.state.lock().expect("vfs registry lock");
            if let Some(entry) = st.slots.remove(&self.id)
                && st.locks.get(&entry.lock_key).copied() == Some(self.id)
            {
                st.locks.remove(&entry.lock_key);
            }
        }
    }
}

fn ensure_registered() -> Result<&'static Registry, StoreError> {
    let res = REGISTRY.get_or_init(|| {
        let reg: &'static Registry = Box::leak(Box::new(Registry {
            state: Mutex::new(RegistryState {
                next_id: 0,
                slots: BTreeMap::new(),
                locks: BTreeMap::new(),
            }),
        }));
        let vfs_box = Box::new(ffi::sqlite3_vfs {
            iVersion: 2,
            szOsFile: size_of::<VfsFileHandle>() as c_int,
            mxPathname: MAX_PATHNAME,
            pNext: ptr::null_mut(),
            zName: VFS_NAME_C.as_ptr(),
            pAppData: (reg as *const Registry).cast_mut().cast::<c_void>(),
            xOpen: Some(x_open),
            xDelete: Some(x_delete),
            xAccess: Some(x_access),
            xFullPathname: Some(x_full_pathname),
            xDlOpen: None,
            xDlError: None,
            xDlSym: None,
            xDlClose: None,
            xRandomness: Some(x_randomness),
            xSleep: Some(x_sleep),
            xCurrentTime: Some(x_current_time),
            xGetLastError: Some(x_get_last_error),
            xCurrentTimeInt64: Some(x_current_time_int64),
            xSetSystemCall: None,
            xGetSystemCall: None,
            xNextSystemCall: None,
        });
        let vfs_ptr = Box::into_raw(vfs_box);
        // SAFETY: `vfs_ptr` is leaked for the lifetime of the process and
        // matches SQLite's `sqlite3_vfs` layout. `OnceLock::get_or_init`
        // ensures this runs at most once across all threads.
        let rc = unsafe { ffi::sqlite3_vfs_register(vfs_ptr, 0) };
        if rc != ffi::SQLITE_OK {
            // SAFETY: registration failed, so SQLite retains no pointer to `vfs_ptr`.
            unsafe { drop(Box::from_raw(vfs_ptr)) };
            return Err(format!("sqlite3_vfs_register failed with code {rc}"));
        }
        Ok(reg)
    });
    match res {
        Ok(reg) => Ok(*reg),
        Err(msg) => Err(StoreError::Sqlite(msg.clone())),
    }
}

#[repr(C)]
struct VfsFileHandle {
    base: ffi::sqlite3_file,
    state: *mut FileState,
}

struct FileState {
    vfs: Arc<dyn VfsDisk>,
    file: Box<dyn VfsFile>,
    path: PathBuf,
    parent: Option<PathBuf>,
    needs_dir_sync: bool,
    delete_on_close: bool,
}

static IO_METHODS: ffi::sqlite3_io_methods = ffi::sqlite3_io_methods {
    iVersion: 1,
    xClose: Some(x_close),
    xRead: Some(x_read),
    xWrite: Some(x_write),
    xTruncate: Some(x_truncate),
    xSync: Some(x_sync),
    xFileSize: Some(x_file_size),
    xLock: Some(x_lock),
    xUnlock: Some(x_unlock),
    xCheckReservedLock: Some(x_check_reserved_lock),
    xFileControl: Some(x_file_control),
    xSectorSize: Some(x_sector_size),
    xDeviceCharacteristics: Some(x_device_characteristics),
    xShmMap: None,
    xShmLock: None,
    xShmBarrier: None,
    xShmUnmap: None,
    xFetch: None,
    xUnfetch: None,
};

fn parse_virtual_path(raw: &str) -> Option<(u64, PathBuf)> {
    let rest = raw.strip_prefix('/')?;
    let slash = rest.find('/')?;
    let id = rest[..slash].parse::<u64>().ok()?;
    let real = &rest[slash..];
    Some((id, PathBuf::from(real)))
}

unsafe fn lookup_slot(
    p_vfs: *mut ffi::sqlite3_vfs,
    z_name: *const c_char,
) -> Option<(Arc<dyn VfsDisk>, PathBuf)> {
    if p_vfs.is_null() || z_name.is_null() {
        return None;
    }
    // SAFETY: `pAppData` points to our leaked `Registry` and is only read via
    // shared `&Registry` (synchronized internally with `Mutex`).
    let reg = unsafe { &*((*p_vfs).pAppData as *const Registry) };
    // SAFETY: SQLite passes a NUL-terminated path string.
    let raw = unsafe { CStr::from_ptr(z_name) }.to_str().ok()?;
    let (id, path) = parse_virtual_path(raw)?;
    let st = reg.state.lock().ok()?;
    let entry = st.slots.get(&id)?;
    Some((entry.vfs.clone(), path))
}

unsafe extern "C" fn x_open(
    p_vfs: *mut ffi::sqlite3_vfs,
    z_name: *const c_char,
    p_file: *mut ffi::sqlite3_file,
    flags: c_int,
    p_out_flags: *mut c_int,
) -> c_int {
    catch_unwind(AssertUnwindSafe(|| {
        if p_file.is_null() {
            return ffi::SQLITE_CANTOPEN;
        }
        // SQLite may pass uninitialized out-memory in `p_file` and requires
        // `pMethods = NULL` on failure so `xClose` is not called. Write fields
        // via raw pointers instead of creating `&mut VfsFileHandle`.
        let handle = p_file.cast::<VfsFileHandle>();
        // SAFETY: `p_file` is valid for writes of `szOsFile == size_of::<VfsFileHandle>()`.
        unsafe {
            (&raw mut (*handle).base.pMethods).write(ptr::null());
            (&raw mut (*handle).state).write(ptr::null_mut());
        }

        let Some((vfs, path)) = (unsafe { lookup_slot(p_vfs, z_name) }) else {
            return ffi::SQLITE_CANTOPEN;
        };

        let create = (flags & ffi::SQLITE_OPEN_CREATE) != 0;
        let excl = (flags & ffi::SQLITE_OPEN_EXCLUSIVE) != 0;
        let read_only = (flags & ffi::SQLITE_OPEN_READONLY) != 0;

        match vfs.open_file(&path, create, excl, read_only) {
            Ok((file, created)) => {
                if !p_out_flags.is_null() {
                    // SAFETY: SQLite passes a valid pointer when non-null.
                    unsafe { *p_out_flags = flags };
                }
                let parent = path.parent().map(Path::to_path_buf);
                let state = Box::new(FileState {
                    vfs,
                    file,
                    path,
                    parent,
                    needs_dir_sync: created,
                    delete_on_close: (flags & ffi::SQLITE_OPEN_DELETEONCLOSE) != 0,
                });
                // SAFETY: `handle` points to our `VfsFileHandle` slot.
                unsafe {
                    (&raw mut (*handle).state).write(Box::into_raw(state));
                    (&raw mut (*handle).base.pMethods).write(&raw const IO_METHODS);
                }
                ffi::SQLITE_OK
            }
            Err(e) if e.kind() == io::ErrorKind::StorageFull => ffi::SQLITE_FULL,
            Err(_) => ffi::SQLITE_CANTOPEN,
        }
    }))
    .unwrap_or(ffi::SQLITE_CANTOPEN)
}

unsafe extern "C" fn x_delete(
    p_vfs: *mut ffi::sqlite3_vfs,
    z_name: *const c_char,
    sync_dir: c_int,
) -> c_int {
    catch_unwind(AssertUnwindSafe(|| {
        let Some((vfs, path)) = (unsafe { lookup_slot(p_vfs, z_name) }) else {
            return ffi::SQLITE_IOERR_DELETE;
        };
        match vfs.delete_file(&path) {
            Ok(()) => {
                if sync_dir != 0
                    && let Some(parent) = path.parent()
                    && let Err(e) = vfs.sync_dir(parent)
                {
                    return if e.kind() == io::ErrorKind::StorageFull {
                        ffi::SQLITE_FULL
                    } else {
                        ffi::SQLITE_IOERR_DIR_FSYNC
                    };
                }
                ffi::SQLITE_OK
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => ffi::SQLITE_IOERR_DELETE_NOENT,
            Err(_) => ffi::SQLITE_IOERR_DELETE,
        }
    }))
    .unwrap_or(ffi::SQLITE_IOERR_DELETE)
}

unsafe extern "C" fn x_access(
    p_vfs: *mut ffi::sqlite3_vfs,
    z_name: *const c_char,
    flags: c_int,
    p_res_out: *mut c_int,
) -> c_int {
    catch_unwind(AssertUnwindSafe(|| {
        if p_res_out.is_null() {
            return ffi::SQLITE_IOERR_ACCESS;
        }
        // SAFETY: checked non-null.
        unsafe { *p_res_out = 0 };
        let Some((vfs, path)) = (unsafe { lookup_slot(p_vfs, z_name) }) else {
            return ffi::SQLITE_IOERR_ACCESS;
        };
        let mode = match flags {
            ffi::SQLITE_ACCESS_READWRITE => VfsAccess::ReadWrite,
            ffi::SQLITE_ACCESS_READ => VfsAccess::Read,
            _ => VfsAccess::Exists,
        };
        match vfs.access(&path, mode) {
            Ok(ok) => {
                // SAFETY: checked non-null.
                unsafe { *p_res_out = c_int::from(ok) };
                ffi::SQLITE_OK
            }
            Err(_) => ffi::SQLITE_IOERR_ACCESS,
        }
    }))
    .unwrap_or(ffi::SQLITE_IOERR_ACCESS)
}

unsafe extern "C" fn x_full_pathname(
    _p_vfs: *mut ffi::sqlite3_vfs,
    z_name: *const c_char,
    n_out: c_int,
    z_out: *mut c_char,
) -> c_int {
    catch_unwind(AssertUnwindSafe(|| {
        if z_name.is_null() || z_out.is_null() || n_out <= 0 {
            return ffi::SQLITE_CANTOPEN;
        }
        // SAFETY: SQLite guarantees `z_name` is a NUL-terminated C string.
        let bytes = unsafe { CStr::from_ptr(z_name) }.to_bytes_with_nul();
        if bytes.len() > n_out as usize {
            return ffi::SQLITE_CANTOPEN;
        }
        // SAFETY: `z_out` has space for `n_out >= bytes.len()` bytes. `ptr::copy`
        // tolerates overlapping buffers.
        unsafe {
            ptr::copy(bytes.as_ptr().cast::<c_char>(), z_out, bytes.len());
        }
        ffi::SQLITE_OK
    }))
    .unwrap_or(ffi::SQLITE_CANTOPEN)
}

unsafe extern "C" fn x_randomness(
    _p_vfs: *mut ffi::sqlite3_vfs,
    n_byte: c_int,
    z_out: *mut c_char,
) -> c_int {
    catch_unwind(AssertUnwindSafe(|| {
        if n_byte <= 0 || z_out.is_null() {
            return 0;
        }
        // SQLite's `sqlite3_randomness()` calls the process-default OS VFS, not
        // this non-default VFS. If anything invokes `xRandomness` directly on
        // this VFS, zero the out-buffer cleanly without fabricating entropy.
        // SAFETY: SQLite passes a buffer of at least `n_byte` bytes.
        unsafe { ptr::write_bytes(z_out.cast::<u8>(), 0, n_byte as usize) };
        0
    }))
    .unwrap_or(0)
}

unsafe extern "C" fn x_sleep(_p_vfs: *mut ffi::sqlite3_vfs, _microseconds: c_int) -> c_int {
    0
}

fn active_now() -> Option<SystemTime> {
    ACTIVE_VFS.with(|cell| cell.borrow().as_ref().map(|vfs| vfs.now()))
}

unsafe extern "C" fn x_current_time(_p_vfs: *mut ffi::sqlite3_vfs, p_time: *mut f64) -> c_int {
    catch_unwind(AssertUnwindSafe(|| {
        if p_time.is_null() {
            return ffi::SQLITE_ERROR;
        }
        let Some(now) = active_now() else {
            debug_assert!(false, "ACTIVE_VFS guard missing during VFS SQLite call");
            return ffi::SQLITE_ERROR;
        };
        let unix_secs = match now.duration_since(UNIX_EPOCH) {
            Ok(d) => d.as_secs_f64(),
            Err(e) => -e.duration().as_secs_f64(),
        };
        let julian = 2_440_587.5 + unix_secs / 86_400.0;
        // SAFETY: checked non-null.
        unsafe { *p_time = julian };
        ffi::SQLITE_OK
    }))
    .unwrap_or(ffi::SQLITE_ERROR)
}

unsafe extern "C" fn x_current_time_int64(
    _p_vfs: *mut ffi::sqlite3_vfs,
    p_time: *mut ffi::sqlite3_int64,
) -> c_int {
    catch_unwind(AssertUnwindSafe(|| {
        if p_time.is_null() {
            return ffi::SQLITE_ERROR;
        }
        let Some(now) = active_now() else {
            debug_assert!(false, "ACTIVE_VFS guard missing during VFS SQLite call");
            return ffi::SQLITE_ERROR;
        };
        let unix_ms: i64 = match now.duration_since(UNIX_EPOCH) {
            Ok(d) => d.as_millis() as i64,
            Err(e) => -(e.duration().as_millis() as i64),
        };
        // Unix epoch 1970-01-01T00:00:00Z in SQLite Julian milliseconds.
        let julian_ms = 210_866_760_000_000_i64.saturating_add(unix_ms);
        // SAFETY: checked non-null.
        unsafe { *p_time = julian_ms };
        ffi::SQLITE_OK
    }))
    .unwrap_or(ffi::SQLITE_ERROR)
}

unsafe extern "C" fn x_get_last_error(
    _p_vfs: *mut ffi::sqlite3_vfs,
    n_buf: c_int,
    z_buf: *mut c_char,
) -> c_int {
    if n_buf > 0 && !z_buf.is_null() {
        // SAFETY: `z_buf` has space for at least 1 byte.
        unsafe { *z_buf = 0 };
    }
    0
}

unsafe fn file_state<'a>(p_file: *mut ffi::sqlite3_file) -> Option<&'a mut FileState> {
    if p_file.is_null() {
        return None;
    }
    // SAFETY: `p_file` was initialized by `x_open` with `IO_METHODS`.
    let handle = unsafe { &mut *p_file.cast::<VfsFileHandle>() };
    if handle.state.is_null() {
        return None;
    }
    // SAFETY: `handle.state` is owned exclusively by this SQLite file handle.
    Some(unsafe { &mut *handle.state })
}

unsafe extern "C" fn x_close(p_file: *mut ffi::sqlite3_file) -> c_int {
    catch_unwind(AssertUnwindSafe(|| {
        if p_file.is_null() {
            return ffi::SQLITE_OK;
        }
        // SAFETY: `p_file` was initialized by `x_open`.
        let handle = unsafe { &mut *p_file.cast::<VfsFileHandle>() };
        let ptr = std::mem::replace(&mut handle.state, ptr::null_mut());
        if !ptr.is_null() {
            // SAFETY: `ptr` came from `Box::into_raw` in `x_open`. Always drop
            // even if the simulated machine life is already dead.
            let state = unsafe { Box::from_raw(ptr) };
            if state.delete_on_close {
                let _ = state.vfs.delete_file(&state.path);
            }
        }
        ffi::SQLITE_OK
    }))
    .unwrap_or(ffi::SQLITE_IOERR_CLOSE)
}

unsafe extern "C" fn x_read(
    p_file: *mut ffi::sqlite3_file,
    z_buf: *mut c_void,
    i_amt: c_int,
    i_ofst: ffi::sqlite3_int64,
) -> c_int {
    catch_unwind(AssertUnwindSafe(|| {
        if i_amt <= 0 {
            return ffi::SQLITE_OK;
        }
        if z_buf.is_null() || i_ofst < 0 {
            return ffi::SQLITE_IOERR_READ;
        }
        let Some(state) = (unsafe { file_state(p_file) }) else {
            return ffi::SQLITE_IOERR_READ;
        };
        let len = i_amt as usize;
        // SQLite may pass an uninitialized out-buffer; zero it before forming
        // `&mut [u8]` (which also satisfies SQLite's short-read zero-fill rule).
        // SAFETY: `z_buf` is non-null and valid for `len` bytes.
        unsafe { ptr::write_bytes(z_buf.cast::<u8>(), 0, len) };
        // SAFETY: `z_buf` is now initialized for `len` bytes.
        let buf = unsafe { slice::from_raw_parts_mut(z_buf.cast::<u8>(), len) };
        let mut total = 0usize;
        while total < buf.len() {
            match state
                .file
                .read_at(i_ofst as u64 + total as u64, &mut buf[total..])
            {
                Ok(0) => break,
                Ok(n) => total += n,
                Err(_) => return ffi::SQLITE_IOERR_READ,
            }
        }
        if total < buf.len() {
            return ffi::SQLITE_IOERR_SHORT_READ;
        }
        ffi::SQLITE_OK
    }))
    .unwrap_or(ffi::SQLITE_IOERR_READ)
}

unsafe extern "C" fn x_write(
    p_file: *mut ffi::sqlite3_file,
    z_buf: *const c_void,
    i_amt: c_int,
    i_ofst: ffi::sqlite3_int64,
) -> c_int {
    catch_unwind(AssertUnwindSafe(|| {
        if i_amt <= 0 {
            return ffi::SQLITE_OK;
        }
        if z_buf.is_null() || i_ofst < 0 {
            return ffi::SQLITE_IOERR_WRITE;
        }
        let Some(state) = (unsafe { file_state(p_file) }) else {
            return ffi::SQLITE_IOERR_WRITE;
        };
        // SAFETY: `i_amt > 0` and `z_buf` is non-null.
        let data = unsafe { slice::from_raw_parts(z_buf.cast::<u8>(), i_amt as usize) };
        match state.file.write_at(i_ofst as u64, data) {
            Ok(()) => ffi::SQLITE_OK,
            Err(e) if e.kind() == io::ErrorKind::StorageFull => ffi::SQLITE_FULL,
            Err(_) => ffi::SQLITE_IOERR_WRITE,
        }
    }))
    .unwrap_or(ffi::SQLITE_IOERR_WRITE)
}

unsafe extern "C" fn x_truncate(p_file: *mut ffi::sqlite3_file, size: ffi::sqlite3_int64) -> c_int {
    catch_unwind(AssertUnwindSafe(|| {
        if size < 0 {
            return ffi::SQLITE_IOERR_TRUNCATE;
        }
        let Some(state) = (unsafe { file_state(p_file) }) else {
            return ffi::SQLITE_IOERR_TRUNCATE;
        };
        match state.file.set_len(size as u64) {
            Ok(()) => ffi::SQLITE_OK,
            Err(e) if e.kind() == io::ErrorKind::StorageFull => ffi::SQLITE_FULL,
            Err(_) => ffi::SQLITE_IOERR_TRUNCATE,
        }
    }))
    .unwrap_or(ffi::SQLITE_IOERR_TRUNCATE)
}

unsafe extern "C" fn x_sync(p_file: *mut ffi::sqlite3_file, _flags: c_int) -> c_int {
    catch_unwind(AssertUnwindSafe(|| {
        let Some(state) = (unsafe { file_state(p_file) }) else {
            return ffi::SQLITE_IOERR_FSYNC;
        };
        // Sync file contents FIRST (matching POSIX and SQLite's `unixSync`), so
        // a newly created DB file is never made durably visible at 0 bytes in
        // its parent directory before its initial pages are durable.
        if let Err(e) = state.file.sync() {
            return if e.kind() == io::ErrorKind::StorageFull {
                ffi::SQLITE_FULL
            } else {
                ffi::SQLITE_IOERR_FSYNC
            };
        }
        if state.needs_dir_sync {
            if let Some(parent) = &state.parent
                && let Err(e) = state.vfs.sync_dir(parent)
            {
                return if e.kind() == io::ErrorKind::StorageFull {
                    ffi::SQLITE_FULL
                } else {
                    ffi::SQLITE_IOERR_DIR_FSYNC
                };
            }
            // Clear only after `sync_dir` succeeds so a retried sync retries it.
            state.needs_dir_sync = false;
        }
        ffi::SQLITE_OK
    }))
    .unwrap_or(ffi::SQLITE_IOERR_FSYNC)
}

unsafe extern "C" fn x_file_size(
    p_file: *mut ffi::sqlite3_file,
    p_size: *mut ffi::sqlite3_int64,
) -> c_int {
    catch_unwind(AssertUnwindSafe(|| {
        if p_size.is_null() {
            return ffi::SQLITE_IOERR_FSTAT;
        }
        let Some(state) = (unsafe { file_state(p_file) }) else {
            return ffi::SQLITE_IOERR_FSTAT;
        };
        match state.file.file_size() {
            Ok(len) => {
                // SAFETY: checked non-null.
                unsafe { *p_size = len as i64 };
                ffi::SQLITE_OK
            }
            Err(_) => ffi::SQLITE_IOERR_FSTAT,
        }
    }))
    .unwrap_or(ffi::SQLITE_IOERR_FSTAT)
}

// Double-open refusal is enforced at registration time in `VfsSlot::register`.
unsafe extern "C" fn x_lock(_p_file: *mut ffi::sqlite3_file, _level: c_int) -> c_int {
    ffi::SQLITE_OK
}

unsafe extern "C" fn x_unlock(_p_file: *mut ffi::sqlite3_file, _level: c_int) -> c_int {
    ffi::SQLITE_OK
}

unsafe extern "C" fn x_check_reserved_lock(
    _p_file: *mut ffi::sqlite3_file,
    p_res_out: *mut c_int,
) -> c_int {
    if !p_res_out.is_null() {
        // SAFETY: checked non-null.
        unsafe { *p_res_out = 0 };
    }
    ffi::SQLITE_OK
}

unsafe extern "C" fn x_file_control(
    _p_file: *mut ffi::sqlite3_file,
    _op: c_int,
    _p_arg: *mut c_void,
) -> c_int {
    ffi::SQLITE_NOTFOUND
}

unsafe extern "C" fn x_sector_size(_p_file: *mut ffi::sqlite3_file) -> c_int {
    SECTOR_SIZE
}

unsafe extern "C" fn x_device_characteristics(_p_file: *mut ffi::sqlite3_file) -> c_int {
    // Matches SQLite's default on real POSIX filesystems and `MemDisk`'s torn
    // write guarantee: `MemDisk::write_at` only modifies bytes inside
    // `[offset..offset + bytes.len()]` and never corrupts untouched bytes in
    // the same sector, so WAL frame sizes match `Native` byte-for-byte.
    ffi::SQLITE_IOCAP_POWERSAFE_OVERWRITE
}
