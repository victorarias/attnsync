//! Reads a database that is not ours: the index of the Go engine.

use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::path::Path;

use rusqlite::{Connection, OpenFlags};
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

use crate::store::map_sqlite_err;
use crate::types::StoreError;
use crate::vfs::{ActiveVfsGuard, DbBackend, VFS_NAME, VfsSlot};

/// Reads the database at `path`, a private copy: SQLite takes what is in its `-wal` into the
/// file. The whole file is checked first, so a damaged page is an error and not other rows.
///
/// On a real disk it runs in a thread of its own, which is on `tracker` and stops soon after
/// `cancel`.
pub async fn read_copy<T: Send + 'static>(
    path: &Path,
    backend: DbBackend,
    tracker: &TaskTracker,
    cancel: CancellationToken,
    read: impl FnOnce(&Connection) -> rusqlite::Result<T> + Send + 'static,
) -> Result<T, StoreError> {
    match backend {
        DbBackend::Native => {
            let (path, on_tracker) = (path.to_owned(), tracker.token());
            let (tx, rx) = oneshot::channel();
            #[expect(
                clippy::disallowed_methods,
                reason = "SQLite blocks, and tokio's blocking pool is not on the tracker"
            )]
            let started = std::thread::Builder::new()
                .name("attnsync-go-index".into())
                .spawn(move || {
                    let _on_tracker = on_tracker;
                    let done = catch_unwind(AssertUnwindSafe(|| {
                        let conn = Connection::open_with_flags(&path, FLAGS);
                        conn.and_then(|mut conn| {
                            conn.progress_handler(1_000, Some(move || cancel.is_cancelled()))?;
                            check_and_read(&conn, read)
                        })
                    }));
                    let _ = tx.send(done);
                });
            started.map_err(StoreError::Io)?;
            let done = rx.await.map_err(|_| StoreError::Closed)?;
            done.unwrap_or_else(|panic| resume_unwind(panic))
                .map_err(map_sqlite_err)
        }
        DbBackend::Vfs(vfs) => {
            vfs.delay().await;
            let slot = VfsSlot::register(vfs.clone(), path)?;
            let _guard = ActiveVfsGuard::enter(vfs);
            let conn = Connection::open_with_flags_and_vfs(slot.virtual_path(), FLAGS, VFS_NAME);
            let done = conn.and_then(|conn| check_and_read(&conn, read));
            done.map_err(map_sqlite_err)
        }
    }
}

const FLAGS: OpenFlags = OpenFlags::SQLITE_OPEN_READ_WRITE.union(OpenFlags::SQLITE_OPEN_NOFOLLOW);

fn check_and_read<T>(
    conn: &Connection,
    read: impl FnOnce(&Connection) -> rusqlite::Result<T>,
) -> rusqlite::Result<T> {
    // With the lock to itself, SQLite needs no shared memory beside the file.
    conn.pragma_update(None, "locking_mode", "EXCLUSIVE")?;
    let found: String = conn.query_row("PRAGMA quick_check(1)", [], |r| r.get(0))?;
    if found != "ok" {
        let damaged = rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_CORRUPT);
        return Err(rusqlite::Error::SqliteFailure(damaged, Some(found)));
    }
    read(conn)
}
