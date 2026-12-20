// Conversion of internal/db/sqlite/db_open.go.

use std::collections::HashMap;
use std::ops::Deref;
use std::sync::{Arc, LazyLock, Weak};
use std::time::Duration;

use go::errors::Error;
use go::iter::Seq;
use go::slog::Logger;
use go::time::Time;
use parking_lot::RwLock;
use protocol::{DeviceID, FileInfo, IndexID};

use crate::basedb::{APPLICATION_ID_MAIN, BaseDB, open_base};
use crate::db_update::wrap;
use crate::folderdb_open::{FolderDB, open_folder_db_for_migration, open_folder_db_with_logger};

/// maxIdleConns is set so that most db operations will usually fit
/// within one of those connections and hence use their persistent page
/// cache. Additional connections on top of these will allocate their own
/// page cache (same as any other), but it will be deallocated on
/// connection close.
pub(crate) const MAX_IDLE_CONNS: usize = 4;

const MIN_DELETE_RETENTION: Duration = Duration::from_secs(24 * 60 * 60);

/// maxOpenConns is sized for handling spikes. The primary driver is the
/// Copiers folder option which may result in up to 2*NumCPU concurrent
/// iterations. We reserve additional space on top of this to serve
/// additional operations, some of which may be reentrant (queries within
/// iterators) without deadlock.
pub(crate) static MAX_OPEN_CONNS: LazyLock<usize> = LazyLock::new(|| {
    let num_cpu = std::thread::available_parallelism().map_or(1, |n| n.get());
    16.max(4 * num_cpu)
});

pub(crate) type FolderDBOpener =
    Box<dyn Fn(&str, &str, Duration) -> Result<FolderDB, Error> + Send + Sync>;

pub struct DB {
    base_db: BaseDB,

    pub(crate) path_base: String,
    pub(crate) delete_retention: Duration,

    pub(crate) sl: Logger,
    pub(crate) folder_dbs: RwLock<HashMap<String, Arc<FolderDB>>>,
    pub(crate) folder_db_opener: FolderDBOpener,

    /// The `Arc` this DB lives in, for `service`, which keeps the DB.
    this: Weak<DB>,
}

impl Deref for DB {
    type Target = BaseDB;
    fn deref(&self) -> &BaseDB {
        &self.base_db
    }
}

/// What the options of `open` set. Go's options modify the `*DB` being
/// opened; here they modify these settings, which `open` then uses.
#[derive(Default)]
pub struct OpenSettings {
    sl: Option<Logger>,
    delete_retention: Duration,
}

/// Go's `sqlite.Option` (renamed, as `Option` is Rust's).
pub type DBOption = Box<dyn Fn(&mut OpenSettings)>;

pub fn with_logger(logger: Logger) -> DBOption {
    Box::new(move |s: &mut OpenSettings| s.sl = Some(slogutil::logger(Some(&logger))))
}

pub fn with_delete_retention(d: Duration) -> DBOption {
    Box::new(move |s: &mut OpenSettings| {
        if d.is_zero() {
            s.delete_retention = Duration::ZERO;
        } else {
            s.delete_retention = d.max(MIN_DELETE_RETENTION);
        }
    })
}

pub fn open(path: &str, opts: &[DBOption]) -> Result<Arc<DB>, Error> {
    crate::debug::init();

    let mut settings = OpenSettings::default();
    for opt in opts {
        opt(&mut settings);
    }
    let pragmas = vec![
        "journal_mode = WAL".to_string(),
        "optimize = 0x10002".to_string(),
        "auto_vacuum = INCREMENTAL".to_string(),
        format!("application_id = {APPLICATION_ID_MAIN}"),
    ];
    let schemas = ["sql/schema/common/*", "sql/schema/main/*"];
    let migrations = ["sql/migrations/common/*", "sql/migrations/main/*"];

    mkdir_all(path);

    let main_path = go::filepath::join(&[path, "main.db"]);
    let main_base = open_base(
        &main_path,
        *MAX_OPEN_CONNS,
        MAX_IDLE_CONNS,
        &pragmas,
        &schemas,
        &migrations,
        settings.sl.as_ref(),
    )?;

    let opener_sl = settings.sl.clone();
    let db = Arc::new_cyclic(|this| DB {
        sl: slogutil::logger(settings.sl.as_ref()),
        path_base: path.to_string(),
        delete_retention: settings.delete_retention,
        base_db: main_base,
        folder_dbs: RwLock::new(HashMap::new()),
        folder_db_opener: Box::new(move |folder: &str, path: &str, retention: Duration| {
            open_folder_db_with_logger(folder, path, retention, opener_sl.as_ref())
        }),
        this: this.clone(),
    });

    if let Err(err) = db.clean_dropped_folders() {
        slogutil::logger(Some(&db.sl))
            .warn("Failed to clean dropped folders", &[slogutil::error(err)]);
    }

    db.start_folder_databases().map_err(|err| wrap!(err))?;

    Ok(db)
}

/// Open the database with options suitable for the migration inserts. This
/// is not a safe mode of operation for normal processing, use only for bulk
/// inserts with a close afterwards.
pub fn open_for_migration(path: &str) -> Result<Arc<DB>, Error> {
    crate::debug::init();

    let pragmas = vec![
        "journal_mode = OFF".to_string(),
        "foreign_keys = 0".to_string(),
        "synchronous = 0".to_string(),
        "locking_mode = EXCLUSIVE".to_string(),
        format!("application_id = {APPLICATION_ID_MAIN}"),
    ];
    let schemas = ["sql/schema/common/*", "sql/schema/main/*"];
    let migrations = ["sql/migrations/common/*", "sql/migrations/main/*"];

    mkdir_all(path);

    let main_path = go::filepath::join(&[path, "main.db"]);
    let main_base = open_base(&main_path, 1, 1, &pragmas, &schemas, &migrations, None)?;

    let db = Arc::new_cyclic(|this| DB {
        sl: slogutil::logger(None),
        path_base: path.to_string(),
        delete_retention: Duration::ZERO,
        base_db: main_base,
        folder_dbs: RwLock::new(HashMap::new()),
        folder_db_opener: Box::new(open_folder_db_for_migration),
        this: this.clone(),
    });

    if let Err(err) = db.clean_dropped_folders() {
        slogutil::logger(Some(&db.sl))
            .warn("Failed to clean dropped folders", &[slogutil::error(err)]);
    }

    Ok(db)
}

/// Go's `os.MkdirAll(path, 0o700)`, error ignored.
fn mkdir_all(path: &str) {
    use std::os::unix::fs::DirBuilderExt;
    let _ = std::fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(path);
}

impl DB {
    pub fn close(&self) -> Result<(), Error> {
        let mut folder_dbs = self.folder_dbs.write();
        for (_, fdb) in folder_dbs.drain() {
            let _ = fdb.close();
        }
        self.base_db.close().map_err(|err| wrap!(err))
    }

    /// The `Arc` holding this DB.
    pub(crate) fn arc(&self) -> Arc<DB> {
        self.this.upgrade().expect("DB is alive while borrowed")
    }
}

// Go's `var _ db.DB = (*DB)(nil)`: the interface, delegating to the
// methods in db_folderdb.rs, db_update.rs and db_service.rs.
impl db::DB for DB {
    fn service(&self, maintenance_interval: Duration) -> Arc<dyn db::DBService> {
        DB::service(self, maintenance_interval)
    }
    fn update(
        &self,
        folder: &str,
        device: DeviceID,
        fs: &[FileInfo],
        opts: &[db::UpdateOption],
    ) -> Result<(), Error> {
        DB::update(self, folder, device, fs, opts)
    }
    fn close(&self) -> Result<(), Error> {
        DB::close(self)
    }
    fn get_device_file(
        &self,
        folder: &str,
        device: DeviceID,
        file: &str,
    ) -> Result<Option<FileInfo>, Error> {
        DB::get_device_file(self, folder, device, file)
    }
    fn get_global_availability(&self, folder: &str, file: &str) -> Result<Vec<DeviceID>, Error> {
        DB::get_global_availability(self, folder, file)
    }
    fn get_global_file(&self, folder: &str, file: &str) -> Result<Option<FileInfo>, Error> {
        DB::get_global_file(self, folder, file)
    }
    fn all_global_files(&self, folder: &str) -> (Seq<'_, db::FileMetadata>, db::ErrFn<'_>) {
        DB::all_global_files(self, folder)
    }
    fn all_global_files_prefix(
        &self,
        folder: &str,
        prefix: &str,
    ) -> (Seq<'_, db::FileMetadata>, db::ErrFn<'_>) {
        DB::all_global_files_prefix(self, folder, prefix)
    }
    fn all_local_files(
        &self,
        folder: &str,
        device: DeviceID,
    ) -> (Seq<'_, FileInfo>, db::ErrFn<'_>) {
        DB::all_local_files(self, folder, device)
    }
    fn all_local_files_by_sequence(
        &self,
        folder: &str,
        device: DeviceID,
        start_seq: i64,
        limit: i64,
    ) -> (Seq<'_, FileInfo>, db::ErrFn<'_>) {
        DB::all_local_files_by_sequence(self, folder, device, start_seq, limit)
    }
    fn all_local_files_with_prefix(
        &self,
        folder: &str,
        device: DeviceID,
        prefix: &str,
    ) -> (Seq<'_, FileInfo>, db::ErrFn<'_>) {
        DB::all_local_files_with_prefix(self, folder, device, prefix)
    }
    fn all_local_files_with_blocks_hash(
        &self,
        folder: &str,
        h: &[u8],
    ) -> (Seq<'_, db::FileMetadata>, db::ErrFn<'_>) {
        DB::all_local_files_with_blocks_hash(self, folder, h)
    }
    fn all_needed_global_files(
        &self,
        folder: &str,
        device: DeviceID,
        order: config::PullOrder,
        limit: i64,
        offset: i64,
    ) -> (Seq<'_, FileInfo>, db::ErrFn<'_>) {
        DB::all_needed_global_files(self, folder, device, order, limit, offset)
    }
    fn all_local_blocks_with_hash(
        &self,
        folder: &str,
        hash: &[u8],
    ) -> (Seq<'_, db::BlockMapEntry>, db::ErrFn<'_>) {
        DB::all_local_blocks_with_hash(self, folder, hash)
    }
    fn drop_block_index(&self, folder: &str) -> Result<(), Error> {
        DB::drop_block_index(self, folder)
    }
    fn populate_block_index(&self, folder: &str) -> Result<(), Error> {
        DB::populate_block_index(self, folder)
    }
    fn drop_all_files(&self, folder: &str, device: DeviceID) -> Result<(), Error> {
        DB::drop_all_files(self, folder, device)
    }
    fn drop_folder_device(&self, folder: &str, device: DeviceID) -> Result<(), Error> {
        DB::drop_folder_device(self, folder, device)
    }
    fn drop_device(&self, device: DeviceID) -> Result<(), Error> {
        DB::drop_device(self, device)
    }
    fn drop_files_named(
        &self,
        folder: &str,
        device: DeviceID,
        names: &[String],
    ) -> Result<(), Error> {
        DB::drop_files_named(self, folder, device, names)
    }
    fn drop_folder(&self, folder: &str) -> Result<(), Error> {
        DB::drop_folder(self, folder)
    }
    fn get_device_sequence(&self, folder: &str, device: DeviceID) -> Result<i64, Error> {
        DB::get_device_sequence(self, folder, device)
    }
    fn list_folders(&self) -> Result<Vec<String>, Error> {
        DB::list_folders(self)
    }
    fn list_devices_for_folder(&self, folder: &str) -> Result<Vec<DeviceID>, Error> {
        DB::list_devices_for_folder(self, folder)
    }
    fn remote_sequences(&self, folder: &str) -> Result<HashMap<DeviceID, i64>, Error> {
        DB::remote_sequences(self, folder)
    }
    fn count_global(&self, folder: &str) -> Result<db::Counts, Error> {
        DB::count_global(self, folder)
    }
    fn count_local(&self, folder: &str, device: DeviceID) -> Result<db::Counts, Error> {
        DB::count_local(self, folder, device)
    }
    fn count_need(&self, folder: &str, device: DeviceID) -> Result<db::Counts, Error> {
        DB::count_need(self, folder, device)
    }
    fn count_receive_only_changed(&self, folder: &str) -> Result<db::Counts, Error> {
        DB::count_receive_only_changed(self, folder)
    }
    fn drop_all_index_ids(&self) -> Result<(), Error> {
        DB::drop_all_index_ids(self)
    }
    fn get_index_id(&self, folder: &str, device: DeviceID) -> Result<IndexID, Error> {
        DB::get_index_id(self, folder, device)
    }
    fn set_index_id(&self, folder: &str, device: DeviceID, id: IndexID) -> Result<(), Error> {
        DB::set_index_id(self, folder, device, id)
    }
    fn delete_mtime(&self, folder: &str, name: &str) -> Result<(), Error> {
        DB::delete_mtime(self, folder, name)
    }
    fn get_mtime(&self, folder: &str, name: &str) -> (Time, Time) {
        DB::get_mtime(self, folder, name)
    }
    fn put_mtime(
        &self,
        folder: &str,
        name: &str,
        ondisk: Time,
        virtual_: Time,
    ) -> Result<(), Error> {
        DB::put_mtime(self, folder, name, ondisk, virtual_)
    }
}
