// Conversion of internal/db/sqlite/db_folderdb.go.

use std::collections::HashMap;
use std::io::Write;
use std::sync::{Arc, LazyLock};

use db::{BlockMapEntry, Counts, ErrFn, FileMetadata, UpdateOption, UpdateOptions};
use go::errors::{self, Error};
use go::iter::Seq;
use go::time::Time;
use protocol::{DeviceID, FileInfo, IndexID};

use crate::db_open::DB;
use crate::db_update::wrap;
use crate::folderdb_open::FolderDB;

pub(crate) static ERR_NO_SUCH_FOLDER: LazyLock<Error> =
    LazyLock::new(|| errors::new("no such folder"));

fn empty_seq<T: 'static>() -> Seq<'static, T> {
    Box::new(|_| {})
}

impl DB {
    pub(crate) fn get_folder_db(&self, folder: &str, create: bool) -> Result<Arc<FolderDB>, Error> {
        // Check for an already open database
        if let Some(fdb) = self.folder_dbs.read().get(folder) {
            return Ok(fdb.clone());
        }

        // Check for an existing database. If we're not supposed to create the
        // folder, we don't move on if it doesn't already have a database name.
        let dbns: Option<String> = match self
            .stmt(
                "
		SELECT database_name FROM folders
		WHERE folder_id = ?
	",
            )
            .get::<Option<String>>([folder])
        {
            Ok(v) => v,
            Err(err) if errors::is(&err, &db::ERR_NO_ROWS) => None,
            Err(err) => return Err(wrap!(err)),
        };

        let mut db_name = dbns.unwrap_or_default();
        if db_name.is_empty() && !create {
            return Err(ERR_NO_SUCH_FOLDER.clone());
        }

        // Create a folder ID and database if it does not already exist
        let mut folder_dbs = self.folder_dbs.write();
        if let Some(fdb) = folder_dbs.get(folder) {
            return Ok(fdb.clone());
        }

        if db_name.is_empty() {
            // First time we want to access this folder, need to create a new
            // folder ID

            let _update = self.update_lock.lock();

            let idx = self.folder_idx_locked(folder).map_err(|err| wrap!(err))?;

            // The database name is the folder index ID and a random slug.
            let slug = rand::string(8).to_lowercase();
            db_name = format!("folder.{idx:04x}-{slug}.db");
            self.stmt("UPDATE folders SET database_name = ? WHERE idx = ?")
                .exec(rusqlite::params![db_name, idx])
                .map_err(|err| wrap!(err, "set name"))?;
        }

        slogutil::logger(Some(&self.sl)).debug(
            "Folder database opened",
            &[
                go::attr!("folder", folder),
                go::attr!("db", db_name.as_str()),
            ],
        );
        let mut path = db_name.clone();
        if !go::filepath::is_abs(&path) {
            path = go::filepath::join(&[self.path_base.as_str(), db_name.as_str()]);
        }
        let fdb = (self.folder_db_opener)(folder, &path, self.delete_retention)
            .map_err(|err| wrap!(err))?;
        let fdb = Arc::new(fdb);
        folder_dbs.insert(folder.to_string(), fdb.clone());
        Ok(fdb)
    }

    pub fn update(
        &self,
        folder: &str,
        device: DeviceID,
        fs: &[FileInfo],
        opts: &[UpdateOption],
    ) -> Result<(), Error> {
        let fdb = self.get_folder_db(folder, true)?;
        let mut options = UpdateOptions::default();
        for o in opts {
            o(&mut options);
        }
        fdb.update(device, fs, options)
    }

    pub fn drop_block_index(&self, folder: &str) -> Result<(), Error> {
        let fdb = match self.get_folder_db(folder, false) {
            Err(err) if go::errors::is(&err, &ERR_NO_SUCH_FOLDER) => return Ok(()),
            Err(err) => return Err(err),
            Ok(fdb) => fdb,
        };
        fdb.drop_block_index()
    }

    pub fn populate_block_index(&self, folder: &str) -> Result<(), Error> {
        let fdb = self.get_folder_db(folder, true)?;
        fdb.populate_block_index()
    }

    pub fn get_device_file(
        &self,
        folder: &str,
        device: DeviceID,
        file: &str,
    ) -> Result<Option<FileInfo>, Error> {
        let fdb = match self.get_folder_db(folder, false) {
            Err(err) if go::errors::is(&err, &ERR_NO_SUCH_FOLDER) => return Ok(None),
            Err(err) => return Err(err),
            Ok(fdb) => fdb,
        };
        fdb.get_device_file(device, file)
    }

    pub fn get_global_availability(
        &self,
        folder: &str,
        file: &str,
    ) -> Result<Vec<DeviceID>, Error> {
        let fdb = match self.get_folder_db(folder, false) {
            Err(err) if go::errors::is(&err, &ERR_NO_SUCH_FOLDER) => return Ok(Vec::new()),
            Err(err) => return Err(err),
            Ok(fdb) => fdb,
        };
        fdb.get_global_availability(file)
    }

    pub fn get_global_file(&self, folder: &str, file: &str) -> Result<Option<FileInfo>, Error> {
        let fdb = match self.get_folder_db(folder, false) {
            Err(err) if go::errors::is(&err, &ERR_NO_SUCH_FOLDER) => return Ok(None),
            Err(err) => return Err(err),
            Ok(fdb) => fdb,
        };
        fdb.get_global_file(file)
    }

    pub fn all_global_files(&self, folder: &str) -> (Seq<'static, FileMetadata>, ErrFn<'static>) {
        match self.get_folder_db(folder, false) {
            Err(err) if go::errors::is(&err, &ERR_NO_SUCH_FOLDER) => {
                (empty_seq(), Box::new(|| Ok(())))
            }
            Err(err) => (empty_seq(), Box::new(move || Err(err))),
            Ok(fdb) => fdb.all_global_files(),
        }
    }

    pub fn all_global_files_prefix(
        &self,
        folder: &str,
        prefix: &str,
    ) -> (Seq<'static, FileMetadata>, ErrFn<'static>) {
        match self.get_folder_db(folder, false) {
            Err(err) if go::errors::is(&err, &ERR_NO_SUCH_FOLDER) => {
                (empty_seq(), Box::new(|| Ok(())))
            }
            Err(err) => (empty_seq(), Box::new(move || Err(err))),
            Ok(fdb) => fdb.all_global_files_prefix(prefix),
        }
    }

    pub fn all_local_blocks_with_hash(
        &self,
        folder: &str,
        hash: &[u8],
    ) -> (Seq<'static, BlockMapEntry>, ErrFn<'static>) {
        match self.get_folder_db(folder, false) {
            Err(err) if go::errors::is(&err, &ERR_NO_SUCH_FOLDER) => {
                (empty_seq(), Box::new(|| Ok(())))
            }
            Err(err) => (empty_seq(), Box::new(move || Err(err))),
            Ok(fdb) => fdb.all_local_blocks_with_hash(hash),
        }
    }

    pub fn all_local_files(
        &self,
        folder: &str,
        device: DeviceID,
    ) -> (Seq<'static, FileInfo>, ErrFn<'static>) {
        match self.get_folder_db(folder, false) {
            Err(err) if go::errors::is(&err, &ERR_NO_SUCH_FOLDER) => {
                (empty_seq(), Box::new(|| Ok(())))
            }
            Err(err) => (empty_seq(), Box::new(move || Err(err))),
            Ok(fdb) => fdb.all_local_files(device),
        }
    }

    pub fn all_local_files_by_sequence(
        &self,
        folder: &str,
        device: DeviceID,
        start_seq: i64,
        limit: i64,
    ) -> (Seq<'static, FileInfo>, ErrFn<'static>) {
        match self.get_folder_db(folder, false) {
            Err(err) if go::errors::is(&err, &ERR_NO_SUCH_FOLDER) => {
                (empty_seq(), Box::new(|| Ok(())))
            }
            Err(err) => (empty_seq(), Box::new(move || Err(err))),
            Ok(fdb) => fdb.all_local_files_by_sequence(device, start_seq, limit),
        }
    }

    pub fn all_local_files_with_prefix(
        &self,
        folder: &str,
        device: DeviceID,
        prefix: &str,
    ) -> (Seq<'static, FileInfo>, ErrFn<'static>) {
        match self.get_folder_db(folder, false) {
            Err(err) if go::errors::is(&err, &ERR_NO_SUCH_FOLDER) => {
                (empty_seq(), Box::new(|| Ok(())))
            }
            Err(err) => (empty_seq(), Box::new(move || Err(err))),
            Ok(fdb) => fdb.all_local_files_with_prefix(device, prefix),
        }
    }

    pub fn all_local_files_with_blocks_hash(
        &self,
        folder: &str,
        h: &[u8],
    ) -> (Seq<'static, FileMetadata>, ErrFn<'static>) {
        match self.get_folder_db(folder, false) {
            Err(err) if go::errors::is(&err, &ERR_NO_SUCH_FOLDER) => {
                (empty_seq(), Box::new(|| Ok(())))
            }
            Err(err) => (empty_seq(), Box::new(move || Err(err))),
            Ok(fdb) => fdb.all_local_files_with_blocks_hash(h),
        }
    }

    pub fn all_needed_global_files(
        &self,
        folder: &str,
        device: DeviceID,
        order: config::PullOrder,
        limit: i64,
        offset: i64,
    ) -> (Seq<'static, FileInfo>, ErrFn<'static>) {
        match self.get_folder_db(folder, false) {
            Err(err) if go::errors::is(&err, &ERR_NO_SUCH_FOLDER) => {
                (empty_seq(), Box::new(|| Ok(())))
            }
            Err(err) => (empty_seq(), Box::new(move || Err(err))),
            Ok(fdb) => fdb.all_needed_global_files(device, order, limit, offset),
        }
    }

    pub fn drop_all_files(&self, folder: &str, device: DeviceID) -> Result<(), Error> {
        let fdb = match self.get_folder_db(folder, false) {
            Err(err) if go::errors::is(&err, &ERR_NO_SUCH_FOLDER) => return Ok(()),
            Err(err) => return Err(err),
            Ok(fdb) => fdb,
        };
        fdb.drop_all_files(device)
    }

    pub fn drop_folder_device(&self, folder: &str, device: DeviceID) -> Result<(), Error> {
        let fdb = match self.get_folder_db(folder, false) {
            Err(err) if go::errors::is(&err, &ERR_NO_SUCH_FOLDER) => return Ok(()),
            Err(err) => return Err(err),
            Ok(fdb) => fdb,
        };
        fdb.drop_device(device)
    }

    pub fn drop_files_named(
        &self,
        folder: &str,
        device: DeviceID,
        names: &[String],
    ) -> Result<(), Error> {
        let fdb = match self.get_folder_db(folder, false) {
            Err(err) if go::errors::is(&err, &ERR_NO_SUCH_FOLDER) => return Ok(()),
            Err(err) => return Err(err),
            Ok(fdb) => fdb,
        };
        fdb.drop_files_named(device, names)
    }

    pub fn list_devices_for_folder(&self, folder: &str) -> Result<Vec<DeviceID>, Error> {
        let fdb = match self.get_folder_db(folder, false) {
            Err(err) if go::errors::is(&err, &ERR_NO_SUCH_FOLDER) => return Ok(Vec::new()),
            Err(err) => return Err(err),
            Ok(fdb) => fdb,
        };
        fdb.list_devices_for_folder()
    }

    pub fn remote_sequences(&self, folder: &str) -> Result<HashMap<DeviceID, i64>, Error> {
        let fdb = match self.get_folder_db(folder, false) {
            Err(err) if go::errors::is(&err, &ERR_NO_SUCH_FOLDER) => return Ok(HashMap::new()),
            Err(err) => return Err(err),
            Ok(fdb) => fdb,
        };
        fdb.remote_sequences()
    }

    pub fn count_global(&self, folder: &str) -> Result<Counts, Error> {
        let fdb = match self.get_folder_db(folder, false) {
            Err(err) if go::errors::is(&err, &ERR_NO_SUCH_FOLDER) => return Ok(Counts::default()),
            Err(err) => return Err(err),
            Ok(fdb) => fdb,
        };
        fdb.count_global()
    }

    pub fn count_local(&self, folder: &str, device: DeviceID) -> Result<Counts, Error> {
        let fdb = match self.get_folder_db(folder, false) {
            Err(err) if go::errors::is(&err, &ERR_NO_SUCH_FOLDER) => return Ok(Counts::default()),
            Err(err) => return Err(err),
            Ok(fdb) => fdb,
        };
        fdb.count_local(device)
    }

    pub fn count_need(&self, folder: &str, device: DeviceID) -> Result<Counts, Error> {
        let fdb = match self.get_folder_db(folder, false) {
            Err(err) if go::errors::is(&err, &ERR_NO_SUCH_FOLDER) => return Ok(Counts::default()),
            Err(err) => return Err(err),
            Ok(fdb) => fdb,
        };
        fdb.count_need(device)
    }

    pub fn count_receive_only_changed(&self, folder: &str) -> Result<Counts, Error> {
        let fdb = match self.get_folder_db(folder, false) {
            Err(err) if go::errors::is(&err, &ERR_NO_SUCH_FOLDER) => return Ok(Counts::default()),
            Err(err) => return Err(err),
            Ok(fdb) => fdb,
        };
        fdb.count_receive_only_changed()
    }

    pub fn drop_all_index_ids(&self) -> Result<(), Error> {
        self.for_each_folder(&mut |fdb| fdb.drop_all_index_ids())
    }

    pub fn get_index_id(&self, folder: &str, device: DeviceID) -> Result<IndexID, Error> {
        let fdb = self.get_folder_db(folder, true)?;
        fdb.get_index_id(device)
    }

    pub fn set_index_id(&self, folder: &str, device: DeviceID, id: IndexID) -> Result<(), Error> {
        let fdb = self.get_folder_db(folder, true)?;
        fdb.set_index_id(device, id)
    }

    pub fn get_device_sequence(&self, folder: &str, device: DeviceID) -> Result<i64, Error> {
        let fdb = match self.get_folder_db(folder, false) {
            Err(err) if go::errors::is(&err, &ERR_NO_SUCH_FOLDER) => return Ok(0),
            Err(err) => return Err(err),
            Ok(fdb) => fdb,
        };
        fdb.get_device_sequence(device)
    }

    pub fn delete_mtime(&self, folder: &str, name: &str) -> Result<(), Error> {
        let fdb = match self.get_folder_db(folder, false) {
            Err(err) if go::errors::is(&err, &ERR_NO_SUCH_FOLDER) => return Ok(()),
            Err(err) => return Err(err),
            Ok(fdb) => fdb,
        };
        fdb.delete_mtime(name)
    }

    pub fn get_mtime(&self, folder: &str, name: &str) -> (Time, Time) {
        match self.get_folder_db(folder, false) {
            Err(_) => (Time::default(), Time::default()),
            Ok(fdb) => fdb.get_mtime(name),
        }
    }

    pub fn put_mtime(
        &self,
        folder: &str,
        name: &str,
        ondisk: Time,
        virtual_: Time,
    ) -> Result<(), Error> {
        let fdb = self.get_folder_db(folder, true)?;
        fdb.put_mtime(name, ondisk, virtual_)
    }

    pub fn drop_device(&self, device: DeviceID) -> Result<(), Error> {
        self.for_each_folder(&mut |fdb| fdb.drop_device(device))
    }

    pub fn debug_counts(&self, out: &mut dyn Write, folder: &str) -> Result<(), Error> {
        let fdb = self.get_folder_db(folder, false)?;
        fdb.debug_counts(out)
    }

    pub fn debug_file_pattern(
        &self,
        out: &mut dyn Write,
        folder: &str,
        name: &str,
    ) -> Result<(), Error> {
        let fdb = self.get_folder_db(folder, false)?;
        fdb.debug_file_pattern(out, name)
    }

    /// forEachFolder runs the function for each currently open folderDB,
    /// returning the first error that was encountered.
    pub(crate) fn for_each_folder(
        &self,
        f: &mut dyn FnMut(&Arc<FolderDB>) -> Result<(), Error>,
    ) -> Result<(), Error> {
        let folders = self.list_folders()?;

        let mut first_error: Option<Error> = None;
        for folder in folders {
            let fdb = match self.get_folder_db(&folder, false) {
                Ok(fdb) => fdb,
                Err(err) => {
                    if first_error.is_none() {
                        first_error = Some(err);
                    }
                    continue;
                }
            };
            if let Err(err) = f(&fdb)
                && first_error.is_none()
            {
                first_error = Some(err);
            }
        }
        match first_error {
            Some(err) => Err(err),
            None => Ok(()),
        }
    }
}
