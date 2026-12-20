// Conversion of internal/db/sqlite/util.go.

use std::cell::RefCell;
use std::rc::Rc;

use db::ErrFn;
use go::errors::{self, Error};
use go::iter::Seq;
use prost::Message;
use protocol::{FILE_INFO_TYPE_FILE, FileInfo, FileInfoType, FlagLocal, Vector};
use rusqlite::Row;
use rusqlite::types::{FromSql, FromSqlError, FromSqlResult, ToSql, ToSqlOutput, ValueRef};

use crate::db_update::wrap;
use crate::sqldb::{FromRow, Query, sql_err};

/// iterStructs returns an iterator over the given struct type by scanning
/// the SQL rows. The query runs, on a pooled connection held until the
/// iterator exits, when the iterator is called.
pub(crate) fn iter_structs<T: FromRow + 'static>(rows: Query) -> (Seq<'static, T>, ErrFn<'static>) {
    let ret_err: Rc<RefCell<Option<Error>>> = Rc::new(RefCell::new(None));
    let seq_err = ret_err.clone();
    (
        Box::new(move |yield_: &mut dyn FnMut(T) -> bool| {
            let res = rows.for_each(&mut |row| {
                let v = T::from_row(row).map_err(sql_err)?;
                Ok(yield_(v))
            });
            if let Err(err) = res {
                *seq_err.borrow_mut() = Some(err);
            }
        }),
        Box::new(move || match ret_err.borrow_mut().take() {
            Some(err) => Err(err),
            None => Ok(()),
        }),
    )
}

/// dbVector is a wrapper that allows protocol.Vector values to be serialized
/// to and from the database.
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct DbVector(pub(crate) Vector);

impl DbVector {
    /// Go's `Value()` (driver.Valuer).
    pub(crate) fn value(&self) -> String {
        self.0.to_string()
    }

    /// Go's `Scan(value)` (sql.Scanner), for a value read as text.
    pub(crate) fn scan(value: Option<&str>) -> Result<DbVector, Error> {
        let Some(str) = value else {
            return Err(errors::new("not a string"));
        };
        if str.is_empty() {
            return Ok(DbVector(Vector::default()));
        }
        let mut vec = protocol::vector_from_string(str).map_err(|err| wrap!(err))?;

        // This is only necessary because I messed up counter serialisation and
        // thereby ordering in 2.0.0 betas, and can be removed in the future.
        crate::slices_sort::sort_func(&mut vec.counters, |a, b| a.id.0.cmp(&b.id.0));

        Ok(DbVector(vec))
    }
}

impl ToSql for DbVector {
    fn to_sql(&self) -> rusqlite::Result<ToSqlOutput<'_>> {
        Ok(ToSqlOutput::from(self.value()))
    }
}

impl FromSql for DbVector {
    fn column_result(value: ValueRef<'_>) -> FromSqlResult<Self> {
        let str = match value {
            ValueRef::Text(t) => {
                Some(std::str::from_utf8(t).map_err(|e| FromSqlError::Other(Box::new(e)))?)
            }
            _ => None,
        };
        DbVector::scan(str).map_err(|e| FromSqlError::Other(Box::new(e)))
    }
}

/// indirectFI constructs a FileInfo from separate marshalled FileInfo and
/// BlockList bytes.
#[derive(Clone, Debug, Default)]
pub(crate) struct IndirectFI {
    pub(crate) fi_protobuf: Vec<u8>,
    pub(crate) bl_protobuf: Vec<u8>,
}

impl FromRow for IndirectFI {
    fn from_row(row: &Row<'_>) -> rusqlite::Result<Self> {
        // The Need iterators also select name, size and modified, which are
        // not used.
        Ok(IndirectFI {
            fi_protobuf: row.get("fiprotobuf")?,
            bl_protobuf: row
                .get::<_, Option<Vec<u8>>>("blprotobuf")?
                .unwrap_or_default(),
        })
    }
}

impl IndirectFI {
    pub(crate) fn file_info(self) -> Result<FileInfo, Error> {
        let mut fi = bep::FileInfo::decode(self.fi_protobuf.as_slice())
            .map_err(|err| wrap!(err, "unmarshal fileinfo"))?;
        if !self.bl_protobuf.is_empty() {
            let bl = dbproto::BlockList::decode(self.bl_protobuf.as_slice())
                .map_err(|err| wrap!(err, "unmarshal blocklist"))?;
            fi.blocks = bl.blocks;
        }
        fi.name = osutil::native_filename(&fi.name);
        // Undo earlier behaviour of setting a synthetic size on dirs.
        if fi.r#type != FILE_INFO_TYPE_FILE.0 && fi.size > 0 {
            fi.size = 0;
        }
        Ok(protocol::file_info_from_db(&fi))
    }
}

impl FromRow for db::FileMetadata {
    fn from_row(row: &Row<'_>) -> rusqlite::Result<Self> {
        Ok(db::FileMetadata {
            name: row.get("name")?,
            sequence: row.get("sequence")?,
            mod_nanos: row.get("modnanos")?,
            size: row.get("size")?,
            local_flags: FlagLocal(row.get::<_, i64>("localflags")? as u32),
            r#type: FileInfoType(row.get::<_, i64>("type")? as i32),
            deleted: row.get("deleted")?,
        })
    }
}

impl FromRow for db::BlockMapEntry {
    fn from_row(row: &Row<'_>) -> rusqlite::Result<Self> {
        Ok(db::BlockMapEntry {
            blocklist_hash: row.get("blocklisthash")?,
            offset: row.get("offset")?,
            block_index: row.get("blockindex")?,
            size: row.get("size")?,
            file_name: row.get("filename")?,
        })
    }
}

/// The end of the range of strings with the prefix, as bytes: bumping the
/// last byte may leave invalid UTF-8, which Go's strings carry as is.
pub(crate) fn prefix_end(s: &str) -> Vec<u8> {
    if s.is_empty() {
        panic!("bug: cannot represent end prefix for empty string");
    }
    let mut bs = s.as_bytes().to_vec();
    for i in (0..bs.len()).rev() {
        if bs[i] < 0xff {
            bs[i] += 1;
            break;
        }
    }
    bs
}
