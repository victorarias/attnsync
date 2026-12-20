// Conversion of internal/db/typed.go.

use std::sync::{Arc, LazyLock};

use go::errors::{self, Error};
use go::time::Time;

use crate::KV;

/// Go's `sql.ErrNoRows` (package database/sql): a lookup found no row.
/// The database returns it from `get_kv` for a missing key.
pub static ERR_NO_ROWS: LazyLock<Error> =
    LazyLock::new(|| errors::new("sql: no rows in result set"));

/// Typed is a simple key-value store using a specific namespace within a
/// lower level KV.
#[derive(Clone)]
pub struct Typed {
    db: Arc<dyn KV>,
    prefix: String,
}

pub fn new_misc_db(db: Arc<dyn KV>) -> Typed {
    new_typed(db, "misc")
}

/// NewTyped returns a new typed key-value store that lives in the namespace
/// specified by the prefix.
pub fn new_typed(db: Arc<dyn KV>, prefix: &str) -> Typed {
    Typed {
        db,
        prefix: prefix.to_string(),
    }
}

impl Typed {
    /// PutInt64 stores a new int64. Any existing value (even if of another type)
    /// is overwritten.
    pub fn put_int64(&self, key: &str, val: i64) -> Result<(), Error> {
        let val_bs = (val as u64).to_be_bytes();
        self.db.put_kv(&self.prefixed_key(key), &val_bs)
    }

    /// Int64 returns the stored value interpreted as an int64, or None if
    /// no value was stored at the key.
    pub fn int64(&self, key: &str) -> Result<Option<i64>, Error> {
        let val_bs = match self.db.get_kv(&self.prefixed_key(key)) {
            Ok(v) => v,
            Err(err) => return filter_not_found(err).map(|()| None),
        };
        let val = u64::from_be_bytes(val_bs[..8].try_into().unwrap());
        Ok(Some(val as i64))
    }

    /// PutTime stores a new time.Time. Any existing value (even if of another
    /// type) is overwritten.
    pub fn put_time(&self, key: &str, val: Time) -> Result<(), Error> {
        let val_bs = val.marshal_binary().unwrap_or_default(); // never returns an error
        self.db.put_kv(&self.prefixed_key(key), &val_bs)
    }

    /// Time returns the stored value interpreted as a time.Time, or None if
    /// no value was stored at the key.
    pub fn time(&self, key: &str) -> Result<Option<Time>, Error> {
        let val_bs = match self.db.get_kv(&self.prefixed_key(key)) {
            Ok(v) => v,
            Err(err) => return filter_not_found(err).map(|()| None),
        };
        go::time::unmarshal_binary(&val_bs).map(Some)
    }

    /// PutString stores a new string. Any existing value (even if of another type)
    /// is overwritten.
    pub fn put_string(&self, key: &str, val: &str) -> Result<(), Error> {
        self.db.put_kv(&self.prefixed_key(key), val.as_bytes())
    }

    /// String returns the stored value interpreted as a string, or None if
    /// no value was stored at the key.
    pub fn string(&self, key: &str) -> Result<Option<String>, Error> {
        let val_bs = match self.db.get_kv(&self.prefixed_key(key)) {
            Ok(v) => v,
            Err(err) => return filter_not_found(err).map(|()| None),
        };
        Ok(Some(String::from_utf8_lossy(&val_bs).into_owned()))
    }

    /// PutBytes stores a new byte slice. Any existing value (even if of another type)
    /// is overwritten.
    pub fn put_bytes(&self, key: &str, val: &[u8]) -> Result<(), Error> {
        self.db.put_kv(&self.prefixed_key(key), val)
    }

    /// Bytes returns the stored value as a raw byte slice, or None if no
    /// value was stored at the key.
    pub fn bytes(&self, key: &str) -> Result<Option<Vec<u8>>, Error> {
        let val_bs = match self.db.get_kv(&self.prefixed_key(key)) {
            Ok(v) => v,
            Err(err) => return filter_not_found(err).map(|()| None),
        };
        Ok(Some(val_bs))
    }

    /// PutBool stores a new boolean. Any existing value (even if of another type)
    /// is overwritten.
    pub fn put_bool(&self, key: &str, val: bool) -> Result<(), Error> {
        if val {
            return self.db.put_kv(&self.prefixed_key(key), &[0x0]);
        }
        self.db.put_kv(&self.prefixed_key(key), &[0x1])
    }

    /// Bool returns the stored value as a boolean, or None if no value was
    /// stored at the key.
    pub fn bool(&self, key: &str) -> Result<Option<bool>, Error> {
        let val_bs = match self.db.get_kv(&self.prefixed_key(key)) {
            Ok(v) => v,
            Err(err) => return filter_not_found(err).map(|()| None),
        };
        Ok(Some(val_bs[0] == 0x0))
    }

    /// Delete deletes the specified key. It is allowed to delete a nonexistent
    /// key.
    pub fn delete(&self, key: &str) -> Result<(), Error> {
        self.db.delete_kv(&self.prefixed_key(key))
    }

    fn prefixed_key(&self, key: &str) -> String {
        format!("{}/{}", self.prefix, key)
    }
}

fn filter_not_found(err: Error) -> Result<(), Error> {
    if errors::is(&err, &ERR_NO_ROWS) {
        return Ok(());
    }
    Err(err)
}
