use std::fmt;

use go::errors::{self, Error};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct IndexID(pub u64);

impl fmt::Display for IndexID {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "0x{:016X}", self.0)
    }
}

impl IndexID {
    pub fn marshal(&self) -> Result<Vec<u8>, Error> {
        Ok(self.0.to_be_bytes().to_vec())
    }

    pub fn unmarshal(&mut self, bs: &[u8]) -> Result<(), Error> {
        let Ok(bs) = <[u8; 8]>::try_from(bs) else {
            return Err(errors::new("incorrect IndexID length"));
        };
        *self = IndexID(u64::from_be_bytes(bs));
        Ok(())
    }
}

pub fn new_index_id() -> IndexID {
    IndexID(rand::uint64())
}
