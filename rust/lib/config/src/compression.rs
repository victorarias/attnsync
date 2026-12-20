// Conversion of lib/config/compression.go.

use go::errors::Error;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct Compression(pub i32);

pub const COMPRESSION_METADATA: Compression = Compression(0);
pub const COMPRESSION_NEVER: Compression = Compression(1);
pub const COMPRESSION_ALWAYS: Compression = Compression(2);

/// Go's `compressionMarshal` map.
fn compression_marshal(c: Compression) -> &'static str {
    match c {
        COMPRESSION_NEVER => "never",
        COMPRESSION_METADATA => "metadata",
        COMPRESSION_ALWAYS => "always",
        _ => "",
    }
}

/// Go's `compressionUnmarshal` map; a missing key is the zero value.
fn compression_unmarshal(s: &[u8]) -> Compression {
    match s {
        // Legacy
        b"false" => COMPRESSION_NEVER,
        b"true" => COMPRESSION_METADATA,

        // Current
        b"never" => COMPRESSION_NEVER,
        b"metadata" => COMPRESSION_METADATA,
        b"always" => COMPRESSION_ALWAYS,
        _ => Compression::default(),
    }
}

impl Compression {
    pub fn marshal_text(&self) -> Result<Vec<u8>, Error> {
        Ok(compression_marshal(*self).as_bytes().to_vec())
    }

    pub fn unmarshal_text(&mut self, bs: &[u8]) -> Result<(), Error> {
        *self = compression_unmarshal(bs);
        Ok(())
    }

    pub fn to_protocol(&self) -> protocol::Compression {
        match *self {
            COMPRESSION_NEVER => protocol::COMPRESSION_NEVER,
            COMPRESSION_ALWAYS => protocol::COMPRESSION_ALWAYS,
            COMPRESSION_METADATA => protocol::COMPRESSION_METADATA,
            _ => protocol::COMPRESSION_METADATA,
        }
    }
}

crate::encoding::text_marshaler!(Compression, COMPRESSION_METADATA);
