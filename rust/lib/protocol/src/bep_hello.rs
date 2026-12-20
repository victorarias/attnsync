use std::io::{self, Read, Write};
use std::sync::LazyLock;

use go::errors::{self, Error};
use prost::Message as _;

use crate::protocol::Closer;

pub const HELLO_MESSAGE_MAGIC: u32 = 0x2EA7D90B;
pub const VERSION13_HELLO_MAGIC: u32 = 0x9F79BC40; // old

/// ErrTooOldVersion is returned by ExchangeHello when the other side
/// speaks an older, incompatible version of the protocol.
pub static ERR_TOO_OLD_VERSION: LazyLock<Error> = LazyLock::new(|| {
    errors::new(
        "the remote device speaks an older version of the protocol not compatible with this version",
    )
});
/// ErrUnknownMagic is returned by ExchangeHello when the other side
/// speaks something entirely unknown.
pub static ERR_UNKNOWN_MAGIC: LazyLock<Error> = LazyLock::new(|| {
    errors::new("the remote device speaks an unknown (newer?) version of the protocol")
});

#[derive(Clone, Debug, Default, PartialEq)]
pub struct Hello {
    pub device_name: String,
    pub client_name: String,
    pub client_version: String,
    pub num_connections: i64,
    pub timestamp: i64,
}

impl Hello {
    pub(crate) fn to_wire(&self) -> bep::Hello {
        bep::Hello {
            device_name: self.device_name.clone(),
            client_name: self.client_name.clone(),
            client_version: self.client_version.clone(),
            num_connections: self.num_connections as i32,
            timestamp: self.timestamp,
        }
    }

    pub fn magic(&self) -> u32 {
        HELLO_MESSAGE_MAGIC
    }
}

fn hello_from_wire(w: bep::Hello) -> Hello {
    Hello {
        device_name: w.device_name,
        client_name: w.client_name,
        client_version: w.client_version,
        num_connections: w.num_connections as i64,
        timestamp: w.timestamp,
    }
}

/// Go's `ExchangeHello(c net.Conn, h)`. The connection is read and written
/// at the same time from two threads, so both go through a shared
/// reference, as with `&TcpStream`.
pub fn exchange_hello<C>(c: &C, h: Hello) -> Result<Hello, Error>
where
    C: Closer + Sync,
    for<'a> &'a C: Read + Write,
{
    if h.timestamp == 0 {
        panic!("bug: missing timestamp in outgoing hello");
    }
    std::thread::scope(|s| {
        let written = std::thread::Builder::new()
            .name("protocol.writeHello".to_string())
            .spawn_scoped(s, || {
                let mut w = c;
                let err = write_hello(&mut w, &h);
                if err.is_err() {
                    let _ = c.close();
                }
                err
            })
            .expect("spawning a thread");
        let mut r = c;
        let hello = match read_hello(&mut r) {
            Ok(hello) => hello,
            Err(err) => {
                let _ = c.close();
                let _ = written.join();
                return Err(err);
            }
        };
        match written.join() {
            Ok(Err(err)) => Err(err),
            Ok(Ok(())) => Ok(hello),
            Err(panic) => std::panic::resume_unwind(panic),
        }
    })
}

/// IsVersionMismatch returns true if the error is a reliable indication of a
/// version mismatch that we might want to alert the user about.
pub fn is_version_mismatch(err: &Error) -> bool {
    errors::is(err, &ERR_TOO_OLD_VERSION) || errors::is(err, &ERR_UNKNOWN_MAGIC)
}

/// Go's `io.ReadFull`: `EOF` when nothing was read, `ErrUnexpectedEOF`
/// when the stream ends part way.
pub(crate) fn read_full(r: &mut impl Read, buf: &mut [u8]) -> Result<usize, Error> {
    let mut n = 0;
    while n < buf.len() {
        match r.read(&mut buf[n..]) {
            Ok(0) => {
                return Err(if n == 0 {
                    errors::EOF.clone()
                } else {
                    errors::ERR_UNEXPECTED_EOF.clone()
                });
            }
            Ok(k) => n += k,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) => return Err(Error::from(e)),
        }
    }
    Ok(n)
}

/// A protobuf decoding failure as an error value.
pub(crate) fn proto_error(e: prost::DecodeError) -> Error {
    errors::new(format!("proto: {e}"))
}

pub(crate) fn read_hello(c: &mut impl Read) -> Result<Hello, Error> {
    let mut header = [0u8; 4];
    read_full(c, &mut header)?;

    match u32::from_be_bytes(header) {
        HELLO_MESSAGE_MAGIC => {
            // This is a v0.14 Hello message in proto format
            read_full(c, &mut header[..2])?;
            let msg_size = u16::from_be_bytes([header[0], header[1]]);
            if msg_size > 32767 {
                return Err(errors::new("hello message too big"));
            }
            let mut buf = vec![0u8; msg_size as usize];
            read_full(c, &mut buf)?;

            let wh = bep::Hello::decode(&buf[..]).map_err(proto_error)?;

            Ok(hello_from_wire(wh))
        }

        0x00010001 | 0x00010000 | VERSION13_HELLO_MAGIC => {
            // This is the first word of an older cluster config message or an
            // old magic number. (Version 0, message ID 1, message type 0,
            // compression enabled or disabled)
            Err(ERR_TOO_OLD_VERSION.clone())
        }

        _ => Err(ERR_UNKNOWN_MAGIC.clone()),
    }
}

pub(crate) fn write_hello(c: &mut impl Write, h: &Hello) -> Result<(), Error> {
    let msg = h.to_wire().encode_to_vec();
    if msg.len() > 32767 {
        // The header length must be a positive signed int16
        panic!("bug: attempting to serialize too large hello message");
    }

    let mut header = Vec::with_capacity(6 + msg.len());
    header.extend_from_slice(&h.magic().to_be_bytes());
    header.extend_from_slice(&(msg.len() as u16).to_be_bytes());
    header.extend_from_slice(&msg);

    c.write_all(&header)?;
    c.flush()?;
    Ok(())
}
