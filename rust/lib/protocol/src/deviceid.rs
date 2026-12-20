use std::fmt;
use std::sync::LazyLock;

use data_encoding::{BASE32, Encoding};
use go::errors::{self, Error};
use go::slog::{self, LogValuer};
use go::strconv::quote_bytes;
use sha2::{Digest, Sha256};

use crate::luhn::luhn32;

pub const DEVICE_ID_LENGTH: usize = 32;
// keep consistent with shortIDStringLength in gui/default/syncthing/app.js
pub const SHORT_ID_STRING_LENGTH: usize = 7;

#[derive(Clone, Copy, Default, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct DeviceID(pub [u8; DEVICE_ID_LENGTH]);

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ShortID(pub u64);

pub const LOCAL_DEVICE_ID: DeviceID = repeated_device_id(0xff);
pub const GLOBAL_DEVICE_ID: DeviceID = repeated_device_id(0xf8);
pub const EMPTY_DEVICE_ID: DeviceID = DeviceID([0; DEVICE_ID_LENGTH]); // all zeroes

const fn repeated_device_id(v: u8) -> DeviceID {
    DeviceID([v; DEVICE_ID_LENGTH])
}

/// Go's `base32.StdEncoding`, which does not reject nonzero trailing bits.
static STD_ENCODING: LazyLock<Encoding> = LazyLock::new(|| {
    let mut spec = BASE32.specification();
    spec.check_trailing_bits = false;
    spec.encoding().expect("valid base32 specification")
});

/// Go's `base32.CorruptInputError` text for a decoding failure.
pub(crate) fn base32_error(err: data_encoding::DecodeError) -> Error {
    errors::new(format!(
        "illegal base32 data at input byte {}",
        err.position
    ))
}

/// NewDeviceID generates a new device ID from SHA256 hash of the given piece
/// of data (usually raw certificate bytes).
pub fn new_device_id(raw_cert: &[u8]) -> DeviceID {
    DeviceID(Sha256::digest(raw_cert).into())
}

/// DeviceIDFromString parses a device ID from a string. The string is expected
/// to be in the canonical format, with check digits.
pub fn device_id_from_string(s: &str) -> Result<DeviceID, Error> {
    let mut n = DeviceID::default();
    n.unmarshal_text(s.as_bytes())?;
    Ok(n)
}

/// DeviceIDFromBytes converts a 32 byte slice to a DeviceID. A slice of the
/// wrong length results in an error.
pub fn device_id_from_bytes(bs: &[u8]) -> Result<DeviceID, Error> {
    match <[u8; DEVICE_ID_LENGTH]>::try_from(bs) {
        Ok(n) => Ok(DeviceID(n)),
        Err(_) => Err(errors::new(
            "incorrect length of byte slice representing device ID",
        )),
    }
}

/// String returns the canonical string representation of the device ID
impl fmt::Display for DeviceID {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if *self == EMPTY_DEVICE_ID {
            return Ok(());
        }
        let id = STD_ENCODING.encode(&self.0);
        let id = id.trim_matches('=');
        let id = match luhnify(id) {
            Ok(id) => id,
            // Should never happen
            Err(err) => panic!("{err}"),
        };
        f.write_str(&chunkify(&id))
    }
}

/// Go's `GoString`.
impl fmt::Debug for DeviceID {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

impl LogValuer for DeviceID {
    fn log_value(&self) -> slog::Value {
        slog::Value::String(self.short().to_string())
    }
}

impl DeviceID {
    pub fn log_attr(&self) -> slog::Attr {
        slog::Attr::new("device", self.log_value())
    }

    pub fn compare(&self, other: &DeviceID) -> std::cmp::Ordering {
        self.0.cmp(&other.0)
    }

    pub fn equals(&self, other: &DeviceID) -> bool {
        self.0 == other.0
    }

    /// Short returns an integer representing bits 0-63 of the device ID.
    pub fn short(&self) -> ShortID {
        ShortID(u64::from_be_bytes(self.0[..8].try_into().expect("8 bytes")))
    }

    pub fn marshal_text(&self) -> Result<Vec<u8>, Error> {
        Ok(self.to_string().into_bytes())
    }

    pub fn unmarshal_text(&mut self, bs: &[u8]) -> Result<(), Error> {
        let id = String::from_utf8_lossy(bs);
        let id = id.trim_matches('=');
        let id = go::strings::to_upper(id);
        let id = untypeoify(&id);
        let mut id = unchunkify(&id).into_bytes();

        match id.len() {
            0 => {
                *self = EMPTY_DEVICE_ID;
                Ok(())
            }
            56 | 52 => {
                if id.len() == 56 {
                    // New style, with check digits
                    id = unluhnify(&id)?;
                }
                // Old style, no check digits
                id.extend_from_slice(b"====");
                let dec = STD_ENCODING.decode(&id).map_err(base32_error)?;
                let n = dec.len().min(DEVICE_ID_LENGTH);
                self.0[..n].copy_from_slice(&dec[..n]);
                Ok(())
            }
            _ => Err(errors::new(format!(
                "{}: device ID invalid: incorrect length",
                quote_bytes(bs)
            ))),
        }
    }

    pub fn proto_size(&self) -> usize {
        // Used by protobuf marshaller.
        DEVICE_ID_LENGTH
    }

    pub fn marshal_to(&self, bs: &mut [u8]) -> Result<usize, Error> {
        // Used by protobuf marshaller.
        if bs.len() < DEVICE_ID_LENGTH {
            return Err(errors::new("destination too short"));
        }
        bs[..DEVICE_ID_LENGTH].copy_from_slice(&self.0);
        Ok(DEVICE_ID_LENGTH)
    }

    pub fn unmarshal(&mut self, bs: &[u8]) -> Result<(), Error> {
        // Used by protobuf marshaller.
        if bs.len() < DEVICE_ID_LENGTH {
            return Err(errors::new(format!("{}: not enough data", quote_bytes(bs))));
        }
        self.0.copy_from_slice(&bs[..DEVICE_ID_LENGTH]);
        Ok(())
    }
}

/// encoding.TextMarshaler, which Go's JSON and XML encoders use.
impl serde::Serialize for DeviceID {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&self.to_string())
    }
}

/// encoding.TextUnmarshaler, which Go's JSON and XML decoders use.
impl<'de> serde::Deserialize<'de> for DeviceID {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<DeviceID, D::Error> {
        let s = String::deserialize(d)?;
        let mut n = DeviceID::default();
        n.unmarshal_text(s.as_bytes())
            .map_err(serde::de::Error::custom)?;
        Ok(n)
    }
}

impl fmt::Display for ShortID {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.0 == 0 {
            return Ok(());
        }
        let s = STD_ENCODING.encode(&self.0.to_be_bytes());
        f.write_str(&s[..SHORT_ID_STRING_LENGTH])
    }
}

pub(crate) fn luhnify(s: &str) -> Result<String, Error> {
    if s.len() != 52 {
        panic!("unsupported string length");
    }
    let s = s.as_bytes();

    let mut res = vec![0u8; 4 * (13 + 1)];
    for i in 0..4 {
        let p = &s[i * 13..(i + 1) * 13];
        res[i * (13 + 1)..i * (13 + 1) + 13].copy_from_slice(p);
        let l = luhn32(p)?;
        res[(i + 1) * 13 + i] = l;
    }
    Ok(String::from_utf8(res).expect("base32 is ASCII"))
}

pub(crate) fn unluhnify(s: &[u8]) -> Result<Vec<u8>, Error> {
    if s.len() != 56 {
        return Err(errors::new(format!(
            "{}: unsupported string length {}",
            quote_bytes(s),
            s.len()
        )));
    }

    let mut res = vec![0u8; 52];
    for i in 0..4 {
        let p = &s[i * (13 + 1)..(i + 1) * (13 + 1) - 1];
        res[i * 13..(i + 1) * 13].copy_from_slice(p);
        let l = luhn32(p)?;
        if s[(i + 1) * 14 - 1] != l {
            return Err(errors::new(format!(
                "{}: check digit incorrect",
                quote_bytes(s)
            )));
        }
    }
    Ok(res)
}

pub(crate) fn chunkify(s: &str) -> String {
    let s = s.as_bytes();
    let chunks = s.len() / 7;
    let mut res = Vec::with_capacity(chunks * (7 + 1) - 1);
    for i in 0..chunks {
        if i > 0 {
            res.push(b'-');
        }
        res.extend_from_slice(&s[i * 7..(i + 1) * 7]);
    }
    String::from_utf8_lossy(&res).into_owned()
}

pub(crate) fn unchunkify(s: &str) -> String {
    s.replace(['-', ' '], "")
}

pub(crate) fn untypeoify(s: &str) -> String {
    s.replace('0', "O").replace('1', "I").replace('8', "B")
}
