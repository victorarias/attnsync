// Conversion of lib/config/foldertype.go.

use std::fmt;

use go::errors::Error;

/// Go's `type FolderType protocol.FolderType`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct FolderType(pub i32);

pub const FOLDER_TYPE_SEND_RECEIVE: FolderType = FolderType(protocol::FOLDER_TYPE_SEND_RECEIVE.0);
pub const FOLDER_TYPE_SEND_ONLY: FolderType = FolderType(protocol::FOLDER_TYPE_SEND_ONLY.0);
pub const FOLDER_TYPE_RECEIVE_ONLY: FolderType = FolderType(protocol::FOLDER_TYPE_RECEIVE_ONLY.0);
pub const FOLDER_TYPE_RECEIVE_ENCRYPTED: FolderType =
    FolderType(protocol::FOLDER_TYPE_RECEIVE_ENCRYPTED.0);

impl fmt::Display for FolderType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match *self {
            FOLDER_TYPE_SEND_RECEIVE => "sendreceive",
            FOLDER_TYPE_SEND_ONLY => "sendonly",
            FOLDER_TYPE_RECEIVE_ONLY => "receiveonly",
            FOLDER_TYPE_RECEIVE_ENCRYPTED => "receiveencrypted",
            _ => "unknown",
        })
    }
}

impl FolderType {
    pub fn marshal_text(&self) -> Result<Vec<u8>, Error> {
        Ok(self.to_string().into_bytes())
    }

    pub fn unmarshal_text(&mut self, bs: &[u8]) -> Result<(), Error> {
        *self = match bs {
            b"readwrite" | b"sendreceive" => FOLDER_TYPE_SEND_RECEIVE,
            b"readonly" | b"sendonly" => FOLDER_TYPE_SEND_ONLY,
            b"receiveonly" => FOLDER_TYPE_RECEIVE_ONLY,
            b"receiveencrypted" => FOLDER_TYPE_RECEIVE_ENCRYPTED,
            _ => FOLDER_TYPE_SEND_RECEIVE,
        };
        Ok(())
    }
}

crate::encoding::text_marshaler!(FolderType, FOLDER_TYPE_SEND_RECEIVE);
