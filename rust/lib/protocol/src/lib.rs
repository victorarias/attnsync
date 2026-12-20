//! Conversion of `lib/protocol`: the Block Exchange Protocol (hello exchange, message framing and compression, device IDs, version vectors, encryption, the connection).

mod bep_clusterconfig;
mod bep_download_progress;
mod bep_fileinfo;
mod bep_hello;
mod bep_index_updates;
mod bep_request_response;
mod bufferpool;
mod counting;
mod debug;
mod deviceid;
mod encryption;
mod errors;
mod indexid;
mod luhn;
#[cfg(target_os = "macos")]
#[path = "nativemodel_darwin.rs"]
mod nativemodel;
#[cfg(all(unix, not(target_os = "macos")))]
#[path = "nativemodel_unix.rs"]
mod nativemodel;
mod protocol;
mod vector;
mod wireformat;

#[cfg(test)]
mod bep_fileinfo_test;
#[cfg(test)]
mod bep_hello_test;
#[cfg(test)]
mod bufferpool_test;
#[cfg(test)]
mod common_test;
#[cfg(test)]
mod conflict_test;
#[cfg(test)]
mod deviceid_test;
#[cfg(test)]
mod encryption_test;
#[cfg(test)]
mod interop_test;
#[cfg(test)]
mod luhn_test;
#[cfg(test)]
mod mocked_connection_info_test;
#[cfg(test)]
mod ordering_test;
#[cfg(test)]
mod protocol_test;
#[cfg(test)]
mod testutil_test;
#[cfg(test)]
mod vector_test;

#[cfg(any(test, feature = "mocks"))]
pub mod mocks;

pub use bep_clusterconfig::{
    COMPRESSION_ALWAYS, COMPRESSION_METADATA, COMPRESSION_NEVER, ClusterConfig, Compression,
    Device, FOLDER_STOP_REASON_PAUSED, FOLDER_STOP_REASON_RUNNING, FOLDER_TYPE_RECEIVE_ENCRYPTED,
    FOLDER_TYPE_RECEIVE_ONLY, FOLDER_TYPE_SEND_ONLY, FOLDER_TYPE_SEND_RECEIVE, Folder,
    FolderStopReason, FolderType,
};
pub use bep_download_progress::*;
pub use bep_fileinfo::*;
pub use bep_hello::{
    ERR_TOO_OLD_VERSION, ERR_UNKNOWN_MAGIC, HELLO_MESSAGE_MAGIC, Hello, VERSION13_HELLO_MAGIC,
    exchange_hello, is_version_mismatch,
};
pub use bep_index_updates::{Index, IndexUpdate};
pub use bep_request_response::*;
pub use bufferpool::{BUFFER_POOL, BufferPool};
pub use counting::total_in_out;
pub use deviceid::*;
pub use encryption::{
    Key, KeyGenerator, decrypt_bytes, decrypt_file_info, is_encrypted_parent, new_key_generator,
    password_token,
};
pub use errors::{ERR_GENERIC, ERR_INVALID, ERR_NO_SUCH_FILE};
pub use indexid::*;
pub use protocol::{
    Addr, Closer, Connection, ConnectionInfo, DESIRED_PER_FILE_BLOCKS, ERR_CLOSED, ERR_TIMEOUT,
    GIB, KIB, MAX_BLOCK_SIZE, MAX_MESSAGE_LEN, MAX_REQUEST_SIZE, MIB, MIN_BLOCK_SIZE, Model,
    PING_SEND_INTERVAL, RECEIVE_TIMEOUT, RequestResponse, Statistics, close_timeout,
    new_connection, set_close_timeout,
};
pub use vector::{
    Counter, Ordering,
    Ordering::{ConcurrentGreater, ConcurrentLesser, Equal, Greater, Lesser},
    Vector, vector_from_string, vector_from_wire,
};
