use crate::bep_clusterconfig::wire_enum;

wire_enum!(ErrorCode, bep::ErrorCode);

pub const ERROR_CODE_NO_ERROR: ErrorCode = ErrorCode(bep::ErrorCode::NoError as i32);
pub const ERROR_CODE_GENERIC: ErrorCode = ErrorCode(bep::ErrorCode::Generic as i32);
pub const ERROR_CODE_NO_SUCH_FILE: ErrorCode = ErrorCode(bep::ErrorCode::NoSuchFile as i32);
pub const ERROR_CODE_INVALID_FILE: ErrorCode = ErrorCode(bep::ErrorCode::InvalidFile as i32);

#[derive(Clone, Debug, Default, PartialEq)]
pub struct Request {
    pub id: i64,
    pub folder: String,
    pub name: String,
    pub offset: i64,
    pub size: i64,
    pub hash: Vec<u8>,
    pub from_temporary: bool,
    pub block_no: i64,
}

impl Request {
    pub(crate) fn to_wire(&self) -> bep::Request {
        bep::Request {
            id: self.id as i32,
            folder: self.folder.clone(),
            name: self.name.clone(),
            offset: self.offset,
            size: self.size as i32,
            hash: self.hash.clone(),
            from_temporary: self.from_temporary,
            block_no: self.block_no as i32,
        }
    }
}

pub(crate) fn request_from_wire(w: &bep::Request) -> Request {
    Request {
        id: w.id as i64,
        folder: w.folder.clone(),
        name: w.name.clone(),
        offset: w.offset,
        size: w.size as i64,
        hash: w.hash.clone(),
        from_temporary: w.from_temporary,
        block_no: w.block_no as i64,
    }
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct Response {
    pub id: i64,
    pub data: Vec<u8>,
    pub code: ErrorCode,
}

impl Response {
    /// Go's `toWire`, consuming: the data moves into the wire message.
    pub(crate) fn into_wire(self) -> bep::Response {
        bep::Response {
            id: self.id as i32,
            data: self.data,
            code: self.code.0,
        }
    }
}

pub(crate) fn response_from_wire(w: bep::Response) -> Response {
    Response {
        id: w.id as i64,
        data: w.data,
        code: ErrorCode(w.code),
    }
}
