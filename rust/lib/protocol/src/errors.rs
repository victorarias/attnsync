use std::sync::LazyLock;

use go::errors::{self, Error};

use crate::bep_request_response::{
    ERROR_CODE_GENERIC, ERROR_CODE_INVALID_FILE, ERROR_CODE_NO_ERROR, ERROR_CODE_NO_SUCH_FILE,
    ErrorCode,
};

pub static ERR_GENERIC: LazyLock<Error> = LazyLock::new(|| errors::new("generic error"));
pub static ERR_NO_SUCH_FILE: LazyLock<Error> = LazyLock::new(|| errors::new("no such file"));
pub static ERR_INVALID: LazyLock<Error> = LazyLock::new(|| errors::new("file is invalid"));

pub(crate) fn code_to_error(code: ErrorCode) -> Option<Error> {
    match code {
        ERROR_CODE_NO_ERROR => None,
        ERROR_CODE_NO_SUCH_FILE => Some(ERR_NO_SUCH_FILE.clone()),
        ERROR_CODE_INVALID_FILE => Some(ERR_INVALID.clone()),
        _ => Some(ERR_GENERIC.clone()),
    }
}

pub(crate) fn error_to_code(err: Option<&Error>) -> ErrorCode {
    match err {
        None => ERROR_CODE_NO_ERROR,
        Some(err) if errors::is(err, &ERR_NO_SUCH_FILE) => ERROR_CODE_NO_SUCH_FILE,
        Some(err) if errors::is(err, &ERR_INVALID) => ERROR_CODE_INVALID_FILE,
        Some(_) => ERROR_CODE_GENERIC,
    }
}
