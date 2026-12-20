// Conversion of lib/ignore/ignoreresult/ignoreresult_foldcase.go.

use crate::ignoreresult::{FOLD_CASE_BIT, IGNORE_BIT, R};

pub const IGNORED: R = R(IGNORE_BIT.0 | FOLD_CASE_BIT.0);
