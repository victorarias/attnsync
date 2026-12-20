// Copyright (c) 2014-2015 The Notify Authors. All rights reserved.
// Use of this source code is governed by the MIT license that can be
// found in the LICENSE file.

use std::io::Write;
use std::sync::LazyLock;

use crate::debug_nodebug::DEBUG_TAG;

/// Go's `init`: debug output is on when NOTIFY_DEBUG is set or the build
/// has the debug tag. When off, `dbgprint!` and `dbgprintf!` do nothing.
pub(crate) static DEBUG: LazyLock<bool> =
    LazyLock::new(|| std::env::var_os("NOTIFY_DEBUG").is_some() || DEBUG_TAG);

/// Writes one line as Go's `log` does with `Ldate | Ltime | Lmicroseconds`
/// to stdout, adding a newline when the message lacks one.
pub(crate) fn output(msg: String) {
    let ts = go::time::now().format("2006/01/02 15:04:05.000000");
    let nl = if msg.ends_with('\n') { "" } else { "\n" };
    let _ = write!(std::io::stdout().lock(), "{ts} {msg}{nl}");
}

/// Go's `dbgprint(v...)`: `log.Println("[D] ", v...)`, operands joined by spaces.
macro_rules! dbgprint {
    ($($v:expr),+ $(,)?) => {
        if *$crate::debug::DEBUG {
            let v: ::std::vec::Vec<::std::string::String> =
                ::std::vec![::std::string::String::from("[D] "), $(::std::format!("{}", $v)),+];
            $crate::debug::output(v.join(" "));
        }
    };
}

/// Go's `dbgprintf(format, v...)`: `log.Printf("[D] " + format, v...)`.
macro_rules! dbgprintf {
    ($($arg:tt)+) => {
        if *$crate::debug::DEBUG {
            $crate::debug::output(::std::format!("[D] {}", ::std::format!($($arg)+)));
        }
    };
}

pub(crate) use {dbgprint, dbgprintf};
