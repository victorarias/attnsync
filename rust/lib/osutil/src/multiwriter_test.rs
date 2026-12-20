// Conversion of lib/osutil/multiwriter_test.go.

use std::io::Write;
use std::sync::{Arc, Mutex};

use go::errors::{self, Error};

use crate::multiwriter::TolerantMultiWriter;

/// failingWriter simulates a writer that always fails. This is enough to verify
/// that the tolerant multi-writer still writes to the remaining targets and
/// reports the failure in a combined error.
struct FailingWriter {
    err: Option<Error>,
    buf: Arc<Mutex<Vec<u8>>>,
}

impl Write for FailingWriter {
    fn write(&mut self, p: &[u8]) -> std::io::Result<usize> {
        if let Some(err) = &self.err {
            return Err(err.clone().into());
        }
        self.buf.lock().unwrap().write(p)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[test]
fn test_tolerant_multi_writer() {
    // A successful writer should still receive the payload even when another
    // writer in the set fails. The failing writer is expected to be reported in
    // the returned error, but it must not prevent the other write from happening.
    let ok = Arc::new(Mutex::new(Vec::new()));
    let fail_err = errors::new("boom");
    let fail = FailingWriter {
        err: Some(fail_err.clone()),
        buf: Arc::new(Mutex::new(Vec::new())),
    };
    let ok_writer = FailingWriter {
        err: None,
        buf: ok.clone(),
    };
    let mut mw = TolerantMultiWriter(vec![Box::new(ok_writer), Box::new(fail)]);

    const PAYLOAD: &str = "hello";
    // Go checks the count returned beside the error; a Rust writer returns
    // only the error, so the count is checked through the successful writer.
    let err = Error::from(
        mw.write(PAYLOAD.as_bytes())
            .expect_err("want wrapped failing write error"),
    );
    assert!(
        errors::is(&err, &fail_err),
        "Write returned {err}, want wrapped failing write error"
    );
    assert_eq!(
        String::from_utf8(ok.lock().unwrap().clone()).unwrap(),
        PAYLOAD,
        "successful writer"
    );
}
