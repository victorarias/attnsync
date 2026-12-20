// Conversion of lib/model/fileinfobatch_test.go.

use std::sync::Arc;

use go::errors::{self, Error};
use parking_lot::Mutex;
use protocol::FileInfo;

use crate::new_file_info_batch;

#[test]
fn test_file_info_batch_error() {
    // Verify behaviour of the flush function returning an error.

    let err_return: Arc<Mutex<Option<Error>>> = Arc::new(Mutex::new(None));
    let called = Arc::new(Mutex::new(0));
    let mut b = {
        let err_return = err_return.clone();
        let called = called.clone();
        new_file_info_batch(Some(Box::new(move |_: &[FileInfo]| {
            *called.lock() += 1;
            match err_return.lock().clone() {
                Some(err) => Err(err),
                None => Ok(()),
            }
        })))
    };
    let test_file = || FileInfo {
        name: "test".to_string(),
        ..Default::default()
    };

    // Flush should work when the flush function error is nil
    b.append(test_file());
    if let Err(err) = b.flush() {
        panic!("expected nil, got {err}");
    }
    assert_eq!(*called.lock(), 1, "expected 1");

    // Flush should fail with an error retur
    let problem = errors::new("problem");
    *err_return.lock() = Some(problem.clone());
    b.append(test_file());
    assert_eq!(b.flush().err(), Some(problem.clone()), "expected {problem}");
    assert_eq!(*called.lock(), 2, "expected 2");

    // Flush function should not be called again when it's already errored,
    // same error should be returned by Flush()
    assert_eq!(b.flush().err(), Some(problem.clone()), "expected {problem}");
    assert_eq!(*called.lock(), 2, "expected 2");

    // Reset should clear the error (and the file list)
    *err_return.lock() = None;
    b.reset();
    b.append(test_file());
    if let Err(err) = b.flush() {
        panic!("expected nil, got {err}");
    }
    assert_eq!(*called.lock(), 3, "expected 3");
}
