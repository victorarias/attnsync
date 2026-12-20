// Conversion of lib/config/commit_test.go.

use std::fmt;
use std::sync::Arc;

use go::chan::{Receiver, Sender, bounded};
use go::errors::{self, Error};

use crate::config_test::{device1, wrap_test};
use crate::{CURRENT_VERSION, Committer, Configuration, Verifier, Wrapper};

struct RequiresRestart {
    committed: Sender<()>,
}

impl Verifier for RequiresRestart {
    fn verify_configuration(&self, _: Configuration, _: Configuration) -> Result<(), Error> {
        Ok(())
    }
}

impl Committer for RequiresRestart {
    fn commit_configuration(&self, _: Configuration, _: Configuration) -> bool {
        let _ = self.committed.try_send(());
        false
    }

    fn as_verifier(&self) -> Option<&dyn Verifier> {
        Some(self)
    }
}

impl fmt::Display for RequiresRestart {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("requiresRestart")
    }
}

struct ValidationError;

impl Verifier for ValidationError {
    fn verify_configuration(&self, _: Configuration, _: Configuration) -> Result<(), Error> {
        Err(errors::new("some error"))
    }
}

impl Committer for ValidationError {
    fn commit_configuration(&self, _: Configuration, _: Configuration) -> bool {
        true
    }

    fn as_verifier(&self) -> Option<&dyn Verifier> {
        Some(self)
    }
}

impl fmt::Display for ValidationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("validationError")
    }
}

pub(crate) fn replace(w: &dyn Wrapper, to: Configuration) {
    let waiter = w
        .modify(Box::new(move |cfg: &mut Configuration| {
            *cfg = to;
        }))
        .unwrap();
    waiter.wait();
}

#[test]
fn test_replace_commit() {
    let w = wrap_test(
        "/dev/null",
        Configuration {
            version: 0,
            ..Default::default()
        },
        device1(),
    );
    assert_eq!(w.raw_copy().version, 0, "Config incorrect");

    // Replace config. We should get back a clean response and the config
    // should change.

    replace(
        &**w,
        Configuration {
            version: 1,
            ..Default::default()
        },
    );
    assert!(!w.requires_restart(), "Should not require restart");
    assert_eq!(
        w.raw_copy().version,
        CURRENT_VERSION,
        "Config should have changed"
    );

    // Now with a subscriber requiring restart. We should get a clean response
    // but with the restart flag set, and the config should change.

    let (committed, committed_rx): (Sender<()>, Receiver<()>) = bounded(1);
    let sub0 = Arc::new(RequiresRestart { committed });
    w.subscribe(sub0);

    replace(
        &**w,
        Configuration {
            version: 1,
            ..Default::default()
        },
    );
    committed_rx.recv().unwrap();
    assert!(w.requires_restart(), "Should require restart");
    assert_eq!(
        w.raw_copy().version,
        CURRENT_VERSION,
        "Config should have changed"
    );

    // Now with a subscriber that throws a validation error. The config should
    // not change.

    w.subscribe(Arc::new(ValidationError));

    let res = w.modify(Box::new(|cfg: &mut Configuration| {
        *cfg = Configuration {
            version: 3,
            ..Default::default()
        };
    }));
    assert!(res.is_err(), "Should have a validation error");
    assert!(w.requires_restart(), "Should still require restart");
    assert_eq!(
        w.raw_copy().version,
        CURRENT_VERSION,
        "Config should not have changed"
    );
}
