// Go generates a private copy of the ConnectionInfo fake for this
// package's tests, to avoid an import loop. Rust has no such loop: the
// tests use the fake in [crate::mocks].

pub(crate) type MockedConnectionInfo = crate::mocks::ConnectionInfo;
