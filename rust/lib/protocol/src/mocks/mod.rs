//! Conversion of `lib/protocol/mocks`: counterfeiter fakes of Connection and ConnectionInfo.

mod connection;
mod connection_info;
mod fake;

pub use connection::Connection;
pub use connection_info::ConnectionInfo;
pub use fake::{FakeMethod, Zero};
