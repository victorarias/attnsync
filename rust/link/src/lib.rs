//! The engine's only way to reach a peer (D8): one ordered byte stream, which
//! can end or break at any byte.

use tokio::io::{AsyncRead, AsyncWrite};

pub trait Link: Send + 'static {
    type Read: AsyncRead + Unpin + Send + 'static;
    type Write: AsyncWrite + Unpin + Send + 'static;

    fn split(self) -> (Self::Read, Self::Write);
}
