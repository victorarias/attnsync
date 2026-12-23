//! The engine's only way to reach a peer (D8): one ordered byte stream, which
//! can end or break at any byte, and the frames on it.
//!
//! [`run`] carries frames both ways until the connection ends. It knows nothing
//! about what they mean: the engine says what to send through an [`Outbox`] and
//! gets each frame that arrives.

mod frame;
mod run;

use tokio::io::{AsyncRead, AsyncWrite};

pub use frame::{
    Change, Entry, Frame, GetId, Hello, Ignores, MAX_FRAME_BYTES, MAX_PROBLEMS, Msg, OpId, Port,
    Problem, Refusal, Status, TermId, Welcome, changes,
};
pub use run::{Ended, Gone, Heard, Outbox, Outgoing, Place, Timing, outbox, run};

pub trait Link: Send + 'static {
    type Read: AsyncRead + Unpin + Send + 'static;
    type Write: AsyncWrite + Unpin + Send + 'static;

    fn split(self) -> (Self::Read, Self::Write);
}
