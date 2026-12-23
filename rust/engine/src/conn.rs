//! One connection to a peer, shared by the folders on it.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};

use attnsync_link::{Frame, Gone, Msg, Outbox, Place, Port, Welcome};
use tokio::sync::{Notify, OwnedMutexGuard};
use tokio_util::sync::CancellationToken;

use crate::transfer::{Gets, Transfers};
use crate::{home, outpost};

/// What arrives for one task. Whoever puts something there never waits.
#[derive(Debug, Default)]
pub struct Mailbox<T> {
    inside: Mutex<T>,
    changed: Notify,
}

impl<T> Mailbox<T> {
    pub fn put<R>(&self, put: impl FnOnce(&mut T) -> R) -> R {
        let done = put(&mut self.inside.lock().expect("mailbox lock"));
        self.changed.notify_one();
        done
    }

    /// Waits until `take` finds something. Loses nothing when it is dropped.
    pub async fn take<R>(&self, mut take: impl FnMut(&mut T) -> Option<R>) -> R {
        loop {
            let taken = take(&mut self.inside.lock().expect("mailbox lock"));
            match taken {
                Some(taken) => return taken,
                None => self.changed.notified().await,
            }
        }
    }
}

/// Why a folder is no longer served on a connection.
#[derive(Debug)]
pub enum End {
    /// The peer closed it.
    Closed(String),
    /// This side cannot serve it now.
    Folder(String),
    /// The peer did something that it may not, or this side did. The connection ends.
    Broken(String),
    /// The connection has ended.
    Gone,
}

impl From<Gone> for End {
    fn from(_: Gone) -> Self {
        End::Gone
    }
}

impl From<attnsync_disk::FolderError> for End {
    fn from(e: attnsync_disk::FolderError) -> Self {
        End::Folder(e.to_string())
    }
}

/// Where the frames of one folder go.
#[derive(Clone)]
pub struct Inbox {
    pub gets: Arc<Gets>,
    pub role: InboxOf,
}

#[derive(Clone)]
pub enum InboxOf {
    Home(Arc<home::Inbox>),
    Outpost(Arc<outpost::Inbox>),
}

pub struct Conn {
    pub peer: String,
    pub out: Outbox,
    pub ctx: CancellationToken,
    pub transfers: Transfers,
    ports: Mutex<BTreeMap<Port, Inbox>>,
    next_port: AtomicU32,
    broken: Mutex<Option<String>>,
}

impl Conn {
    pub fn new(peer: String, out: Outbox, ctx: CancellationToken) -> Self {
        Self {
            peer,
            out,
            ctx,
            transfers: Transfers::default(),
            ports: Mutex::default(),
            next_port: AtomicU32::new(0),
            broken: Mutex::default(),
        }
    }

    pub async fn send(&self, port: Port, msg: Msg) -> Result<(), End> {
        Ok(self.out.send(Frame::Folder(port, msg)).await?)
    }

    /// Waits until a message that is no piece can go, see [`Outbox::place`].
    pub async fn place(&self) -> Result<Place<'_>, End> {
        Ok(self.out.place().await?)
    }

    /// A port that no folder has had on this connection. What the home still sends to
    /// an old one must not reach the next. None ends the connection.
    pub fn new_port(self: &Arc<Self>, inbox: Inbox) -> Option<OpenPort> {
        let port = self.next_port.fetch_add(1, Ordering::Relaxed);
        match u16::try_from(port) {
            Ok(port) => {
                let port = Port::mine(port);
                self.ports.lock().expect("ports lock").insert(port, inbox);
                Some(self.opened(port))
            }
            Err(_) => {
                self.ctx.cancel();
                None
            }
        }
    }

    /// The outpost has picked `port`.
    pub fn open_port(self: &Arc<Self>, port: Port, inbox: Inbox) -> Result<OpenPort, String> {
        let mut ports = self.ports.lock().expect("ports lock");
        match ports.insert(port, inbox) {
            None => Ok(self.opened(port)),
            // The connection ends.
            Some(_) => Err(format!("port {} is in use", port.number)),
        }
    }

    fn opened(self: &Arc<Self>, port: Port) -> OpenPort {
        OpenPort {
            conn: self.clone(),
            port,
        }
    }

    /// Why this side ended the connection, if it did.
    pub fn broken(&self) -> Option<String> {
        self.broken.lock().expect("broken lock").clone()
    }

    /// Takes in a frame for a folder that has a port already. One for a port that
    /// was closed here meanwhile says nothing to anybody.
    pub fn take(&self, frame: Frame) -> Result<(), String> {
        let (port, frame) = match frame {
            Frame::Folder(
                _,
                Msg::Piece {
                    id,
                    piece,
                    hash,
                    bytes,
                },
            ) => {
                self.transfers.arrived(id, Some((piece, hash, bytes)));
                return Ok(());
            }
            Frame::Folder(_, Msg::NotThere { id }) => {
                self.transfers.arrived(id, None);
                return Ok(());
            }
            Frame::Folder(port, msg) => (port, Said::Msg(msg)),
            Frame::Welcome(port, welcome) => (port, Said::Welcome(welcome)),
            Frame::Closed(port, why) => (port, Said::Closed(why)),
            Frame::Hello(..) => return Err("a Hello where none is expected".into()),
        };
        let port = port.turned();
        let Some(inbox) = self.ports.lock().expect("ports lock").get(&port).cloned() else {
            return Ok(());
        };
        if let Said::Msg(Msg::Get {
            id,
            path,
            hash,
            piece,
        }) = frame
        {
            return inbox.gets.asked(id, path, hash, piece);
        }
        match inbox.role {
            InboxOf::Home(inbox) => inbox.hear(frame),
            InboxOf::Outpost(inbox) => inbox.hear(frame),
        }
    }
}

/// A folder's port on a connection. However the folder ends here, dropping this takes the
/// port away and gives the places of the pieces that it waited for to others.
pub struct OpenPort {
    conn: Arc<Conn>,
    port: Port,
}

impl Drop for OpenPort {
    fn drop(&mut self) {
        let mut ports = self.conn.ports.lock().expect("ports lock");
        ports.remove(&self.port);
        drop(ports);
        self.conn.transfers.closed(self.port);
    }
}

impl OpenPort {
    pub fn port(&self) -> Port {
        self.port
    }

    /// Tells the peer why the folder has ended here, unless it knows.
    pub async fn close(self, end: End) {
        let (conn, port) = (self.conn.clone(), self.port);
        drop(self);
        match end {
            End::Closed(_) | End::Gone => {}
            End::Folder(why) => {
                let _ = conn.out.send(Frame::Closed(port, why)).await;
            }
            End::Broken(why) => {
                conn.broken.lock().expect("broken lock").get_or_insert(why);
                conn.ctx.cancel();
            }
        }
    }
}

/// What a peer says about one folder.
#[derive(Debug)]
pub enum Said {
    Welcome(Welcome),
    Closed(String),
    Msg(Msg),
}

/// Held by one at a time. Whoever comes next ends the one before it, and waits until
/// that one has left nothing behind.
#[derive(Default)]
pub struct Seat {
    holder: Mutex<CancellationToken>,
    free: Arc<tokio::sync::Mutex<()>>,
}

/// A turn in the line for a seat.
pub struct Turn {
    mine: CancellationToken,
    free: Arc<tokio::sync::Mutex<()>>,
}

impl Seat {
    /// Ends whoever has the seat or waits for it. The order of these calls says who is the
    /// newest, so a task that has yet to begin cannot make them.
    pub fn claim(&self, ctx: &CancellationToken) -> Turn {
        let mine = ctx.child_token();
        let before = std::mem::replace(&mut *self.holder.lock().expect("seat lock"), mine.clone());
        before.cancel();
        Turn {
            mine,
            free: self.free.clone(),
        }
    }
}

impl Turn {
    /// Returns nothing if `ctx` ends first, or somebody else comes. The token ends
    /// with `ctx` or when the next one comes.
    pub async fn wait(self) -> Option<(CancellationToken, OwnedMutexGuard<()>)> {
        tokio::select! {
            biased;
            () = self.mine.cancelled() => None,
            held = self.free.lock_owned() => Some((self.mine.clone(), held)),
        }
    }
}
