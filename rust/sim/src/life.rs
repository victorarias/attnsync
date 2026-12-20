use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, Weak};

use crate::link::Conn;

/// One run of an engine on a machine, from its start to its crash or stop.
/// When a life ends, its disk handle fails every call and its connections
/// break at once, as when a process dies.
#[derive(Debug, Default)]
pub struct Life {
    dead: AtomicBool,
    conns: Mutex<Vec<Weak<Conn>>>,
}

impl Life {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    pub fn is_dead(&self) -> bool {
        self.dead.load(Ordering::SeqCst)
    }

    pub(crate) fn end(&self) {
        self.dead.store(true, Ordering::SeqCst);
        let conns = std::mem::take(&mut *self.conns.lock().expect("life lock"));
        for conn in conns.iter().filter_map(Weak::upgrade) {
            conn.cut();
        }
    }

    pub(crate) fn hold(&self, conn: &Arc<Conn>) {
        self.conns
            .lock()
            .expect("life lock")
            .push(Arc::downgrade(conn));
    }
}
