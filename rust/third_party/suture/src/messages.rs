//! The messages a supervisor's loop receives, and the helpers that send them.

use std::any::Any;
use std::sync::Arc;

use go::chan::select;
use go::errors::Error;

use crate::supervisor::ServiceId;
use crate::{Service, Supervisor};

pub(crate) enum SupervisorMessage {
    ListServices(go::chan::Sender<Vec<Arc<dyn Service>>>),
    RemoveService {
        id: ServiceId,
        notification: Option<go::chan::Sender<()>>,
    },
    Sync,
    ServiceFailed {
        id: ServiceId,
        panic_val: Box<dyn Any + Send>,
        stacktrace: String,
    },
    ServiceEnded {
        id: ServiceId,
        err: Option<Error>,
    },
    AddService {
        service: Arc<dyn Service>,
        name: String,
        response: go::chan::Sender<ServiceId>,
    },
}

impl Supervisor {
    /// Returns once the supervisor's loop has taken a message, or at once if
    /// the supervisor has stopped.
    pub(crate) fn sync(&self) {
        let s = &self.0;
        select! {
            send(s.control.0, SupervisorMessage::Sync) -> _ => {}
            recv(s.liveness.chan()) -> _ => {}
        }
    }

    pub(crate) fn fail(&self, id: ServiceId, panic_val: Box<dyn Any + Send>, stacktrace: String) {
        let s = &self.0;
        select! {
            send(s.control.0, SupervisorMessage::ServiceFailed { id, panic_val, stacktrace }) -> _ => {}
            recv(s.liveness.chan()) -> _ => {}
        }
    }

    pub(crate) fn service_ended(&self, id: ServiceId, err: Option<Error>) {
        let _ = self.send_control(SupervisorMessage::ServiceEnded { id, err });
    }
}
