// Conversion of lib/model/service_map.go.

use std::collections::HashMap;
use std::fmt;
use std::hash::Hash;
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use go::chan::Receiver;
use go::context::Context;
use go::errors::{self, Error};
use go::slog::Logger;
use parking_lot::Mutex;

pub(crate) static ERR_SVC_NOT_FOUND: LazyLock<Error> =
    LazyLock::new(|| errors::new("service not found"));

/// What a serviceMap value must offer: a cheap handle (an `Arc`) that the
/// supervisor can run. Go's constraint is `S suture.Service`.
pub(crate) trait ServiceMapValue: Clone + Send + Sync + 'static {
    fn suture_service(&self) -> Arc<dyn suture::Service>;
}

impl<T: suture::Service + 'static> ServiceMapValue for Arc<T> {
    fn suture_service(&self) -> Arc<dyn suture::Service> {
        self.clone()
    }
}

impl ServiceMapValue for Arc<dyn crate::Service> {
    fn suture_service(&self) -> Arc<dyn suture::Service> {
        self.clone()
    }
}

/// A serviceMap is a utility map of arbitrary keys to a suture.Service of
/// some kind, where adding and removing services ensures they are properly
/// started and stopped on the given Supervisor. The serviceMap is itself a
/// suture.Service and should be added to a Supervisor.
///
/// Go's serviceMap is not concurrency safe and relies on its owner's lock;
/// this one keeps its two maps behind its own mutex so it can be shared as an
/// `Arc` with the supervisor that serves it (see NOTES.md).
pub(crate) struct ServiceMap<K, S> {
    pub(crate) mut_: Mutex<ServiceMapState<K, S>>,
    pub(crate) supervisor: suture::Supervisor,
    pub(crate) event_logger: Arc<dyn events::Logger>,
}

pub(crate) struct ServiceMapState<K, S> {
    pub(crate) services: HashMap<K, S>,
    pub(crate) tokens: HashMap<K, suture::ServiceToken>,
}

pub(crate) fn new_service_map<K, S>(
    event_logger: Arc<dyn events::Logger>,
    loggers: Option<&Logger>,
) -> Arc<ServiceMap<K, S>>
where
    K: Eq + Hash + Clone + fmt::Debug + Send + Sync + 'static,
    S: ServiceMapValue,
{
    Arc::new_cyclic(|me| {
        let name = format!(
            "serviceMap[{}, {}]@{:p}",
            std::any::type_name::<K>(),
            std::any::type_name::<S>(),
            me.as_ptr()
        );
        ServiceMap {
            mut_: Mutex::new(ServiceMapState {
                services: HashMap::new(),
                tokens: HashMap::new(),
            }),
            supervisor: suture::new(name, svcutil::spec_with_debug_logger(loggers)),
            event_logger,
        }
    })
}

impl<K, S> ServiceMap<K, S>
where
    K: Eq + Hash + Clone + fmt::Debug + Send + Sync + 'static,
    S: ServiceMapValue,
{
    /// Add adds a service to the map, starting it on the supervisor. If there is
    /// already a service at the given key, it is removed first.
    pub(crate) fn add(&self, k: K, v: S) {
        let mut st = self.mut_.lock();
        if let Some(tok) = st.tokens.get(&k).cloned() {
            // There is already a service at this key, remove it first.
            let _ = self.supervisor.remove(tok);
        }
        let svc = v.suture_service();
        st.services.insert(k.clone(), v);
        let tok = self.supervisor.add(svc);
        st.tokens.insert(k, tok);
    }

    /// Get returns the service at the given key, or the empty value and false
    /// if there is no service at that key.
    pub(crate) fn get(&self, k: &K) -> Option<S> {
        self.mut_.lock().services.get(k).cloned()
    }

    /// Stop removes the service at the given key from the supervisor, stopping it.
    /// The service itself is still retained, i.e. a call to Get with the same key
    /// will still return a result.
    pub(crate) fn stop(&self, k: &K) {
        let tok = self.mut_.lock().tokens.get(k).cloned();
        if let Some(tok) = tok {
            let _ = self.supervisor.remove(tok);
        }
    }

    /// StopAndWaitChan removes the service at the given key from the supervisor,
    /// stopping it. The service itself is still retained, i.e. a call to Get with
    /// the same key will still return a result.
    /// The returned channel will produce precisely one error value: either the
    /// return value from RemoveAndWait (possibly nil), or errSvcNotFound if the
    /// service was not found.
    pub(crate) fn stop_and_wait_chan(
        &self,
        k: &K,
        timeout: Duration,
    ) -> Receiver<Result<(), Error>> {
        let (tx, ret) = go::chan::bounded(1);
        let tok = self.mut_.lock().tokens.get(k).cloned();
        if let Some(tok) = tok {
            let supervisor = self.supervisor.clone();
            std::thread::Builder::new()
                .name("serviceMap.StopAndWaitChan".into())
                .spawn(move || {
                    let _ = tx.send(supervisor.remove_and_wait(tok, timeout));
                })
                .expect("spawn serviceMap.StopAndWaitChan");
        } else {
            let _ = tx.send(Err(ERR_SVC_NOT_FOUND.clone()));
        }
        ret
    }

    /// Remove removes the service at the given key, stopping it on the supervisor.
    /// If there is no service at the given key, nothing happens. The return value
    /// indicates whether a service was removed.
    pub(crate) fn remove(&self, k: &K) -> bool {
        let mut st = self.mut_.lock();
        let found = if let Some(tok) = st.tokens.get(k).cloned() {
            let _ = self.supervisor.remove(tok);
            true
        } else {
            st.services.contains_key(k)
        };
        st.services.remove(k);
        st.tokens.remove(k);
        found
    }

    /// RemoveAndWait removes the service at the given key, stopping it on the
    /// supervisor. Returns errSvcNotFound if there is no service at the given
    /// key, otherwise the return value from the supervisor's RemoveAndWait.
    pub(crate) fn remove_and_wait(&self, k: &K, timeout: Duration) -> Result<(), Error> {
        self.remove_and_wait_chan(k, timeout)
            .recv()
            .unwrap_or_else(|_| Err(ERR_SVC_NOT_FOUND.clone()))
    }

    /// RemoveAndWaitChan removes the service at the given key, stopping it on
    /// the supervisor. The returned channel will produce precisely one error
    /// value: either the return value from RemoveAndWait (possibly nil), or
    /// errSvcNotFound if the service was not found.
    pub(crate) fn remove_and_wait_chan(
        &self,
        k: &K,
        timeout: Duration,
    ) -> Receiver<Result<(), Error>> {
        let ret = self.stop_and_wait_chan(k, timeout);
        self.mut_.lock().services.remove(k);
        ret
    }

    /// Each calls the given function for each service in the map. An error from
    /// fn will stop the iteration and be returned as-is. The map's lock is not
    /// held while fn runs: it sees a snapshot.
    pub(crate) fn each(
        &self,
        mut fn_: impl FnMut(&K, &S) -> Result<(), Error>,
    ) -> Result<(), Error> {
        let snapshot: Vec<(K, S)> = self
            .mut_
            .lock()
            .services
            .iter()
            .map(|(k, s)| (k.clone(), s.clone()))
            .collect();
        for (key, svc) in &snapshot {
            fn_(key, svc)?;
        }
        Ok(())
    }
}

impl<K, S> suture::Service for ServiceMap<K, S>
where
    K: Eq + Hash + Clone + fmt::Debug + Send + Sync + 'static,
    S: ServiceMapValue,
{
    /// Suture implementation
    fn serve(&self, ctx: Context) -> Result<(), Error> {
        self.supervisor.serve(ctx)
    }

    fn name(&self) -> String {
        self.to_string()
    }

    fn supervisor(&self) -> Option<&suture::Supervisor> {
        Some(&self.supervisor)
    }
}

impl<K, S> fmt::Display for ServiceMap<K, S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "serviceMap[{}, {}]@{:p}",
            std::any::type_name::<K>(),
            std::any::type_name::<S>(),
            self
        )
    }
}
