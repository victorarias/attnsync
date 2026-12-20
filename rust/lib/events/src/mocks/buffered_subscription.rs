// Conversion of lib/events/mocks/buffered_subscription.go (counterfeiter).

use std::collections::HashMap;
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use crate::{Event, EventType};

type MaskStub = Arc<dyn Fn() -> EventType + Send + Sync>;
type SinceStub = Arc<dyn Fn(i64, Vec<Event>, Duration) -> Vec<Event> + Send + Sync>;

/// A recorded call's arguments, as Go's `[]interface{}`.
#[derive(Clone, Debug)]
pub enum Invocation {
    Mask,
    Since(i64, Vec<Event>, Duration),
}

#[derive(Default)]
struct MaskState {
    stub: Option<MaskStub>,
    args_for_call: usize,
    returns: EventType,
    returns_on_call: HashMap<usize, EventType>,
}

#[derive(Default)]
struct SinceState {
    stub: Option<SinceStub>,
    args_for_call: Vec<(i64, Vec<Event>, Duration)>,
    returns: Vec<Event>,
    returns_on_call: HashMap<usize, Vec<Event>>,
}

#[derive(Default)]
pub struct BufferedSubscription {
    mask_mutex: RwLock<MaskState>,
    since_mutex: RwLock<SinceState>,
    invocations: Mutex<HashMap<String, Vec<Invocation>>>,
}

impl crate::BufferedSubscription for BufferedSubscription {
    fn mask(&self) -> EventType {
        let mut m = self.mask_mutex.write().unwrap();
        let specific = m.returns_on_call.get(&m.args_for_call).copied();
        m.args_for_call += 1;
        let stub = m.stub.clone();
        let fake_returns = m.returns;
        self.record_invocation("Mask", Invocation::Mask);
        drop(m);
        if let Some(stub) = stub {
            return stub();
        }
        if let Some(ret) = specific {
            return ret;
        }
        fake_returns
    }

    fn since(&self, arg1: i64, arg2: Vec<Event>, arg3: Duration) -> Vec<Event> {
        let mut m = self.since_mutex.write().unwrap();
        let specific = m.returns_on_call.get(&m.args_for_call.len()).cloned();
        m.args_for_call.push((arg1, arg2.clone(), arg3));
        let stub = m.stub.clone();
        let fake_returns = m.returns.clone();
        self.record_invocation("Since", Invocation::Since(arg1, arg2.clone(), arg3));
        drop(m);
        if let Some(stub) = stub {
            return stub(arg1, arg2, arg3);
        }
        if let Some(ret) = specific {
            return ret;
        }
        fake_returns
    }
}

impl BufferedSubscription {
    pub fn mask_call_count(&self) -> usize {
        self.mask_mutex.read().unwrap().args_for_call
    }

    pub fn mask_calls(&self, stub: impl Fn() -> EventType + Send + Sync + 'static) {
        self.mask_mutex.write().unwrap().stub = Some(Arc::new(stub));
    }

    pub fn mask_returns(&self, result1: EventType) {
        let mut m = self.mask_mutex.write().unwrap();
        m.stub = None;
        m.returns = result1;
    }

    pub fn mask_returns_on_call(&self, i: usize, result1: EventType) {
        let mut m = self.mask_mutex.write().unwrap();
        m.stub = None;
        m.returns_on_call.insert(i, result1);
    }

    pub fn since_call_count(&self) -> usize {
        self.since_mutex.read().unwrap().args_for_call.len()
    }

    pub fn since_calls(
        &self,
        stub: impl Fn(i64, Vec<Event>, Duration) -> Vec<Event> + Send + Sync + 'static,
    ) {
        self.since_mutex.write().unwrap().stub = Some(Arc::new(stub));
    }

    pub fn since_args_for_call(&self, i: usize) -> (i64, Vec<Event>, Duration) {
        self.since_mutex.read().unwrap().args_for_call[i].clone()
    }

    pub fn since_returns(&self, result1: Vec<Event>) {
        let mut m = self.since_mutex.write().unwrap();
        m.stub = None;
        m.returns = result1;
    }

    pub fn since_returns_on_call(&self, i: usize, result1: Vec<Event>) {
        let mut m = self.since_mutex.write().unwrap();
        m.stub = None;
        m.returns_on_call.insert(i, result1);
    }

    pub fn invocations(&self) -> HashMap<String, Vec<Invocation>> {
        self.invocations.lock().unwrap().clone()
    }

    fn record_invocation(&self, key: &str, args: Invocation) {
        self.invocations
            .lock()
            .unwrap()
            .entry(key.to_string())
            .or_default()
            .push(args);
    }
}
