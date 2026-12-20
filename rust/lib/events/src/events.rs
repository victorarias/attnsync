// Conversion of lib/events/events.go.

//! Package events provides event subscription and polling functionality.

use std::any::Any;
use std::fmt;
use std::ops::{BitAnd, BitOr, BitOrAssign};
use std::sync::{Arc, LazyLock, Mutex, Weak};
use std::time::Duration;

use go::chan::{self, Receiver, Sender, select};
use go::context::{self, Context};
use go::errors::{self, Error};
use go::time::{Time, Timer};
use syncutil::TimeoutCond;

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
pub struct EventType(pub i64);

pub const STARTING: EventType = EventType(1 << 0);
pub const STARTUP_COMPLETE: EventType = EventType(1 << 1);
pub const DEVICE_DISCOVERED: EventType = EventType(1 << 2);
pub const DEVICE_CONNECTED: EventType = EventType(1 << 3);
pub const DEVICE_DISCONNECTED: EventType = EventType(1 << 4);
pub const DEVICE_REJECTED: EventType = EventType(1 << 5); // DEPRECATED, superseded by PendingDevicesChanged
pub const PENDING_DEVICES_CHANGED: EventType = EventType(1 << 6);
pub const DEVICE_PAUSED: EventType = EventType(1 << 7);
pub const DEVICE_RESUMED: EventType = EventType(1 << 8);
pub const CLUSTER_CONFIG_RECEIVED: EventType = EventType(1 << 9);
pub const LOCAL_CHANGE_DETECTED: EventType = EventType(1 << 10);
pub const REMOTE_CHANGE_DETECTED: EventType = EventType(1 << 11);
pub const LOCAL_INDEX_UPDATED: EventType = EventType(1 << 12);
pub const REMOTE_INDEX_UPDATED: EventType = EventType(1 << 13);
pub const ITEM_STARTED: EventType = EventType(1 << 14);
pub const ITEM_FINISHED: EventType = EventType(1 << 15);
pub const STATE_CHANGED: EventType = EventType(1 << 16);
pub const FOLDER_REJECTED: EventType = EventType(1 << 17); // DEPRECATED, superseded by PendingFoldersChanged
pub const PENDING_FOLDERS_CHANGED: EventType = EventType(1 << 18);
pub const CONFIG_SAVED: EventType = EventType(1 << 19);
pub const DOWNLOAD_PROGRESS: EventType = EventType(1 << 20);
pub const REMOTE_DOWNLOAD_PROGRESS: EventType = EventType(1 << 21);
pub const FOLDER_SUMMARY: EventType = EventType(1 << 22);
pub const FOLDER_COMPLETION: EventType = EventType(1 << 23);
pub const FOLDER_ERRORS: EventType = EventType(1 << 24);
pub const FOLDER_SCAN_PROGRESS: EventType = EventType(1 << 25);
pub const FOLDER_PAUSED: EventType = EventType(1 << 26);
pub const FOLDER_RESUMED: EventType = EventType(1 << 27);
pub const FOLDER_WATCH_STATE_CHANGED: EventType = EventType(1 << 28);
pub const LISTEN_ADDRESSES_CHANGED: EventType = EventType(1 << 29);
pub const LOGIN_ATTEMPT: EventType = EventType(1 << 30);
pub const FAILURE: EventType = EventType(1 << 31);
pub const UPGRADE_RESTART_SCHEDULED: EventType = EventType(1 << 32);

pub const ALL_EVENTS: EventType = EventType((1 << 33) - 1);

impl BitOr for EventType {
    type Output = EventType;
    fn bitor(self, rhs: EventType) -> EventType {
        EventType(self.0 | rhs.0)
    }
}

impl BitOrAssign for EventType {
    fn bitor_assign(&mut self, rhs: EventType) {
        self.0 |= rhs.0;
    }
}

impl BitAnd for EventType {
    type Output = EventType;
    fn bitand(self, rhs: EventType) -> EventType {
        EventType(self.0 & rhs.0)
    }
}

/// Go's `runningTests`, which the Go tests set from `init`.
pub(crate) const RUNNING_TESTS: bool = cfg!(test);
static ERR_NOOP: LazyLock<Error> = LazyLock::new(|| errors::new("method of a noop object called"));

pub(crate) const EVENT_LOG_TIMEOUT: Duration = Duration::from_millis(15);

impl fmt::Display for EventType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match *self {
            STARTING => "Starting",
            STARTUP_COMPLETE => "StartupComplete",
            DEVICE_DISCOVERED => "DeviceDiscovered",
            DEVICE_CONNECTED => "DeviceConnected",
            DEVICE_DISCONNECTED => "DeviceDisconnected",
            DEVICE_REJECTED => "DeviceRejected",
            PENDING_DEVICES_CHANGED => "PendingDevicesChanged",
            LOCAL_CHANGE_DETECTED => "LocalChangeDetected",
            REMOTE_CHANGE_DETECTED => "RemoteChangeDetected",
            LOCAL_INDEX_UPDATED => "LocalIndexUpdated",
            REMOTE_INDEX_UPDATED => "RemoteIndexUpdated",
            ITEM_STARTED => "ItemStarted",
            ITEM_FINISHED => "ItemFinished",
            STATE_CHANGED => "StateChanged",
            FOLDER_REJECTED => "FolderRejected",
            PENDING_FOLDERS_CHANGED => "PendingFoldersChanged",
            CONFIG_SAVED => "ConfigSaved",
            DOWNLOAD_PROGRESS => "DownloadProgress",
            REMOTE_DOWNLOAD_PROGRESS => "RemoteDownloadProgress",
            FOLDER_SUMMARY => "FolderSummary",
            FOLDER_COMPLETION => "FolderCompletion",
            FOLDER_ERRORS => "FolderErrors",
            DEVICE_PAUSED => "DevicePaused",
            DEVICE_RESUMED => "DeviceResumed",
            CLUSTER_CONFIG_RECEIVED => "ClusterConfigReceived",
            FOLDER_SCAN_PROGRESS => "FolderScanProgress",
            FOLDER_PAUSED => "FolderPaused",
            FOLDER_RESUMED => "FolderResumed",
            LISTEN_ADDRESSES_CHANGED => "ListenAddressesChanged",
            LOGIN_ATTEMPT => "LoginAttempt",
            FOLDER_WATCH_STATE_CHANGED => "FolderWatchStateChanged",
            FAILURE => "Failure",
            UPGRADE_RESTART_SCHEDULED => "UpgradeRestartScheduled",
            _ => "Unknown",
        })
    }
}

impl EventType {
    pub fn marshal_text(&self) -> String {
        self.to_string()
    }
}

/// Go's `MarshalText`: the event type's name.
impl serde::Serialize for EventType {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&self.marshal_text())
    }
}

/// Go's `UnmarshalJSON`: a JSON string holding the name.
impl<'de> serde::Deserialize<'de> for EventType {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<EventType, D::Error> {
        let s = String::deserialize(d)?;

        Ok(unmarshal_event_type(&s))
    }
}

pub fn unmarshal_event_type(s: &str) -> EventType {
    match s {
        "Starting" => STARTING,
        "StartupComplete" => STARTUP_COMPLETE,
        "DeviceDiscovered" => DEVICE_DISCOVERED,
        "DeviceConnected" => DEVICE_CONNECTED,
        "DeviceDisconnected" => DEVICE_DISCONNECTED,
        "DeviceRejected" => DEVICE_REJECTED,
        "PendingDevicesChanged" => PENDING_DEVICES_CHANGED,
        "LocalChangeDetected" => LOCAL_CHANGE_DETECTED,
        "RemoteChangeDetected" => REMOTE_CHANGE_DETECTED,
        "LocalIndexUpdated" => LOCAL_INDEX_UPDATED,
        "RemoteIndexUpdated" => REMOTE_INDEX_UPDATED,
        "ItemStarted" => ITEM_STARTED,
        "ItemFinished" => ITEM_FINISHED,
        "StateChanged" => STATE_CHANGED,
        "FolderRejected" => FOLDER_REJECTED,
        "PendingFoldersChanged" => PENDING_FOLDERS_CHANGED,
        "ConfigSaved" => CONFIG_SAVED,
        "DownloadProgress" => DOWNLOAD_PROGRESS,
        "RemoteDownloadProgress" => REMOTE_DOWNLOAD_PROGRESS,
        "FolderSummary" => FOLDER_SUMMARY,
        "FolderCompletion" => FOLDER_COMPLETION,
        "FolderErrors" => FOLDER_ERRORS,
        "DevicePaused" => DEVICE_PAUSED,
        "DeviceResumed" => DEVICE_RESUMED,
        "ClusterConfigReceived" => CLUSTER_CONFIG_RECEIVED,
        "FolderScanProgress" => FOLDER_SCAN_PROGRESS,
        "FolderPaused" => FOLDER_PAUSED,
        "FolderResumed" => FOLDER_RESUMED,
        "ListenAddressesChanged" => LISTEN_ADDRESSES_CHANGED,
        "LoginAttempt" => LOGIN_ATTEMPT,
        "FolderWatchStateChanged" => FOLDER_WATCH_STATE_CHANGED,
        "Failure" => FAILURE,
        "UpgradeRestartScheduled" => UPGRADE_RESTART_SCHEDULED,
        _ => EventType(0),
    }
}

pub const BUFFER_SIZE: usize = 64;

/// What an event carries: Go's `any`, read back with `Event::data_as`.
pub trait EventData: Any + Send + Sync + fmt::Debug {}
impl<T: Any + Send + Sync + fmt::Debug> EventData for T {}

/// An event's payload; `None` is Go's nil.
pub type Data = Option<Arc<dyn EventData>>;

/// Wraps a value as an event's payload: `l.log(DEVICE_CONNECTED, data("foo"))`.
pub fn data(v: impl EventData) -> Data {
    Some(Arc::new(v))
}

pub trait Logger: suture::Service {
    fn log(&self, t: EventType, data: Data);
    fn subscribe(&self, mask: EventType) -> Arc<dyn Subscription>;
    fn subscribe_context(
        &self,
        ctx: &Context,
        mask: EventType,
    ) -> Result<Arc<dyn Subscription>, Error>;
}

/// A subscription's setup, run on the logger's thread (Go's `func(context.Context)`).
type Func = Box<dyn FnOnce(&Context, &mut LoggerState) + Send>;

struct LoggerImpl {
    sl: go::slog::Logger,
    /// Go's fields that only the serving goroutine touches.
    state: Mutex<LoggerState>,
    timeout: Timer,
    events: (Sender<Event>, Receiver<Event>),
    funcs: (Sender<Func>, Receiver<Func>),
    to_unsubscribe: (
        Sender<Arc<SubscriptionImpl>>,
        Receiver<Arc<SubscriptionImpl>>,
    ),
}

#[derive(Default)]
struct LoggerState {
    subs: Vec<Arc<SubscriptionImpl>>,
    next_subscription_ids: Vec<i64>,
    next_global_id: i64,
}

#[derive(Clone, Debug, Default)]
pub struct Event {
    /// Per-subscription sequential event ID. Named "id" for backwards compatibility with the REST API
    pub subscription_id: i64,
    /// Global ID of the event across all subscriptions
    pub global_id: i64,
    pub time: Time,
    pub r#type: EventType,
    pub data: Data,
}

impl Event {
    /// Go's `ev.Data.(T)`: the payload when it is a `T`.
    pub fn data_as<T: Any>(&self) -> Option<&T> {
        let d: &dyn Any = self.data.as_deref()?;
        d.downcast_ref::<T>()
    }
}

/// Go's `json.Unmarshal` into an `Event`: the payload becomes the decoded
/// `serde_json::Value` (Go's `any` holds `map[string]any` and the like).
impl<'de> serde::Deserialize<'de> for Event {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Event, D::Error> {
        #[derive(serde::Deserialize)]
        struct Wire {
            #[serde(default)]
            id: i64,
            #[serde(default, rename = "globalID")]
            global_id: i64,
            #[serde(default)]
            time: Time,
            #[serde(default)]
            r#type: EventType,
            #[serde(default)]
            data: serde_json::Value,
        }
        let w = Wire::deserialize(d)?;
        Ok(Event {
            subscription_id: w.id,
            global_id: w.global_id,
            time: w.time,
            r#type: w.r#type,
            data: match w.data {
                serde_json::Value::Null => None,
                v => data(v),
            },
        })
    }
}

pub trait Subscription: Send + Sync {
    fn c(&self) -> &Receiver<Event>;
    fn overflow(&self) -> &Receiver<()>;
    fn poll(&self, timeout: Duration) -> Result<Event, Error>;
    fn mask(&self) -> EventType;
    fn unsubscribe(&self);
}

struct SubscriptionImpl {
    me: Weak<SubscriptionImpl>,
    sl: go::slog::Logger,
    mask: EventType,
    /// The sending half of Go's `events`; closing the channel is taking it.
    events_tx: Mutex<Option<Sender<Event>>>,
    events: Receiver<Event>,
    overflow_tx: Sender<()>,
    overflow: Receiver<()>,
    to_unsubscribe: Sender<Arc<SubscriptionImpl>>,
    timeout: Timer,
    ctx: Context,
}

pub static ERR_TIMEOUT: LazyLock<Error> = LazyLock::new(|| errors::new("timeout"));
pub static ERR_CLOSED: LazyLock<Error> = LazyLock::new(|| errors::new("closed"));

pub fn new_logger(loggers: Option<&go::slog::Logger>) -> Arc<dyn Logger> {
    let l = LoggerImpl {
        sl: slogutil::logger(loggers),
        state: Mutex::new(LoggerState::default()),
        timeout: Timer::new(Duration::from_secs(1)),
        events: chan::bounded(BUFFER_SIZE),
        funcs: chan::bounded(0),
        to_unsubscribe: chan::bounded(0),
    };
    // Make sure the timer is in the stopped state and hasn't fired anything
    // into the channel.
    if !l.timeout.stop() {
        let _ = l.timeout.c().recv();
    }
    Arc::new(l)
}

impl suture::Service for LoggerImpl {
    fn serve(&self, ctx: Context) -> Result<(), Error> {
        let mut st = self.state.lock().unwrap();
        loop {
            select! {
                recv(self.events.1) -> e => {
                    // Incoming events get sent
                    if let Ok(e) = e {
                        self.send_event(&mut st, e);
                    }
                }

                recv(self.funcs.1) -> f => {
                    // Subscriptions are handled here.
                    if let Ok(f) = f {
                        f(&ctx, &mut st);
                    }
                }

                recv(self.to_unsubscribe.1) -> s => {
                    if let Ok(s) = s {
                        self.unsubscribe(&mut st, &s);
                    }
                }

                recv(ctx.done()) -> _ => break,
            }
        }

        // Closing the event channels corresponds to what happens when a
        // subscription is unsubscribed; this stops any BufferedSubscription,
        // makes Poll() return ErrClosed, etc.
        for s in &st.subs {
            s.events_tx.lock().unwrap().take();
        }

        Ok(())
    }

    fn name(&self) -> String {
        format!("events.Logger/@{:p}", self)
    }
}

impl Logger for LoggerImpl {
    fn log(&self, t: EventType, data: Data) {
        let _ = self.events.0.send(Event {
            time: go::time::now(), // intentionally high precision
            r#type: t,
            data,
            // SubscriptionID and GlobalID are set in sendEvent
            ..Default::default()
        });
    }

    fn subscribe(&self, mask: EventType) -> Arc<dyn Subscription> {
        self.subscribe_context(&context::background(), mask)
            .expect("a background context is never done")
    }

    fn subscribe_context(
        &self,
        ctx: &Context,
        mask: EventType,
    ) -> Result<Arc<dyn Subscription>, Error> {
        let (res_tx, res) = chan::bounded::<Arc<SubscriptionImpl>>(1);
        let sl = self.sl.clone();
        let to_unsubscribe = self.to_unsubscribe.0.clone();
        let create: Func = Box::new(move |ctx: &Context, st: &mut LoggerState| {
            slogutil::adapter(Some(&sl)).debugln(&[&"subscribe", &mask]);

            let (events_tx, events) = chan::bounded(BUFFER_SIZE);
            let (overflow_tx, overflow) = chan::bounded(1);
            let s = Arc::new_cyclic(|me| SubscriptionImpl {
                me: me.clone(),
                sl,
                mask,
                events_tx: Mutex::new(Some(events_tx)),
                events,
                overflow_tx,
                overflow,
                to_unsubscribe,
                timeout: Timer::new(Duration::ZERO),
                ctx: ctx.clone(),
            });

            // We need to create the timeout timer in the stopped, non-fired state so
            // that Subscription.Poll() can safely reset it and select on the timeout
            // channel. This ensures the timer is stopped and the channel drained.
            if RUNNING_TESTS {
                // Make the behavior stable when running tests to avoid randomly
                // varying test coverage. This ensures, in practice if not in
                // theory, that the timer fires and we take the true branch of the
                // next if.
                std::thread::yield_now();
            }
            if !s.timeout.stop() {
                let _ = s.timeout.c().recv();
            }

            st.subs.push(s.clone());
            st.next_subscription_ids.push(1);
            let _ = res_tx.send(s);
        });
        select! {
            send(self.funcs.0, create) -> _ => {
                let s: Arc<dyn Subscription> = res.recv().expect("the logger answers a subscription it took");
                Ok(s)
            }
            recv(ctx.done()) -> _ => Err(ctx.err().expect("a done context has an error")),
        }
    }
}

impl LoggerImpl {
    fn send_event(&self, st: &mut LoggerState, mut e: Event) {
        st.next_global_id += 1;
        slogutil::adapter(Some(&self.sl)).debugln(&[
            &"log",
            &st.next_global_id,
            &e.r#type,
            &DataDisplay(&e.data),
        ]);

        e.global_id = st.next_global_id;

        let LoggerState {
            subs,
            next_subscription_ids,
            ..
        } = st;
        for (i, s) in subs.iter().enumerate() {
            if (s.mask & e.r#type).0 != 0 {
                e.subscription_id = next_subscription_ids[i];
                next_subscription_ids[i] += 1;

                self.timeout.reset(EVENT_LOG_TIMEOUT);
                let mut timed_out = false;

                let events = s
                    .events_tx
                    .lock()
                    .unwrap()
                    .clone()
                    .expect("a subscribed subscription's channel is open");
                select! {
                    send(events, e.clone()) -> _ => {}
                    recv(self.timeout.c()) -> _ => {
                        // if s.events is not ready, drop the event
                        timed_out = true;
                        select! {
                            send(s.overflow_tx, ()) -> _ => {}
                            default => {}
                        }
                    }
                }

                // If stop returns false it already sent something to the
                // channel. If we didn't already read it above we must do so now
                // or we get a spurious timeout on the next loop.
                if !self.timeout.stop() && !timed_out {
                    let _ = self.timeout.c().recv();
                }
            }
        }
    }

    fn unsubscribe(&self, st: &mut LoggerState, s: &Arc<SubscriptionImpl>) {
        slogutil::adapter(Some(&self.sl)).debugln(&[&"unsubscribe", &s.mask]);
        if let Some(i) = st.subs.iter().position(|ss| Arc::ptr_eq(s, ss)) {
            st.subs.swap_remove(i);
            st.next_subscription_ids.swap_remove(i);
        }
        s.events_tx.lock().unwrap().take();
    }
}

/// Go's `%v` of an event's payload in the debug log: its `Debug` form.
struct DataDisplay<'a>(&'a Data);

impl fmt::Display for DataDisplay<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.0 {
            Some(d) => write!(f, "{d:?}"),
            None => f.write_str("<nil>"),
        }
    }
}

impl Subscription for SubscriptionImpl {
    /// Poll returns an event from the subscription or an error if the poll times
    /// out of the event channel is closed. Poll should not be called concurrently
    /// from multiple goroutines for a single subscription.
    fn poll(&self, timeout: Duration) -> Result<Event, Error> {
        slogutil::adapter(Some(&self.sl)).debugln(&[&"poll", &go::time::format_duration(timeout)]);

        self.timeout.reset(timeout);

        select! {
            recv(self.events) -> e => {
                let Ok(e) = e else {
                    return Err(ERR_CLOSED.clone());
                };
                if RUNNING_TESTS {
                    // Make the behavior stable when running tests to avoid randomly
                    // varying test coverage. This ensures, in practice if not in
                    // theory, that the timer fires and we take the true branch of
                    // the next if.
                    self.timeout.reset(Duration::ZERO);
                    std::thread::yield_now();
                }
                if !self.timeout.stop() {
                    // The timeout must be stopped and possibly drained to be ready
                    // for reuse in the next call.
                    let _ = self.timeout.c().recv();
                }
                Ok(e)
            }
            recv(self.timeout.c()) -> _ => Err(ERR_TIMEOUT.clone()),
        }
    }

    fn c(&self) -> &Receiver<Event> {
        &self.events
    }

    fn mask(&self) -> EventType {
        self.mask
    }

    fn overflow(&self) -> &Receiver<()> {
        &self.overflow
    }

    fn unsubscribe(&self) {
        let me = self.me.upgrade().expect("a subscription in use is alive");
        select! {
            send(self.to_unsubscribe, me) -> _ => {}
            recv(self.ctx.done()) -> _ => {}
        }
    }
}

struct BufferedSubscriptionImpl {
    sub: Arc<dyn Subscription>,
    /// Go's `mut` and `cond`, with the fields `mut` guards.
    cond: TimeoutCond<BufState>,
}

struct BufState {
    buf: Vec<Event>,
    next: usize,
    /// Current SubscriptionID
    cur: i64,
}

pub trait BufferedSubscription: Send + Sync {
    fn since(&self, id: i64, into: Vec<Event>, timeout: Duration) -> Vec<Event>;
    fn mask(&self) -> EventType;
}

pub fn new_buffered_subscription(
    s: Arc<dyn Subscription>,
    size: usize,
) -> Arc<dyn BufferedSubscription> {
    let bs = Arc::new(BufferedSubscriptionImpl {
        sub: s,
        cond: TimeoutCond::new(BufState {
            buf: vec![Event::default(); size],
            next: 0,
            cur: 0,
        }),
    });
    let polling = bs.clone();
    std::thread::Builder::new()
        .name("events.bufferedSubscription".to_string())
        .spawn(move || polling.polling_loop())
        .expect("spawning a thread");
    bs
}

impl BufferedSubscriptionImpl {
    fn polling_loop(&self) {
        for ev in self.sub.c().clone().iter() {
            let mut s = self.cond.l.lock().unwrap();
            let next = s.next;
            s.cur = ev.subscription_id;
            s.buf[next] = ev;
            s.next = (next + 1) % s.buf.len();
            self.cond.broadcast();
            drop(s);
        }
    }
}

impl BufferedSubscription for BufferedSubscriptionImpl {
    fn since(&self, id: i64, mut into: Vec<Event>, timeout: Duration) -> Vec<Event> {
        let mut s = self.cond.l.lock().unwrap();

        // Check once first before generating the TimeoutCondWaiter
        if id >= s.cur {
            let waiter = self.cond.setup_wait(timeout);
            go::defer!(waiter.stop());

            while id >= s.cur {
                let events_available;
                (s, events_available) = waiter.wait(s);
                if !events_available {
                    // Timed out
                    return into;
                }
            }
        }

        for i in s.next..s.buf.len() {
            if s.buf[i].subscription_id > id {
                into.push(s.buf[i].clone());
            }
        }
        for i in 0..s.next {
            if s.buf[i].subscription_id > id {
                into.push(s.buf[i].clone());
            }
        }

        into
    }

    fn mask(&self) -> EventType {
        self.sub.mask()
    }
}

/// Error returns a string pointer suitable for JSON marshalling errors. It
/// retains the "null on success" semantics, but ensures the error result is a
/// string regardless of the underlying concrete error type.
pub fn error(err: Option<&Error>) -> Option<String> {
    err.map(|err| err.error())
}

struct NoopLogger;

pub static NOOP_LOGGER: LazyLock<Arc<dyn Logger>> = LazyLock::new(|| Arc::new(NoopLogger));

impl suture::Service for NoopLogger {
    fn serve(&self, _ctx: Context) -> Result<(), Error> {
        Ok(())
    }
}

impl Logger for NoopLogger {
    fn log(&self, _t: EventType, _data: Data) {}

    fn subscribe(&self, _mask: EventType) -> Arc<dyn Subscription> {
        Arc::new(NoopSubscription::default())
    }

    fn subscribe_context(
        &self,
        ctx: &Context,
        _mask: EventType,
    ) -> Result<Arc<dyn Subscription>, Error> {
        if let Some(err) = ctx.err() {
            return Err(err);
        }
        Ok(Arc::new(NoopSubscription::default()))
    }
}

/// Go's nil channels, which never deliver.
struct NoopSubscription {
    c: Receiver<Event>,
    overflow: Receiver<()>,
}

impl Default for NoopSubscription {
    fn default() -> NoopSubscription {
        NoopSubscription {
            c: chan::never(),
            overflow: chan::never(),
        }
    }
}

impl Subscription for NoopSubscription {
    fn overflow(&self) -> &Receiver<()> {
        &self.overflow
    }

    fn c(&self) -> &Receiver<Event> {
        &self.c
    }

    fn poll(&self, _timeout: Duration) -> Result<Event, Error> {
        Err(ERR_NOOP.clone())
    }

    fn mask(&self) -> EventType {
        EventType(0)
    }

    fn unsubscribe(&self) {}
}
