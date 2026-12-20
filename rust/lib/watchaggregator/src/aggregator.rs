// Conversion of lib/watchaggregator/aggregator.go.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::sync::Arc;
use std::time::{Duration, Instant};

use config::{Committer, Configuration, FolderConfiguration};
use go::chan::{self, Receiver, Sender, bounded, select};
use go::context::Context;
use go::filepath;
use go::time::Timer;
use parking_lot::Mutex;

use crate::debug::L;

// Not meant to be changed, but must be changeable for tests: Go's TestMain
// sets 32 and 8 for the package's tests.
#[cfg(not(test))]
pub(crate) const MAX_FILES: usize = 512;
#[cfg(not(test))]
pub(crate) const MAX_FILES_PER_DIR: usize = 128;
#[cfg(test)]
pub(crate) const MAX_FILES: usize = 32;
#[cfg(test)]
pub(crate) const MAX_FILES_PER_DIR: usize = 8;

/// aggregatedEvent represents potentially multiple events at and/or recursively
/// below one path until it times out and a scan is scheduled.
/// If it represents multiple events and there are events of both Remove and
/// NonRemove types, the evType attribute is Mixed (as returned by fs.Event.Merge).
#[derive(Clone, Copy, Debug)]
pub(crate) struct AggregatedEvent {
    pub(crate) first_mod_time: Instant,
    pub(crate) last_mod_time: Instant,
    pub(crate) ev_type: fs::EventType,
}

/// Stores both aggregated events directly within this directory and
/// child directories recursively containing aggregated events themselves.
/// (Go stores pointers; the tree owns them here.)
#[derive(Debug, Default)]
pub(crate) struct EventDir {
    pub(crate) events: HashMap<String, AggregatedEvent>,
    pub(crate) dirs: HashMap<String, EventDir>,
}

fn new_event_dir() -> EventDir {
    EventDir {
        events: HashMap::new(),
        dirs: HashMap::new(),
    }
}

impl EventDir {
    fn child_count(&self) -> usize {
        self.events.len() + self.dirs.len()
    }

    fn first_mod_time(&self) -> Instant {
        if self.child_count() == 0 {
            panic!("bug: firstModTime must not be used on empty eventDir");
        }
        let mut first_mod_time = Instant::now();
        for child_dir in self.dirs.values() {
            let dir_time = child_dir.first_mod_time();
            if dir_time < first_mod_time {
                first_mod_time = dir_time;
            }
        }
        for event in self.events.values() {
            if event.first_mod_time < first_mod_time {
                first_mod_time = event.first_mod_time;
            }
        }
        first_mod_time
    }

    fn event_type(&self) -> fs::EventType {
        if self.child_count() == 0 {
            panic!("bug: eventType must not be used on empty eventDir");
        }
        let mut ev_type = fs::EventType::default();
        for child_dir in self.dirs.values() {
            ev_type.0 |= child_dir.event_type().0;
            if ev_type == fs::MIXED {
                return fs::MIXED;
            }
        }
        for event in self.events.values() {
            ev_type.0 |= event.ev_type.0;
            if ev_type == fs::MIXED {
                return fs::MIXED;
            }
        }
        ev_type
    }
}

/// Go's `aggregator`. The main loop's goroutine owns it; what the config
/// wrapper's goroutine uses (`CommitConfiguration`, `String`) is the
/// separate [ConfigCommitter].
pub(crate) struct Aggregator {
    pub(crate) folder_cfg: FolderConfiguration,
    folder_cfg_update: Receiver<FolderConfiguration>,
    /// Time after which an event is scheduled for scanning when no modifications occur.
    pub(crate) notify_delay: Duration,
    /// Time after which an event is scheduled for scanning even though modifications occur.
    pub(crate) notify_timeout: Duration,
    notify_timer: Option<Timer>,
    notify_timer_needs_reset: bool,
    notify_timer_reset_chan: (Sender<Duration>, Receiver<Duration>),
    counts: EventCounter,
    pub(crate) root: EventDir,
    ctx: Context,
    committer: Arc<ConfigCommitter>,
}

#[derive(Clone, Copy, Debug, Default)]
struct EventCounter {
    removes: i64, // Includes mixed events.
    non_removes: i64,
}

impl EventCounter {
    fn add(&mut self, typ: fs::EventType, n: i64) {
        if typ.0 & fs::REMOVE.0 != 0 {
            self.removes += n;
        } else {
            self.non_removes += n;
        }
    }

    fn total(&self) -> i64 {
        self.removes + self.non_removes
    }
}

pub(crate) fn new_aggregator(ctx: Context, folder_cfg: FolderConfiguration) -> Aggregator {
    let (folder_cfg_update_tx, folder_cfg_update) = bounded(0);
    let committer = Arc::new(ConfigCommitter {
        // folderID never changes and is accessed in CommitConfiguration, which
        // asynchronously updates folderCfg -> can't use folderCfg.ID (racy)
        folder_id: folder_cfg.id.clone(),
        folder_cfg_update: folder_cfg_update_tx,
        ctx: ctx.clone(),
        description: Mutex::new(folder_cfg.description()),
    });
    let mut a = Aggregator {
        folder_cfg: FolderConfiguration::default(),
        folder_cfg_update,
        notify_delay: Duration::ZERO,
        notify_timeout: Duration::ZERO,
        notify_timer: None,
        notify_timer_needs_reset: false,
        notify_timer_reset_chan: bounded(0),
        counts: EventCounter::default(),
        root: new_event_dir(),
        ctx,
        committer,
    };

    a.update_config(folder_cfg);

    a
}

pub fn aggregate(
    ctx: &Context,
    in_: Receiver<fs::Event>,
    out: Sender<Vec<String>>,
    folder_cfg: FolderConfiguration,
    cfg: Arc<dyn config::Wrapper>,
    ev_logger: Arc<dyn events::Logger>,
) {
    let a = new_aggregator(ctx.clone(), folder_cfg);

    // Necessary for unit tests where the backend is mocked
    std::thread::Builder::new()
        .name("watchaggregator".to_string())
        .spawn(move || a.main_loop(in_, out, cfg, ev_logger))
        .expect("spawning a thread");
}

impl Aggregator {
    pub(crate) fn main_loop(
        mut self,
        mut in_: Receiver<fs::Event>,
        out: Sender<Vec<String>>,
        cfg: Arc<dyn config::Wrapper>,
        ev_logger: Arc<dyn events::Logger>,
    ) {
        let notify_timer = Timer::new(self.notify_delay);
        let notify_timer_c = notify_timer.c().clone();
        self.notify_timer = Some(notify_timer);

        let in_progress_item_subscription = match ev_logger
            .subscribe_context(&self.ctx, events::ITEM_STARTED | events::ITEM_FINISHED)
        {
            Ok(sub) => sub,
            Err(_) => {
                self.stop_notify_timer();
                return;
            }
        };
        let mut in_progress_items = in_progress_item_subscription.c().clone();

        let committer: Arc<dyn Committer> = self.committer.clone();
        cfg.subscribe(committer.clone());

        let mut in_progress: HashSet<String> = HashSet::new();

        let reset_chan = self.notify_timer_reset_chan.1.clone();
        let folder_cfg_update = self.folder_cfg_update.clone();
        let done = self.ctx.done().clone();
        loop {
            select! {
                recv(in_) -> event => match event {
                    Ok(event) => self.new_event(event, &in_progress),
                    // The watch ended (Go never closes the channel, so it
                    // stops delivering instead).
                    Err(_) => in_ = chan::never(),
                },
                recv(in_progress_items) -> event => match event {
                    Ok(event) => update_in_progress_set(&event, &mut in_progress),
                    // Closed: Go's receive goes on returning !ok.
                    Err(_) => in_progress_items = chan::never(),
                },
                recv(notify_timer_c) -> _ => self.act_on_timer(&out),
                recv(reset_chan) -> interval => {
                    if let Ok(interval) = interval {
                        self.reset_notify_timer(interval);
                    }
                }
                recv(folder_cfg_update) -> folder_cfg => {
                    if let Ok(folder_cfg) = folder_cfg {
                        self.update_config(folder_cfg);
                    }
                }
                recv(done) -> _ => {
                    L.debugln(&[&self, &"Stopped"]);
                    break;
                }
            }
        }

        // Go's defers, in reverse order.
        cfg.unsubscribe(&committer);
        in_progress_item_subscription.unsubscribe();
        self.stop_notify_timer();
    }

    fn stop_notify_timer(&self) {
        if let Some(t) = &self.notify_timer {
            t.stop();
        }
    }

    pub(crate) fn new_event(&mut self, event: fs::Event, in_progress: &HashSet<String>) {
        if self.root.events.contains_key(".") {
            L.debugln(&[
                &self,
                &"Will scan entire folder anyway; dropping:",
                &event.name,
            ]);
            return;
        }
        if in_progress.contains(&event.name) {
            L.debugln(&[&self, &"Skipping path we modified:", &event.name]);
            return;
        }
        self.aggregate_event(event, Instant::now());
    }

    fn aggregate_event(&mut self, mut event: fs::Event, ev_time: Instant) {
        if event.name == "." || self.counts.total() == MAX_FILES as i64 {
            L.debugln(&[&self, &"Scan entire folder"]);
            let mut first_mod_time = ev_time;
            if self.root.child_count() != 0 {
                event.type_ = event.type_.merge(self.root.event_type());
                first_mod_time = self.root.first_mod_time();
            }
            self.root.dirs = HashMap::new();
            self.root.events = HashMap::new();
            self.root.events.insert(
                ".".to_string(),
                AggregatedEvent {
                    first_mod_time,
                    last_mod_time: ev_time,
                    ev_type: event.type_,
                },
            );
            self.counts = EventCounter::default();
            self.counts.add(event.type_, 1);
            self.reset_notify_timer_if_needed();
            return;
        }

        // Go's `a` in the debug lines below; the fields are borrowed apart
        // because the walk holds the event tree mutably.
        let a = Name(&self.folder_cfg);
        let counts = &mut self.counts;
        let mut parent_dir = &mut self.root;

        // Check if any parent directory is already tracked or will exceed
        // events per directory limit bottom up
        let path_segments: Vec<String> = filepath::to_slash(&event.name)
            .split('/')
            .map(String::from)
            .collect();

        // As root dir cannot be further aggregated, allow up to maxFiles
        // children.
        let mut local_max_files_per_dir = MAX_FILES;
        let mut curr_path = String::new();
        for (i, name) in path_segments[..path_segments.len() - 1].iter().enumerate() {
            curr_path = filepath::join(&[curr_path.as_str(), name.as_str()]);

            if let Some(ev) = parent_dir.events.get_mut(name) {
                ev.last_mod_time = ev_time;
                let merged = event.type_.merge(ev.ev_type);
                if ev.ev_type != merged {
                    counts.add(ev.ev_type, -1);
                    counts.add(merged, 1);
                    ev.ev_type = merged;
                }
                L.debugf(format_args!(
                    "{} Parent {} (type {}) already tracked: {}",
                    a, curr_path, ev.ev_type, event.name
                ));
                return;
            }

            if parent_dir.child_count() == local_max_files_per_dir {
                L.debugf(format_args!(
                    "{} Parent dir {} already has {} children, tracking it instead: {}",
                    a, curr_path, local_max_files_per_dir, event.name
                ));
                event.name = filepath::dir(&curr_path);
                self.aggregate_event(event, ev_time);
                return;
            }

            // If there are no events below path, but we need to recurse
            // into that path, create eventDir at path.
            parent_dir = parent_dir.dirs.entry(name.clone()).or_insert_with(|| {
                L.debugln(&[&a, &"Creating eventDir at:", &curr_path]);
                new_event_dir()
            });

            // Reset allowed children count to maxFilesPerDir for non-root
            if i == 0 {
                local_max_files_per_dir = MAX_FILES_PER_DIR;
            }
        }

        let name = &path_segments[path_segments.len() - 1];

        if let Some(ev) = parent_dir.events.get_mut(name) {
            ev.last_mod_time = ev_time;
            let merged = event.type_.merge(ev.ev_type);
            if ev.ev_type != merged {
                counts.add(ev.ev_type, -1);
                counts.add(merged, 1);
                ev.ev_type = merged;
            }
            L.debugf(format_args!(
                "{} Already tracked (type {}): {}",
                a, ev.ev_type, event.name
            ));
            return;
        }

        let ok = parent_dir.dirs.contains_key(name);

        // If a dir existed at path, it would be removed from dirs, thus
        // childCount would not increase.
        if !ok && parent_dir.child_count() == local_max_files_per_dir {
            L.debugf(format_args!(
                "{} Parent dir already has {} children, tracking it instead: {}",
                a, local_max_files_per_dir, event.name
            ));
            event.name = filepath::dir(&event.name);
            self.aggregate_event(event, ev_time);
            return;
        }

        let mut first_mod_time = ev_time;
        if let Some(child_dir) = parent_dir.dirs.remove(name) {
            first_mod_time = child_dir.first_mod_time();
            let merged = event.type_.merge(child_dir.event_type());
            if event.type_ != merged {
                counts.add(event.type_, -1);
                event.type_ = merged;
            }
        }
        L.debugf(format_args!(
            "{} Tracking (type {}): {}",
            a, event.type_, event.name
        ));
        parent_dir.events.insert(
            name.clone(),
            AggregatedEvent {
                first_mod_time,
                last_mod_time: ev_time,
                ev_type: event.type_,
            },
        );
        counts.add(event.type_, 1);
        self.reset_notify_timer_if_needed();
    }

    fn reset_notify_timer_if_needed(&mut self) {
        if self.notify_timer_needs_reset {
            self.reset_notify_timer(self.notify_delay);
        }
    }

    /// resetNotifyTimer should only ever be called when notifyTimer has stopped
    /// and notifyTimer.C been read from. Otherwise, call resetNotifyTimerIfNeeded.
    fn reset_notify_timer(&mut self, duration: Duration) {
        L.debugln(&[
            &self,
            &"Resetting notifyTimer to",
            &go::time::format_duration(duration),
        ]);
        self.notify_timer_needs_reset = false;
        self.notify_timer
            .as_ref()
            .expect("bug: notifyTimer is set by mainLoop")
            .reset(duration);
    }

    fn act_on_timer(&mut self, out: &Sender<Vec<String>>) {
        let c = self.counts.total();
        if c == 0 {
            L.debugln(&[&self, &"No tracked events, waiting for new event."]);
            self.notify_timer_needs_reset = true;
            return;
        }
        let mut old_events: HashMap<String, AggregatedEvent> = HashMap::with_capacity(c as usize);
        // The tree is taken out while it is walked, as the walk also updates
        // the counts.
        let mut root = std::mem::take(&mut self.root);
        self.pop_old_events_to(&mut old_events, &mut root, ".", Instant::now(), true);
        if self.notify_delay != self.notify_timeout
            && self.counts.non_removes == 0
            && self.counts.removes != 0
        {
            // Only delayed events remaining, no need to delay them additionally
            self.pop_old_events_to(&mut old_events, &mut root, ".", Instant::now(), false);
        }
        self.root = root;
        if old_events.is_empty() {
            L.debugln(&[&self, &"No old fs events"]);
            self.reset_notify_timer(self.notify_delay);
            return;
        }
        // Sending to channel might block for a long time, but we need to keep
        // reading from notify backend channel to avoid overflow
        let name = self.to_string();
        let out = out.clone();
        let ctx = self.ctx.clone();
        let reset_chan = self.notify_timer_reset_chan.0.clone();
        let notify_delay = self.notify_delay;
        std::thread::Builder::new()
            .name("watchaggregator notify".to_string())
            .spawn(move || notify(&name, old_events, &out, &ctx, &reset_chan, notify_delay))
            .expect("spawning a thread");
    }

    /// popOldEvents finds events that should be scheduled for scanning recursively in dirs,
    /// removes those events and empty eventDirs and returns a map with all the removed
    /// events referenced by their filesystem path
    fn pop_old_events_to(
        &mut self,
        to: &mut HashMap<String, AggregatedEvent>,
        dir: &mut EventDir,
        dir_path: &str,
        curr_time: Instant,
        delay_rem: bool,
    ) {
        for (child_name, child_dir) in dir.dirs.iter_mut() {
            self.pop_old_events_to(
                to,
                child_dir,
                &filepath::join(&[dir_path, child_name.as_str()]),
                curr_time,
                delay_rem,
            );
        }
        dir.dirs.retain(|_, child_dir| child_dir.child_count() != 0);
        let old: Vec<String> = dir
            .events
            .iter()
            .filter(|(_, event)| self.is_old(event, curr_time, delay_rem))
            .map(|(name, _)| name.clone())
            .collect();
        for name in old {
            let event = dir.events.remove(&name).expect("listed above");
            to.insert(filepath::join(&[dir_path, name.as_str()]), event);
            self.counts.add(event.ev_type, -1);
        }
    }

    fn is_old(&self, ev: &AggregatedEvent, curr_time: Instant, delay_rem: bool) -> bool {
        // Deletes should in general be scanned last, therefore they are delayed by
        // letting them time out. This behaviour is overridden by delayRem == false.
        // Refer to following comments as to why.
        // An event that has not registered any new modifications recently is scanned.
        // a.notifyDelay is the user facing value signifying the normal delay between
        // picking up a modification and scanning it. As scheduling scans happens at
        // regular intervals of a.notifyDelay the delay of a single event is not exactly
        // a.notifyDelay, but lies in the range of 0.5 to 1.5 times a.notifyDelay.
        if (!delay_rem || ev.ev_type == fs::NON_REMOVE)
            && 2 * curr_time.saturating_duration_since(ev.last_mod_time) > self.notify_delay
        {
            return true;
        }
        // When an event registers repeat modifications or involves removals it
        // is delayed to reduce resource usage, but after a certain time (notifyTimeout)
        // passed it is scanned anyway.
        // If only removals are remaining to be scanned, there is no point to delay
        // removals further, so this behaviour is overridden by delayRem == false.
        curr_time.saturating_duration_since(ev.first_mod_time) > self.notify_timeout
    }

    pub(crate) fn update_config(&mut self, folder_cfg: FolderConfiguration) {
        self.notify_delay = seconds(folder_cfg.fs_watcher_delay_s);
        let max_delay = folder_cfg.fs_watcher_timeout_s;
        if max_delay > 0.0 {
            // FSWatcherTimeoutS is set explicitly so use that, but it also
            // can't be lower than FSWatcherDelayS
            self.notify_timeout = seconds(max_delay.max(folder_cfg.fs_watcher_delay_s));
        } else {
            // Use the default FSWatcherTimeoutS calculation
            self.notify_timeout = notify_timeout(folder_cfg.fs_watcher_delay_s);
        }
        self.folder_cfg = folder_cfg;
    }
}

/// Schedule scan for given events dispatching deletes last and reset notification
/// afterwards to set up for the next scan scheduling.
///
/// Go's `a.notify`, run on its own goroutine; it gets the aggregator's name,
/// channels, context and notify delay as arguments.
fn notify(
    name: &str,
    old_events: HashMap<String, AggregatedEvent>,
    out: &Sender<Vec<String>>,
    ctx: &Context,
    notify_timer_reset_chan: &Sender<Duration>,
    notify_delay: Duration,
) {
    let time_before_sending = Instant::now();
    L.debugf(format_args!(
        "{} Notifying about {} fs events",
        name,
        old_events.len()
    ));
    let mut separated_batches: HashMap<fs::EventType, Vec<String>> = HashMap::new();
    for (path, event) in old_events {
        separated_batches
            .entry(event.ev_type)
            .or_default()
            .push(path);
    }
    for ev_type in [fs::NON_REMOVE, fs::MIXED, fs::REMOVE] {
        let curr_batch = separated_batches.remove(&ev_type).unwrap_or_default();
        if !curr_batch.is_empty() {
            select! {
                send(out, curr_batch) -> _ => {}
                recv(ctx.done()) -> _ => return,
            }
        }
    }
    // If sending to channel blocked for a long time,
    // shorten next notifyDelay accordingly.
    let duration = time_before_sending.elapsed();
    let buffer = Duration::from_millis(1);
    let next_delay = if duration < notify_delay / 10 {
        notify_delay
    } else if duration + buffer > notify_delay {
        buffer
    } else {
        notify_delay - duration
    };
    select! {
        send(notify_timer_reset_chan, next_delay) -> _ => {}
        recv(ctx.done()) -> _ => {}
    }
}

/// Go's `String()` of the aggregator: `aggregator/<folder description>:`.
struct Name<'a>(&'a FolderConfiguration);

impl fmt::Display for Name<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "aggregator/{}:", self.0.description())
    }
}

impl fmt::Display for Aggregator {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        Name(&self.folder_cfg).fmt(f)
    }
}

/// The part of Go's aggregator that the config wrapper calls from its own
/// goroutine: `CommitConfiguration` and `String`.
pub(crate) struct ConfigCommitter {
    folder_id: String,
    folder_cfg_update: Sender<FolderConfiguration>,
    ctx: Context,
    /// The description of the last folder configuration seen, for
    /// `String` (Go reads the main loop's folderCfg).
    description: Mutex<String>,
}

impl Committer for ConfigCommitter {
    fn commit_configuration(&self, _: Configuration, to: Configuration) -> bool {
        for folder_cfg in to.folders {
            if folder_cfg.id == self.folder_id {
                *self.description.lock() = folder_cfg.description();
                select! {
                    send(self.folder_cfg_update, folder_cfg) -> _ => {}
                    recv(self.ctx.done()) -> _ => {}
                }
                return true;
            }
        }
        // Nothing to do, model will soon stop this
        true
    }
}

impl fmt::Display for ConfigCommitter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "aggregator/{}:", self.description.lock())
    }
}

/// The payload of an `ItemStarted` event is Go's `map[string]string`, a
/// `HashMap<String, String>` here; that of `ItemFinished` is Go's
/// `map[string]any`, a `serde_json::Value` object here.
fn update_in_progress_set(event: &events::Event, in_progress: &mut HashSet<String>) {
    if event.r#type == events::ITEM_STARTED {
        let data = event
            .data_as::<HashMap<String, String>>()
            .expect("ItemStarted data is a map[string]string");
        let path = data.get("item").cloned().unwrap_or_default();
        in_progress.insert(path);
    } else if event.r#type == events::ITEM_FINISHED {
        let data = event
            .data_as::<serde_json::Value>()
            .expect("ItemFinished data is a map[string]any");
        let path = data["item"]
            .as_str()
            .expect("ItemFinished item is a string");
        in_progress.remove(path);
    }
}

/// Go's `time.Duration(s * float64(time.Second))`; a negative value, which
/// Go keeps as a negative duration that fires at once, is zero.
fn seconds(s: f64) -> Duration {
    Duration::from_nanos((s * 1e9).max(0.0) as u64)
}

/// Events that involve removals or continuously receive new modifications are
/// delayed but must time out at some point. The following numbers come out of thin
/// air, they were just considered as a sensible compromise between fast updates and
/// saving resources. For short delays the timeout is 6 times the delay, capped at 1
/// minute. For delays longer than 1 minute, the delay and timeout are equal.
fn notify_timeout(event_delay_s: f64) -> Duration {
    const SHORT_DELAY_S: f64 = 10.0;
    const SHORT_DELAY_MULTIPLICATOR: f64 = 6.0;
    const LONG_DELAY_S: f64 = 60.0;
    const LONG_DELAY_TIMEOUT: Duration = Duration::from_secs(60);
    if event_delay_s < SHORT_DELAY_S {
        return seconds(event_delay_s * SHORT_DELAY_MULTIPLICATOR);
    }
    if event_delay_s < LONG_DELAY_S {
        return LONG_DELAY_TIMEOUT;
    }
    seconds(event_delay_s)
}
