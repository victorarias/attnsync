//! A folder that this machine syncs: it is opened, opened again after it stopped, and
//! what is known about it is here to be asked.

use std::collections::{BTreeMap, BTreeSet};
use std::panic::resume_unwind;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use parking_lot::Mutex;

use attnsync_clock::{Clock, Random};
use attnsync_disk::{
    Disk, FolderConfig, FolderError, FolderStatus, IgnoreList, LocalFolder, NameError,
    NameErrorKind,
};
use attnsync_kernel::{Hash, Kind, MachineTag, RelPath};
use attnsync_link::{Heard, Ignores, Problem, Status};
use attnsync_store::{AgreedRow, StoreError};
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

use crate::audit::digest;
use crate::conn::Seat;
use crate::convert::{entry_kind, nfc_path, rel_path};
use crate::go_era::{Learned, learn};
use crate::guarded::Guard;
use crate::home::both_sync;
use crate::ignores::PeerIgnores;
use crate::moves::{Frozen, Proof};
use crate::open::{Backoff, Open, Row, View};
use crate::{
    AuditError, AuditFound, ConflictCopy, FolderSpec, FolderState, FreezeRefused, RoleSpec,
    SyncState, WaitRefused, Want,
};

pub struct Folder<D: Disk, C: Clock> {
    pub spec: FolderSpec,
    config: FolderConfig,
    disk: D,
    clock: C,
    pub random: Random,
    open: watch::Sender<Opened<D, C>>,
    peers: Mutex<BTreeMap<String, Peer>>,
    /// By peer: who serves the folder to it.
    seats: Mutex<BTreeMap<String, Arc<Seat>>>,
    /// Why the home does not serve it, on an outpost.
    trouble: Mutex<Option<String>>,
    /// By peer: since when audits find that it differs, if the last one did. It outlives the
    /// connection.
    differs: Mutex<BTreeMap<String, SystemTime>>,
    go_scratch: PathBuf,
    go_index_unread: Mutex<Option<String>>,
    events: watch::Sender<u64>,
    /// How many callers wait in [`Self::freeze`].
    freezes: watch::Sender<usize>,
    deadline: Duration,
}

/// Lasts as long as a caller of [`Folder::freeze`] waits.
struct Freezing<'a>(&'a watch::Sender<usize>);

impl<'a> Freezing<'a> {
    fn begin(freezes: &'a watch::Sender<usize>) -> Self {
        freezes.send_modify(|n| *n += 1);
        Self(freezes)
    }
}

impl Drop for Freezing<'_> {
    fn drop(&mut self) {
        self.0.send_modify(|n| *n -= 1);
    }
}

enum Opened<D: Disk, C: Clock> {
    /// The first try goes on.
    NotYet,
    Yes(Arc<Open<D, C>>),
    /// And why. It is tried again.
    No(String),
}

/// A peer that this folder is connected to.
struct Peer {
    heard: Heard,
    /// What the outpost says about itself. On an outpost, that is what this side says.
    status: watch::Receiver<Option<Status>>,
    /// What an outpost leaves out.
    hidden: Option<Arc<PeerIgnores>>,
}

/// Shows a peer as connected for as long as it lives.
pub struct Shown<'a, D: Disk, C: Clock> {
    folder: &'a Folder<D, C>,
    peer: String,
}

impl<D: Disk, C: Clock> Drop for Shown<'_, D, C> {
    fn drop(&mut self) {
        self.folder.lock_peers().remove(&self.peer);
        self.folder.changed();
    }
}

impl<D: Disk, C: Clock> Folder<D, C> {
    pub fn new(
        spec: FolderSpec,
        config: FolderConfig,
        go_scratch: PathBuf,
        disk: D,
        clock: C,
        events: watch::Sender<u64>,
        deadline: Duration,
    ) -> Self {
        Self {
            spec,
            random: config.random.clone(),
            config,
            disk,
            clock,
            open: watch::Sender::new(Opened::NotYet),
            peers: Mutex::default(),
            seats: Mutex::default(),
            trouble: Mutex::default(),
            differs: Mutex::default(),
            go_scratch,
            go_index_unread: Mutex::default(),
            events,
            freezes: watch::Sender::new(0),
            deadline,
        }
    }

    fn lock_peers(&self) -> parking_lot::MutexGuard<'_, BTreeMap<String, Peer>> {
        self.peers.lock()
    }

    /// Whether the home waits for the moment in which it can end its role. An offer that it took
    /// meanwhile would be one more state that the next home has to agree on first.
    pub fn is_freezing(&self) -> bool {
        *self.freezes.borrow() > 0
    }

    /// Waits until a caller of [`Self::freeze`] waits here.
    pub async fn wait_freezing(&self) {
        let mut freezes = self.freezes.subscribe();
        // The sender is in `self`.
        let _ = freezes.wait_for(|&n| n > 0).await;
    }

    /// Something that a status says may be different now.
    pub fn changed(&self) {
        self.events.send_modify(|n| *n += 1);
    }

    pub fn seat(&self, peer: &str) -> Arc<Seat> {
        let mut seats = self.seats.lock();
        seats.entry(peer.to_owned()).or_default().clone()
    }

    /// Or why it is not open.
    pub fn opened(&self) -> Result<Arc<Open<D, C>>, String> {
        match &*self.open.borrow() {
            Opened::Yes(open) => Ok(open.clone()),
            Opened::NotYet => Err("it is not open yet".into()),
            Opened::No(why) => Err(why.clone()),
        }
    }

    fn set_open(&self, open: Opened<D, C>) {
        self.open.send_replace(open);
        self.changed();
    }

    pub async fn wait_open(&self) -> Arc<Open<D, C>> {
        let mut open = self.open.subscribe();
        loop {
            if let Opened::Yes(open) = &*open.borrow_and_update() {
                return open.clone();
            }
            // The sender is in `self`.
            let _ = open.changed().await;
        }
    }

    pub fn show_peer(
        &self,
        peer: &str,
        heard: Heard,
        status: watch::Receiver<Option<Status>>,
        hidden: Option<Arc<PeerIgnores>>,
    ) -> Shown<'_, D, C> {
        let shown = Peer {
            heard,
            status,
            hidden,
        };
        self.lock_peers().insert(peer.to_owned(), shown);
        self.changed();
        Shown {
            folder: self,
            peer: peer.to_owned(),
        }
    }

    pub fn set_trouble(&self, why: Option<String>) {
        *self.trouble.lock() = why;
        self.changed();
    }

    /// An audit found that the peer has the same, or that it has not.
    pub fn audited(&self, peer: &str, same: bool) {
        let mut differs = self.differs.lock();
        if same {
            differs.remove(peer);
        } else {
            // An audit that finds it again is no news.
            let now = self.clock.now();
            differs.entry(peer.to_owned()).or_insert(now);
        }
        drop(differs);
        self.changed();
    }

    pub fn machine(&self) -> &MachineTag {
        &self.config.machine
    }

    pub fn ignores(&self) -> &IgnoreList {
        &self.config.ignores
    }

    pub fn ignores_for_peer(&self, open: &Open<D, C>) -> Ignores {
        let names = open.folder.fs_behavior();
        Ignores {
            patterns: self
                .spec
                .ignores
                .iter()
                .map(|r| r.pattern.clone())
                .collect(),
            case_sensitive: names.case_sensitive,
            normalization_sensitive: names.normalization_sensitive,
        }
    }

    /// Keeps the folder open until the engine ends.
    pub async fn keep_open(self: Arc<Self>, tracker: TaskTracker, guard: Guard) {
        let ctx = guard.ctx().clone();
        guard.watch(self.open_again_and_again(&tracker, &ctx)).await;
        self.set_open(Opened::No("the engine has stopped".into()));
    }

    async fn open_again_and_again(&self, tracker: &TaskTracker, ctx: &CancellationToken) {
        let mut backoff = Backoff::new();
        loop {
            let (why, held_for) = tokio::select! {
                biased;
                () = ctx.cancelled() => return,
                ended = self.open_once(tracker, ctx) => ended,
            };
            self.set_open(Opened::No(why));
            // At a home each opening begins a term, and a folder can open each time and fail
            // at work: an almost full disk has room for the one and not for the other. So
            // that it opened is no sign that it will hold.
            if held_for >= Backoff::LONGEST {
                backoff = Backoff::new();
            }
            let again_at = self.clock.instant() + backoff.next();
            tokio::select! {
                biased;
                () = ctx.cancelled() => return,
                () = self.clock.sleep_until(again_at) => {}
            }
        }
    }

    /// Opens the folder and stays until it stops. Returns why, and how long it was open.
    async fn open_once(
        &self,
        tracker: &TaskTracker,
        ctx: &CancellationToken,
    ) -> (String, Duration) {
        let open = match self.open_folder(tracker, ctx).await {
            Ok(open) => Arc::new(open),
            Err(e) => return (panics_on(e), Duration::ZERO),
        };
        let opened = self.clock.instant();
        self.set_open(Opened::Yes(open.clone()));
        let why = self.stay_open(&open).await;
        (why, self.clock.instant() - opened)
    }

    /// Returns why the folder stopped.
    async fn stay_open(&self, open: &Open<D, C>) -> String {
        let mut status = open.folder.status();
        loop {
            let counter = match &*status.borrow_and_update() {
                FolderStatus::Running { counter, .. } => *counter,
                FolderStatus::Stopped { reason } => return reason.clone(),
            };
            self.changed();
            // An outpost looks when it compares.
            if self.spec.role == RoleSpec::Home
                && let Err(e) = open.reach(counter).await
            {
                return panics_on(e);
            }
            if status.changed().await.is_err() {
                let why = open.folder.panicked().unwrap_or("a folder's task is gone");
                resume_unwind(Box::new(why.to_owned()));
            }
        }
    }

    async fn open_folder(
        &self,
        tracker: &TaskTracker,
        ctx: &CancellationToken,
    ) -> Result<Open<D, C>, FolderError> {
        let folder = LocalFolder::open(
            self.disk.clone(),
            self.clock.clone(),
            self.config.clone(),
            tracker,
            ctx.child_token(),
        )
        .await?;
        let open = Open::new(self.disk.clone(), self.clock.clone(), folder).await?;
        if let Some(go) = &self.spec.go
            && let Some(index) = &go.index
        {
            let (term, scratch) = (go.term(), &self.go_scratch);
            let unread = match learn(&open, index, term, scratch, tracker, ctx).await? {
                // The first comparison is still the reason for the conflict copies that
                // people see.
                Learned::NotNeeded => None,
                Learned::Yes => Some(None),
                Learned::No(why) => Some(Some(why)),
            };
            if let Some(unread) = unread {
                *self.go_index_unread.lock() = unread;
            }
        }
        Ok(open)
    }

    /// Ends the home's role as soon as `next` has all that is here. What people change there
    /// meanwhile does not hold it up: the next home has that already.
    pub async fn freeze(
        &self,
        next: &str,
        ctx: &CancellationToken,
    ) -> Result<Frozen, FreezeRefused> {
        let trouble = |why: &str| FreezeRefused::Trouble(vec![problem(None, why)]);
        if self.spec.role != RoleSpec::Home {
            return Err(trouble("this machine is not the folder's home"));
        }
        let _freezing = Freezing::begin(&self.freezes);
        let mut events = self.events.subscribe();
        loop {
            events.borrow_and_update();
            // Only an open folder shows that its table is still the one of a home.
            let open = match &*self.open.borrow() {
                Opened::NotYet => None,
                Opened::No(why) => return Err(FreezeRefused::Unknown(why.clone())),
                Opened::Yes(open) => Some(open.clone()),
            };
            if ctx.is_cancelled() {
                return Err(match open {
                    Some(_) => FreezeRefused::Cancelled,
                    None => FreezeRefused::Unknown("the folder has not opened yet".into()),
                });
            }
            if let Some(open) = &open {
                let mut state = self.state(next);
                state.errors.append(&mut state.peer_errors);
                if !state.errors.is_empty() {
                    return Err(FreezeRefused::Trouble(state.errors));
                }
                if state.audits.iter().any(|a| a.what == AuditFound::Differs) {
                    let why = "an audit found that the two machines do not have the same";
                    return Err(trouble(why));
                }
                if !matches!(state.state, SyncState::Away | SyncState::Opening) {
                    let frozen = self.try_freeze(open, next).await;
                    if let Some(frozen) =
                        frozen.map_err(|e| FreezeRefused::Unknown(e.to_string()))?
                    {
                        return Ok(Frozen::new(frozen));
                    }
                }
            }
            // The folder reads a large file that somebody is writing to only once it rests, or
            // once somebody asks.
            let ask = async {
                if let Some(open) = &open
                    && self_state(&open.folder.status().borrow(), &mut Vec::new()).is_none()
                {
                    let _ = open.folder.wait_scan_current().await;
                }
                std::future::pending::<()>().await;
            };
            // Whatever kept it from ending says so when it changes.
            tokio::select! {
                () = ctx.cancelled() => {}
                _ = events.changed() => {}
                () = ask => {}
            }
        }
    }

    /// None if `next` does not have the newest state, or no longer.
    async fn try_freeze(
        &self,
        open: &Open<D, C>,
        next: &str,
    ) -> Result<Option<attnsync_store::Frozen>, FolderError> {
        let has = self.lock_peers().get(next).and_then(|peer| {
            let at = peer.status.borrow().as_ref()?.has()?;
            Some((at, peer.hidden.clone()?))
        });
        let Some((at, hidden)) = has else {
            return Ok(None);
        };
        if self_state(&open.folder.status().borrow(), &mut Vec::new()) != Some(at) {
            return Ok(None);
        }
        open.reach(at).await?;
        let view = open.view();
        if view.meta.counter != at {
            return Ok(None);
        }
        let agreed: Vec<_> = both_sync(&view, open, self.ignores(), &hidden).collect();
        let proof = Proof {
            digest: digest(agreed.iter().copied()),
            ignores: self.ignores_for_peer(open),
        };
        let agreed = agreed.into_iter().map(|(path, kind)| {
            Ok(AgreedRow {
                path: nfc_path(path)?,
                kind: entry_kind(kind),
            })
        });
        let agreed = agreed.collect::<Result<_, String>>();
        let agreed = agreed.map_err(StoreError::InvalidArgument)?;
        open.folder.freeze(at, agreed, proof.to_bytes()).await
    }

    /// Waits until `path` is as wanted, or says why it will not be.
    pub async fn wait_path(
        &self,
        path: &RelPath,
        want: Want,
        ctx: &CancellationToken,
    ) -> Result<(), WaitRefused> {
        let mut events = self.events.subscribe();
        let mut older_copies = None;
        loop {
            events.borrow_and_update();
            let mut opened = self.open.subscribe();
            if ctx.is_cancelled() {
                return Err(WaitRefused::Cancelled);
            }
            let open = match &*opened.borrow_and_update() {
                Opened::NotYet => None,
                Opened::No(why) => return Err(WaitRefused::Error(why.clone())),
                Opened::Yes(open) => Some(open.clone()),
            };
            let look = async {
                let open = open?;
                // Before the look, so that all that had arrived by then is in it.
                let mut errors = Vec::new();
                let at = self_state(&open.folder.status().borrow(), &mut errors);
                let peers = self.what_peers_say(at);
                // If it cannot look, the folder has stopped, and `opened` says so soon.
                let view = open.newest().await.ok()?;
                look_for(path, want, &view, &peers, &errors, &mut older_copies)
            };
            let answer = tokio::select! {
                biased;
                () = ctx.cancelled() => return Err(WaitRefused::Cancelled),
                answer = look => answer,
            };
            if let Some(answer) = answer {
                return answer;
            }
            tokio::select! {
                () = ctx.cancelled() => return Err(WaitRefused::Cancelled),
                _ = events.changed() => {}
                _ = opened.changed() => {}
            }
        }
    }

    /// `at` is the counter here, if the table holds all that is on the disk.
    fn what_peers_say(&self, at: Option<u64>) -> Vec<PeerSays> {
        let is_home = self.spec.role == RoleSpec::Home;
        let says = |peer: &Peer| match &*peer.status.borrow() {
            Some(Status::Idle { at: said }) => PeerSays {
                is_settled: at.is_some() && (!is_home || at == Some(*said)),
                problems: Vec::new(),
            },
            Some(Status::Busy {
                left,
                problems,
                problem_count,
                ..
            }) => PeerSays {
                is_settled: *problem_count > 0 && left <= problem_count,
                problems: problems.clone(),
            },
            None => PeerSays {
                is_settled: false,
                problems: Vec::new(),
            },
        };
        self.lock_peers().values().map(says).collect()
    }

    /// The conflict copies here.
    pub async fn conflicts(&self) -> Result<Vec<ConflictCopy>, String> {
        let view = self.opened()?.newest().await;
        let view = view.map_err(|e| e.to_string())?;
        let copies = view.rows.iter().filter(|(_, row)| row.is_conflict);
        let copies = copies.map(|(path, row)| ConflictCopy {
            path: path.clone(),
            original: row.original.clone(),
            kind: row.kind.clone(),
        });
        Ok(copies.collect())
    }

    /// Needs no wait and no disk.
    pub fn state(&self, peer: &str) -> FolderState {
        let (mut errors, mut peer_errors) = (Vec::new(), Vec::new());
        let mut audits = Vec::new();
        let mut state = SyncState::Away;
        let open = self.open.borrow();
        let at = match &*open {
            Opened::Yes(open) => {
                let status = open.folder.status();
                let status = status.borrow();
                audits.extend(unnoticed(&status));
                self_state(&status, &mut errors)
            }
            Opened::NotYet => {
                state = SyncState::Opening;
                None
            }
            Opened::No(why) => {
                errors.push(problem(None, why));
                None
            }
        };
        drop(open);
        if let Some(why) = &*self.trouble.lock() {
            errors.push(problem(None, why));
        }
        let differs = self.differs.lock().get(peer).copied();
        audits.extend(differs.map(|found_at| AuditError {
            found_at,
            what: AuditFound::Differs,
        }));
        if state != SyncState::Opening
            && let Some(peer) = self.lock_peers().get(peer)
            && peer.heard.silence(&self.clock) < self.deadline
        {
            state = SyncState::Syncing { left: 0 };
            match &*peer.status.borrow() {
                Some(Status::Idle { at: said }) => {
                    let is_home = self.spec.role == RoleSpec::Home;
                    let is_equal = !is_home || at == Some(*said);
                    if errors.is_empty() && differs.is_none() && is_equal {
                        state = SyncState::InSync;
                    }
                }
                Some(Status::Busy { left, problems, .. }) => {
                    state = SyncState::Syncing { left: *left };
                    if self.spec.role == RoleSpec::Home {
                        peer_errors.extend(problems.iter().cloned());
                    } else {
                        errors.extend(problems.iter().cloned());
                    }
                }
                None => {}
            }
        }
        let unread = self.go_index_unread.lock();
        FolderState {
            state,
            errors,
            peer_errors,
            go_index_unread: unread.clone(),
            audits,
        }
    }
}

/// Why the folder is not open. If its task panicked, this one does too.
fn panics_on(e: FolderError) -> String {
    match e {
        FolderError::Panicked(why) => resume_unwind(Box::new(why)),
        e => e.to_string(),
    }
}

/// What a connected peer says about a folder.
struct PeerSays {
    /// It has nothing more to do but what it cannot do.
    is_settled: bool,
    problems: Vec<Problem>,
}

/// The answer to someone who waits, or None if nothing is known yet. `errors` are the
/// problems of this machine. `older_copies` are the conflict copies with that content that
/// the first look found. Someone can have put the content of one back, and then it is still
/// on its way.
fn look_for(
    path: &RelPath,
    want: Want,
    view: &View,
    peers: &[PeerSays],
    errors: &[Problem],
    older_copies: &mut Option<BTreeSet<RelPath>>,
) -> Option<Result<(), WaitRefused>> {
    let holds =
        |row: &Row, wanted: Hash| matches!(&row.kind, Kind::File { hash, .. } if *hash == wanted);
    let row = view.rows.get(path);
    let is_so = match want {
        Want::Hash(hash) => row.is_some_and(|row| holds(row, hash)),
        Want::Gone => row.is_none(),
    };
    if is_so {
        return Some(Ok(()));
    }
    if let Want::Hash(hash) = want {
        let is_copy = |row: &Row| row.original.as_ref() == Some(path) && holds(row, hash);
        let copies = view.rows.iter().filter(|(_, row)| is_copy(row));
        let copies: Vec<&RelPath> = copies.map(|(path, _)| path).collect();
        let older = older_copies.get_or_insert_with(|| copies.iter().copied().cloned().collect());
        let is_settled = !peers.is_empty() && peers.iter().all(|peer| peer.is_settled);
        let mut copies = copies.into_iter();
        if let Some(copy) = copies.find(|copy| is_settled || !older.contains(*copy)) {
            let copy = copy.clone();
            return Some(Err(WaitRefused::Conflict { copy }));
        }
    }
    // What one outpost cannot do is no answer while another one may still bring it.
    let others_are_settled =
        |n| (peers.iter().enumerate()).all(|(other, peer)| other == n || peer.is_settled);
    let of_peers = (peers.iter().enumerate())
        .filter(|(n, _)| others_are_settled(*n))
        .flat_map(|(_, peer)| &peer.problems);
    let errors: Vec<&Problem> = errors.iter().chain(of_peers).collect();
    // A folder that cannot be made or read keeps out all that is in it.
    let mut on_the_way = std::iter::successors(Some(path.clone()), RelPath::parent);
    on_the_way.find_map(|path| {
        let problem = errors.iter().find(|p| p.path.as_ref() == Some(&path))?;
        Some(Err(WaitRefused::Error(problem.what.clone())))
    })
}

pub fn problem(path: Option<attnsync_kernel::RelPath>, what: &str) -> Problem {
    Problem {
        path,
        what: what.to_owned(),
    }
}

/// The counter of the table if it holds all that is on the disk. What keeps the folder
/// from being in sync goes to `errors`.
pub fn self_state(status: &FolderStatus, errors: &mut Vec<Problem>) -> Option<u64> {
    match status {
        FolderStatus::Stopped { reason } => {
            errors.push(problem(None, reason));
            None
        }
        FolderStatus::Running {
            counter,
            current,
            name_errors,
            unreadable_paths,
            watch_degraded,
            ..
        } => {
            errors.extend(name_errors.iter().map(name_problem));
            let unreadable = |path| problem(Some(rel_path(path)), "it cannot be read");
            errors.extend(unreadable_paths.iter().map(unreadable));
            if let Some(why) = watch_degraded {
                let what = format!("changes here may go unnoticed for an hour: {why}");
                errors.push(problem(None, &what));
            }
            current.then_some(*counter)
        }
    }
}

/// Whether the table has a row for all that the last scans found.
pub fn has_every_row(status: &FolderStatus) -> bool {
    matches!(
        status,
        FolderStatus::Running { name_errors, unreadable_paths, without_row, .. }
            if name_errors.is_empty() && unreadable_paths.is_empty() && without_row.is_empty()
    )
}

fn unnoticed(status: &FolderStatus) -> Option<AuditError> {
    let FolderStatus::Running { unnoticed, .. } = status else {
        return None;
    };
    unnoticed.as_ref().map(|found| AuditError {
        found_at: found.found_at,
        what: AuditFound::Unnoticed {
            count: found.count,
            paths: found.paths.iter().map(rel_path).collect(),
        },
    })
}

fn name_problem(error: &NameError) -> Problem {
    let why = match error.reason {
        NameErrorKind::NonUtf8 => "is not valid Unicode",
        NameErrorKind::NfcCollision => "differs from another one by its Unicode form only",
        NameErrorKind::CaseOrNormCollision => "differs from another one by case only",
        NameErrorKind::InvalidPath => "cannot be used on every machine",
    };
    problem(None, &format!("the name {} {why}", error.path))
}
