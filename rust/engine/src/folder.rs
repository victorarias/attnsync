//! A folder that this machine syncs: it is opened, opened again after it stopped, and
//! what is known about it is here to be asked.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use attnsync_clock::{Clock, Random};
use attnsync_disk::{
    Disk, FolderConfig, FolderError, FolderStatus, IgnoreList, LocalFolder, NameError,
    NameErrorKind,
};
use attnsync_kernel::{Hash, Kind, MachineTag, RelPath};
use attnsync_link::{Heard, Ignores, Problem, Status};
use attnsync_store::{FollowsUpdate, Role};
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

use crate::conn::Seat;
use crate::convert::rel_path;
use crate::open::{Backoff, Open, Row, View};
use crate::{ConflictCopy, FolderSpec, FolderState, RoleSpec, SyncState, WaitRefused, Want};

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
    events: watch::Sender<u64>,
    deadline: Duration,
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
            events,
            deadline,
        }
    }

    fn lock_peers(&self) -> std::sync::MutexGuard<'_, BTreeMap<String, Peer>> {
        self.peers.lock().expect("peers lock")
    }

    /// Something that a status says may be different now.
    pub fn changed(&self) {
        self.events.send_modify(|n| *n += 1);
    }

    pub fn seat(&self, peer: &str) -> Arc<Seat> {
        let mut seats = self.seats.lock().expect("seats lock");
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
    ) -> Shown<'_, D, C> {
        self.lock_peers()
            .insert(peer.to_owned(), Peer { heard, status });
        self.changed();
        Shown {
            folder: self,
            peer: peer.to_owned(),
        }
    }

    pub fn set_trouble(&self, why: Option<String>) {
        *self.trouble.lock().expect("trouble lock") = why;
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

    /// Keeps the folder open until `ctx` ends.
    pub async fn keep_open(self: Arc<Self>, tracker: TaskTracker, ctx: CancellationToken) {
        let mut backoff = Backoff::new();
        loop {
            let why = tokio::select! {
                biased;
                () = ctx.cancelled() => return,
                why = self.open_once(&tracker, &ctx, &mut backoff) => why,
            };
            self.set_open(Opened::No(why));
            let again_at = self.clock.instant() + backoff.next();
            tokio::select! {
                biased;
                () = ctx.cancelled() => return,
                () = self.clock.sleep_until(again_at) => {}
            }
        }
    }

    /// Opens the folder and stays until it stops. Returns why.
    async fn open_once(
        &self,
        tracker: &TaskTracker,
        ctx: &CancellationToken,
        backoff: &mut Backoff,
    ) -> String {
        let open = match self.open_folder(tracker, ctx).await {
            Ok(open) => Arc::new(open),
            Err(e) => return e.to_string(),
        };
        *backoff = Backoff::new();
        self.set_open(Opened::Yes(open.clone()));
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
                return e.to_string();
            }
            if status.changed().await.is_err() {
                return "its task ended".into();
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
        let meta = open.view().meta.clone();
        if meta.role != self.config.initial_role {
            let what = format!("its table is the one of an {:?}", meta.role);
            return Err(FolderError::Stopped(what));
        }
        if meta.role == Role::Home && meta.term.is_empty() {
            let term = format!("{:032x}", self.random.next());
            open.folder
                .transition_meta(Role::Home, term, FollowsUpdate::Keep, false)
                .await?;
            open.look().await?;
        }
        Ok(open)
    }

    /// Waits until `path` is as wanted, or says why it will not be.
    pub async fn wait_path(
        &self,
        path: &RelPath,
        want: Want,
        ctx: &CancellationToken,
    ) -> Result<(), WaitRefused> {
        let mut events = self.events.subscribe();
        loop {
            events.borrow_and_update();
            let mut opened = self.open.subscribe();
            let open = match &*opened.borrow_and_update() {
                Opened::NotYet => None,
                Opened::No(why) => return Err(WaitRefused::Error(why.clone())),
                Opened::Yes(open) => Some(open.clone()),
            };
            let look = async {
                // If it cannot look, the folder has stopped, and `opened` says so soon.
                let view = open?.newest().await.ok()?;
                self.look_for(path, want, &view)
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

    /// None if nothing is known yet.
    fn look_for(&self, path: &RelPath, want: Want, view: &View) -> Option<Result<(), WaitRefused>> {
        let holds = |row: &Row, wanted: Hash| matches!(&row.kind, Kind::File { hash, .. } if *hash == wanted);
        let row = view.rows.get(path);
        let is_so = match want {
            Want::Hash(hash) => row.is_some_and(|row| holds(row, hash)),
            Want::Gone => row.is_none(),
        };
        if is_so {
            return Some(Ok(()));
        }
        if let Want::Hash(hash) = want {
            let mut rows = view.rows.iter();
            let copy = rows.find(|(_, r)| r.original.as_ref() == Some(path) && holds(r, hash));
            if let Some((copy, _)) = copy {
                let copy = copy.clone();
                return Some(Err(WaitRefused::Conflict { copy }));
            }
        }
        // A folder that cannot be made keeps out all that is in it.
        let mut on_the_way = std::iter::successors(Some(path.clone()), RelPath::parent);
        let peers = self.lock_peers();
        on_the_way.find_map(|path| {
            let what = peers
                .values()
                .find_map(|peer| match &*peer.status.borrow() {
                    Some(Status::Busy { problems, .. }) => {
                        let problem = problems.iter().find(|p| p.path.as_ref() == Some(&path));
                        problem.map(|p| p.what.clone())
                    }
                    _ => None,
                })?;
            Some(Err(WaitRefused::Error(what)))
        })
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
        let mut errors = Vec::new();
        let mut state = SyncState::Away;
        let open = self.opened();
        let at = match &open {
            Ok(open) => self_state(&open.folder.status().borrow(), &mut errors),
            Err(why) => {
                errors.push(problem(None, why));
                None
            }
        };
        if let Some(why) = &*self.trouble.lock().expect("trouble lock") {
            errors.push(problem(None, why));
        }
        if let Some(peer) = self.lock_peers().get(peer)
            && peer.heard.silence(&self.clock) < self.deadline
        {
            state = SyncState::Syncing { left: 0 };
            match &*peer.status.borrow() {
                Some(Status::Idle { at: said }) => {
                    let is_home = self.spec.role == RoleSpec::Home;
                    if errors.is_empty() && (!is_home || at == Some(*said)) {
                        state = SyncState::InSync;
                    }
                }
                Some(Status::Busy { left, problems, .. }) => {
                    state = SyncState::Syncing { left: *left };
                    errors.extend(problems.iter().cloned());
                }
                None => {}
            }
        }
        FolderState { state, errors }
    }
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

fn name_problem(error: &NameError) -> Problem {
    let why = match error.reason {
        NameErrorKind::NonUtf8 => "is not valid Unicode",
        NameErrorKind::NfcCollision => "differs from another one by its Unicode form only",
        NameErrorKind::CaseOrNormCollision => "differs from another one by case only",
        NameErrorKind::InvalidPath => "cannot be used on every machine",
    };
    problem(None, &format!("the name {} {why}", error.path))
}
