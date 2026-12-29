//! Keeps folders the same on a home and its outposts.
//!
//! The home publishes numbered states of its folder ([`open`], [`home`]). An outpost
//! compares its own folder with the newest one it has heard of, and either takes what
//! the home has or offers what it has itself ([`outpost`]). Whoever needs a file asks
//! for it, one piece at a time ([`transfer`]).
//!
//! Every change of a disk or a table goes through one `LocalFolder` for each folder.

mod audit;
mod conn;
mod convert;
mod folder;
mod go_era;
mod guarded;
mod home;
mod ignores;
mod moves;
mod open;
mod outpost;
mod runtime;
mod transfer;

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use parking_lot::Mutex;

use attnsync_clock::{Clock, Random};
pub use attnsync_disk::RESCAN_EVERY;
use attnsync_disk::{Disk, FolderConfig, IgnoreList, IgnoreRule, TrashConfig};
use attnsync_kernel::{Hash, Kind, MachineTag, RelPath};
use attnsync_link::{Ended, Frame, Heard, Hello, Link, Port, Problem, Timing, outbox, run};
use attnsync_store::Role;
pub use attnsync_store::{catch_in, is_catching, panic_message};
use tokio::sync::{OwnedMutexGuard, watch};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

pub use attnsync_changeover::{GoIndex, go_device_id};
use conn::{Conn, Inbox, InboxOf, Seat, Turn};
use folder::Folder;
use guarded::Guard;
pub use moves::{ClosedFolder, Frozen, MoveError};
pub use runtime::runtime;

/// When a connection counts as dead. A judgment, not a measurement: three pings in a row
/// have to get lost, and a person who looks after a minute sees the truth.
pub const TIMING: Timing = Timing {
    ping_every: Duration::from_secs(20),
    deadline: Duration::from_secs(60),
};

#[derive(Clone, Debug)]
pub struct EngineConfig {
    /// Holds a table for each folder. It exists.
    pub data_dir: PathBuf,
    pub trash_dir: PathBuf,
    /// This machine, as the names of conflict copies have it.
    pub machine: MachineTag,
    pub random: Random,
}

impl EngineConfig {
    /// Where the copy of a Go index is while it is read.
    fn scratch(&self, folder: &str) -> PathBuf {
        self.data_dir.join(format!("{folder}.go"))
    }

    fn database(&self, folder: &str) -> PathBuf {
        self.data_dir.join(format!("{folder}.sqlite"))
    }
}

#[derive(Clone, Debug)]
pub struct FolderSpec {
    /// The same on all machines. It is also the name of the folder's table.
    pub id: String,
    pub root: PathBuf,
    /// Relative to `root`. A folder without it is taken for one that is not mounted.
    pub marker: PathBuf,
    pub ignores: Vec<IgnoreRule>,
    /// How often the whole folder is scanned without being told of a change: [`RESCAN_EVERY`],
    /// but in tests.
    pub rescan_every: Duration,
    pub role: RoleSpec,
    pub go: Option<GoEra>,
}

/// The Go engine synced this folder before. Only for a machine that has not been in sync with
/// this engine yet. Later its table remembers what matters, and a machine that has lost its
/// table must not hear of the Go engine again: what a restored folder lacks would look like
/// deleted, and a file that somebody brings back from then like one that the home has
/// deleted since.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GoEra {
    /// Names the machine that was the home then, the same on all machines. A home may only be
    /// told of it if it was that machine itself: another one never had what those lists say.
    /// If the home has moved since, it knows from the machine before it.
    pub home: String,
    /// On an outpost. Without it, or if it cannot be read, the first comparison goes by
    /// content.
    pub index: Option<GoIndex>,
}

impl GoEra {
    /// The term that stands for it. It ends at 0, where it begins.
    fn term(&self) -> String {
        format!("go:{}", self.home)
    }

    fn is_term(term: &str) -> bool {
        term.starts_with("go:")
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RoleSpec {
    Home,
    /// The peer that is the home.
    OutpostOf(String),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SyncState {
    /// The folder here has not opened for the first time yet. That is no error: before it
    /// opens, the whole folder is read.
    Opening,
    /// No connection to the peer.
    Away,
    Syncing {
        left: u64,
    },
    /// At a home: the outpost had nothing left to do for the home's present state. At an
    /// outpost: it has nothing left to do for the newest state it has heard of.
    InSync,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FolderState {
    pub state: SyncState,
    /// What is wrong on this machine.
    pub errors: Vec<Problem>,
    /// What the peer says is wrong on it.
    pub peer_errors: Vec<Problem>,
    /// Why the index of the Go engine could not be read. The folder syncs all the same, but a
    /// file that only one machine changed while this one was off gets a conflict copy.
    pub go_index_unread: Option<String>,
    /// What the last audits found. An audit that finds nothing wrong ends the error of the
    /// one before. A person should hear of each one once: [`AuditError::found_at`] tells
    /// two of them apart.
    pub audits: Vec<AuditError>,
}

/// "In sync" was not true, and the engine did not know it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AuditError {
    pub found_at: SystemTime,
    pub what: AuditFound,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AuditFound {
    /// These were not what the table here said, and the system had not told the engine
    /// that they had changed. They sync now, because a person may have changed them.
    /// `paths` are the first 100 of `count`.
    Unnoticed { count: usize, paths: Vec<RelPath> },
    /// This machine and the peer both had nothing left to do, and do not have the same.
    /// The folder is not in sync while this stands. Nothing is repaired.
    Differs,
}

/// What a path is to become.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Want {
    /// A file with this content.
    Hash(Hash),
    /// Nothing.
    Gone,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WaitRefused {
    /// The content is here under this name, because somebody else had changed the file.
    Conflict {
        copy: RelPath,
    },
    /// What a person should hear. The engine tries again by itself.
    Error(String),
    Cancelled,
}

/// Why nobody can take the home's role over yet.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FreezeRefused {
    /// The home goes on. No wait would help until somebody has done something about these.
    Trouble(Vec<Problem>),
    /// The home goes on.
    Cancelled,
    /// The folder is closed, or its disk failed. The role may have ended, also by an earlier
    /// call. Stop the engine and ask [`ClosedFolder::frozen`].
    Unknown(String),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConflictCopy {
    pub path: RelPath,
    /// None if its name was cut, and nobody noted what it is a copy of.
    pub original: Option<RelPath>,
    pub kind: Kind,
}

struct Shared<D: Disk, C: Clock> {
    clock: C,
    folders: BTreeMap<String, Arc<Folder<D, C>>>,
    /// By peer: who holds the connection to it.
    seats: Mutex<BTreeMap<String, Arc<Seat>>>,
    events: watch::Sender<u64>,
    tracker: TaskTracker,
    guard: Guard,
}

pub struct Engine<D: Disk, C: Clock>(Arc<Shared<D, C>>);

impl<D: Disk, C: Clock> Clone for Engine<D, C> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl<D: Disk, C: Clock> Engine<D, C> {
    /// Starts to open the folders. Every task goes on `tracker` and ends with `ctx`, or once
    /// one of them has panicked ([`Self::failed`]).
    pub fn open(
        cfg: &EngineConfig,
        folders: Vec<FolderSpec>,
        disk: &D,
        clock: C,
        tracker: &TaskTracker,
        ctx: &CancellationToken,
    ) -> Self {
        let events = watch::Sender::new(0);
        let guard = Guard::new(ctx.child_token(), events.clone());
        let open = |spec: FolderSpec| {
            let config = FolderConfig {
                root: spec.root.clone(),
                marker: spec.marker.clone(),
                database: cfg.database(&spec.id),
                trash: TrashConfig::new(cfg.trash_dir.clone()),
                rescan_every: spec.rescan_every,
                ignores: IgnoreList::new(spec.ignores.clone()),
                machine: cfg.machine.clone(),
                role: match spec.role {
                    RoleSpec::Home => Role::Home,
                    RoleSpec::OutpostOf(_) => Role::Outpost,
                },
                after: spec.go.as_ref().map(GoEra::term),
                random: cfg.random.clone(),
            };
            let id = spec.id.clone();
            let (disk, clock) = (disk.clone(), clock.clone());
            let (scratch, events) = (cfg.scratch(&id), events.clone());
            let folder = Folder::new(spec, config, scratch, disk, clock, events, TIMING.deadline);
            let folder = Arc::new(folder);
            tracker.spawn(folder.clone().keep_open(tracker.clone(), guard.clone()));
            (id, folder)
        };
        let folders = folders.into_iter().map(open).collect();
        Self(Arc::new(Shared {
            clock,
            folders,
            seats: Mutex::default(),
            events,
            tracker: tracker.clone(),
            guard,
        }))
    }

    /// The panic that has stopped this engine. None while it runs, and if `ctx` ended it. What
    /// is on the disk and in the tables is as after a crash: open another engine.
    pub fn failed(&self) -> Option<String> {
        self.0.guard.failure()
    }

    /// Changes whenever a status may have.
    pub fn events(&self) -> watch::Receiver<u64> {
        self.0.events.subscribe()
    }

    /// Without a wait, and without a look at the disk. None if there is no such folder.
    pub fn status(&self, folder: &str, peer: &str) -> Option<FolderState> {
        Some(self.0.folders.get(folder)?.state(peer))
    }

    /// Waits until the folder here has `path` as wanted. It answers at once if that is so
    /// already, and with the reason if a change to it was refused. It does not know when
    /// to give up: cancel `ctx` for that. None if there is no such folder.
    pub async fn wait_path(
        &self,
        folder: &str,
        path: &RelPath,
        want: Want,
        ctx: &CancellationToken,
    ) -> Option<Result<(), WaitRefused>> {
        let folder = self.0.folders.get(folder)?.clone();
        Some(folder.wait_path(path, want, ctx).await)
    }

    /// The conflict copies in the folder, or why nobody can say. None if there is no such
    /// folder.
    pub async fn conflicts(&self, folder: &str) -> Option<Result<Vec<ConflictCopy>, String>> {
        Some(self.0.folders.get(folder)?.conflicts().await)
    }

    /// Ends this machine's role as the folder's home, so that `next` can take it
    /// ([`ClosedFolder::take_over`]). It waits until `next` has all that is here:
    /// [`Self::status`] says what for. The folder then stops and serves nobody. None if there
    /// is no such folder.
    ///
    /// Until nobody will take the move back any more, do not open the folder here again: as
    /// soon as it meets the next home, it can no longer go on as the home itself.
    pub async fn freeze(
        &self,
        folder: &str,
        next: &str,
        ctx: &CancellationToken,
    ) -> Option<Result<Frozen, FreezeRefused>> {
        let folder = self.0.folders.get(folder)?.clone();
        Some(folder.freeze(next, ctx).await)
    }

    /// Carries all folders shared with `peer` over `link`, until it ends or `ctx` does. A
    /// newer connection to the same peer ends this one, and begins once all tasks of this one
    /// are gone. Cancel `ctx` to stop it, or drop the future: its tasks then end by
    /// themselves. The order of these calls says which connection is newer, not when each
    /// future first runs.
    pub fn serve<L: Link>(
        &self,
        peer: &str,
        link: L,
        ctx: &CancellationToken,
    ) -> impl Future<Output = Ended> + Send + use<L, D, C> {
        let turn = {
            let mut seats = self.0.seats.lock();
            seats.entry(peer.to_owned()).or_default().claim(ctx)
        };
        let (engine, peer) = (self.clone(), peer.to_owned());
        async move {
            let guard = engine.0.guard.clone();
            let carried = guard.watch(engine.carry(&peer, link, turn)).await;
            carried.unwrap_or(Ended::Cancelled)
        }
    }

    async fn carry<L: Link>(&self, peer: &str, link: L, turn: Turn) -> Ended {
        let shared = &self.0;
        let Some((ctx, held)) = turn.wait().await else {
            return Ended::Cancelled;
        };
        // The tasks hold the seat too. They can outlive this future.
        let held = Arc::new(held);
        let _ends_with_this = ctx.clone().drop_guard();
        let (out, outgoing) = outbox();
        let conn = Arc::new(Conn::new(peer.to_owned(), out, ctx.clone()));
        let heard = Heard::now(&shared.clock);
        let mut sessions: Vec<JoinHandle<Option<()>>> = Vec::new();
        for folder in shared.folders.values() {
            if folder.spec.role == RoleSpec::OutpostOf(peer.to_owned()) {
                let (folder, conn) = (folder.clone(), conn.clone());
                let calls =
                    outpost::keep_calling(folder, conn, shared.clock.clone(), heard.clone());
                let held = held.clone();
                sessions.push(shared.tracker.spawn(shared.guard.clone().watch(async move {
                    let _held = held;
                    calls.await;
                })));
            }
        }
        let on_frame = |frame| match frame {
            Frame::Hello(port, hello) => {
                sessions.push(self.welcome(&conn, &heard, port.turned(), hello, held.clone())?);
                Ok(())
            }
            frame => conn.take(frame),
        };
        let runs = run(
            link,
            &shared.clock,
            TIMING,
            heard.clone(),
            outgoing,
            on_frame,
            &ctx,
        );
        let ended = tokio::select! {
            biased;
            ended = runs => ended,
            () = shared.guard.ctx().cancelled() => Ended::Cancelled,
        };
        ctx.cancel();
        for session in sessions {
            let _ = session.await;
        }
        match conn.broken() {
            Some(why) => Ended::Invalid(why),
            None => ended,
        }
    }

    /// An outpost asks for a folder.
    fn welcome(
        &self,
        conn: &Arc<Conn>,
        heard: &Heard,
        port: Port,
        hello: Hello,
        held: Arc<OwnedMutexGuard<()>>,
    ) -> Result<JoinHandle<Option<()>>, String> {
        let inbox = Arc::new(home::Inbox::default());
        let gets = Arc::default();
        let open_port = conn.open_port(
            port,
            Inbox {
                gets: Arc::clone(&gets),
                role: InboxOf::Home(inbox.clone()),
            },
        )?;
        let folder = self.0.folders.get(&hello.folder).cloned();
        let folder = folder.filter(|f| f.spec.role == RoleSpec::Home);
        // Here the hellos are still in their order.
        let folder = folder.map(|f| (f.seat(&conn.peer).claim(&conn.ctx), f));
        let (conn, heard) = (conn.clone(), heard.clone());
        let ctx = conn.ctx.clone();
        let serve = async move {
            let end = match folder {
                None => conn::End::Folder("this machine is not the folder's home".into()),
                Some((turn, folder)) => {
                    let Some((ctx, _held)) = turn.wait().await else {
                        return;
                    };
                    tokio::select! {
                        biased;
                        () = ctx.cancelled() => return,
                        end = home::serve(&folder, &conn, heard, port, &inbox, &gets, hello) => end,
                    }
                }
            };
            open_port.close(end).await;
        };
        Ok(self.0.tracker.spawn(self.0.guard.clone().watch(async move {
            let _held = held;
            tokio::select! {
                biased;
                () = ctx.cancelled() => {}
                () = serve => {}
            }
        })))
    }
}
