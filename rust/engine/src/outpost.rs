//! An outpost's side of a folder. One task owns the comparison with the home and every
//! write to the agreed list, the memory of what the two once had in common.
//!
//! The comparison says what should happen now. An action that is under way at the same
//! path, or in a folder above or below it, goes on, and what the comparison says there
//! waits for the next one.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound;
use std::sync::Arc;
use std::time::SystemTime;

use attnsync_clock::{Clock, Instant};
use attnsync_disk::{ApplyMeta, Disk, FolderError, FolderStatus, StagedContent, SwapOutcome};
use attnsync_kernel::{Action, Hash, Kind, RelPath, Tree, TreeError, Trust, compare};
use attnsync_link::{
    Change, Entry, Frame, Heard, Hello, MAX_PROBLEMS, Msg, OpId, Port, Problem, Refusal, Status,
    TermId, Welcome,
};
use attnsync_store::{
    AgreedBatch, AgreedRow, AgreedStamp, AgreedTermMode, NotedOffer, OfferedChange,
};
use futures_util::FutureExt;
use futures_util::StreamExt;
use futures_util::future::BoxFuture;
use futures_util::stream::FuturesUnordered;
use tokio::sync::{mpsc, watch};
use tokio_util::sync::CancellationToken;

use crate::audit::digest;
use crate::conn::{Conn, End, Inbox as Ports, InboxOf, Mailbox, Said};
use crate::convert::{entry_kind, kind_of, nfc_path, rel_path};
use crate::folder::{Folder, problem, self_state};
use crate::home::{OFFERS, content_of};
use crate::ignores::PeerIgnores;
use crate::open::{Backoff, Open, Rest, View};
use crate::transfer::{NotFetched, PIECE_BYTES};

/// Actions other than offers that are under way at once. Receipt (2026-12-24, 5 runs each,
/// taking turns on a disk that others kept busy): a first copy of 2,000 notes takes 81 s in
/// the middle (50 to 107), with 16 it takes 102 s (59 to 134), and with 256 it takes 79 s (55
/// to 122), so more would not help. On a quiet disk it takes 16.5 s with 64.
const ACTIONS: usize = 64;

/// Files of more than one piece that are under way at once, in each direction. More
/// would not be faster, because these can fill all the room for pieces.
const LARGE_FILES: usize = 8;

/// Each lane has its own places and its own queue. The large files have lanes of their
/// own, so that none of them holds up a note, a folder or a delete.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Lane {
    Take,
    TakeLarge,
    Offer,
    OfferLarge,
}

impl Lane {
    fn places(self) -> usize {
        match self {
            Lane::Take => ACTIONS - LARGE_FILES,
            Lane::Offer => OFFERS - LARGE_FILES,
            Lane::TakeLarge | Lane::OfferLarge => LARGE_FILES,
        }
    }
}

/// What the home has said and nobody has looked at yet.
#[derive(Default)]
pub struct Inbox(Mailbox<Heap>);

#[derive(Default)]
struct Heap {
    welcome: Option<Welcome>,
    closed: Option<String>,
    /// Since the last `At`. `None` for what is gone.
    coming: BTreeMap<RelPath, Option<Entry>>,
    news: News,
    recent: Option<(u64, Vec<OpId>)>,
}

/// What is new since somebody looked. It is as long as the folder, not as what the home
/// has said.
#[derive(Default)]
struct News {
    changes: BTreeMap<RelPath, Option<Entry>>,
    at: Option<u64>,
    answers: Vec<Answer>,
    audit: Option<Audit>,
}

/// The home asks whether this side has its state `counter`.
struct Audit {
    counter: u64,
    digest: Hash,
}

struct Answer {
    op: OpId,
    counter: u64,
    result: Result<(), Refusal>,
}

impl Inbox {
    pub fn hear(&self, said: Said) -> Result<(), String> {
        self.0.put(|heap| {
            match said {
                Said::Welcome(welcome) => heap.welcome = Some(welcome),
                Said::Closed(why) => heap.closed = Some(why),
                Said::Msg(Msg::Changes { put, gone }) => {
                    heap.coming
                        .extend(gone.into_iter().map(|path| (path, None)));
                    heap.coming
                        .extend(put.into_iter().map(|e| (e.path.clone(), Some(e))));
                }
                Said::Msg(Msg::At { counter }) => {
                    heap.news.changes.append(&mut heap.coming);
                    heap.news.at = Some(counter);
                }
                Said::Msg(Msg::Answer {
                    op,
                    counter,
                    result,
                }) => {
                    if heap.news.answers.len() == OFFERS {
                        return Err("answers more than was offered".into());
                    }
                    heap.news.answers.push(Answer {
                        op,
                        counter,
                        result,
                    });
                }
                Said::Msg(Msg::Audit { counter, digest }) => {
                    heap.news.audit = Some(Audit { counter, digest });
                }
                Said::Msg(Msg::RecentAnswer { counter, accepted }) => {
                    heap.recent = Some((counter, accepted));
                }
                Said::Msg(_) => return Err("says what only an outpost says".into()),
            }
            Ok(())
        })
    }

    /// Waits for what `take` finds, or until the home closes the folder.
    async fn take<R>(&self, mut take: impl FnMut(&mut Heap) -> Option<R>) -> Result<R, End> {
        self.0
            .take(|heap| match heap.closed.take() {
                Some(why) => Some(Err(End::Closed(why))),
                None => take(heap).map(Ok),
            })
            .await
    }
}

/// Asks the home for the folder, and again whenever one of the two had to stop.
pub async fn keep_calling<D: Disk, C: Clock>(
    folder: Arc<Folder<D, C>>,
    conn: Arc<Conn>,
    clock: C,
    heard: Heard,
) {
    let mut backoff = Backoff::new();
    let calls = async {
        loop {
            let open = folder.wait_open().await;
            let inbox = Arc::new(Inbox::default());
            let gets = Arc::default();
            let ports = Ports {
                gets: Arc::clone(&gets),
                role: InboxOf::Outpost(inbox.clone()),
            };
            let Some(open_port) = conn.new_port(ports) else {
                return;
            };
            let port = open_port.port();
            let call = Call {
                folder: &folder,
                open: &open,
                conn: &conn,
                clock: &clock,
                port,
                inbox: &inbox,
            };
            let end = tokio::select! {
                end = call.run(heard.clone(), &mut backoff) => end,
                end = gets.serve(&conn, port, &open) => end,
                why = open.stopped() => End::Folder(why),
            };
            if let End::Closed(why) | End::Folder(why) = &end {
                folder.set_trouble(Some(why.clone()));
            }
            open_port.close(end).await;
            clock.sleep_until(clock.instant() + backoff.next()).await;
        }
    };
    tokio::select! {
        biased;
        () = conn.ctx.cancelled() => {}
        () = calls => {}
    }
}

/// One time that the folder is open here and served by the home.
struct Call<'a, D: Disk, C: Clock> {
    folder: &'a Folder<D, C>,
    open: &'a Open<D, C>,
    conn: &'a Conn,
    clock: &'a C,
    port: Port,
    inbox: &'a Inbox,
}

impl<D: Disk, C: Clock> Call<'_, D, C> {
    async fn run(&self, heard: Heard, backoff: &mut Backoff) -> End {
        let said = watch::Sender::new(None);
        let _shown = self
            .folder
            .show_peer(&self.conn.peer, heard, said.subscribe(), None);
        match self.greet().await {
            Ok((term, hidden)) => {
                *backoff = Backoff::new();
                self.folder.set_trouble(None);
                let doing = watch::Sender::new(Doing::default());
                let (begin, begun) = mpsc::unbounded_channel();
                let (tell, told) = mpsc::unbounded_channel();
                let mut work = Work::new(self, term, hidden, &doing, begin, told);
                tokio::select! {
                    end = work.run() => end,
                    end = keep_going(begun, tell) => end,
                    end = self.report(doing.subscribe(), &said) => end,
                }
            }
            Err(end) => end,
        }
    }

    /// Agrees with the home on what the agreed list is worth, and clears up the offers
    /// whose answer an earlier connection lost. Nothing is compared before that.
    async fn greet(&self) -> Result<(String, PeerIgnores), End> {
        let folder = &self.open.folder;
        let meta = self.open.look().await?.1.meta.clone();
        let agreed = (!meta.agreed_term.is_empty())
            .then(|| (TermId(meta.agreed_term.clone()), meta.agreed_counter));
        let hello = Hello {
            folder: self.folder.spec.id.clone(),
            agreed,
            ignores: self.folder.ignores_for_peer(self.open),
        };
        self.conn.out.send(Frame::Hello(self.port, hello)).await?;
        let welcome = self.inbox.take(|heap| heap.welcome.take()).await?;
        let term = welcome.term.0;
        if term.is_empty() {
            return Err(End::Broken("the home has no term".into()));
        }
        if !welcome.trusted {
            let discard = AgreedTermMode::DiscardRows;
            folder.switch_agreed_term(term.clone(), 0, discard).await?;
        } else if term != meta.agreed_term {
            // What was once the same on both sides was so before this term began.
            let keep = AgreedTermMode::KeepRows;
            folder.switch_agreed_term(term.clone(), 0, keep).await?;
        }

        let noted = folder.list_offers().await?;
        let ops = noted.iter().map(|offer| OpId(offer.op_id)).collect();
        self.conn.send(self.port, Msg::Recent { ops }).await?;
        let (counter, accepted) = self.inbox.take(|heap| heap.recent.take()).await?;
        let accepted: BTreeSet<u64> = accepted.iter().map(|op| op.0).collect();
        let (accepted, refused) = noted
            .iter()
            .map(|offer| offer.op_id)
            .partition(|op| accepted.contains(op));
        let stamp = AgreedStamp {
            term: term.clone(),
            counter,
        };
        folder.settle_offers(accepted, refused, stamp).await?;
        Ok((term, PeerIgnores::new(&welcome.ignores)))
    }

    /// Tells the home how things are here, as soon as they change. `said` never waits for
    /// the connection: it is what people here see.
    async fn report(
        &self,
        mut doing: watch::Receiver<Doing>,
        said: &watch::Sender<Option<Status>>,
    ) -> End {
        let mut disk = self.open.folder.status();
        let mut news = said.subscribe();
        let look = async {
            loop {
                let status = doing.borrow_and_update().status(&disk.borrow_and_update());
                let is_new = said.send_if_modified(|said| {
                    let is_new = said.as_ref() != Some(&status);
                    *said = Some(status);
                    is_new
                });
                if is_new {
                    self.folder.changed();
                }
                tokio::select! {
                    changed = doing.changed() => if changed.is_err() { return End::Gone },
                    changed = disk.changed() => if changed.is_err() {
                        return End::Folder(self.open.stopped().await);
                    },
                }
            }
        };
        let tell = async {
            while news.changed().await.is_ok() {
                let place = match self.conn.place().await {
                    Ok(place) => place,
                    Err(end) => return end,
                };
                // The newest, also if it changed while this waited.
                if let Some(status) = news.borrow_and_update().clone() {
                    place.send(Frame::Folder(self.port, Msg::Status(status)));
                }
            }
            End::Gone
        };
        tokio::select! {
            end = look => end,
            end = tell => end,
        }
    }
}

/// What the task that compares is doing.
#[derive(Debug, Default, PartialEq, Eq)]
struct Doing {
    /// The state of the home, and the counter of the own table, for which there was
    /// nothing left to do.
    done: Option<(u64, u64)>,
    /// See [`Status::has`].
    has: Option<u64>,
    left: u64,
    /// The first [`MAX_PROBLEMS`]. On a full disk, each file has one.
    problems: Vec<Problem>,
    more_problems: u64,
    name_errors: Vec<Problem>,
}

impl Doing {
    fn status(&self, disk: &FolderStatus) -> Status {
        let mut problems = Vec::new();
        let own = self_state(disk, &mut problems);
        problems.extend(self.problems.iter().cloned());
        if own.is_some() {
            // Until its next scan, a table can hold both spellings of a name.
            problems.extend(self.name_errors.iter().cloned());
        }
        match self.done {
            Some((at, compared)) if own == Some(compared) && problems.is_empty() => {
                Status::Idle { at }
            }
            _ => {
                let mut status = Status::busy(self.has, self.left, problems);
                if let Status::Busy { problem_count, .. } = &mut status {
                    *problem_count += self.more_problems;
                }
                status
            }
        }
    }
}

/// Why an action did not do its work.
#[derive(Debug)]
enum Failure {
    /// The two sides changed meanwhile, or the plan did. The next comparison knows
    /// better.
    Moved,
    /// A person should hear of it.
    Problem(String),
    End(End),
}

impl From<FolderError> for Failure {
    fn from(e: FolderError) -> Self {
        match e {
            FolderError::Swap(e) => Failure::Problem(e.to_string()),
            e => Failure::End(e.into()),
        }
    }
}

/// On which machine an action changes something.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Side {
    Here,
    Home,
}

struct UnderWay {
    action: Action,
    /// Ends it while it only waits for a file.
    cancel: CancellationToken,
    lane: Lane,
}

/// How an action ended that worked.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Applied {
    AsPlanned,
    /// A person's file was in the way. It has another name now, and the home does not have it.
    WithConflictCopy,
}

/// An action that did not work is tried again when it would be another one, or later.
struct Failed {
    action: Action,
    again_at: Instant,
    backoff: Backoff,
    what: Option<String>,
}

enum Done {
    Action(u64, Result<Applied, Failure>),
    Sent(Result<(), End>),
}

/// Runs the actions, beside the task's own work and not in between: an action that
/// waits for the folder can hold the next place in the folder's queue. If nobody
/// looked at it while the comparison waits there too, both would wait for ever.
async fn keep_going(
    mut begun: mpsc::UnboundedReceiver<BoxFuture<'_, Done>>,
    tell: mpsc::UnboundedSender<Done>,
) -> End {
    let mut going = FuturesUnordered::new();
    loop {
        tokio::select! {
            Some(action) = begun.recv() => going.push(action),
            Some(done) = going.next() => if tell.send(done).is_err() { return End::Gone },
            else => return End::Gone,
        }
    }
}

struct Work<'a, D: Disk, C: Clock> {
    call: &'a Call<'a, D, C>,
    term: String,
    hidden: PeerIgnores,
    doing: &'a watch::Sender<Doing>,
    /// The home's newest state.
    home: BTreeMap<RelPath, Entry>,
    at: Option<u64>,
    /// The own state and the home's counter that the plan is for.
    compared: Option<(Arc<View>, u64)>,
    /// The last state of the home that the agreed list was equal to. [`crate::ClosedFolder`] asks
    /// the same of an outpost that is to be the next home.
    agreed_at: Option<u64>,
    name_errors: Vec<Problem>,
    /// What the plan says and nobody has begun, the first one last.
    waiting: BTreeMap<Lane, Vec<Action>>,
    /// What the plan says and did not work a moment ago: how much, and when to try the
    /// first of it again.
    put_off: usize,
    retry_at: Option<Instant>,
    /// What the plan says where something else is under way, or what waits because of `held`.
    blocked: usize,
    /// The contents of the files that the plan deletes only later, because a file that is still
    /// to come is made out of them.
    held: BTreeSet<(Side, Hash)>,
    under_way: BTreeMap<u64, UnderWay>,
    /// Each path that one of them is about.
    busy: BTreeMap<RelPath, u64>,
    /// Offers without an answer: the action id and the home counter already seen when sent.
    offers: BTreeMap<OpId, (u64, u64)>,
    last_id: u64,
    failed: BTreeMap<RelPath, Failed>,
    /// What the home asked and nobody has answered.
    audit: Option<Audit>,
    begin: mpsc::UnboundedSender<BoxFuture<'a, Done>>,
    done: mpsc::UnboundedReceiver<Done>,
    /// Something changed since the last comparison.
    is_stale: bool,
    rest: Rest,
}

impl<'a, D: Disk, C: Clock> Work<'a, D, C> {
    fn new(
        call: &'a Call<'a, D, C>,
        term: String,
        hidden: PeerIgnores,
        doing: &'a watch::Sender<Doing>,
        begin: mpsc::UnboundedSender<BoxFuture<'a, Done>>,
        done: mpsc::UnboundedReceiver<Done>,
    ) -> Self {
        Self {
            call,
            term,
            hidden,
            doing,
            home: BTreeMap::new(),
            at: None,
            compared: None,
            agreed_at: None,
            name_errors: Vec::new(),
            waiting: BTreeMap::new(),
            put_off: 0,
            retry_at: None,
            blocked: 0,
            held: BTreeSet::new(),
            under_way: BTreeMap::new(),
            busy: BTreeMap::new(),
            offers: BTreeMap::new(),
            last_id: 0,
            failed: BTreeMap::new(),
            audit: None,
            begin,
            done,
            is_stale: true,
            rest: Rest::new(call.clock),
        }
    }

    async fn run(&mut self) -> End {
        match self.work().await {
            Ok(never) => match never {},
            Err(end) => end,
        }
    }

    async fn work(&mut self) -> Result<std::convert::Infallible, End> {
        let call = self.call;
        let mut disk = call.open.folder.status();
        loop {
            if let FolderStatus::Running {
                counter,
                changed_at,
                ..
            } = &*disk.borrow_and_update()
                && let Some((view, _)) = &self.compared
            {
                // What this task wrote itself changes nothing for the actions that wait. Once
                // none does, the comparison has to be of the table's last state, or the folder
                // is not in sync.
                let is_waiting = !self.waiting.is_empty();
                let news = if is_waiting { changed_at } else { counter };
                self.is_stale |= *news > view.meta.counter;
            }
            if self.retry_at.is_some_and(|at| at <= call.clock.instant()) {
                self.is_stale = true;
            }
            if self.is_stale && self.at.is_some() && call.clock.instant() >= self.rest.until() {
                let began = self.compare().await?;
                self.rest.after(call.clock, began);
            }
            self.start().await?;
            self.tell();
            self.answer_audit();
            let wake = self.wakes_at();
            tokio::select! {
                news = call.inbox.take(News::take) => self.hear(news?).await?,
                Some(done) = self.done.recv() => match done {
                    Done::Action(id, done) => self.finished(id, done)?,
                    Done::Sent(sent) => sent?,
                },
                changed = disk.changed() => if changed.is_err() {
                    return Err(End::Folder(call.open.stopped().await));
                },
                () = sleep_until(call.clock, wake) => {}
            }
        }
    }

    /// When time alone gives this task something to do.
    fn wakes_at(&self) -> Option<Instant> {
        if self.is_stale {
            self.at.map(|_| self.rest.until())
        } else {
            self.retry_at
        }
    }

    fn stamp(&self, counter: u64) -> AgreedStamp {
        AgreedStamp {
            term: self.term.clone(),
            counter,
        }
    }

    /// Takes in what the home said. The answers come with a state that includes them.
    async fn hear(&mut self, news: News) -> Result<(), End> {
        self.audit = news.audit.or(self.audit.take());
        if news.at.is_none() && news.answers.is_empty() {
            return Ok(());
        }
        self.is_stale = true;
        for (path, entry) in news.changes {
            match entry {
                Some(entry) => self.home.insert(path, entry),
                None => self.home.remove(&path),
            };
        }
        self.at = news.at.or(self.at);
        let (mut accepted, mut refused) = (Vec::new(), Vec::new());
        let mut counter = 0;
        for answer in news.answers {
            let Some((id, _)) = self.offers.remove(&answer.op) else {
                return Err(End::Broken("an answer to no offer".into()));
            };
            counter = counter.max(answer.counter);
            let action = self.forget(id).action;
            match answer.result {
                Ok(()) => {
                    accepted.push(answer.op.0);
                    self.failed.remove(path_of(&action));
                }
                Err(refusal) => {
                    refused.push(answer.op.0);
                    self.fail(action, why_refused(refusal));
                }
            }
        }
        if !accepted.is_empty() || !refused.is_empty() {
            let stamp = self.stamp(counter);
            let folder = &self.call.open.folder;
            folder.settle_offers(accepted, refused, stamp).await?;
        }
        Ok(())
    }

    /// The plan stays as it is after a file or symlink that arrived or was deleted as planned,
    /// while others wait in the same lane: its actions do not depend on each other, and a
    /// comparison reads the whole table.
    /// Receipt (2026-12-28, first copy of 46,000 small files in 1,840 folders and 30 large ones):
    /// 22 and 24 comparisons in two runs instead of 443, and 233 and 240 s of CPU instead of 377.
    /// Receipt (2026-12-30, 2,000 deletes in 200 folders of 10,000 files): keeping the plan after
    /// leaf deletes cuts 31 comparisons down to 2.
    ///
    /// Anything else can have a next step that no plan has yet: what is in a new folder, the
    /// folder that is empty now (removed once the lane empties), the conflict copy that the home
    /// has to get, the delete that waited for this file.
    fn finished(&mut self, id: u64, done: Result<Applied, Failure>) -> Result<(), End> {
        let UnderWay {
            action,
            cancel,
            lane,
        } = self.forget(id);
        let is_leaf = matches!(&action, Action::Fetch { kind, .. } if *kind != Kind::Folder)
            || matches!(
                &action,
                Action::RemoveLocal { expected, .. } if *expected != Kind::Folder
            );
        let as_planned = matches!(done, Ok(Applied::AsPlanned));
        // It can end between a look at the table and the plan that no longer wants it. Without
        // this, what the home deleted would stay here until nothing waits. The simulation has one
        // thread and does not get there.
        let is_wanted = !cancel.is_cancelled();
        let frees_a_delete = matches!(&action, Action::Fetch { kind: Kind::File { hash, .. }, .. }
            if self.held.contains(&(Side::Here, *hash)));
        let more_waiting = match &action {
            Action::RemoveLocal { .. } => self
                .waiting
                .get(&lane)
                .and_then(|q| q.last())
                .is_some_and(|next| matches!(next, Action::RemoveLocal { .. })),
            _ => self.waiting.contains_key(&lane),
        };
        let plan_holds = is_leaf && as_planned && is_wanted && more_waiting && !frees_a_delete;
        if plan_holds {
            if let Action::Fetch {
                path,
                kind: Kind::File { hash, .. },
                ..
            } = &action
            {
                self.call.open.note_arrived(*hash, path.clone());
            }
        } else {
            self.is_stale = true;
        }
        match done {
            Ok(_) => {
                self.failed.remove(path_of(&action));
            }
            Err(Failure::Moved) => self.fail(action, None),
            Err(Failure::Problem(what)) => self.fail(action, Some(what)),
            Err(Failure::End(end)) => return Err(end),
        }
        Ok(())
    }

    /// It is no longer under way.
    fn forget(&mut self, id: u64) -> UnderWay {
        let under_way = self.under_way.remove(&id).expect("an action under way");
        self.busy.retain(|_, by| *by != id);
        under_way
    }

    fn fail(&mut self, action: Action, what: Option<String>) {
        let path = path_of(&action).clone();
        let mut backoff = match self.failed.remove(&path) {
            Some(before) if before.action == action => before.backoff,
            _ => Backoff::new(),
        };
        let again_at = self.call.clock.instant() + backoff.next();
        let failed = Failed {
            action,
            again_at,
            backoff,
            what,
        };
        self.failed.insert(path, failed);
    }

    /// What is under way at one of `paths`, above it or below it.
    fn busy_at(&self, paths: &[&RelPath]) -> BTreeSet<u64> {
        let mut ids = BTreeSet::new();
        for path in paths {
            let above = std::iter::successors(path.parent(), RelPath::parent);
            ids.extend(self.busy.get(*path));
            ids.extend(above.filter_map(|p| self.busy.get(&p)));
            ids.extend(self.busy_below(path));
        }
        ids
    }

    fn busy_below(&self, path: &RelPath) -> impl Iterator<Item = &u64> {
        self.busy
            .range::<RelPath, _>((Bound::Excluded(path), Bound::Unbounded))
            .take_while(|(p, _)| p.as_str().starts_with(path.as_str()))
            .filter(|(p, _)| p.as_str()[path.as_str().len()..].starts_with('/'))
            .map(|(_, id)| id)
    }

    /// Compares the two sides, and plans anew what to do. Returns when its own work
    /// began.
    async fn compare(&mut self) -> Result<Instant, End> {
        let call = self.call;
        let at = self.at.expect("the home has said what it has");
        self.is_stale = false;
        let (began, own, agreed) = call.open.look().await?;
        let (mine, home, agreed) = self
            .trees(&own, &agreed)
            .map_err(|e| End::Broken(format!("a list that is no tree: {e}")))?;
        // The home says whether it trusts the agreed list. If it does not, the list was
        // emptied, and what is in it by now is true.
        let machine = call.folder.machine();
        let plan = compare(&agreed, &mine, &home, Trust::Agreed, machine);
        // An offer sent before `At(at)` may have been accepted and deleted in one step, so its
        // answer can still arrive after `At(at)` and change the agreed list — which breaks
        // `take_over` (`has_all` in `moves.rs`) if the home froze at `at` before that answer.
        // Offers sent at `at` can only be accepted at a later counter, so they cannot change
        // `agreed` for a freeze at `at` and do not need to drain when thousands of files wait.
        let before_at = self.offers.values().any(|&(_, sent_at)| sent_at < at);
        if agreed == home && !before_at {
            self.agreed_at = Some(at);
        }

        self.name_errors = plan.name_errors.iter().map(name_problem).collect();
        let wanted: BTreeMap<&RelPath, &Action> =
            plan.actions.iter().map(|a| (path_of(a), a)).collect();
        self.failed
            .retain(|path, failed| wanted.get(path) == Some(&&failed.action));
        for under_way in self.under_way.values() {
            let action = &under_way.action;
            let is_done = !wanted.contains_key(path_of(action)) && has_come(action, &own);
            if wanted.get(path_of(action)) != Some(&action) && !is_done {
                // A change of the disk that has begun goes on. The next look at the
                // table comes after it.
                under_way.cancel.cancel();
            }
        }
        let files: BTreeSet<(&RelPath, Hash)> = plan
            .actions
            .iter()
            .filter_map(|a| self.home_file(a))
            .collect();
        call.open
            .retain_partials(|(_, path, hash)| files.contains(&(path, *hash)));

        let mut record = AgreedBatch {
            upserts: Vec::new(),
            deletes: Vec::new(),
            stamp: self.stamp(at),
        };
        self.waiting.clear();
        self.put_off = 0;
        self.retry_at = None;
        self.blocked = 0;
        self.held.clear();
        let needed = self.needed(&plan.actions, &own);
        for action in plan.actions {
            let busy = self.busy_at(&paths_of(&action));
            if !busy.is_empty() {
                for under_way in busy.iter().map(|id| &self.under_way[id]) {
                    if under_way.action != action {
                        // Also if it has come, or this action would wait until no other does. The
                        // simulation does not get there either.
                        under_way.cancel.cancel();
                    }
                }
                self.blocked += 1;
            } else if let Some(content) = deleted(&action).filter(|c| needed.contains(c)) {
                self.held.insert(content);
                self.blocked += 1;
            } else if let Action::RecordAgreed { path, kind } = action {
                let path = nfc_path(&path).map_err(End::Broken)?;
                match kind {
                    Some(kind) => record.upserts.push(AgreedRow {
                        path,
                        kind: entry_kind(&kind),
                    }),
                    None => record.deletes.push(path),
                }
            } else {
                let lane = self.lane_of(&action, &own);
                self.waiting.entry(lane).or_default().push(action);
            }
        }
        // Folders first, then deletes, then the newest file (by whole second, then replaces
        // before creates, then parent folder): a note saved during a first copy jumps ahead,
        // within the same whole second a person's edit of an existing file does not wait behind
        // thousands of newly unpacked files, and same-kind writes in the same folder stay
        // together so batches share syncs without mixing kinds.
        for lane in self.waiting.values_mut() {
            lane.sort_by_cached_key(|a| {
                let parent = path_of(a).parent();
                match file_time(a, &own, &self.home) {
                    Some(t) => {
                        let is_replace = match a {
                            Action::Fetch { path, .. } => own.rows.contains_key(path),
                            Action::Offer { base, .. } => base.is_some(),
                            _ => false,
                        };
                        (0u8, Some(whole_second(t)), is_replace, parent)
                    }
                    None if matches!(a, Action::RemoveLocal { .. }) => (1u8, None, false, parent),
                    None => (2u8, None, false, parent),
                }
            });
        }
        if !record.upserts.is_empty() || !record.deletes.is_empty() {
            call.open.folder.record_agreed_batch(record).await?;
            // What is in a folder is compared once the folder is agreed on.
            self.is_stale = true;
        }
        self.compared = Some((own, at));
        Ok(began)
    }

    /// The contents that `plan` deletes on a machine while files with them are still to come
    /// there. A moved file is a new one and a delete, and the new one is made out of the old.
    ///
    /// A file that failed once needs none, or the delete would wait for as long as it fails. What
    /// is in a new folder counts already, though the plan has it only once the folder is there.
    ///
    /// Nor is a delete needed for a content that another file keeps there, or that is empty. So
    /// with many equal files to come, the first one frees the delete, and not each one brings a
    /// comparison. The price: a moved file that has an equal one can be gone until its turn.
    fn needed(&self, plan: &[Action], own: &View) -> BTreeSet<(Side, Hash)> {
        let deleted: BTreeSet<_> = plan.iter().filter_map(deleted).collect();
        if deleted.is_empty() {
            return deleted;
        }
        let mut needed = BTreeSet::new();
        // What the plan takes away or replaces.
        let mut goes = BTreeSet::new();
        for action in plan {
            match action {
                Action::Fetch { path, .. } | Action::RemoveLocal { path, .. } => {
                    goes.insert((Side::Here, path));
                }
                Action::Offer { path, .. } => {
                    goes.insert((Side::Home, path));
                }
                _ => {}
            }
            if self.failed.contains_key(path_of(action)) {
                continue;
            }
            match action {
                Action::Fetch { path, .. } | Action::ConflictCopy { from: path, .. } => {
                    let new = at_or_below(&self.home, path).map(|(_, entry)| &entry.kind);
                    needed.extend(new.filter_map(content).map(|hash| (Side::Here, hash)));
                }
                Action::Offer {
                    path, new: Some(_), ..
                } => {
                    let new = at_or_below(&own.rows, path).map(|(_, row)| &row.kind);
                    needed.extend(new.filter_map(content).map(|hash| (Side::Home, hash)));
                }
                _ => {}
            }
        }
        needed.retain(|content| deleted.contains(content));
        let empty = Hash(*blake3::hash(b"").as_bytes());
        needed.retain(|(_, hash)| *hash != empty);
        if needed.is_empty() {
            return needed;
        }
        let here = (own.rows.iter()).map(|(path, row)| (Side::Here, path, &row.kind));
        let there = (self.home.iter()).map(|(path, entry)| (Side::Home, path, &entry.kind));
        for (side, path, kind) in here.chain(there) {
            if let Some(hash) = content(kind)
                && !goes.contains(&(side, path))
            {
                needed.remove(&(side, hash));
            }
        }
        needed
    }

    /// The own side, the home's and what they agreed on. What one side ignores is in
    /// none of them, or the other side would take it for deleted.
    fn trees(&self, own: &View, agreed: &[AgreedRow]) -> Result<(Tree, Tree, Tree), TreeError> {
        let shown = |path: &RelPath| self.both_sync(path);
        let mine = own
            .rows
            .iter()
            .map(|(p, row)| (p.clone(), row.kind.clone()));
        let home = self.home.iter().map(|(p, e)| (p.clone(), e.kind.clone()));
        let agreed = agreed
            .iter()
            .map(|row| (rel_path(&row.path), kind_of(&row.kind)));
        Ok((
            Tree::from_entries(mine.filter(|(p, _)| shown(p)))?,
            Tree::from_entries(home.filter(|(p, _)| shown(p)))?,
            Tree::from_entries(agreed.filter(|(p, _)| shown(p)))?,
        ))
    }

    fn both_sync(&self, path: &RelPath) -> bool {
        let names = self.call.open.folder.fs_behavior();
        let ignores = self.call.folder.ignores();
        !self.hidden.hides(path) && !ignores.is_ignored_path(path.as_str(), names)
    }

    /// The file that the action brings from the home.
    fn home_file<'b>(&self, action: &'b Action) -> Option<(&'b RelPath, Hash)> {
        let path = match action {
            Action::Fetch { path, .. } | Action::ConflictCopy { from: path, .. } => path,
            _ => return None,
        };
        match self.home.get(path)?.kind {
            Kind::File { hash, .. } => Some((path, hash)),
            _ => None,
        }
    }

    fn lane_of(&self, action: &Action, own: &View) -> Lane {
        let is_large = self.size_of(action, own) > PIECE_BYTES;
        match (action, is_large) {
            (Action::Offer { .. } | Action::OfferRenameCase { .. }, false) => Lane::Offer,
            (Action::Offer { .. } | Action::OfferRenameCase { .. }, true) => Lane::OfferLarge,
            (_, false) => Lane::Take,
            (_, true) => Lane::TakeLarge,
        }
    }

    /// Begins what waits, as far as there are places.
    async fn start(&mut self) -> Result<(), End> {
        let Some((own, at)) = self.compared.clone() else {
            return Ok(());
        };
        let now = self.call.clock.instant();
        let mut offers = Vec::new();
        for (lane, mut waiting) in std::mem::take(&mut self.waiting) {
            let begun = self.under_way.values().filter(|u| u.lane == lane).count();
            let mut free = lane.places() - begun;
            while free > 0
                && let Some(action) = waiting.pop()
            {
                // The comparison left out what is busy, and no action of a plan is at, above or
                // below the paths of another one.
                debug_assert!(self.busy_at(&paths_of(&action)).is_empty());
                let failed = self.failed.get(path_of(&action));
                if let Some(failed) = failed.filter(|f| f.action == action && f.again_at > now) {
                    let first = self
                        .retry_at
                        .map_or(failed.again_at, |t| t.min(failed.again_at));
                    self.retry_at = Some(first);
                    self.put_off += 1;
                    continue;
                }
                match lane {
                    Lane::Offer | Lane::OfferLarge => {
                        let Some(change) = offered(&action, &own) else {
                            self.is_stale = true;
                            continue;
                        };
                        offers.push((self.begin(action, lane).0, change));
                    }
                    Lane::Take | Lane::TakeLarge => {
                        let Some(entry) = self.entry_for(&action) else {
                            // The home has moved on, and the next comparison knows.
                            self.is_stale = true;
                            continue;
                        };
                        self.take(action, lane, entry, at);
                    }
                }
                free -= 1;
            }
            if !waiting.is_empty() {
                self.waiting.insert(lane, waiting);
            }
        }
        self.send_offers(offers).await
    }

    fn take(&mut self, action: Action, lane: Lane, entry: Option<Entry>, at: u64) {
        let (id, cancel) = self.begin(action.clone(), lane);
        let stamp = self.stamp(at);
        let call = self.call;
        self.go(async move {
            let act = carry_out(call, action, entry, stamp);
            let done = tokio::select! {
                biased;
                () = cancel.cancelled() => Err(Failure::Moved),
                done = act => done,
            };
            Done::Action(id, done)
        });
    }

    fn go(&self, action: impl Future<Output = Done> + Send + 'a) {
        // If nobody runs it, the call has ended.
        let _ = self.begin.send(action.boxed());
    }

    fn begin(&mut self, action: Action, lane: Lane) -> (u64, CancellationToken) {
        self.last_id += 1;
        let id = self.last_id;
        for path in paths_of(&action) {
            self.busy.insert(path.clone(), id);
        }
        let cancel = CancellationToken::new();
        let under_way = UnderWay {
            action,
            cancel: cancel.clone(),
            lane,
        };
        self.under_way.insert(id, under_way);
        (id, cancel)
    }

    /// An offer is in the table before it is on its way, so an answer still means
    /// something after a restart.
    async fn send_offers(&mut self, offers: Vec<(u64, Change)>) -> Result<(), End> {
        if offers.is_empty() {
            return Ok(());
        }
        let call = self.call;
        let sent_at = self.at.expect("the home has said what it has");
        let mut noted = Vec::new();
        let mut msgs = Vec::new();
        for (id, change) in offers {
            // SQLite has no larger number.
            let op_id = (call.folder.random.next() as u64) >> 1;
            noted.push(NotedOffer {
                op_id,
                change: noted_as(&change).map_err(End::Broken)?,
            });
            self.offers.insert(OpId(op_id), (id, sent_at));
            msgs.push(Msg::Offer {
                op: OpId(op_id),
                change,
            });
        }
        call.open.folder.note_offers(noted).await?;
        self.go(async move {
            for msg in msgs {
                if let Err(end) = call.conn.send(call.port, msg).await {
                    return Done::Sent(Err(end));
                }
            }
            Done::Sent(Ok(()))
        });
        Ok(())
    }

    /// The home's entry that the action puts here, if it is still the one of the plan.
    /// An action that brings nothing has none to miss.
    fn entry_for(&self, action: &Action) -> Option<Option<Entry>> {
        match action {
            Action::Fetch { path, kind, .. } => {
                let entry = self.home.get(path).filter(|e| e.kind == *kind)?;
                Some(Some(entry.clone()))
            }
            Action::ConflictCopy { from, .. } => Some(Some(self.home.get(from)?.clone())),
            _ => Some(None),
        }
    }

    fn size_of(&self, action: &Action, own: &View) -> u64 {
        match action {
            Action::Offer {
                path,
                new: Some(Kind::File { .. }),
                ..
            } => own.rows.get(path).map_or(0, |row| row.size),
            _ => self
                .home_file(action)
                .and_then(|(path, _)| self.home.get(path))
                .map_or(0, |entry| entry.size),
        }
    }

    /// Shows what is left, to the home and to whoever asks here.
    fn tell(&self) {
        let waiting: usize = self.waiting.values().map(Vec::len).sum();
        let left = waiting + self.put_off + self.blocked + self.under_way.len();
        let done = match &self.compared {
            Some((own, at)) if left == 0 && !self.is_stale => Some((*at, own.meta.counter)),
            _ => None,
        };
        let mut failed =
            (self.failed.iter()).filter_map(|(path, failed)| Some((path, failed.what.as_ref()?)));
        let problems = (failed.by_ref().take(MAX_PROBLEMS))
            .map(|(path, what)| problem(Some(path.clone()), what))
            .collect();
        let doing = Doing {
            done,
            has: self.agreed_at,
            left: left as u64,
            problems,
            more_problems: failed.count() as u64,
            name_errors: self.name_errors.clone(),
        };
        self.doing.send_if_modified(|before| {
            let differs = *before != doing;
            *before = doing;
            differs
        });
    }

    /// Tells the home whether this side has what the home has, once nothing is left to do
    /// for the state that it asked about.
    fn answer_audit(&mut self) {
        let Some(Audit {
            counter,
            digest: at_home,
        }) = self.audit
        else {
            return;
        };
        let call = self.call;
        let same = if self.at.is_some_and(|at| at > counter) {
            None
        } else {
            let status = self
                .doing
                .borrow()
                .status(&call.open.folder.status().borrow());
            let (Status::Idle { .. }, Some((own, _))) = (status, &self.compared) else {
                return;
            };
            let rows = own.rows.iter().filter(|(path, _)| self.both_sync(path));
            Some(digest(rows.map(|(path, row)| (path, &row.kind))) == at_home)
        };
        self.audit = None;
        if let Some(same) = same {
            call.folder.audited(&call.conn.peer, same);
        }
        let msg = Msg::AuditResult { counter, same };
        self.go(async move { Done::Sent(call.conn.send(call.port, msg).await) });
    }
}

impl News {
    fn take(heap: &mut Heap) -> Option<News> {
        let news = &mut heap.news;
        let is_new = news.at.is_some() || !news.answers.is_empty() || news.audit.is_some();
        is_new.then(|| std::mem::take(news))
    }
}

async fn sleep_until<C: Clock>(clock: &C, at: Option<Instant>) {
    match at {
        Some(at) => clock.sleep_until(at).await,
        None => std::future::pending().await,
    }
}

/// Does an action that is no offer.
async fn carry_out<D: Disk, C: Clock>(
    call: &Call<'_, D, C>,
    action: Action,
    entry: Option<Entry>,
    stamp: AgreedStamp,
) -> Result<Applied, Failure> {
    let folder = &call.open.folder;
    let nfc = |path: &RelPath| nfc_path(path).map_err(|e| Failure::End(End::Broken(e)));
    let meta = || ApplyMeta {
        agreed: Some(stamp.clone()),
        bump_counter: true,
        ..ApplyMeta::default()
    };
    let content = match &entry {
        Some(entry) => {
            let content = content_of(call.conn, call.port, call.open, entry).await;
            Some(content.map_err(not_fetched)?)
        }
        None => None,
    };
    let create = async |path: &RelPath, content: Option<StagedContent>| {
        let (path, content) = (nfc(path)?, content.expect("what the home has"));
        Ok::<_, Failure>(match content {
            StagedContent::Folder => folder.apply_create_dir(path, meta()).await?,
            content => folder.apply_create(path, content, meta()).await?,
        })
    };
    let outcome = match &action {
        Action::Fetch {
            path,
            expected: None,
            ..
        } => create(path, content).await?,
        Action::Fetch {
            path,
            expected: Some(old),
            ..
        } => {
            let content = content.expect("what the home has");
            folder
                .apply_replace(nfc(path)?, entry_kind(old), content, meta())
                .await?
        }
        Action::ConflictCopy { from, to, expected } => {
            // The home's version is here already, so the name is free only for a moment.
            folder
                .apply_conflict_copy(nfc(from)?, nfc(to)?, entry_kind(expected), content, meta())
                .await?
        }
        Action::RemoveLocal { path, expected } => {
            let path = nfc(path)?;
            match expected {
                Kind::Folder => folder.apply_delete_dir(path, meta()).await?,
                leaf => folder.apply_delete(path, entry_kind(leaf), meta()).await?,
            }
        }
        Action::RenameCase {
            from,
            to,
            agreed_from,
            ..
        } => {
            let agreed_from = agreed_from.as_ref().map(nfc).transpose()?;
            folder
                .apply_rename_case(nfc(from)?, nfc(to)?, agreed_from, meta())
                .await?
        }
        Action::Offer { .. } | Action::OfferRenameCase { .. } | Action::RecordAgreed { .. } => {
            unreachable!("done elsewhere")
        }
    };
    is_done(outcome)
}

fn is_done(outcome: SwapOutcome) -> Result<Applied, Failure> {
    match outcome {
        SwapOutcome::Applied { .. } => Ok(Applied::AsPlanned),
        SwapOutcome::ReplacedWithConflict { .. } => Ok(Applied::WithConflictCopy),
        SwapOutcome::DirNotEmpty => Err(Failure::Problem(
            "the home deleted this folder, and files here that do not sync are in it".into(),
        )),
        SwapOutcome::CaseConflict { existing } => Err(Failure::Problem(format!(
            "{existing} is here already, and the two names differ by case only"
        ))),
        _ => Err(Failure::Moved),
    }
}

fn not_fetched(e: NotFetched) -> Failure {
    match e {
        NotFetched::NotThere => Failure::Moved,
        NotFetched::Wrong(what) => Failure::Problem(what),
        NotFetched::Folder(e) => e.into(),
        NotFetched::Gone => Failure::End(End::Gone),
    }
}

/// None if the next comparison knows better anyway.
fn why_refused(refusal: Refusal) -> Option<String> {
    match refusal {
        Refusal::Changed | Refusal::SourceGone => None,
        Refusal::NameTaken { existing } => Some(format!(
            "the home has {}, and the two names differ by case only",
            existing.as_str()
        )),
        Refusal::NoSpace => Some("the home's disk is full".into()),
        Refusal::Failed(what) => Some(format!("the home could not do it: {what}")),
    }
}

fn name_problem(error: &attnsync_kernel::NameError) -> Problem {
    let names: Vec<&str> = error.paths.iter().map(RelPath::as_str).collect();
    let what = match names.as_slice() {
        [_] => "its name is not in the usual Unicode form (NFC)".to_owned(),
        names => format!("names that differ by case only: {}", names.join(", ")),
    };
    problem(error.paths.first().cloned(), &what)
}

/// The path that names the action.
fn path_of(action: &Action) -> &RelPath {
    match action {
        Action::Fetch { path, .. }
        | Action::RemoveLocal { path, .. }
        | Action::Offer { path, .. }
        | Action::RecordAgreed { path, .. } => path,
        Action::ConflictCopy { from, .. }
        | Action::RenameCase { from, .. }
        | Action::OfferRenameCase { from, .. } => from,
    }
}

/// Every path that the action is about.
fn paths_of(action: &Action) -> Vec<&RelPath> {
    let mut paths = vec![path_of(action)];
    match action {
        Action::ConflictCopy { to, .. } | Action::OfferRenameCase { to, .. } => paths.push(to),
        Action::RenameCase {
            to, agreed_from, ..
        } => {
            paths.push(to);
            paths.extend(agreed_from);
        }
        _ => {}
    }
    paths
}

fn content(kind: &Kind) -> Option<Hash> {
    match kind {
        Kind::File { hash, .. } => Some(*hash),
        _ => None,
    }
}

/// The content of the file that the action deletes, and where.
fn deleted(action: &Action) -> Option<(Side, Hash)> {
    match action {
        Action::RemoveLocal { expected, .. } => Some((Side::Here, content(expected)?)),
        Action::Offer {
            new: None,
            base: Some(old),
            ..
        } => Some((Side::Home, content(old)?)),
        _ => None,
    }
}

fn at_or_below<'b, T>(
    all: &'b BTreeMap<RelPath, T>,
    path: &'b RelPath,
) -> impl Iterator<Item = (&'b RelPath, &'b T)> {
    let same_start = all
        .range(path..)
        .take_while(|(p, _)| p.as_str().starts_with(path.as_str()));
    // `a-b` stands between `a` and `a/b`.
    same_start.filter(|(p, _)| {
        let rest = &p.as_str()[path.as_str().len()..];
        rest.is_empty() || rest.starts_with('/')
    })
}

/// Whether what the action fetches is here already: it ended while the table was read. The plan
/// needs no other comparison for it.
fn has_come(action: &Action, own: &View) -> bool {
    let Action::Fetch { path, kind, .. } = action else {
        return false;
    };
    own.rows.get(path).is_some_and(|row| row.kind == *kind)
}

/// Whole seconds since the Unix epoch (floor toward negative infinity).
fn whole_second(t: SystemTime) -> i64 {
    match t.duration_since(SystemTime::UNIX_EPOCH) {
        Ok(d) => i64::try_from(d.as_secs()).unwrap_or(i64::MAX),
        Err(e) => {
            let d = e.duration();
            let secs = i64::try_from(d.as_secs()).unwrap_or(i64::MAX);
            if d.subsec_nanos() == 0 {
                -secs
            } else {
                -secs - 1
            }
        }
    }
}

/// When the file that the action moves was last written.
fn file_time(action: &Action, own: &View, home: &BTreeMap<RelPath, Entry>) -> Option<SystemTime> {
    match action {
        Action::Offer {
            path,
            new: Some(Kind::File { .. }),
            ..
        } => Some(own.rows.get(path)?.mtime),
        Action::Fetch {
            path,
            kind: Kind::File { .. },
            ..
        } => Some(home.get(path)?.mtime),
        _ => None,
    }
}

/// The offer as the home hears it. None if the own table no longer has the entry.
fn offered(action: &Action, own: &View) -> Option<Change> {
    Some(match action {
        Action::Offer {
            path,
            new: Some(kind),
            base,
        } => {
            let row = own.rows.get(path)?;
            Change::Put {
                new: Entry {
                    path: path.clone(),
                    kind: kind.clone(),
                    size: row.size,
                    mtime: row.mtime,
                },
                base: base.clone(),
                original: row.original.clone(),
            }
        }
        Action::Offer {
            path,
            new: None,
            base,
        } => Change::Delete {
            path: path.clone(),
            base: base.clone()?,
        },
        Action::OfferRenameCase { from, to, base } => Change::RenameCase {
            from: from.clone(),
            to: to.clone(),
            base: base.clone(),
        },
        _ => return None,
    })
}

/// What the two agree on if the home takes it.
fn noted_as(change: &Change) -> Result<OfferedChange, String> {
    Ok(match change {
        Change::Put { new, .. } => OfferedChange::Put(AgreedRow {
            path: nfc_path(&new.path)?,
            kind: entry_kind(&new.kind),
        }),
        Change::Delete { path, .. } => OfferedChange::Delete(nfc_path(path)?),
        Change::RenameCase { from, to, .. } => OfferedChange::RenameCase {
            from: nfc_path(from)?,
            to: nfc_path(to)?,
        },
    })
}
