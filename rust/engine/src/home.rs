//! The home's side of a folder: it says what it has, and takes what an outpost offers if
//! its own disk still holds what the outpost started from.

use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;

use attnsync_clock::Clock;
use attnsync_disk::{
    ApplyMeta, Disk, FolderError, IgnoreList, StagedContent, SwapError, SwapOutcome,
};
use attnsync_kernel::{Kind, RelPath, Segment};
use attnsync_link::{
    Change, Entry, Frame, Heard, Hello, Msg, OpId, Port, Refusal, Status, Welcome, changes,
};
use futures_util::FutureExt;
use futures_util::StreamExt;
use futures_util::future::BoxFuture;
use futures_util::stream::FuturesUnordered;
use tokio::sync::watch;

use crate::GoEra;
use crate::audit::{AUDIT_EVERY, digest};
use crate::conn::{Conn, End, Mailbox, Said};
use crate::convert::{entry_kind, nfc_path};
use crate::folder::{Folder, has_every_row};
use crate::ignores::PeerIgnores;
use crate::open::{Open, View};
use crate::transfer::{Gets, NotFetched, fetch};

/// Offers that an outpost may have here without an answer. The home remembers this many
/// that it accepted, so it never forgets one that the outpost still asks about.
pub const OFFERS: usize = attnsync_disk::ACCEPTED_KEEP_LAST;

/// What an outpost has said and nobody has looked at yet.
#[derive(Default)]
pub struct Inbox {
    asks: Mailbox<Asks>,
    status: watch::Sender<Option<Status>>,
    audit: Mailbox<Audit>,
}

#[derive(Default)]
struct Audit {
    /// The state that the outpost was asked about.
    asked: Option<u64>,
    result: Option<Option<bool>>,
}

#[derive(Default)]
struct Asks {
    list: VecDeque<Ask>,
    /// Asked and not answered.
    open: usize,
    asked_recent: bool,
    closed: Option<String>,
}

enum Ask {
    Recent(Vec<OpId>),
    Offer(OpId, Change),
}

impl Inbox {
    pub fn hear(&self, said: Said) -> Result<(), String> {
        match said {
            Said::Msg(Msg::Status(status)) => {
                self.status.send_replace(Some(status));
                Ok(())
            }
            Said::Msg(Msg::Recent { ops }) => self.asks.put(|asks| {
                if std::mem::replace(&mut asks.asked_recent, true) || ops.len() > OFFERS {
                    return Err("asks too much about earlier offers".into());
                }
                asks.list.push_back(Ask::Recent(ops));
                Ok(())
            }),
            Said::Msg(Msg::Offer { op, change }) => self.asks.put(|asks| {
                if asks.open == OFFERS {
                    return Err("has too many offers without an answer".into());
                }
                asks.open += 1;
                asks.list.push_back(Ask::Offer(op, change));
                Ok(())
            }),
            Said::Msg(Msg::AuditResult { counter, same }) => self.audit.put(|audit| {
                if audit.asked.take() != Some(counter) {
                    return Err("answers an audit that nobody asked for".into());
                }
                audit.result = Some(same);
                Ok(())
            }),
            Said::Closed(why) => {
                self.asks.put(|asks| asks.closed = Some(why));
                Ok(())
            }
            Said::Welcome(_) | Said::Msg(_) => Err("says what only a home says".into()),
        }
    }

    async fn next(&self) -> Result<Ask, End> {
        self.asks
            .take(|asks| match asks.closed.take() {
                Some(why) => Some(Err(End::Closed(why))),
                None => asks.list.pop_front().map(Ok),
            })
            .await
    }
}

/// One outpost's session with an open folder.
struct Session<'a, D: Disk, C: Clock> {
    folder: &'a Folder<D, C>,
    ignores: &'a IgnoreList,
    /// What the outpost leaves out.
    hidden: Arc<PeerIgnores>,
    open: &'a Open<D, C>,
    conn: &'a Conn,
    port: Port,
    inbox: &'a Inbox,
    /// The counter of the last `At`.
    sent: watch::Sender<Option<u64>>,
}

/// Serves the folder to the outpost that said `hello`, until one of them ends it.
pub async fn serve<D: Disk, C: Clock>(
    folder: &Folder<D, C>,
    conn: &Conn,
    heard: Heard,
    port: Port,
    inbox: &Inbox,
    gets: &Gets,
    hello: Hello,
) -> End {
    let open = match folder.opened() {
        Ok(open) => open,
        Err(why) => return End::Folder(why),
    };
    let hidden = Arc::new(PeerIgnores::new(&hello.ignores));
    let status = inbox.status.subscribe();
    let _shown = folder.show_peer(&conn.peer, heard, status, Some(hidden.clone()));
    let session = Session {
        folder,
        ignores: folder.ignores(),
        hidden,
        open: &open,
        conn,
        port,
        inbox,
        sent: watch::Sender::new(None),
    };
    // A table that began after the Go era never had a row for what it could not read, and the
    // outpost would take that for deleted. With any other term, a file that cannot be read
    // keeps the row that it had.
    let misses_some = !has_every_row(&open.folder.status().borrow());
    let trusted = match hello.agreed {
        Some((term, _)) if GoEra::is_term(&term.0) && misses_some => false,
        Some((term, at)) => match open.folder.trusts(term.0, at).await {
            Ok(trusted) => trusted,
            Err(why) => return End::Folder(why.to_string()),
        },
        None => false,
    };
    let welcome = Welcome {
        term: attnsync_link::TermId(open.view().meta.term.clone()),
        trusted,
        ignores: folder.ignores_for_peer(&open),
    };
    if conn.out.send(Frame::Welcome(port, welcome)).await.is_err() {
        return End::Gone;
    }
    let status = async {
        let mut said = inbox.status.subscribe();
        while said.changed().await.is_ok() {
            if let Some(Status::Idle { .. }) = *said.borrow_and_update() {
                // It has nothing left to offer.
                open.retain_partials(|(peer, ..)| *peer != conn.peer);
            }
            folder.changed();
        }
        End::Gone
    };
    tokio::select! {
        why = open.stopped() => End::Folder(why),
        end = session.say_what_is_there() => end,
        end = session.answer() => end,
        end = session.audit(folder) => end,
        end = gets.serve(conn, port, &open) => end,
        end = status => end,
    }
}

/// What the folder holds here, without what this side or the peer leaves out.
pub fn both_sync<'a, D: Disk, C: Clock>(
    view: &'a View,
    open: &Open<D, C>,
    ignores: &IgnoreList,
    hidden: &PeerIgnores,
) -> impl Iterator<Item = (&'a RelPath, &'a Kind)> {
    let names = open.folder.fs_behavior();
    let rows = view.rows.iter().filter(move |(path, _)| {
        !ignores.is_ignored_path(path.as_str(), names) && !hidden.hides(path)
    });
    rows.map(|(path, row)| (path, &row.kind))
}

impl<'a, D: Disk, C: Clock> Session<'a, D, C> {
    /// Sends what each new view changes. A slow outpost gets fewer and larger steps.
    async fn say_what_is_there(&self) -> End {
        let mut views = self.open.views();
        let mut last: Option<Arc<View>> = None;
        loop {
            let view = views.borrow_and_update().clone();
            if last.as_ref().map(|v| v.meta.counter) != Some(view.meta.counter) {
                let none = BTreeMap::new();
                let before = last.as_ref().map_or(&none, |v| &v.rows);
                let shown = |path: &RelPath| !self.hidden.hides(path);
                let put = view
                    .rows
                    .iter()
                    .filter(|(path, row)| before.get(*path).is_none_or(|b| b.kind != row.kind))
                    .filter(|(path, _)| shown(path))
                    .map(|(path, row)| Entry {
                        path: path.clone(),
                        kind: row.kind.clone(),
                        size: row.size,
                        mtime: row.mtime,
                    })
                    .collect();
                let gone = before
                    .keys()
                    .filter(|path| !view.rows.contains_key(*path) && shown(path))
                    .cloned()
                    .collect();
                let counter = view.meta.counter;
                for msg in changes(put, gone).chain([Msg::At { counter }]) {
                    if let Err(end) = self.conn.send(self.port, msg).await {
                        return end;
                    }
                }
                last = Some(view);
                self.sent.send_replace(Some(counter));
            }
            if views.changed().await.is_err() {
                return End::Gone;
            }
        }
    }

    /// Asks the outpost whether it has the same: when it first has nothing left to do, and
    /// then every hour.
    async fn audit(&self, folder: &Folder<D, C>) -> End {
        let clock = &self.open.clock;
        let mut status = self.inbox.status.subscribe();
        loop {
            // The newest state that the outpost can be done with.
            let view = self.open.view();
            let counter = view.meta.counter;
            if *status.borrow_and_update() != Some(Status::Idle { at: counter }) {
                if status.changed().await.is_err() {
                    return End::Gone;
                }
                continue;
            }
            let digest = digest(both_sync(&view, self.open, self.ignores, &self.hidden));
            self.inbox.audit.put(|audit| audit.asked = Some(counter));
            let ask = Msg::Audit { counter, digest };
            if let Err(end) = self.conn.send(self.port, ask).await {
                return end;
            }
            let same = self.inbox.audit.take(|audit| audit.result.take()).await;
            if let Some(same) = same {
                folder.audited(&self.conn.peer, same);
                clock.sleep_until(clock.instant() + AUDIT_EVERY).await;
            }
        }
    }

    async fn answer(&self) -> End {
        let mut work: FuturesUnordered<BoxFuture<'_, Result<(), End>>> = FuturesUnordered::new();
        loop {
            tokio::select! {
                ask = self.inbox.next() => match ask {
                    Ok(Ask::Recent(ops)) => work.push(self.recent(ops).boxed()),
                    Ok(Ask::Offer(op, change)) => work.push(self.offer(op, change).boxed()),
                    Err(end) => return end,
                },
                Some(done) = work.next() => if let Err(end) = done {
                    return end;
                },
            }
        }
    }

    /// Waits until the outpost has been sent the state `counter`. An answer that
    /// overtook it would stand beside a list that still shows the old file, and the
    /// outpost would fetch that one back.
    async fn send_after(&self, counter: u64, msg: Msg) -> Result<(), End> {
        self.open.reach(counter).await?;
        let mut sent = self.sent.subscribe();
        if sent
            .wait_for(|sent| sent.is_some_and(|s| s >= counter))
            .await
            .is_err()
        {
            return Err(End::Gone);
        }
        self.conn.send(self.port, msg).await
    }

    async fn recent(&self, ops: Vec<OpId>) -> Result<(), End> {
        let accepted = self.accepted(ops).await?;
        // The table was asked first. So this counter includes what it says, also from
        // an apply that an earlier connection began.
        let counter = self.open.look_again().await?.meta.counter;
        self.send_after(counter, Msg::RecentAnswer { counter, accepted })
            .await
    }

    async fn accepted(&self, ops: Vec<OpId>) -> Result<Vec<OpId>, FolderError> {
        let ids = ops.iter().map(|op| op.0).collect();
        let known = self
            .open
            .folder
            .list_accepted(self.conn.peer.clone(), ids)
            .await?;
        Ok(known.iter().map(|op| OpId(op.op_id)).collect())
    }

    async fn offer(&self, op: OpId, change: Change) -> Result<(), End> {
        let (counter, result) = self.decide(op, change).await?;
        let answer = Msg::Answer {
            op,
            counter,
            result,
        };
        // Before it goes: the next offer can be here before this task goes on.
        self.inbox.asks.put(|asks| asks.open -= 1);
        self.send_after(counter, answer).await
    }

    /// Takes the change or refuses it, and says from which state on the outpost can see
    /// why.
    async fn decide(&self, op: OpId, change: Change) -> Result<(u64, Result<(), Refusal>), End> {
        let view = self.open.view();
        let (path, base) = match &change {
            Change::Put { new, base, .. } => (&new.path, base.as_ref()),
            Change::Delete { path, base } => (path, Some(base)),
            Change::RenameCase { from, base, .. } => (from, Some(base)),
        };
        if self.folder.is_freezing() || view.rows.get(path).map(|row| &row.kind) != base {
            // Before anything is sent for it. The outpost offers it again by itself, to
            // whoever is the home then.
            return Ok((view.meta.counter, Err(Refusal::Changed)));
        }
        let path = path.clone();
        let refused = match self.apply(op, change).await? {
            Ok(
                SwapOutcome::Applied { counter, .. }
                | SwapOutcome::ReplacedWithConflict { counter, .. },
            ) => return Ok((counter, Ok(()))),
            Ok(SwapOutcome::CaseConflict { existing }) => Refusal::NameTaken {
                existing: beside(&path, &existing),
            },
            Ok(SwapOutcome::DirNotEmpty) => self.why_not_empty(&path).await?,
            Ok(_) => Refusal::Changed,
            Err(refusal) => refusal,
        };
        if let Refusal::Failed(_) = refused
            && !self.accepted(vec![op]).await?.is_empty()
        {
            // The disk failed after the change was made.
            let counter = self.open.look_again().await?.meta.counter;
            return Ok((counter, Ok(())));
        }
        let counter = match refused {
            Refusal::Changed if self.folder.is_freezing() => view.meta.counter,
            Refusal::Changed | Refusal::NameTaken { .. } => {
                let path = nfc_path(&path).map_err(End::Broken)?;
                self.open.folder.wait_scan_of(path).await?.counter
            }
            _ => view.meta.counter,
        };
        Ok((counter, Err(refused)))
    }

    /// A folder that cannot be deleted has something new in it, or only what one of the
    /// two leaves out. The outpost never hears of the second, so it has to be told.
    async fn why_not_empty(&self, folder: &RelPath) -> Result<Refusal, End> {
        let path = nfc_path(folder).map_err(End::Broken)?;
        self.open.folder.wait_scan_of(path).await?;
        let view = self.open.look_again().await?;
        // The table keeps what was there before the name was left out.
        let names = self.open.folder.fs_behavior();
        let syncs = |path: &RelPath| {
            !self.ignores.is_ignored_path(path.as_str(), names) && !self.hidden.hides(path)
        };
        let is_in = |path: &RelPath| {
            let below = path.as_str().strip_prefix(folder.as_str());
            below.is_some_and(|rest| rest.starts_with('/')) && syncs(path)
        };
        Ok(if view.rows.keys().any(is_in) {
            Refusal::Changed
        } else {
            Refusal::Failed("files that do not sync are in this folder".into())
        })
    }

    async fn apply(&self, op: OpId, change: Change) -> Result<Result<SwapOutcome, Refusal>, End> {
        let folder = &self.open.folder;
        let nfc = |path: &RelPath| nfc_path(path).map_err(End::Broken);
        let mut meta = ApplyMeta {
            accepted: Some((self.conn.peer.clone(), op.0)),
            bump_counter: true,
            ..ApplyMeta::default()
        };
        let done = match change {
            Change::Put {
                new,
                base,
                original,
            } => {
                let path = nfc(&new.path)?;
                self.open.retain_partials(|(peer, path, hash)| {
                    let is_same = matches!(new.kind, Kind::File { hash: h, .. } if h == *hash);
                    *peer != self.conn.peer || *path != new.path || is_same
                });
                meta.original = original.as_ref().map(nfc).transpose()?;
                let content = tokio::select! {
                    biased;
                    () = self.folder.wait_freezing() => return Ok(Err(Refusal::Changed)),
                    fetched = content_of(self.conn, self.port, self.open, &new) => match fetched {
                        Ok(content) => content,
                        Err(NotFetched::Gone) => return Err(End::Gone),
                        Err(NotFetched::NotThere | NotFetched::Wrong(_)) => {
                            return Ok(Err(Refusal::SourceGone));
                        }
                        Err(NotFetched::Folder(e)) => return Ok(Err(refusal(e)?)),
                    },
                };
                if self.folder.is_freezing() {
                    return Ok(Err(Refusal::Changed));
                }
                match base {
                    Some(base) => {
                        folder
                            .apply_replace(path, entry_kind(&base), content, meta)
                            .await
                    }
                    None if new.kind == Kind::Folder => folder.apply_create_dir(path, meta).await,
                    None => folder.apply_create(path, content, meta).await,
                }
            }
            Change::Delete { path, base } => {
                let path = nfc(&path)?;
                if base == Kind::Folder {
                    folder.apply_delete_dir(path, meta).await
                } else {
                    folder.apply_delete(path, entry_kind(&base), meta).await
                }
            }
            Change::RenameCase { from, to, .. } => {
                let (from, to) = (nfc(&from)?, nfc(&to)?);
                folder.apply_rename_case(from, to, None, meta).await
            }
        };
        match done {
            Ok(outcome) => Ok(Ok(outcome)),
            Err(e) => Ok(Err(refusal(e)?)),
        }
    }
}

/// What to put at the entry's path. A file comes from the peer.
pub async fn content_of<D: Disk, C: Clock>(
    conn: &Conn,
    port: Port,
    open: &Open<D, C>,
    entry: &Entry,
) -> Result<StagedContent, NotFetched> {
    Ok(match &entry.kind {
        Kind::File { .. } => StagedContent::StagedFile(fetch(conn, port, open, entry).await?),
        Kind::Folder => StagedContent::Folder,
        Kind::Symlink { target } => StagedContent::Symlink {
            target: target.clone(),
        },
    })
}

fn refusal(e: FolderError) -> Result<Refusal, End> {
    match e {
        FolderError::Swap(SwapError::LowDiskSpace { .. }) => Ok(Refusal::NoSpace),
        FolderError::Swap(e) => Ok(Refusal::Failed(e.to_string())),
        e => Err(e.into()),
    }
}

/// The path of `name` in the folder that holds `path`.
fn beside(path: &RelPath, name: &str) -> RelPath {
    let Ok(name) = Segment::parse(name) else {
        return path.clone();
    };
    match path.parent() {
        Some(parent) => parent.join_segment(&name),
        None => RelPath::from_segment(&name),
    }
}
