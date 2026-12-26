//! Home moves: how the driver plays attn's part in them.
//!
//! The old home freezes once the target is in sync. Its folder stays closed until nobody
//! will roll the move back any more, and people go on editing there. The target takes over
//! and serves. Then the move is done, or it is rolled back: first the target gives the home
//! back, and then the old one resumes. A person can also resume the old home alone. Then
//! the target still runs as a home, without a connection, until it gives the home back.

use std::collections::BTreeSet;
use std::io;
use std::ops::Range;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use attnsync_clock::Instant;
use tokio_util::sync::CancellationToken;

use super::{CONVERGE_POLL, Kind, MachineId, Sim, System, put_back};
use crate::claims::INSTANT;
use crate::clock::now;
use crate::ledger::{Value, values};
use crate::memdisk::Tree;

/// How often a call on a closed folder is made again when the disk failed. One fault is
/// armed at a time, so the second or third try goes through.
const TRIES: usize = 10;

/// A new role for a machine whose folder is closed.
#[derive(Clone, Debug)]
pub enum NewRole<F> {
    /// The target of a move becomes the home. Refused unless it holds what the old home
    /// had when it froze.
    TakeOver(F),
    /// The old home is the home again. Refused once it has met another one.
    ResumeHome,
    /// The target is an outpost again, with the agreed list that it had.
    GiveBack,
}

/// What attn does next about a home move. One that does not fit does nothing.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Turn {
    /// The home is to move to this machine. It freezes as soon as that is in sync.
    Begin(MachineId),
    /// If the home has not frozen yet, it does not.
    GiveUp,
    /// Waits for the freeze first.
    TakeOver,
    /// Nobody will roll it back any more.
    Done,
    RollBack,
    /// The first half of it: the target gives the home back, and the old home waits.
    BeginRollBack,
    /// The old home resumes, and the target does not know it.
    ResumeAlone,
    /// The target knows it now.
    GiveBack,
}

pub(super) struct Move<F> {
    from: MachineId,
    to: MachineId,
    at: At<F>,
}

/// What a target can have sent as the home before a rollback.
pub(super) struct Sent {
    pub what: BTreeSet<Value>,
    /// In which a person can have replaced it and the outposts do not know.
    pub steps: Range<usize>,
    /// The home again.
    pub old_home: MachineId,
}

/// How long a home can take to freeze once it has looked for what people did.
/// Receipt: 14 ms at most in 3,812 freezes (2026-12-26).
const FREEZING: Duration = Duration::from_millis(50);

type Answer<F> = Arc<Mutex<Option<(Instant, io::Result<Option<F>>)>>>;

enum At<F> {
    Freezing {
        ctx: CancellationToken,
        /// What the engine answered, and when. None while it has not, or nobody has asked it.
        answer: Answer<F>,
        asked: Option<Instant>,
    },
    Frozen(F),
    /// Also who has met the target as the home.
    TakenOver(BTreeSet<MachineId>),
    /// Nobody is the home. Also who had met the target.
    GivenBack(BTreeSet<MachineId>),
    Alone,
}

impl<S: System> Sim<'_, S> {
    /// Whether attn keeps the folder of machine `m` closed.
    pub(super) fn stays_closed(&self, m: MachineId) -> bool {
        self.moving.as_ref().is_some_and(|mv| {
            let has_no_home = matches!(mv.at, At::Frozen(_) | At::GivenBack(_));
            m == mv.from && (has_no_home || matches!(mv.at, At::TakenOver(_)))
                || m == mv.to && has_no_home
        })
    }

    /// Whether machine `m` still runs as a home that is none any more.
    pub(super) fn is_cut_off(&self, m: MachineId) -> bool {
        let moving = self.moving.as_ref();
        moving.is_some_and(|mv| m == mv.to && matches!(mv.at, At::Alone))
    }

    /// Where the home is about to move to, if it has not yet.
    pub(super) fn moving_to(&self) -> Option<MachineId> {
        let mv = self.moving.as_ref()?;
        matches!(mv.at, At::Freezing { .. } | At::Frozen(_)).then_some(mv.to)
    }

    /// The home serves outpost `o` from now on.
    pub(super) fn meets(&mut self, o: MachineId) {
        if let Some(Move {
            at: At::TakenOver(met),
            ..
        }) = &mut self.moving
        {
            met.insert(o);
        }
        if self.not_met.remove(&o)
            && let Some(tables) = self.read_tables(o)
        {
            let (term, counter) = tables.agreed_at;
            let is_past = self.follows.get(&term).is_some_and(|end| counter > *end);
            self.stats.past_the_end += u64::from(is_past);
        }
    }

    pub(super) fn ask_to_freeze(&mut self) {
        let Some(Move {
            from,
            to,
            at: At::Freezing { ctx, answer, asked },
        }) = &mut self.moving
        else {
            return;
        };
        let Some(home) = self.slots[*from].running.as_ref() else {
            return;
        };
        if asked.is_some() || ctx.is_cancelled() {
            return;
        }
        *asked = Some(now());
        // An engine that has stopped since answers into the old one.
        *answer = Arc::default();
        let (freeze, answer) = (S::freeze(&home.node, *to, ctx.clone()), answer.clone());
        home.tracker.spawn(async move {
            let frozen = freeze.await;
            *answer.lock().expect("an answer") = Some((now(), frozen));
        });
    }

    pub(super) async fn hear_of_freeze(&mut self) {
        let Some(Move {
            from,
            at: At::Freezing { answer, asked, .. },
            ..
        }) = &mut self.moving
        else {
            return;
        };
        let (from, heard) = (*from, answer.lock().expect("an answer").take());
        match heard {
            None => {}
            Some((_, Ok(None))) => *asked = None,
            // Before it starts again, its table is asked.
            Some((at, Err(_))) => {
                *asked = Some(at);
                self.stop_machine(from).await;
            }
            Some((at, Ok(Some(frozen)))) => {
                self.stop_machine(from).await;
                self.freezes(frozen, at);
            }
        }
    }

    /// The home had frozen by `at`. What people had just done there, it did not see.
    fn freezes(&mut self, frozen: S::Frozen, at: Instant) {
        if let Some(mv) = &mut self.moving {
            mv.at = At::Frozen(frozen);
            self.had_before_move = values(self.changes.tree(mv.from));
            let unseen = at - FREEZING - self.rule().watch_lag - INSTANT;
            let first = self.acts.iter().find(|(when, _)| *when >= unseen);
            self.froze_at = first.map_or(self.step, |(_, step)| *step);
        }
        self.note("frozen".into());
    }

    /// Whether machine `m`, which is about to start, went down after it froze and before
    /// anybody heard the answer.
    pub(super) async fn has_frozen(&mut self, m: MachineId) -> bool {
        let asked = match &mut self.moving {
            Some(Move {
                from,
                at: At::Freezing { asked, .. },
                ..
            }) if *from == m => asked.take().unwrap_or_else(now),
            _ => return false,
        };
        let at = self.died[m].unwrap_or(asked);
        for _ in 0..TRIES {
            let machine = self.machine(m);
            let (tracker, ctx) = (machine.tracker.clone(), machine.ctx.clone());
            let frozen = self.look_until(S::frozen(machine)).await;
            let died = self.slots[m].storage.death().is_some();
            self.stop(m, tracker, ctx, "it was asked whether it froze")
                .await;
            match frozen {
                Ok(Some(frozen)) if !died => {
                    self.freezes(frozen, at);
                    return true;
                }
                Ok(None) if !died => return false,
                _ => self.check_handling(m),
            }
        }
        self.gives_no_answer(m);
        false
    }

    fn gives_no_answer(&mut self, m: MachineId) {
        let detail = format!("machine {m} answered none of {TRIES} calls about its role");
        self.fail(Kind::NotConverged, detail);
    }

    /// Calls the engine until it answers. It can go down after it has done it.
    async fn change_role(&mut self, m: MachineId, to: NewRole<S::Frozen>) -> bool {
        self.check_tables(m);
        for _ in 0..TRIES {
            self.check_handling(m);
            let machine = self.machine(m);
            let (tracker, ctx) = (machine.tracker.clone(), machine.ctx.clone());
            let done = S::change_role(machine, to.clone());
            let done = self.look_until(done).await;
            let died = self.slots[m].storage.death().is_some();
            self.stop(m, tracker, ctx, "its role has changed").await;
            match done {
                Ok(done) if !died => return done,
                _ => self.note(format!("machine {m} has to be asked again")),
            }
        }
        self.gives_no_answer(m);
        false
    }

    /// An old table can say another role than the machine has now. The engine refuses it,
    /// and a person deletes it.
    pub(super) fn look_at_backup(&mut self, m: MachineId) {
        if std::mem::take(&mut self.has_backup[m]) {
            let is_home = self.read_tables(m).is_some_and(|tables| tables.is_home);
            if is_home != (m == self.home || self.is_cut_off(m)) {
                self.delete_table(m);
            }
        }
    }

    fn delete_table(&mut self, m: MachineId) {
        let Some(data) = S::DATA else { return };
        put_back(&self.slots[m].storage, data.as_ref(), &Tree::new(), &[]).expect("a table");
        self.note(format!("table of {m} deleted"));
        self.loses_its_table(m);
    }

    fn home_is(&mut self, m: MachineId) {
        self.home = m;
        self.changes.home_is(m);
        self.sent_before_loss.remove(&m);
        self.moved_at = Some(now());
        self.history.home_is(m);
        self.handling.home_is(m, self.changes.tree(m));
        self.conns[m] = None;
        self.silences[m] = None;
        self.left.retain(|l| l.peer != m);
        self.away_until[m] = 0;
        self.note(format!("the home is {m}"));
        // What its list says now must stay so.
        self.check_tables(m);
    }

    async fn resume(&mut self, from: MachineId) {
        if !self.change_role(from, NewRole::ResumeHome).await {
            self.is_from_backup(from);
        }
        self.home_is(from);
        // Its table can have gone while another was the home. Then it follows no term that
        // the outposts know, or too few.
        if self.lost_table.contains(&from) {
            self.home_forgot = true;
            self.excuse_what_is_forgotten(None);
        }
    }

    async fn give_back(&mut self, to: MachineId) {
        self.stop_machine(to).await;
        if !self.change_role(to, NewRole::GiveBack).await {
            self.is_from_backup(to);
        }
    }

    /// Only a table that is new or from a backup can be one that refuses to go back.
    fn is_from_backup(&mut self, m: MachineId) {
        if !self.lost_table.contains(&m) {
            self.fail(
                Kind::FalseTable,
                format!("machine {m} refuses the role that it had before the move"),
            );
        }
        self.delete_table(m);
    }

    /// Who met the target holds a list that the old home does not know.
    fn forget_the_target(&mut self, from: MachineId, to: MachineId, met: BTreeSet<MachineId>) {
        let mut came = &values(self.changes.tree(to)) - &self.had_before_move;
        // Nothing reached the closed folder of the old home. What a person replaced there was
        // there before the move.
        came.retain(|v| self.ledger.replaced_by(v).is_none_or(|(_, by)| by != from));
        self.moves_in_a_row = 0;
        self.not_met.clear();
        self.stats.met_target += u64::from(!met.is_empty());
        self.gave_back.insert(to, came);
        self.forgot = Some(now());
        self.excuse_what_is_forgotten(None);
        for o in met {
            let sent = Sent {
                what: self.changes.held_as_home().clone(),
                steps: self.froze_at..self.step,
                old_home: from,
            };
            self.sent_by_target.insert(o, sent);
            self.lost_what_was_agreed(o);
        }
        self.stats.rollbacks += 1;
    }

    pub(super) async fn turn(&mut self, turn: Turn) {
        match turn {
            Turn::GiveUp => self.wait_for_freeze(true).await,
            Turn::TakeOver => self.wait_for_freeze(false).await,
            // What it does until it has stopped, it does as a home.
            Turn::GiveBack => {
                let cut_off = (0..self.slots.len()).find(|m| self.is_cut_off(*m));
                if let Some(m) = cut_off {
                    self.stop_machine(m).await;
                }
            }
            _ => {}
        }
        let Some(mv) = self.moving.take() else {
            if let Turn::Begin(to) = turn
                && to != self.home
            {
                self.moving = Some(Move {
                    from: self.home,
                    to,
                    at: At::Freezing {
                        ctx: CancellationToken::new(),
                        answer: Arc::default(),
                        asked: None,
                    },
                });
            }
            return;
        };
        let Move { from, to, at } = mv;
        self.moving = match (turn, at) {
            (Turn::GiveUp, At::Freezing { .. }) => None,
            (Turn::TakeOver, At::Frozen(frozen)) => {
                // Its folder is closed already, if it was not started again since.
                self.stop_machine(to).await;
                let follows = S::follows(&frozen);
                if self.change_role(to, NewRole::TakeOver(frozen)).await {
                    self.stats.takeovers += 1;
                    self.follows = follows;
                    self.not_met = (0..self.slots.len()).filter(|m| *m != to).collect();
                    self.moves_in_a_row += 1;
                    self.stats.chains += u64::from(self.moves_in_a_row > 1);
                    // People may have edited either folder since the freeze.
                    let has = values(self.changes.tree(to));
                    self.had_before_move.retain(|v| has.contains(v));
                    self.home_is(to);
                    let at = At::TakenOver(BTreeSet::new());
                    Some(Move { from, to, at })
                } else {
                    self.stats.refused_takeovers += 1;
                    if !self.lost_table.contains(&to) {
                        self.fail(
                            Kind::NotConverged,
                            format!("machine {to} was in sync and refuses to be the home"),
                        );
                    }
                    self.resume(from).await;
                    None
                }
            }
            (Turn::RollBack, At::Frozen(_)) => {
                self.resume(from).await;
                None
            }
            (Turn::Done, At::TakenOver(_)) => None,
            (Turn::BeginRollBack, At::TakenOver(met)) => {
                self.give_back(to).await;
                let at = At::GivenBack(met);
                Some(Move { from, to, at })
            }
            // To give it back again changes nothing.
            (Turn::RollBack, At::TakenOver(met) | At::GivenBack(met)) => {
                self.give_back(to).await;
                self.forget_the_target(from, to, met);
                self.resume(from).await;
                None
            }
            (Turn::ResumeAlone, At::TakenOver(met)) => {
                for c in self.conns.iter().flatten() {
                    c.conn.cut();
                }
                self.forget_the_target(from, to, met);
                self.stats.alone += 1;
                self.resume(from).await;
                Some(Move {
                    from,
                    to,
                    at: At::Alone,
                })
            }
            (Turn::GiveBack, At::Alone) => {
                self.give_back(to).await;
                None
            }
            (_, at) => Some(Move { from, to, at }),
        };
    }

    /// Until the home has frozen, or with `give_up` has said that it did not.
    async fn wait_for_freeze(&mut self, give_up: bool) {
        let deadline = now() + self.plan.converge_within;
        loop {
            self.recover().await;
            let Some(Move {
                at: At::Freezing { ctx, asked, .. },
                ..
            }) = &self.moving
            else {
                return;
            };
            if give_up {
                ctx.cancel();
                if asked.is_none() {
                    return;
                }
            }
            if now() >= deadline {
                self.fail(Kind::NotConverged, "the home did not freeze".into());
                return;
            }
            let wait = if give_up { INSTANT } else { CONVERGE_POLL };
            self.pass(wait, wait).await;
        }
    }

    /// What still has to happen before the machines can be in sync.
    pub(super) fn last_turn(&self) -> Option<Turn> {
        Some(match self.moving.as_ref()?.at {
            At::Freezing { .. } => Turn::GiveUp,
            At::Frozen(_) => Turn::TakeOver,
            At::TakenOver(_) => Turn::Done,
            At::GivenBack(_) => Turn::RollBack,
            At::Alone => Turn::GiveBack,
        })
    }

    pub(super) async fn draw_turn(&mut self) {
        let turn = match self.moving.as_ref().map(|mv| &mv.at) {
            None => Turn::Begin(self.any_outpost()),
            Some(At::Freezing { .. }) if self.rng.chance(80) => return,
            Some(At::Freezing { .. }) => Turn::GiveUp,
            Some(At::Frozen(_)) if self.rng.chance(80) => Turn::TakeOver,
            Some(At::Frozen(_)) => Turn::RollBack,
            Some(At::TakenOver(_)) => {
                let turns = [
                    Turn::Done,
                    Turn::RollBack,
                    Turn::BeginRollBack,
                    Turn::ResumeAlone,
                ];
                turns[self.rng.index(turns.len())]
            }
            Some(At::GivenBack(_)) => Turn::RollBack,
            Some(At::Alone) => Turn::GiveBack,
        };
        self.note(format!("{turn:?}"));
        self.turn(turn).await;
        if turn == Turn::TakeOver && self.rng.chance(50) {
            // The others do not meet the target at once, or at all.
            for o in self.outposts() {
                self.away_until[o] = self.step + 1 + self.rng.index(20);
            }
        }
    }
}
