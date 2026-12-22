//! The requests handed to this committee's chairs and what became of them, and
//! those it sent to other committees.
//!
//! Folded with the writer's other views, so accepting one and removing the
//! secretary it came from are decided in one order. The indexes let a listing
//! look only at what waits and at what was settled lately.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound::{Excluded, Unbounded};

use chrono::{DateTime, Utc};

use super::chairs::ChairView;
use super::ops::chair_discussion::{copy_id, pinned_chair};
use crate::{
    Address, CommitteeId, CommitteeSeatChange, Event, EventId, Handoff, HandoffBasis, Kind,
    SenatorName, Seq, StatusPayload, StatusState, meta,
};

pub(crate) struct Held {
    pub handoff: Handoff,
    /// The senator who asked, here or on the committee it came from.
    pub from: SenatorName,
    pub chair: SenatorName,
    pub accepted: Option<(Seq, DateTime<Utc>)>,
    /// Its thread was archived, refused or taken over.
    pub closed: bool,
    /// When it first ended for good.
    ended: Option<DateTime<Utc>>,
    pub id: EventId,
    pub title: String,
}

impl Held {
    pub(crate) fn new(
        handoff: Handoff,
        from: SenatorName,
        chair: SenatorName,
        id: &EventId,
        body: &str,
    ) -> Self {
        Self {
            handoff,
            from,
            chair,
            accepted: None,
            closed: false,
            ended: None,
            id: id.clone(),
            title: crate::task::untitled(body),
        }
    }

    pub(crate) fn source(&self) -> Option<&CommitteeId> {
        self.handoff.source.as_ref().map(|s| &s.committee)
    }

    /// When it ended for good or, until then, when it was accepted.
    pub(crate) fn settled(&self) -> Option<DateTime<Utc>> {
        self.ended.or(self.accepted.map(|(_, at)| at))
    }

    /// Whether an appointment it depends on has ended. That is final.
    fn appointment_ended(&self, chair: &ChairView) -> bool {
        chair.appointment().map(|a| &a.id) != Some(&self.handoff.term)
            || self.accepted.is_none()
                && matches!(&self.handoff.basis,
                    HandoffBasis::Secretary { secretary, appointment, .. }
                        if chair.secretaries().current(secretary).map(|a| &a.id)
                            != Some(appointment))
    }
}

/// The sending side of a request to another committee's chair.
#[derive(Clone)]
pub(crate) struct Sent {
    pub root: Seq,
    pub handoff: Handoff,
    pub from: SenatorName,
    pub to: CommitteeId,
    pub chair: SenatorName,
    pub title: String,
}

#[derive(Default)]
pub(crate) struct Handoffs {
    held: BTreeMap<Seq, Held>,
    /// Neither accepted nor ended for good.
    waiting: BTreeSet<Seq>,
    /// Accepted and not ended for good.
    accepted: BTreeSet<Seq>,
    /// By [`Held::settled`].
    settled: BTreeSet<(DateTime<Utc>, Seq)>,
    /// What other committees sent, by the ID of the copy.
    copies: BTreeSet<EventId>,
    /// By the ID of the copy the other committee gets.
    sent: BTreeMap<EventId, Sent>,
    /// The committees it sent to, and the copies not known to be there. This
    /// log does not say when one arrived.
    targets: BTreeMap<CommitteeId, BTreeSet<EventId>>,
    term: Option<EventId>,
}

impl Handoffs {
    /// `chair` has seen `event` already.
    pub(crate) fn observe(&mut self, event: &Event, chair: &ChairView) {
        let new = Handoff::of(event).is_some_and(|handoff| self.add(event, handoff));
        if let Some(root) = event.thread
            && let Some(held) = self.held.get_mut(&root)
        {
            if event.kind == Kind::Status
                && let Some(under) = event.meta.get(meta::HANDOFF_ACCEPTED)
                && event.from.as_senator() == Some(&held.chair)
                && under == &serde_json::json!(held.handoff.term)
                && held.accepted.is_none()
            {
                held.accepted = Some((event.seq, event.ts));
                if self.waiting.remove(&root) {
                    self.accepted.insert(root);
                    self.settled.insert((event.ts, root));
                }
            }
            if closes(event) {
                held.closed = true;
                self.end(root, event.ts);
            }
        }
        let term = chair.appointment().map(|a| &a.id);
        let moved = self.term.as_ref() != term;
        if moved {
            self.term = term.cloned();
        }
        // Whatever may end an appointment. Nothing else needs a look at all.
        let ended: Vec<_> = if moved
            || event.meta.contains_key(meta::SECRETARY_APPOINTMENT)
            || CommitteeSeatChange::of(event).is_some()
        {
            let live = self.waiting.iter().chain(&self.accepted);
            live.copied()
                .filter(|root| self.held[root].appointment_ended(chair))
                .collect()
        } else if new && self.held[&event.seq].appointment_ended(chair) {
            vec![event.seq]
        } else {
            Vec::new()
        };
        for root in ended {
            self.end(root, event.ts);
        }
    }

    /// Whether `event` is a new request to a chair of this committee.
    fn add(&mut self, event: &Event, handoff: Handoff) -> bool {
        if let Some(to) = pinned_chair(event) {
            // The sending side of one names no recipient: nobody accepts it.
            if let (Some(committee), Some(chair), Some(from)) = (
                to.committee(),
                to.address().as_senator(),
                event.from.as_senator(),
            ) {
                let sent = Sent {
                    root: event.seq,
                    handoff,
                    from: from.clone(),
                    to: committee.clone(),
                    chair: chair.clone(),
                    title: crate::task::untitled(&event.body),
                };
                let id = copy_id(event);
                if self.sent.insert(id.clone(), sent).is_none() {
                    self.targets
                        .entry(committee.clone())
                        .or_default()
                        .insert(id);
                }
            }
            return false;
        }
        let from = event.on_behalf_of.as_ref().unwrap_or(&event.from);
        let ([Address::Senator(chair)], Some(from)) = (event.to.as_slice(), from.as_senator())
        else {
            return false;
        };
        if self.held.contains_key(&event.seq) {
            return false;
        }
        let held = Held::new(handoff, from.clone(), chair.clone(), &event.id, &event.body);
        if held.source().is_some() {
            self.copies.insert(event.id.clone());
        }
        self.held.insert(event.seq, held);
        self.waiting.insert(event.seq);
        true
    }

    /// It ended for good at `at`, unless it did earlier.
    pub(crate) fn end(&mut self, root: Seq, at: DateTime<Utc>) {
        let Some(held) = self.held.get_mut(&root) else {
            return;
        };
        if held.ended.is_some_and(|ended| ended <= at) {
            return;
        }
        if let Some(before) = held.settled() {
            self.settled.remove(&(before, root));
        }
        held.ended = Some(at);
        self.settled.insert((at, root));
        self.waiting.remove(&root);
        self.accepted.remove(&root);
    }

    pub(crate) fn get(&self, root: Seq) -> Option<&Held> {
        self.held.get(&root)
    }

    /// What waits, and what was settled after `since`.
    pub(crate) fn current(&self, since: DateTime<Utc>) -> impl Iterator<Item = (Seq, &Held)> {
        let recent = (Excluded((since, Seq(u64::MAX))), Unbounded);
        self.waiting
            .iter()
            .chain(self.settled.range(recent).map(|(_, root)| root))
            .map(|root| (*root, &self.held[root]))
    }

    /// The committees it sent requests to, each with the copies not known to
    /// have arrived.
    pub(crate) fn targets(&self) -> Vec<(CommitteeId, Vec<EventId>)> {
        let targets = self.targets.iter();
        targets
            .map(|(c, ids)| (c.clone(), ids.iter().cloned().collect()))
            .collect()
    }

    pub(crate) fn arrived(&self, id: &EventId) -> bool {
        self.copies.contains(id)
    }

    /// The sending side of the copy `id`. Once `arrived`, it stays so, and no
    /// listing asks for it again.
    pub(crate) fn sent(&mut self, id: &EventId, arrived: bool) -> Option<Sent> {
        let sent = self.sent.get(id)?;
        if arrived && let Some(missing) = self.targets.get_mut(&sent.to) {
            missing.remove(id);
        }
        Some(sent.clone())
    }
}

/// Whether `event` archives, refuses or takes over the thread it is in.
pub(crate) fn closes(event: &Event) -> bool {
    event.meta.contains_key(meta::EXECUTION_REFUSED)
        || StatusPayload::of(event)
            .is_some_and(|s| s.state == StatusState::Archived || s.takeover.is_some())
}
