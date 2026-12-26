//! Answers to questions the Speaker's desk forwarded.
//!
//! The desk forwards a question by asking it again on another committee of this
//! Senate: that thread's root is `from: speaker` with [`meta::ORIGIN`]. An
//! answer there goes back into the asker's thread. The first call, a repeat of
//! it and the next start all do the same, so an answer whose relay failed is
//! not lost.
use std::collections::{BTreeMap, BTreeSet};

use super::ServerHub;
use crate::engine::actors::committee::CommitteeMsg;
use crate::{
    Address, CommitteeId, Event, EventId, HubError, Kind, Locator, NewEvent, Origin, Seq,
    StatusPayload, StatusState, meta,
};

/// Whether `event` answers its thread for good, and was given there.
/// A provisional answer leaves the question open.
fn is_given(event: &Event) -> bool {
    event.kind == Kind::Answer
        && !crate::is_provisional(event)
        && !event.meta.contains_key(meta::ANSWERED_BY)
}

/// The ID of the relay of `answer`. Every version derived it so, which is why
/// a relay is stored once.
fn relay_id(answer: &Event) -> EventId {
    EventId::derived(
        u64::try_from(answer.ts.timestamp_millis()).unwrap_or_default(),
        &format!("relay:{}", answer.id),
    )
}

/// What a committee's log says of forwarded questions.
#[derive(Debug, Clone, Default)]
pub(crate) struct Relays {
    /// Questions forwarded to it, with the relay of the last answer to each.
    forwarded: BTreeMap<Seq, Option<EventId>>,
    /// Relays it received.
    received: BTreeSet<EventId>,
}

impl Relays {
    pub(crate) fn observe(&mut self, event: &Event) {
        match event.thread {
            None if event.from == Address::Speaker && Origin::of(event).is_some() => {
                self.forwarded.insert(event.seq, None);
            }
            Some(root) if event.kind == Kind::Answer => {
                if event.meta.contains_key(meta::ANSWERED_BY) {
                    self.received.insert(event.id.clone());
                } else if is_given(event)
                    && let Some(last) = self.forwarded.get_mut(&root)
                {
                    *last = Some(relay_id(event));
                }
            }
            _ => {}
        }
    }
}

impl ServerHub {
    /// Relay what `event` answers, if it answers a forwarded question.
    pub(super) async fn relay_answer(&self, event: &Event) -> Result<(), HubError> {
        match event.thread {
            Some(root) if is_given(event) => self.relay_answers(&event.committee, root).await,
            _ => Ok(()),
        }
    }

    /// Relay the answers that an earlier run stored and did not relay. The
    /// writers know them from reading their logs.
    pub(super) async fn catch_up_relays(&self) {
        let committees = match self.committees().await {
            Ok(committees) => committees,
            Err(error) => {
                tracing::warn!(%error, "listing committees for answers to relay");
                return;
            }
        };
        let (mut answered, mut received) = (Vec::new(), BTreeSet::new());
        for committee in committees {
            match self.ask_writer(&committee, CommitteeMsg::Relays).await {
                Ok(relays) => {
                    received.extend(relays.received);
                    let last = relays.forwarded.into_iter();
                    answered
                        .extend(last.filter_map(|(root, id)| Some((committee.clone(), root, id?))));
                }
                Err(error) => tracing::warn!(%committee, %error, "looking for answers to relay"),
            }
        }
        for (committee, root, relay) in answered {
            if !received.contains(&relay)
                && let Err(error) = self.relay_answers(&committee, root).await
            {
                tracing::warn!(%committee, %root, %error, "relaying an earlier answer");
            }
        }
    }

    /// Relay the answers in the forwarded thread `root` that came after the
    /// last one relayed, in order. One is left out for good if, after it was
    /// given, the asker's thread was answered or archived, or either committee
    /// changed who may read it. An answer given while either is private is
    /// therefore never relayed. While the asker's committee is archived it
    /// waits.
    async fn relay_answers(&self, committee: &CommitteeId, root: Seq) -> Result<(), HubError> {
        let Some(question) = self.get(committee, root).await? else {
            return Ok(());
        };
        if question.from != Address::Speaker {
            return Ok(());
        }
        let Some(origin) = Origin::of(&question) else {
            return Ok(());
        };
        let path = self.senate_path();
        if origin.locator.senate().is_some_and(|s| !path.ends_with(s)) {
            // Another Senate's: the machine's uplink relays across levels.
            return Ok(());
        }
        let Some(asked_on) = origin.locator.committee() else {
            return Ok(());
        };
        // What is said in private stays there, and nothing comes in from outside.
        // The office of a child is outside also where it asked.
        if (committee != asked_on || origin.locator.address().as_child().is_some())
            && (self.is_committee_private(committee).await?
                || self.is_committee_private(asked_on).await?)
        {
            return Ok(());
        }
        let mut answers = Vec::new();
        let thread = self.thread(committee, root).await?;
        for answer in thread.into_iter().rev().filter(is_given) {
            if self
                .get_by_id(asked_on, &relay_id(&answer))
                .await?
                .is_some()
            {
                break;
            }
            answers.push(answer);
        }
        if answers.is_empty() {
            return Ok(());
        }

        let asked = self.thread(asked_on, origin.thread).await?;
        let archived = (asked.iter().rev())
            .find_map(|e| StatusPayload::of(e).map(|status| (e, status.state)))
            .and_then(|(e, state)| (state == StatusState::Archived).then_some(e.ts));
        let answered = asked.iter().rev().find(|e| is_given(e)).map(|e| e.ts);
        let closed = self.ask_writer(asked_on, CommitteeMsg::IsArchived).await?;
        let mut since = vec![archived, answered, self.time_of(asked_on, closed).await?];
        for committee in [committee, asked_on] {
            let changed = self.committee_visibility(committee).await?.seq;
            since.push(self.time_of(committee, changed).await?);
        }
        let since = since.into_iter().flatten().max();
        for answer in answers.iter().rev() {
            if since.is_some_and(|since| since > answer.ts) {
                tracing::debug!(%committee, seq = %answer.seq, "too late to relay this answer");
                continue;
            }
            let relayed = self
                .commit(self.relay_of(answer, &question, &origin, asked_on))
                .await?;
            tracing::info!(
                from = %committee,
                seq = %answer.seq,
                to = %relayed.event.committee,
                thread = %origin.thread,
                "answer relayed into the thread it was asked in"
            );
        }
        Ok(())
    }

    async fn time_of(
        &self,
        committee: &CommitteeId,
        seq: Option<Seq>,
    ) -> Result<Option<chrono::DateTime<chrono::Utc>>, HubError> {
        Ok(match seq {
            Some(seq) => self.get(committee, seq).await?.map(|event| event.ts),
            None => None,
        })
    }

    /// An `answer` from `speaker`: [`meta::ANSWERED_BY`] names who answered and
    /// [`meta::ACTED_BY`] the desk worker that forwarded the question (else the
    /// Speaker).
    fn relay_of(
        &self,
        answer: &Event,
        question: &Event,
        origin: &Origin,
        asked_on: &CommitteeId,
    ) -> NewEvent {
        let acted_by = question
            .meta
            .get(meta::ACTED_BY)
            .and_then(|v| v.as_str())
            .map(str::to_owned)
            .or_else(|| self.office().map(|o| o.speaker.name().to_string()));
        let answered_by = Locator::at(
            self.senate_path(),
            answer.committee.clone(),
            answer.from.clone(),
        );
        let mut relay = NewEvent::new(
            asked_on.clone(),
            Kind::Answer,
            Address::Speaker,
            &answer.body,
        )
        .with_id(relay_id(answer))
        .in_thread(origin.thread)
        .with_meta(meta::ANSWERED_BY, answered_by.to_string().into())
        .with_meta(meta::RELAYED_EVENT_ID, answer.id.to_string().into());
        relay.to = vec![origin.locator.address().clone()];
        relay.refs = answer.refs.clone();
        if let Some(acted_by) = acted_by {
            relay = relay.with_meta(meta::ACTED_BY, acted_by.into());
        }
        relay
    }
}
