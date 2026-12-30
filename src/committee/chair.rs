//! Who chairs a committee.
//!
//! Every committee has exactly one chair: any senator of the Senate, a
//! principal or an agent. Who it is, is a fact of the committee's log, so
//! every reader agrees ([`ChairFold`]):
//!
//! 1. the last chair set explicitly: a `note` the server writes from
//!    `committee` carrying [`meta::CHAIR`] =
//!    [`ChairPayload`] (`senate chair <senator>`, or the Speaker's office);
//! 2. else the first agent to take a seat on the committee: its first
//!    contact (a stream, a heartbeat, a cursor), which the server writes
//!    as the agent's first `presence` when the log shows no agent yet, or
//!    its first event of its own (the server's reading also counts it);
//! 3. else the senator who wrote the committee's first event (the principal
//!    who created it).
//!
//! Being chair coordinates; it does not by itself authorize work. A chair may
//! authorize work on its committee only under an [`Appointment`]: a chair
//! event that records on whose authority it was made ([`AppointmentBasis`]).
//! The server writes one only while the Senate has appointed authority
//! switched on. A chair found by rule 2 or 3, or set by an event without a
//! basis (every event before 0.6), has no appointment.
//!
//! `chair` is a link, like `speaker`: written as an address it reaches the
//! committee's chair. The chair picks the agent for `senator::*` when the
//! sender cannot, covers for an absent member from that member's own notes,
//! receives members' escalations, and does what the Speaker asks. A chair
//! that is absent (or concerned itself) leaves its duties to the Speaker's
//! desk.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::address::Address;
use crate::committee_seat::{CommitteeSeatAction, CommitteeSeatChange, CommitteeSeats};
use crate::continuity::PresencePayload;
use crate::event::{Event, Kind, meta};
use crate::ids::{EventId, Seq};
use crate::senator::SenatorName;

/// `meta["chair"]`: the committee's chair, set explicitly.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct ChairPayload {
    pub senator: SenatorName,
    /// Who set the chair. Absent when the host did, and before 0.6.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub by: Option<SenatorName>,
    /// The authority `by` held at that moment. Absent: the chair coordinates
    /// but may not authorize work.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub basis: Option<AppointmentBasis>,
}

/// The authority a chair was appointed on, checked when it was recorded. It
/// stays good if the appointer later loses that authority.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
#[non_exhaustive]
pub enum AppointmentBasis {
    /// Appointed by this Senate's Speaker.
    Speaker {
        speaker: SenatorName,
        /// The Speaker is an agent, and its session decided. Absent: a person
        /// did, verified by the host unless `unverified` says otherwise.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        session: bool,
        /// The host did not verify that a person was present. A record only:
        /// it changes no authority.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        unverified: bool,
    },
    /// Appointed by a secretary of this committee, under the appointment it
    /// held then ([`SecretaryAppointment`](crate::SecretaryAppointment)).
    Secretary {
        secretary: SenatorName,
        appointment: EventId,
    },
    /// A basis this version does not know, kept as written. It confers
    /// nothing.
    #[serde(untagged)]
    Unknown(Value),
}

/// One term of a chair that may authorize work, named by the event that
/// began it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Appointment {
    pub id: EventId,
    pub chair: SenatorName,
    /// Who appointed it.
    pub by: SenatorName,
    pub basis: AppointmentBasis,
    pub since: Seq,
    /// The event that ended it. An ended appointment never resumes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ended: Option<Seq>,
}

/// What a chair change is decided on: who chairs, and the latest appointment
/// with its end, if it ended. Two readings are equal only when no appointment
/// began or ended between them.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChairState {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub chair: Option<SenatorName>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub latest: Option<Appointment>,
}

impl ChairPayload {
    pub const META_KEY: &'static str = meta::CHAIR;

    /// `senator` as chair, with no appointment.
    pub fn new(senator: SenatorName) -> Self {
        Self {
            senator,
            by: None,
            basis: None,
        }
    }

    fn appointer(&self) -> Option<&SenatorName> {
        match self.basis.as_ref()? {
            AppointmentBasis::Speaker { speaker, .. } => Some(speaker),
            AppointmentBasis::Secretary { secretary, .. } => Some(secretary),
            AppointmentBasis::Unknown(_) => None,
        }
    }

    pub fn of(event: &Event) -> Option<Self> {
        if event.from != Address::Committee {
            return None;
        }
        serde_json::from_value(event.meta.get(meta::CHAIR)?.clone()).ok()
    }

    pub fn value(&self) -> Value {
        serde_json::to_value(self).unwrap_or(Value::Null)
    }
}

/// How the chair was found.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ChairSource {
    /// Set explicitly, at that seq.
    Set,
    /// The first agent seated on the committee.
    FirstAgent,
    /// The author of the committee's first event.
    Creator,
}

/// The chair of one committee, folded from its log.
#[derive(Debug, Clone, Default)]
pub struct ChairFold {
    head: Seq,
    set: Option<SenatorName>,
    agents: BTreeMap<SenatorName, Seq>,
    creator: Option<SenatorName>,
    seats: CommitteeSeats,
    /// Oldest first; at most the last is in force.
    appointments: Vec<Appointment>,
    /// Who chaired from which event on, oldest first.
    chairs: Vec<(Seq, Option<SenatorName>)>,
}

impl ChairFold {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn head(&self) -> Seq {
        self.head
    }

    pub fn observe(&mut self, event: &Event) {
        if event.seq <= self.head {
            return;
        }
        self.head = event.seq;
        if self.creator.is_none()
            && let Some(author) = event.from.as_senator()
        {
            self.creator = Some(author.clone());
            self.note_chair(event.seq);
        }
        if let Some(change) = CommitteeSeatChange::of(event) {
            self.seats.apply(&change, event.seq);
            match change.action {
                CommitteeSeatAction::Unseat => {
                    self.agents.remove(&change.senator);
                    if self.set.as_ref() == Some(&change.senator) {
                        self.set = None;
                        self.end_appointment(event.seq);
                    }
                }
                CommitteeSeatAction::Join => self.observe_agent(&change.senator, event.seq),
            }
            self.note_chair(event.seq);
        } else if let Some(chair) = ChairPayload::of(event) {
            if !self.seats.is_unseated(&chair.senator) {
                // Setting the sitting chair again keeps its appointment, so
                // work under way keeps its basis.
                if self.appointment().is_none_or(|a| a.chair != chair.senator) {
                    self.end_appointment(event.seq);
                    if let Some(by) = chair.appointer().cloned()
                        && let Some(basis) = chair.basis.clone()
                    {
                        self.appointments.push(Appointment {
                            id: event.id.clone(),
                            chair: chair.senator.clone(),
                            by,
                            basis,
                            since: event.seq,
                            ended: None,
                        });
                    }
                }
                self.set = Some(chair.senator);
                self.note_chair(event.seq);
            }
        } else if event.from == Address::Committee
            && event.kind == Kind::Presence
            && let Some(presence) = PresencePayload::of(event)
        {
            self.observe_agent(&presence.agent, event.seq);
        }
    }

    /// The author of an event the caller's roster identifies as an agent.
    pub fn observe_agent(&mut self, agent: &SenatorName, seq: Seq) {
        if !self.seats.is_unseated(agent) && !self.agents.contains_key(agent) {
            self.agents.insert(agent.clone(), seq);
            self.note_chair(seq);
        }
    }

    fn note_chair(&mut self, at: Seq) {
        let now = self.chair().map(|(chair, _)| chair);
        if self.chair_at(at) != now {
            let now = now.cloned();
            self.chairs.push((at, now));
        }
    }

    /// Who chaired once the event at `seq` was written.
    pub fn chair_at(&self, seq: Seq) -> Option<&SenatorName> {
        let known = self.chairs.partition_point(|(from, _)| *from <= seq);
        self.chairs[..known].last()?.1.as_ref()
    }

    /// The event since which the chair of now chairs.
    #[cfg(feature = "memory")]
    pub(crate) fn chair_since(&self) -> Option<Seq> {
        let (since, chair) = self.chairs.last()?;
        chair.as_ref().map(|_| *since)
    }

    fn end_appointment(&mut self, at: Seq) {
        if let Some(last) = self.appointments.last_mut() {
            last.ended.get_or_insert(at);
        }
    }

    /// The appointment in force, if the chair may authorize work.
    pub fn appointment(&self) -> Option<&Appointment> {
        self.appointments.last().filter(|a| a.ended.is_none())
    }

    /// The appointment in force once the event at `seq` was written.
    pub fn appointment_at(&self, seq: Seq) -> Option<&Appointment> {
        let begun = self.appointments.partition_point(|a| a.since <= seq);
        let last = self.appointments[..begun].last()?;
        last.ended.is_none_or(|end| end > seq).then_some(last)
    }

    /// Every appointment on this committee, oldest first.
    pub fn appointments(&self) -> &[Appointment] {
        &self.appointments
    }

    /// The committee's chair, and how it was found; `None` for a committee
    /// with no event yet.
    pub fn chair(&self) -> Option<(&SenatorName, ChairSource)> {
        self.set
            .as_ref()
            .map(|s| (s, ChairSource::Set))
            .or_else(|| {
                self.agents
                    .iter()
                    .min_by_key(|(_, seq)| *seq)
                    .map(|(s, _)| (s, ChairSource::FirstAgent))
            })
            .or_else(|| {
                self.creator
                    .as_ref()
                    .filter(|s| !self.seats.is_unseated(s))
                    .map(|s| (s, ChairSource::Creator))
            })
    }

    /// The chair from a whole log.
    pub fn of(events: &[Event]) -> Self {
        let mut fold = Self::new();
        for event in events {
            fold.observe(event);
        }
        fold
    }
}

#[cfg(test)]
mod tests {
    use chrono::Utc;

    use super::*;
    use crate::continuity::{PresenceState, presence_event};
    use crate::event::NewEvent;
    use crate::ids::CommitteeId;

    fn c() -> CommitteeId {
        CommitteeId::new("ledger").unwrap()
    }

    fn name(s: &str) -> SenatorName {
        s.parse().unwrap()
    }

    fn presence(agent: &str) -> NewEvent {
        presence_event(
            c(),
            &PresencePayload {
                dir: None,
                branch: None,
                hosted: None,
                paused: false,
                agent: name(agent),
                state: PresenceState::Online,
                since: Utc::now(),
                since_seq: Seq(0),
                previous: None,
                last_seen: None,
                cursor: None,
                lag: None,
                new_owner: None,
            },
        )
    }

    fn log(events: Vec<NewEvent>) -> Vec<Event> {
        events
            .into_iter()
            .enumerate()
            .map(|(i, e)| e.into_event(Seq(i as u64 + 1), Utc::now()))
            .collect()
    }

    #[test]
    fn the_creator_chairs_until_an_agent_sits_then_the_first_agent() {
        let events = log(vec![
            NewEvent::new(
                c(),
                Kind::Note,
                "senator::wendell".parse().unwrap(),
                "hello",
            ),
            presence("claude"),
            presence("codex"),
        ]);
        assert_eq!(
            ChairFold::of(&events[..1]).chair(),
            Some((&name("wendell"), ChairSource::Creator))
        );
        assert_eq!(
            ChairFold::of(&events).chair(),
            Some((&name("claude"), ChairSource::FirstAgent))
        );
        assert_eq!(ChairFold::of(&[]).chair(), None);
    }

    #[test]
    fn a_chair_set_explicitly_wins_and_only_the_server_sets_one() {
        let set = |who: &str, from: Address| {
            NewEvent::new(c(), Kind::Note, from, "")
                .with_meta(meta::CHAIR, ChairPayload::new(name(who)).value())
        };
        let events = log(vec![
            presence("claude"),
            set("codex", Address::Committee),
            // Anyone else's claim is not a chair.
            set("mallory", "senator::mallory".parse().unwrap()),
        ]);
        assert_eq!(
            ChairFold::of(&events).chair(),
            Some((&name("codex"), ChairSource::Set))
        );
    }

    fn appointed(who: &str) -> NewEvent {
        let payload = ChairPayload {
            by: Some(name("wendell")),
            basis: Some(AppointmentBasis::Speaker {
                speaker: name("wendell"),
                session: false,
                unverified: false,
            }),
            ..ChairPayload::new(name(who))
        };
        NewEvent::new(c(), Kind::Note, Address::Committee, "")
            .with_meta(meta::CHAIR, payload.value())
    }

    #[test]
    fn only_a_recorded_basis_appoints_and_each_term_ends_for_good() {
        let plain = |who: &str| {
            NewEvent::new(c(), Kind::Note, Address::Committee, "")
                .with_meta(meta::CHAIR, ChairPayload::new(name(who)).value())
        };
        // First agent and a chair set without a basis: neither is appointed.
        let events = log(vec![presence("a"), plain("a")]);
        assert_eq!(ChairFold::of(&events).appointment(), None);

        let events = log(vec![
            presence("a"),
            plain("a"),
            appointed("a"), // 3: begins, though the chair's name is unchanged
            appointed("a"), // 4: repeated, keeps 3
            plain("a"),     // 5: set again without a basis, keeps 3
            appointed("b"), // 6: replaces
            appointed("a"), // 7: a new term, not the old one
            plain("b"),     // 8: ends it, and b is not appointed
        ]);
        let at = |n: usize| ChairFold::of(&events[..n]);
        for n in 3..=5 {
            let fold = at(n);
            let now = fold.appointment().expect("a is appointed");
            assert_eq!((&now.id, now.since), (&events[2].id, Seq(3)));
        }
        assert_eq!(at(6).appointment().map(|a| &a.id), Some(&events[5].id));
        assert_eq!(at(7).appointment().map(|a| &a.id), Some(&events[6].id));
        let last = at(8);
        assert_eq!(last.appointment(), None);
        assert_eq!(last.chair(), Some((&name("b"), ChairSource::Set)));
        assert_eq!(
            last.appointments()
                .iter()
                .map(|a| (a.since.0, a.ended.map(|s| s.0)))
                .collect::<Vec<_>>(),
            [(3, Some(6)), (6, Some(7)), (7, Some(8))]
        );
    }

    #[test]
    fn who_chaired_then_is_known_later() {
        let unseat = |who: &str| {
            let change = CommitteeSeatChange {
                senator: name(who),
                action: CommitteeSeatAction::Unseat,
                by: crate::Name::new("wendell").unwrap(),
            };
            change.event(c(), EventId::new())
        };
        let events = log(vec![
            NewEvent::new(c(), Kind::Note, Address::senator(&name("wendell")), "x"),
            presence("claude"),
            presence("codex"),
            appointed("codex"),
            appointed("codex"),
            unseat("codex"),
            unseat("claude"),
        ]);
        let whole = ChairFold::of(&events);
        assert_eq!(whole.chair_at(Seq::ZERO), None);
        for n in 1..=events.len() {
            let then = ChairFold::of(&events[..n]);
            let then = then.chair().map(|(chair, _)| chair);
            assert_eq!(whole.chair_at(Seq(n as u64)), then, "#{n}");
        }
        assert_eq!(whole.chairs.len(), 5, "only changes: {:?}", whole.chairs);
    }

    #[test]
    fn an_unknown_basis_is_kept_as_written_and_appoints_nobody() {
        let raw = serde_json::json!({
            "senator": "a", "basis": {"kind": "from_later", "detail": [1, 2]}
        });
        let event = NewEvent::new(c(), Kind::Note, Address::Committee, "")
            .with_meta(meta::CHAIR, raw.clone());
        let events = log(vec![event]);
        let payload = ChairPayload::of(&events[0]).expect("still a chair");
        assert_eq!(payload.value(), raw);
        let fold = ChairFold::of(&events);
        assert_eq!(fold.chair(), Some((&name("a"), ChairSource::Set)));
        assert_eq!(fold.appointment(), None);
    }
}
