//! Server-side persistence, ACLs, write-back, and anti-loop floor enforcement
//! for cross-committee multi-party conferences.
//!
//! # Creation is resumable
//!
//! Creating a room takes several writes. Each may be the last one before a
//! crash or a lost reply, so they always happen in this order, and what is
//! still owed is in the record:
//!
//! 1. `put_registry("conference:<id>")` admits the room. The record holds the
//!    opening event and no invite marks.
//! 2. `append` of the opening event to the room's own log.
//! 3. One `append` per eligible online seat to that seat's committee.
//! 4. `put_registry` again, clearing the opening and marking the invites.
//!
//! Events in 2 and 3 have IDs derived from the room and the seat, so repeating
//! a step finds the stored event. A step is marked done only after its write.
//! A keyed retry resumes at the first missing step. So do RSVP, start and post,
//! and `settle_conference_invites`, which does nothing else.
//! A sign-off writes only a missing opening.
//! Reads never write. Tests interrupt a step by wrapping the `LogStore` given
//! to the server builder (see `tests/conference.rs`).

#[cfg(feature = "host")]
mod review;

use std::collections::BTreeSet;

use crate::conference::{
    ConferenceCreateKey, ConferenceId, ConferenceReport, ConferenceState, ConferenceSubscription,
    FloorState, InvitedSeat, LinkedThread, SeatStatus,
};
use crate::{Address, CommitteeId, HubError, Locator, Name, NewEvent, Roster, SenatorName};
#[cfg(feature = "host")]
use crate::{
    Kind,
    conference::{
        AdjournConferenceRequest, ConferenceDetail, ConferenceInvitePayload, ConferenceList,
        ConferenceReportPayload, ConferenceRsvpAction, ConferenceSummary, CreateConferenceRequest,
        InviteDelivery, KeyedConference, KeyedOutcome, MAX_TOPIC_CHARS, PUSH_TARGETS,
        PostConferenceEventRequest, PostConferenceEventResponse, SeatDelivery, Stance, Unrecorded,
    },
    engine::{
        auth::{admit, consequence},
        rules::check_may_change_state,
    },
    mention::Mention,
    meta,
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
#[cfg(feature = "host")]
use serde_json::json;

#[cfg(feature = "host")]
use super::{DecisionGuard, finish};
use super::{ServerHub, log_error};

const CONFERENCE_KEY_PREFIX: &str = "conference:";
#[cfg(feature = "host")]
const CONFERENCE_READ_LIMIT: usize = 500;

#[cfg(feature = "host")]
pub enum ConferenceError {
    BadRequest(String),
    Forbidden(String),
    NotFound(String),
    Conflict(String),
    Hub(HubError),
}

#[cfg(feature = "host")]
impl From<HubError> for ConferenceError {
    fn from(error: HubError) -> Self {
        match error {
            HubError::Rejected(msg) if msg != crate::engine::auth::REVOKED => Self::BadRequest(msg),
            HubError::NotFound(msg) => Self::NotFound(msg),
            other => Self::Hub(other),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ConferenceRecord {
    id: ConferenceId,
    topic: String,
    #[serde(default)]
    profile: Option<String>,
    convener: Address,
    state: ConferenceState,
    seats: Vec<InvitedSeat>,
    #[serde(default)]
    linked_threads: Vec<LinkedThread>,
    floor: FloorState,
    created_at: DateTime<Utc>,
    #[serde(default)]
    adjourned_at: Option<DateTime<Utc>>,
    #[serde(default)]
    report: Option<ConferenceReport>,
    #[serde(default)]
    invited_indices: BTreeSet<usize>,
    #[serde(default)]
    origin: Option<CommitteeId>,
    #[serde(default)]
    deadline: Option<DateTime<Utc>>,
    /// The events the adjournment still owes, with their IDs, so that
    /// appending one again stores it once. [`ServerHub::settle_room`] writes
    /// them.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    publications: Vec<NewEvent>,
    /// Events of the adjournment that a committee refused. The server does
    /// not try them again. A person who repeats `adjourn` does.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    refused: Vec<Refused>,
    #[serde(default)]
    decision_record: Option<crate::conference::DecisionReference>,
    /// The room's first event, until it is known to be in the log.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    opening: Option<NewEvent>,
    /// `invited_indices` holds only written invites. Older servers marked
    /// them before sending, under random event IDs, so an unmarked `Pending`
    /// seat of theirs must not be invited again.
    #[serde(default)]
    marks_written_invites: bool,
    /// What a keyed creation asked for.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    creation: Option<KeyedCreation>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Refused {
    event: NewEvent,
    reason: String,
}

/// A creation request as the convener meant it, before any default is derived.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct ConferenceParams {
    convener: Address,
    topic: String,
    seats: Vec<Locator>,
    origin: Option<CommitteeId>,
    linked_threads: Vec<LinkedThread>,
    profile: Option<String>,
    sla_secs: Option<u64>,
    deadline: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct KeyedCreation {
    person: Name,
    key: ConferenceCreateKey,
    params: ConferenceParams,
}

#[cfg(feature = "host")]
impl KeyedCreation {
    /// The key's scope names the room, so the room's record is also the
    /// key's only reservation: both exist or neither does.
    fn conference_id(&self) -> Result<ConferenceId, ConferenceError> {
        let ulid = crate::derived_event_id(&[
            "conference-key:v1",
            self.person.as_str(),
            &self.params.convener.to_string(),
            self.params.origin.as_ref().map_or("", |c| c.as_str()),
            self.key.as_str(),
        ]);
        ConferenceId::new(format!(
            "{}{}",
            crate::conference::CONFERENCE_PREFIX,
            ulid.to_string().to_ascii_lowercase()
        ))
        .map_err(|e| HubError::Other(Box::new(e)).into())
    }
}

/// Whether a seat can be invited now.
#[cfg(feature = "host")]
enum SeatPresence {
    Online(Address),
    Offline,
    Ineligible,
}

/// What became of the invites a room still owed.
#[cfg(feature = "host")]
struct Invites {
    delivery: Vec<SeatDelivery>,
    changed: bool,
    failure: Option<ConferenceError>,
}

#[cfg(feature = "host")]
impl Invites {
    /// The per-seat report. A refusal by a seat's committee is final for now
    /// and already shows as `not_sent`. Any other failure is the answer.
    fn into_delivery(self) -> Result<Vec<SeatDelivery>, ConferenceError> {
        match self.failure {
            None | Some(ConferenceError::BadRequest(_)) => Ok(self.delivery),
            Some(error) => Err(error),
        }
    }
}

impl ConferenceRecord {
    #[cfg(feature = "host")]
    fn push_participants(&self) -> Vec<Address> {
        let mut participants = vec![self.convener.clone()];
        for seat in &self.seats {
            if let SeatStatus::Seated { participant, .. } = &seat.status
                && !participants.contains(participant)
            {
                participants.push(participant.clone());
            }
        }
        participants
    }

    fn participates(&self, senator: &SenatorName) -> bool {
        let address = Address::senator(senator);
        self.convener == address || self.seats.iter().any(|seat| {
            matches!(&seat.status, SeatStatus::Seated { participant, .. } if participant == &address)
        })
    }

    #[cfg(feature = "host")]
    fn summary(&self) -> ConferenceSummary {
        let now = Utc::now();
        let needs_attention = self.state != ConferenceState::Adjourned
            && self.seats.iter().any(|seat| {
                self.seat_missed_deadline(seat, now)
                    || seat
                        .signoffs
                        .last()
                        .is_some_and(|s| s.stance == Stance::Concern)
            });
        ConferenceSummary {
            profile: self.profile.clone(),
            needs_attention,
            decision_record: self.decision_record.clone(),
            origin: self.origin.clone(),
            deadline: self.deadline,
            signoffs: self.ledger_at(now),
            id: self.id.clone(),
            topic: self.topic.clone(),
            convener: self.convener.clone(),
            state: self.state,
            seats: self.seats.clone(),
            linked_threads: self.linked_threads.clone(),
            floor: self.floor.clone(),
            created_at: self.created_at,
            adjourned_at: self.adjourned_at,
            report: self.report.clone(),
            owed: self.publications.iter().fold(vec![], |mut owed, event| {
                if !owed.contains(&event.committee) {
                    owed.push(event.committee.clone());
                }
                owed
            }),
            unrecorded: self
                .refused
                .iter()
                .map(|refused| Unrecorded {
                    committee: refused.event.committee.clone(),
                    reason: refused.reason.clone(),
                })
                .collect(),
        }
    }

    /// Whether the server has something to finish here: records to write,
    /// or the adjournment that every seat's approval decided.
    #[cfg(feature = "host")]
    fn owes(&self, now: DateTime<Utc>) -> bool {
        !self.publications.is_empty() || self.approved_by_all(now)
    }
}

#[cfg(feature = "host")]
fn invite_id(conference: &ConferenceId, target: &Locator) -> crate::EventId {
    crate::derived_event_id(&[
        "conference-invite",
        conference.as_str(),
        &target.to_string(),
    ])
}

#[cfg(feature = "host")]
fn state_note(record: &ConferenceRecord, body: impl Into<String>, to: Vec<Address>) -> NewEvent {
    NewEvent::new(
        record.id.as_committee_id(),
        Kind::Note,
        Address::Speaker,
        body,
    )
    .with_to(to)
    .with_meta(meta::CONFERENCE_ID, json!(record.id))
    .with_meta(meta::CONFERENCE_STATE, json!(record.state))
}

#[cfg(feature = "host")]
fn no_such_conference(id: &ConferenceId) -> ConferenceError {
    ConferenceError::NotFound(format!("no such conference {id}"))
}

#[cfg(feature = "host")]
fn registry_key(id: &ConferenceId) -> String {
    format!("{CONFERENCE_KEY_PREFIX}{id}")
}

fn deserialize_record(value: serde_json::Value) -> Result<ConferenceRecord, HubError> {
    serde_json::from_value(value).map_err(|e| HubError::Other(Box::new(e)))
}

#[cfg(feature = "host")]
fn actor_senator(addr: &Address) -> Option<&SenatorName> {
    match addr {
        Address::Senator(s) => Some(s),
        _ => None,
    }
}

fn person_controls_senator(roster: &Roster, person: &Name, senator: &SenatorName) -> bool {
    // Host-managed names can outlive a roster entry or name an agent.
    roster.principal(person).is_some()
        && (senator.as_str() == person.as_str() || roster.owner_of(senator) == Some(person))
}

#[cfg(feature = "host")]
fn person_controls_address(roster: &Roster, person: &Name, addr: &Address) -> bool {
    actor_senator(addr).is_some_and(|s| person_controls_senator(roster, person, s))
}

/// Whether `seat` is an office's and `person` does not run its `holder` of
/// now: they took it before the office changed hands. They still take part
/// in the room, and what they approved in office stands, but the seat is not
/// theirs to use.
#[cfg(feature = "host")]
fn left_office(
    seat: &InvitedSeat,
    holder: Option<&Address>,
    person: &Name,
    roster: &Roster,
) -> bool {
    seat.target.address() == &Address::Chair
        && !holder.is_some_and(|holder| person_controls_address(roster, person, holder))
}

#[cfg(feature = "host")]
fn extract_mentions(
    here: &crate::SenatePath,
    body: &str,
    explicit_to: &[Address],
    seated_agents: &[Address],
) -> Vec<Address> {
    let mut out = Vec::new();
    for addr in explicit_to {
        if !out.contains(addr) {
            out.push(addr.clone());
        }
    }
    for found in Mention::scan(body) {
        if let Some(addr) = found.mention.address() {
            if !out.contains(&addr) {
                out.push(addr);
            }
        } else if let Mention::Locator(locator) = found.mention
            // Somebody of that name here is not who was meant.
            && locator.senate().is_none_or(|senate| here.ends_with(senate))
        {
            let addr = locator.address().clone();
            if !out.contains(&addr) {
                out.push(addr);
            }
        }
    }
    for token in body.split_whitespace() {
        let Some(raw) = token.strip_prefix('@') else {
            continue;
        };
        let cleaned = raw.trim_end_matches(|c: char| !c.is_alphanumeric() && c != '-' && c != '_');
        if cleaned.is_empty() {
            continue;
        }
        if let Some(matched) = seated_agents
            .iter()
            .find(|a| actor_senator(a).is_some_and(|s| s.as_str() == cleaned))
            && !out.contains(matched)
        {
            out.push(matched.clone());
        }
    }
    out
}

#[cfg(feature = "host")]
impl ServerHub {
    async fn load_conference(
        &self,
        id: &ConferenceId,
    ) -> Result<ConferenceRecord, ConferenceError> {
        let Some(val) = self
            .store
            .registry_value(&registry_key(id))
            .await
            .map_err(log_error)?
        else {
            return Err(no_such_conference(id));
        };
        deserialize_record(val).map_err(Into::into)
    }

    /// Load the room a call by `person` names. A keyed room's ID can be
    /// computed from its key, so to a person with no part in the room it
    /// must look exactly like a missing one. Unkeyed rooms answer as before.
    async fn load_conference_for(
        &self,
        id: &ConferenceId,
        person: &Name,
    ) -> Result<ConferenceRecord, ConferenceError> {
        let record = self.load_conference(id).await?;
        if record.creation.is_some()
            && !self
                .can_person_access_conference(&record, person, &self.roster_now())
                .await?
        {
            return Err(no_such_conference(id));
        }
        Ok(record)
    }

    /// Load a room for a person who takes part in it, by any seat or as its
    /// convener.
    async fn load_accessible_conference(
        &self,
        id: &ConferenceId,
        person: &Name,
    ) -> Result<ConferenceRecord, ConferenceError> {
        let record = self.load_conference_for(id, person).await?;
        if !self
            .can_person_access_conference(&record, person, &self.roster_now())
            .await?
        {
            return Err(ConferenceError::Forbidden(format!(
                "{person} is not a participant in conference {id}"
            )));
        }
        Ok(record)
    }

    /// The gate every change of a room holds from its read to its last save.
    async fn conference_lock(&self) -> DecisionGuard {
        std::sync::Arc::new(self.conference_gate.clone().lock_owned().await)
    }

    /// Store what a call decided under `gate`. For registry-first
    /// transitions this is the admission point. Once saved, completing the
    /// transition belongs to the server: a record that will owe something is
    /// marked for it before the write, which is why a lost answer or a caller
    /// that goes away needs no restart.
    async fn save_conference(
        &self,
        gate: &DecisionGuard,
        record: &ConferenceRecord,
    ) -> Result<(), ConferenceError> {
        admit(self).await?;
        if record.owes(Utc::now()) {
            self.mark_room(&record.id);
        }
        Ok(self.store_conference(gate, record).await?)
    }

    /// Store what `gate` orders. The write keeps `gate` until it is done,
    /// also when its caller goes away, so the next change reads this one.
    async fn store_conference(
        &self,
        gate: &DecisionGuard,
        record: &ConferenceRecord,
    ) -> Result<(), HubError> {
        let val = serde_json::to_value(record).map_err(|e| HubError::Other(Box::new(e)))?;
        let (gate, store, key) = (gate.clone(), self.store.clone(), registry_key(&record.id));
        finish(async move {
            let _gate = gate;
            store.put_registry(&key, Some(val)).await
        })
        .await
    }

    /// The rooms that owe something, for the start of the server.
    pub(super) async fn rooms_owing(&self) -> Result<Vec<ConferenceId>, HubError> {
        let now = Utc::now();
        let entries = self
            .store
            .registry(CONFERENCE_KEY_PREFIX)
            .await
            .map_err(log_error)?;
        Ok(entries
            .into_iter()
            .filter_map(|(key, value)| match deserialize_record(value) {
                Ok(record) => record.owes(now).then_some(record.id),
                Err(error) => {
                    tracing::warn!(%key, %error, "closings: a room's record is not readable");
                    None
                }
            })
            .collect())
    }

    async fn agent_connected_anywhere(&self, agent: &SenatorName) -> Result<bool, HubError> {
        for committee in self.committees().await? {
            if self.presence.is_connected(&committee, agent) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    async fn resolve_seat_initial(
        &self,
        locator: &Locator,
        convener: &Address,
        roster: &Roster,
        committees: &[CommitteeId],
    ) -> Result<InvitedSeat, ConferenceError> {
        if locator
            .senate()
            .is_some_and(|senate| !self.senate_path().ends_with(senate))
        {
            return Err(ConferenceError::BadRequest(format!(
                "{locator} is not a seat in this Senate"
            )));
        }
        match locator.address() {
            Address::Chair if locator.committee().is_none() => {
                return Err(ConferenceError::BadRequest(format!(
                    "chair seat must name a committee: {locator}"
                )));
            }
            Address::Senator(senator) if !roster.knows(senator) => {
                return Err(ConferenceError::BadRequest(format!(
                    "{locator} is not a known senator in this Senate"
                )));
            }
            Address::Chair | Address::Senator(_) => {}
            _ => {
                return Err(ConferenceError::BadRequest(format!(
                    "conference seats must name <committee>::chair or senator::<name>: {locator}"
                )));
            }
        }
        let mut seat = InvitedSeat {
            target: locator.clone(),
            signoffs: vec![],
            committee: locator.committee().cloned(),
            status: SeatStatus::Absent,
        };
        if locator.address() == convener {
            seat.status = SeatStatus::Seated {
                participant: convener.clone(),
                delegated_by: None,
                ephemeral: false,
            };
        } else if let SeatPresence::Online(_) =
            self.seat_presence(&seat, roster, committees).await?
        {
            seat.status = SeatStatus::Pending;
        }
        Ok(seat)
    }

    /// Who would receive the seat's invite now. An office is always resolved
    /// to its current holder.
    async fn seat_presence(
        &self,
        seat: &InvitedSeat,
        roster: &Roster,
        committees: &[CommitteeId],
    ) -> Result<SeatPresence, ConferenceError> {
        let holder = match (seat.target.address(), &seat.committee) {
            (Address::Chair, Some(committee)) => {
                // The chair may still materialize, and so may the committee
                // of a room of an earlier version.
                if !committees.contains(committee) {
                    return Ok(SeatPresence::Offline);
                }
                match self.chair(committee).await?.chair {
                    Some(chair) => chair,
                    None => return Ok(SeatPresence::Offline),
                }
            }
            (Address::Senator(senator), _) if roster.knows(senator) => senator.clone(),
            _ => return Ok(SeatPresence::Ineligible),
        };
        let online = roster.is_person(&holder)
            || match &seat.committee {
                Some(committee) => self.presence.is_connected(committee, &holder),
                None => self.agent_connected_anywhere(&holder).await?,
            };
        Ok(if online {
            SeatPresence::Online(Address::Senator(holder))
        } else {
            SeatPresence::Offline
        })
    }

    async fn resolve_seat_holder(
        &self,
        seat: &InvitedSeat,
        roster: &Roster,
    ) -> Result<Option<Address>, ConferenceError> {
        match seat.target.address() {
            Address::Chair => {
                let Some(ref committee) = seat.committee else {
                    return Ok(None);
                };
                if !self
                    .store
                    .committees()
                    .await
                    .map_err(log_error)?
                    .contains(committee)
                {
                    return Ok(None);
                }
                Ok(self.chair(committee).await?.chair.map(Address::Senator))
            }
            Address::Senator(senator) => {
                let _ = roster;
                Ok(Some(Address::Senator(senator.clone())))
            }
            _ => Ok(None),
        }
    }

    async fn can_person_access_seat(
        &self,
        seat: &InvitedSeat,
        person: &Name,
        roster: &Roster,
    ) -> Result<bool, ConferenceError> {
        if let SeatStatus::Seated {
            participant,
            delegated_by,
            ..
        } = &seat.status
        {
            if person_controls_address(roster, person, participant) {
                return Ok(true);
            }
            if let Some(delegator) = delegated_by
                && person_controls_address(roster, person, delegator)
            {
                return Ok(true);
            }
        }
        if let Some(holder) = self.resolve_seat_holder(seat, roster).await?
            && person_controls_address(roster, person, &holder)
        {
            return Ok(true);
        }
        Ok(false)
    }

    async fn can_person_access_conference(
        &self,
        record: &ConferenceRecord,
        person: &Name,
        roster: &Roster,
    ) -> Result<bool, ConferenceError> {
        if person_controls_address(roster, person, &record.convener) {
            return Ok(true);
        }
        for seat in &record.seats {
            if self.can_person_access_seat(seat, person, roster).await? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn invite_event(
        &self,
        committee: &CommitteeId,
        recipient: Address,
        record: &ConferenceRecord,
        target: &Locator,
    ) -> Result<NewEvent, ConferenceError> {
        let payload = ConferenceInvitePayload {
            profile: record.profile.clone(),
            conference_id: record.id.clone(),
            topic: record.topic.clone(),
            convener: record.convener.clone(),
            target: Some(target.clone()),
            linked_threads: record.linked_threads.clone(),
        };
        let invite_json =
            serde_json::to_value(&payload).map_err(|e| HubError::Other(Box::new(e)))?;
        let body = format!(
            "Conference invited: {} ({}) — senate://conference/{}",
            record.topic, target, record.id
        );
        Ok(
            NewEvent::new(committee.clone(), Kind::Note, Address::Speaker, body)
                .with_id(invite_id(&record.id, target))
                .with_to(vec![recipient])
                .with_meta(meta::CONFERENCE_ID, json!(record.id))
                .with_meta(meta::CONFERENCE_INVITE, invite_json),
        )
    }

    /// A 0.4 refresh appended an invite under a random ID before saving
    /// the seat. Search only when about to send to a legacy absent seat.
    async fn legacy_invite_written(
        &self,
        committee: &CommitteeId,
        room: &ConferenceId,
        target: &Locator,
    ) -> Result<bool, HubError> {
        let head = self.head(committee).await?;
        let mut after = crate::Seq::ZERO;
        let room = json!(room);
        let target = json!(target);
        while after < head {
            let page = self.read(committee, after, super::SCAN_PAGE).await?;
            let Some(last) = page.last() else {
                return Err(HubError::Other("incomplete legacy invite history".into()));
            };
            if page.iter().any(|event| {
                event.from == Address::Speaker
                    && event.meta.get(meta::CONFERENCE_ID) == Some(&room)
                    && event
                        .meta
                        .get(meta::CONFERENCE_INVITE)
                        .and_then(|invite| invite.get("target"))
                        == Some(&target)
            }) {
                return Ok(true);
            }
            after = last.seq;
        }
        Ok(false)
    }

    /// Bring one seat's invite as far as it can go now. A refusal by the
    /// seat's committee is a `BadRequest`. Unless `live`, only look it up.
    async fn settle_invite(
        &self,
        record: &mut ConferenceRecord,
        idx: usize,
        live: bool,
        roster: &Roster,
        committees: &[CommitteeId],
    ) -> Result<InviteDelivery, ConferenceError> {
        let seat = record.seats[idx].clone();
        let seated = matches!(seat.status, SeatStatus::Seated { .. });
        if !record.marks_written_invites && matches!(seat.status, SeatStatus::Pending) {
            return Ok(InviteDelivery::NotSent);
        }
        if let Some(committee) = &seat.committee {
            // The log decides. A crash can lose the mark of a written invite,
            // and the seat may have gone offline or changed hands since.
            let id = invite_id(&record.id, &seat.target);
            let stored = self
                .store
                .get_by_id(committee, &id)
                .await
                .map_err(log_error)?;
            if let Some(event) = stored {
                // Clients choose their own event IDs, so check whose it is.
                if event.from != Address::Speaker
                    || event.meta.get(meta::CONFERENCE_ID) != Some(&json!(record.id))
                {
                    return Err(ConferenceError::BadRequest(format!(
                        "event id {id} in {committee} is not this conference's invite"
                    )));
                }
                if live {
                    self.mark_invited(record, idx);
                }
                return Ok(InviteDelivery::Written);
            }
        }
        if !live || seated {
            return Ok(InviteDelivery::NotSent);
        }
        if let Some(committee) = &seat.committee
            && (crate::is_conference_stream(committee)
                || self.outside_scope(record, committee)
                || self.is_committee_private(committee).await?)
        {
            return Ok(InviteDelivery::NotSent);
        }
        let recipient = match self.seat_presence(&seat, roster, committees).await? {
            SeatPresence::Online(recipient) => recipient,
            SeatPresence::Offline if seat.committee.is_some() => {
                return Ok(InviteDelivery::AwaitingPresence);
            }
            _ => return Ok(InviteDelivery::NotSent),
        };
        let Some(committee) = &seat.committee else {
            // Nowhere to write. The holder still sees the room in its list.
            record.seats[idx].status = SeatStatus::Pending;
            return Ok(InviteDelivery::NotSent);
        };
        let recipient = if record.marks_written_invites {
            recipient
        } else {
            if self
                .legacy_invite_written(committee, &record.id, &seat.target)
                .await?
            {
                self.mark_invited(record, idx);
                return Ok(InviteDelivery::Written);
            }
            // Recheck eligibility after the potentially long history read.
            if !self.may_invite_late(record).await? || self.is_committee_private(committee).await? {
                return Ok(InviteDelivery::NotSent);
            }
            match self
                .seat_presence(&seat, &self.roster_now(), committees)
                .await?
            {
                SeatPresence::Online(current) => current,
                SeatPresence::Offline => return Ok(InviteDelivery::AwaitingPresence),
                SeatPresence::Ineligible => return Ok(InviteDelivery::NotSent),
            }
        };
        let event = self.invite_event(committee, recipient, record, &seat.target)?;
        self.commit(event).await?;
        self.mark_invited(record, idx);
        Ok(InviteDelivery::Written)
    }

    /// Whether the convener's person is limited to other committees than this
    /// one. A room of an earlier version can name one all the same. A person
    /// who left the roster has no limit to apply.
    fn outside_scope(&self, record: &ConferenceRecord, committee: &CommitteeId) -> bool {
        let roster = self.roster_now();
        actor_senator(&record.convener).is_some_and(|convener| {
            let person = roster.owner_of(convener).unwrap_or(convener.name());
            roster.principal(person).is_some() && !roster.can_read_committee(person, committee)
        })
    }

    /// Why the room may not write to `committee` now, if it may not. To a
    /// room a private committee is one that does not exist, and so is
    /// another room.
    async fn out_of_reach(
        &self,
        record: &ConferenceRecord,
        committee: &CommitteeId,
    ) -> Result<Option<String>, HubError> {
        if crate::is_conference_stream(committee)
            || !self.committee_exists(committee).await?
            || self.is_committee_private(committee).await?
        {
            return Ok(Some(format!("unknown committee {committee}")));
        }
        Ok(self
            .outside_scope(record, committee)
            .then(|| format!("the convener may not use committee {committee}")))
    }

    fn mark_invited(&self, record: &mut ConferenceRecord, idx: usize) {
        record.invited_indices.insert(idx);
        if matches!(record.seats[idx].status, SeatStatus::Absent) {
            record.seats[idx].status = SeatStatus::Pending;
        }
    }

    /// Send the invites `record` still owes and mark them in it. The caller
    /// saves it when `changed`. With `report`, taken seats are looked up too.
    /// Unless `live`, nothing is sent or marked.
    async fn settle_invites(
        &self,
        record: &mut ConferenceRecord,
        report: bool,
        live: bool,
    ) -> Result<Invites, ConferenceError> {
        let mut invites = Invites {
            delivery: Vec::with_capacity(record.seats.len()),
            changed: false,
            failure: None,
        };
        let roster = self.roster_now();
        let mut committees = None;
        for idx in 0..record.seats.len() {
            let before = record.seats[idx].status.clone();
            let invite = if record.invited_indices.contains(&idx) {
                InviteDelivery::Written
            } else if !report && matches!(before, SeatStatus::Seated { .. }) {
                InviteDelivery::NotSent
            } else {
                if committees.is_none() {
                    committees = Some(self.committees().await?);
                }
                let known = committees.as_deref().unwrap_or_default();
                match self.settle_invite(record, idx, live, &roster, known).await {
                    Ok(invite) => {
                        invites.changed |= record.invited_indices.contains(&idx)
                            || record.seats[idx].status != before;
                        invite
                    }
                    // One committee's refusal does not hold up the others.
                    Err(ConferenceError::BadRequest(reason)) => {
                        tracing::warn!(conference = %record.id, seat = %record.seats[idx].target, "invite refused: {reason}");
                        invites
                            .failure
                            .get_or_insert(ConferenceError::BadRequest(reason));
                        InviteDelivery::NotSent
                    }
                    Err(error) => {
                        invites.failure = Some(error);
                        break;
                    }
                }
            };
            invites.delivery.push(SeatDelivery {
                target: record.seats[idx].target.clone(),
                invite,
            });
        }
        Ok(invites)
    }

    /// Write the room's first event if it may be missing. Every path that
    /// adds to a room's log calls this first, so the opening stays first.
    async fn settle_opening(&self, record: &mut ConferenceRecord) -> Result<bool, HubError> {
        let Some(opening) = record.opening.clone() else {
            return Ok(false);
        };
        self.commit(opening).await?;
        record.opening = None;
        self.conference_changes.send_replace(());
        Ok(true)
    }

    /// Whether late invites may go out. While the origin is private a keyed
    /// retry is refused, and its invites must not go out another way instead.
    async fn may_invite_late(&self, record: &ConferenceRecord) -> Result<bool, ConferenceError> {
        if record.state == ConferenceState::Adjourned {
            return Ok(false);
        }
        Ok(match &record.origin {
            Some(origin) => !self.is_committee_private(origin).await?,
            None => true,
        })
    }

    /// Finish the writes after a saved creation. The room exists by now, so
    /// an error leaves the outcome open and the rest to a later attempt.
    /// Unless `live`, write nothing and only report.
    async fn finish_creation(
        &self,
        gate: &DecisionGuard,
        record: &mut ConferenceRecord,
        live: bool,
    ) -> Result<Invites, ConferenceError> {
        consequence(async {
            let opened = live && self.settle_opening(record).await?;
            let invites = self.settle_invites(record, true, live).await?;
            if opened || invites.changed {
                self.save_conference(gate, record).await?;
            }
            Ok(invites)
        })
        .await
    }

    /// Invite late seats after another committed change to the room. A
    /// failure stays unmarked for the next attempt and never undoes or
    /// misreports that change.
    async fn settle_late_invites(&self, gate: &DecisionGuard, record: &mut ConferenceRecord) {
        let settled = consequence(async {
            if !self.may_invite_late(record).await? {
                return Ok(None);
            }
            let invites = self.settle_invites(record, false, true).await?;
            if invites.changed {
                self.save_conference(gate, record).await?;
            }
            Ok::<_, ConferenceError>(invites.failure)
        })
        .await;
        if let Ok(Some(ConferenceError::Hub(error))) | Err(ConferenceError::Hub(error)) = settled {
            tracing::warn!(conference = %record.id, "late invites remain unsent: {error}");
        }
    }

    async fn commit_conference_state_note(
        &self,
        gate: &DecisionGuard,
        record: &mut ConferenceRecord,
        body: impl Into<String>,
        to: Vec<Address>,
    ) -> Result<(), ConferenceError> {
        // State notes always describe a transition already in the registry.
        consequence(async {
            if self.settle_opening(record).await? {
                self.save_conference(gate, record).await?;
            }
            self.commit(state_note(record, body, to)).await?;
            Ok(())
        })
        .await
    }

    /// Check a creation request and resolve who is convening. Nothing here
    /// depends on time or on who is online, so a retry gets the same value.
    async fn conference_params(
        &self,
        person: &Name,
        request: CreateConferenceRequest,
    ) -> Result<ConferenceParams, ConferenceError> {
        let topic = request.topic.trim().to_owned();
        if topic.is_empty() {
            return Err(ConferenceError::BadRequest(
                "conference topic cannot be empty".into(),
            ));
        }
        if topic.chars().count() > MAX_TOPIC_CHARS {
            return Err(ConferenceError::BadRequest(format!(
                "conference topic exceeds {MAX_TOPIC_CHARS} characters"
            )));
        }
        if request.seats.is_empty() {
            return Err(ConferenceError::BadRequest(
                "conference must invite at least one seat".into(),
            ));
        }
        let convener = match request.from {
            Some(Address::Senator(senator)) => {
                self.act_as(person, &senator)
                    .await
                    .map_err(|e| ConferenceError::Forbidden(e.to_string()))?;
                Address::Senator(senator)
            }
            Some(other) => {
                return Err(ConferenceError::BadRequest(format!(
                    "conference convener must be senator::<name>, not {other}"
                )));
            }
            None => Address::Senator(
                SenatorName::new(person.clone())
                    .map_err(|e| ConferenceError::BadRequest(e.to_string()))?,
            ),
        };
        let origin = request.review.origin;
        // A room writes to the committees it names.
        let roster = self.roster_now();
        for committee in (request.seats.iter())
            .filter_map(|seat| seat.target.committee())
            .chain(request.linked_threads.iter().map(|link| &link.committee))
            .chain(&origin)
        {
            if !roster.can_read_committee(person, committee) {
                return Err(ConferenceError::Forbidden(format!(
                    "{person} may not use committee {committee}"
                )));
            }
        }
        if let Some(origin) = &origin {
            let private = self.is_committee_private(origin).await?;
            // One answer for both, so that it does not tell them apart.
            if crate::is_conference_stream(origin)
                || !self.committee_exists(origin).await?
                || (private && !self.can_access_committee(person, origin, None).await?)
            {
                return Err(ConferenceError::BadRequest(format!(
                    "unknown convening committee {origin}"
                )));
            }
            if private {
                return Err(ConferenceError::Forbidden(
                    self.locale
                        .pick(
                            "私密委员会不能发起跨委员会会议。",
                            "Private committees cannot convene conferences.",
                        )
                        .to_string(),
                ));
            }
        }
        let mut seen = BTreeSet::new();
        Ok(ConferenceParams {
            convener,
            topic,
            seats: request
                .seats
                .into_iter()
                .map(|seat| seat.target)
                .filter(|target| seen.insert(target.clone()))
                .collect(),
            origin,
            linked_threads: request.linked_threads,
            profile: request.profile.filter(|profile| !profile.trim().is_empty()),
            sla_secs: request.review.sla_secs,
            deadline: request.review.deadline,
        })
    }

    /// Derive the room's defaults once and save it. This is the admission
    /// point: a room that is saved exists, whatever happens next.
    async fn open_conference(
        &self,
        gate: &DecisionGuard,
        id: ConferenceId,
        person: &Name,
        params: ConferenceParams,
        creation: Option<KeyedCreation>,
    ) -> Result<ConferenceRecord, ConferenceError> {
        let roster = self.roster_now();
        let committees = self.committees().await?;
        let mut seats = Vec::with_capacity(params.seats.len());
        for target in &params.seats {
            // Another room is no committee, and its members are its own.
            if let Some(committee) = target.committee()
                && crate::is_conference_stream(committee)
            {
                return Err(ConferenceError::BadRequest(format!(
                    "unknown seat committee {committee}"
                )));
            }
            let seat = self
                .resolve_seat_initial(target, &params.convener, &roster, &committees)
                .await?;
            if let Some(committee) = &seat.committee {
                let private = self.is_committee_private(committee).await?;
                // One answer for both, so that it does not tell them apart.
                if !committees.contains(committee)
                    || (private && !self.can_access_committee(person, committee, None).await?)
                {
                    return Err(ConferenceError::BadRequest(format!(
                        "unknown seat committee {committee}"
                    )));
                }
                if private {
                    return Err(ConferenceError::Forbidden(
                        self.locale
                            .pick(
                                "私密委员会不能参与跨委员会会议。",
                                "Private committees cannot participate in conferences.",
                            )
                            .to_string(),
                    ));
                }
            }
            seats.push(seat);
        }
        let all_seated = seats
            .iter()
            .all(|s| matches!(s.status, SeatStatus::Seated { .. }));
        let created_at = Utc::now();
        let review = crate::conference::ConferenceReview {
            origin: params.origin,
            sla_secs: params.sla_secs,
            deadline: params.deadline,
        };
        let deadline = review
            .due_at(created_at)
            .map_err(|e| ConferenceError::BadRequest(e.into()))?;
        for LinkedThread { committee, .. } in &params.linked_threads {
            // One answer for both, so that it does not tell them apart.
            if !committees.contains(committee) || self.is_committee_private(committee).await? {
                return Err(ConferenceError::BadRequest(format!(
                    "unknown linked committee {committee}"
                )));
            }
        }
        let mut record = ConferenceRecord {
            profile: params.profile,
            deadline,
            origin: review.origin,
            publications: vec![],
            refused: vec![],
            decision_record: None,
            id,
            topic: params.topic,
            convener: params.convener,
            state: if all_seated {
                ConferenceState::InSession
            } else {
                ConferenceState::Convening
            },
            seats,
            linked_threads: params.linked_threads,
            floor: FloorState::default(),
            created_at,
            adjourned_at: None,
            report: None,
            invited_indices: BTreeSet::new(),
            opening: None,
            marks_written_invites: true,
            creation,
        };
        let (topic, id) = (&record.topic, &record.id);
        let opening = if all_seated {
            state_note(
                &record,
                format!("Conference in session: {topic} — senate://conference/{id}"),
                record.push_participants(),
            )
        } else {
            state_note(&record, format!("Conference convened: {topic}"), vec![])
        };
        record.opening = Some(opening.with_id(crate::derived_event_id(&[
            "conference-opening",
            record.id.as_str(),
        ])));
        self.save_conference(gate, &record).await?;
        Ok(record)
    }

    pub(crate) async fn convene_conference(
        &self,
        person: &Name,
        request: CreateConferenceRequest,
    ) -> Result<ConferenceSummary, ConferenceError> {
        let gate = self.conference_lock().await;
        let params = self.conference_params(person, request).await?;
        let mut record = self
            .open_conference(&gate, ConferenceId::fresh(), person, params, None)
            .await?;
        // Without a delivery report, a refused invite can only be an error.
        match self
            .finish_creation(&gate, &mut record, true)
            .await?
            .failure
        {
            Some(error) => Err(error),
            None => Ok(record.summary()),
        }
    }

    /// Create the one conference `key` stands for, or find it and finish
    /// what its creation still owes.
    pub(crate) async fn convene_conference_by_key(
        &self,
        person: &Name,
        key: ConferenceCreateKey,
        request: CreateConferenceRequest,
    ) -> Result<KeyedConference, ConferenceError> {
        let gate = self.conference_lock().await;
        // A retry has to prove the convening session again, like any caller.
        let params = self.conference_params(person, request).await?;
        let creation = KeyedCreation {
            person: person.clone(),
            key,
            params,
        };
        let id = creation.conference_id()?;
        let (mut record, outcome) = match self.load_conference(&id).await {
            Ok(record) => {
                // A replay may have nothing left to write, so no writer
                // would recheck the bearer.
                admit(self).await?;
                // An older server drops `creation` when it rewrites a record.
                // Its room can no longer be matched, so refuse to guess.
                if record.creation.as_ref() != Some(&creation) {
                    return Err(ConferenceError::Conflict(
                        self.locale
                            .pick(
                                "该会议键已绑定其他参数",
                                "this conference key is already bound to different parameters",
                            )
                            .to_string(),
                    ));
                }
                (record, KeyedOutcome::Replayed)
            }
            Err(ConferenceError::NotFound(_)) => {
                let params = creation.params.clone();
                let record = self
                    .open_conference(&gate, id, person, params, Some(creation))
                    .await?;
                (record, KeyedOutcome::Created)
            }
            Err(error) => return Err(error),
        };
        let live = record.state != ConferenceState::Adjourned;
        let delivery = self
            .finish_creation(&gate, &mut record, live)
            .await?
            .into_delivery()?;
        Ok(KeyedConference {
            outcome,
            summary: record.summary(),
            delivery,
        })
    }

    /// Write what the room's creation still owes and nothing else.
    pub(crate) async fn settle_conference_invites(
        &self,
        person: &Name,
        id: &ConferenceId,
    ) -> Result<Vec<SeatDelivery>, ConferenceError> {
        let gate = self.conference_lock().await;
        let mut record = self.load_accessible_conference(id, person).await?;
        // Everything below is a consequence of the saved room, and there may
        // be nothing to write, so this is where the bearer is rechecked.
        admit(self).await?;
        let live = self.may_invite_late(&record).await?;
        self.finish_creation(&gate, &mut record, live)
            .await?
            .into_delivery()
    }

    pub(crate) async fn list_conferences(
        &self,
        person: &Name,
    ) -> Result<ConferenceList, ConferenceError> {
        let _guard = self.conference_gate.lock().await;
        let roster = self.roster_now();
        let entries = self
            .store
            .registry(CONFERENCE_KEY_PREFIX)
            .await
            .map_err(log_error)?;
        let mut conferences = Vec::new();
        for (_, value) in entries {
            let record = deserialize_record(value)?;
            if self
                .can_person_access_conference(&record, person, &roster)
                .await?
            {
                conferences.push(record.summary());
            }
        }
        conferences.sort_by_key(|a| std::cmp::Reverse(a.created_at));
        Ok(ConferenceList { conferences })
    }

    pub(crate) async fn get_conference(
        &self,
        person: &Name,
        id: &ConferenceId,
    ) -> Result<ConferenceDetail, ConferenceError> {
        let _guard = self.conference_gate.lock().await;
        let record = self.load_accessible_conference(id, person).await?;
        let events = self
            .read(
                &record.id.as_committee_id(),
                Default::default(),
                CONFERENCE_READ_LIMIT,
            )
            .await?;
        Ok(ConferenceDetail {
            summary: record.summary(),
            events,
        })
    }
}

impl ServerHub {
    pub(crate) fn conference_changes(&self) -> tokio::sync::watch::Receiver<()> {
        self.conference_changes.subscribe()
    }

    pub(crate) async fn conference_subscriptions(
        &self,
        person: &Name,
        senator: &SenatorName,
    ) -> Result<Vec<ConferenceSubscription>, HubError> {
        let roster = self.roster_now();
        if !person_controls_senator(&roster, person, senator) {
            return Ok(vec![]);
        }
        let mut subscriptions = Vec::new();
        for (_, value) in self
            .store
            .registry(CONFERENCE_KEY_PREFIX)
            .await
            .map_err(log_error)?
        {
            let record = deserialize_record(value)?;
            if record.participates(senator) {
                let end = if record.state == ConferenceState::Adjourned
                    && record.publications.is_empty()
                {
                    Some(self.head(&record.id.as_committee_id()).await?)
                } else {
                    None
                };
                subscriptions.push(ConferenceSubscription { id: record.id, end });
            }
        }
        Ok(subscriptions)
    }
}

#[cfg(feature = "host")]
impl ServerHub {
    pub(crate) async fn authorize_conference_stream(
        &self,
        person: &Name,
        id: &ConferenceId,
        senator: Option<&SenatorName>,
    ) -> Result<(), ConferenceError> {
        let _guard = self.conference_gate.lock().await;
        let record = self.load_conference_for(id, person).await?;
        let roster = self.roster_now();
        let allowed = match senator {
            Some(senator) => {
                person_controls_senator(&roster, person, senator) && record.participates(senator)
            }
            None => {
                self.can_person_access_conference(&record, person, &roster)
                    .await?
            }
        };
        if !allowed {
            return Err(ConferenceError::Forbidden(format!(
                "{person} has no access to the requested seat in conference {id}"
            )));
        }
        Ok(())
    }

    pub(crate) async fn rsvp_conference(
        &self,
        person: &Name,
        id: &ConferenceId,
        action: ConferenceRsvpAction,
    ) -> Result<ConferenceSummary, ConferenceError> {
        let gate = self.conference_lock().await;
        let mut record = self.load_conference_for(id, person).await?;
        let roster = self.roster_now();

        let requested_target = match &action {
            ConferenceRsvpAction::Attend { target, .. } => target.as_ref(),
            ConferenceRsvpAction::Delegate { target, .. } => target.as_ref(),
        };

        let mut matched = None;
        for (idx, seat) in record.seats.iter().enumerate() {
            if let Some(t) = requested_target
                && &seat.target != t
            {
                continue;
            }
            if !self.can_person_access_seat(seat, person, &roster).await? {
                continue;
            }
            // Looked up once: the office can change hands at any time.
            let holder = self.resolve_seat_holder(seat, &roster).await?;
            if record.state == ConferenceState::Adjourned
                || !left_office(seat, holder.as_ref(), person, &roster)
            {
                matched = Some((idx, holder));
                break;
            }
        }

        let Some((idx, holder)) = matched else {
            return Err(ConferenceError::Forbidden(format!(
                "{person} does not hold an invited seat matching this RSVP on conference {id}"
            )));
        };

        if record.state == ConferenceState::Adjourned {
            return Err(ConferenceError::Conflict(format!(
                "conference {id} is already adjourned"
            )));
        }

        let previous = record.seats[idx].status.clone();
        let seat_target = record.seats[idx].target.clone();
        let seat_committee = record.seats[idx].committee.clone();

        let note_body = match action {
            ConferenceRsvpAction::Attend { participant, .. } => {
                let participant_addr = match participant {
                    Some(Address::Senator(s)) => {
                        self.act_as(person, &s)
                            .await
                            .map_err(|e| ConferenceError::Forbidden(e.to_string()))?;
                        Address::Senator(s)
                    }
                    Some(other) => {
                        return Err(ConferenceError::BadRequest(format!(
                            "participant must be senator::<name>, not {other}"
                        )));
                    }
                    None => holder.unwrap_or_else(|| {
                        Address::Senator(
                            SenatorName::new(person.clone()).expect("person Name is SenatorName"),
                        )
                    }),
                };
                if let Some(s) = actor_senator(&participant_addr) {
                    self.act_as(person, s)
                        .await
                        .map_err(|e| ConferenceError::Forbidden(e.to_string()))?;
                }
                record.seats[idx].status = SeatStatus::Seated {
                    participant: participant_addr.clone(),
                    delegated_by: None,
                    ephemeral: false,
                };
                format!("{participant_addr} attended seat {seat_target}")
            }
            ConferenceRsvpAction::Delegate {
                senator,
                delegated_by,
                brief,
                ephemeral,
                ..
            } => {
                let Address::Senator(ref del_name) = senator else {
                    return Err(ConferenceError::BadRequest(format!(
                        "delegate senator must be senator::<name>, not {senator}"
                    )));
                };
                self.act_as(person, del_name)
                    .await
                    .map_err(|e| ConferenceError::Forbidden(e.to_string()))?;
                let delegator = match delegated_by {
                    Some(addr) => {
                        if !person_controls_address(&roster, person, &addr) {
                            return Err(ConferenceError::Forbidden(format!(
                                "{person} cannot delegate on behalf of {addr}"
                            )));
                        }
                        addr
                    }
                    // An agent named in the invite can have another owner by now.
                    None => holder
                        .filter(|holder| person_controls_address(&roster, person, holder))
                        .unwrap_or_else(|| {
                            Address::Senator(
                                SenatorName::new(person.clone())
                                    .expect("person Name is SenatorName"),
                            )
                        }),
                };
                record.seats[idx].status = SeatStatus::Seated {
                    participant: senator.clone(),
                    delegated_by: Some(delegator.clone()),
                    ephemeral,
                };

                // Scoped delegation context: only this seat's own committee brief, never unrelated logs.
                let committee_context = match seat_committee.as_ref() {
                    // Everyone in the room reads this.
                    Some(c)
                        if self.out_of_reach(&record, c).await?.is_some()
                            || !roster.can_read_committee(person, c) =>
                    {
                        None
                    }
                    Some(c) => match self.brief(c).await {
                        Ok(b) => Some(format!(
                            "committee `{}` brief: {} open questions, {} decisions",
                            c,
                            b.open_questions.len(),
                            b.decisions.len()
                        )),
                        Err(_) => Some(format!("committee `{}`", c)),
                    },
                    None => None,
                };
                let mut lines = vec![format!(
                    "{delegator} delegated seat {seat_target} to {senator}{} (topic: {})",
                    if ephemeral { " [ephemeral]" } else { "" },
                    record.topic
                )];
                if let Some(note) = brief.filter(|s| !s.trim().is_empty()) {
                    lines.push(format!("delegation brief: {}", note.trim()));
                }
                if let Some(ctx) = committee_context {
                    lines.push(format!("scoped context: {ctx}"));
                }
                lines.join(" | ")
            }
        };

        let all_seated = !record.seats.is_empty()
            && record
                .seats
                .iter()
                .all(|s| matches!(s.status, SeatStatus::Seated { .. }));
        let transitioned = if record.state == ConferenceState::Convening && all_seated {
            record.state = ConferenceState::InSession;
            true
        } else {
            false
        };

        let changed = previous != record.seats[idx].status;
        let mut seat_update = Vec::new();
        if changed
            && !transitioned
            && let SeatStatus::Seated { participant, .. } = &record.seats[idx].status
        {
            seat_update.extend(
                record
                    .push_participants()
                    .into_iter()
                    .filter(|a| a != participant),
            );
        }
        self.save_conference(&gate, &record).await?;
        if changed {
            self.conference_changes.send_replace(());
        }
        self.commit_conference_state_note(&gate, &mut record, note_body, seat_update)
            .await?;

        if transitioned {
            let seated_targets = record.push_participants();
            let session_msg = format!(
                "Conference in session (quorum reached): {} — senate://conference/{}",
                record.topic, record.id
            );
            self.commit_conference_state_note(&gate, &mut record, session_msg, seated_targets)
                .await?;
        }

        self.settle_late_invites(&gate, &mut record).await;
        self.conclude(gate, record).await
    }

    pub(crate) async fn start_conference(
        &self,
        person: &Name,
        id: &ConferenceId,
    ) -> Result<ConferenceSummary, ConferenceError> {
        let gate = self.conference_lock().await;
        let mut record = self.load_conference_for(id, person).await?;
        let roster = self.roster_now();
        if !person_controls_address(&roster, person, &record.convener) {
            return Err(ConferenceError::Forbidden(format!(
                "only the convener ({}) may start conference {id} early",
                record.convener
            )));
        }
        if record.state == ConferenceState::Adjourned {
            return Err(ConferenceError::Conflict(format!(
                "conference {id} is already adjourned"
            )));
        }
        if record.state == ConferenceState::InSession {
            // Nothing to store, so no save rechecks the bearer.
            admit(self).await?;
            return self.conclude(gate, record).await;
        }
        record.state = ConferenceState::InSession;
        self.save_conference(&gate, &record).await?;

        let seated_targets = record.push_participants();
        let note = format!(
            "Conference started by convener (bypassing absent/pending seats): {} — senate://conference/{}",
            record.topic, record.id
        );
        self.commit_conference_state_note(&gate, &mut record, note, seated_targets)
            .await?;
        self.settle_late_invites(&gate, &mut record).await;
        self.conclude(gate, record).await
    }

    /// `ops::conference::post_event` has checked what `request` claims.
    pub(crate) async fn post_conference_event(
        &self,
        person: &Name,
        id: &ConferenceId,
        request: PostConferenceEventRequest,
    ) -> Result<PostConferenceEventResponse, ConferenceError> {
        let gate = self.conference_lock().await;
        let mut record = self.load_conference_for(id, person).await?;
        match record.state {
            ConferenceState::Adjourned => {
                return Err(ConferenceError::Conflict(format!(
                    "conference {id} is adjourned and read-only"
                )));
            }
            ConferenceState::Convening => {
                return Err(ConferenceError::Conflict(format!(
                    "conference {id} is still convening; reach quorum or start first"
                )));
            }
            ConferenceState::InSession => {}
        }

        let Address::Senator(ref sender_name) = request.from else {
            return Err(ConferenceError::Forbidden(format!(
                "conference messages must be posted by senator::<name>, not {}",
                request.from
            )));
        };
        self.act_as(person, sender_name)
            .await
            .map_err(|e| ConferenceError::Forbidden(e.to_string()))?;

        if !record.participates(sender_name) {
            return Err(ConferenceError::Forbidden(format!(
                "{} does not hold an active seat in conference {id}",
                request.from
            )));
        }

        if request.body.trim().is_empty() {
            return Err(ConferenceError::BadRequest(
                "conference message body cannot be empty".into(),
            ));
        }

        let roster = self.roster_now();
        let from_is_human = roster.is_person(sender_name);

        let seated_agents: Vec<_> = record
            .push_participants()
            .into_iter()
            .filter(|participant| actor_senator(participant).is_some_and(|s| !roster.is_person(s)))
            .collect();

        let mentioned = extract_mentions(
            &self.senate_path(),
            &request.body,
            &request.to,
            &seated_agents,
        );
        let push_targets =
            record
                .floor
                .advance(&request.from, from_is_human, &mentioned, &seated_agents);

        let kind = request.kind.unwrap_or(Kind::Note);
        let mut new_event = NewEvent::new(
            record.id.as_committee_id(),
            kind,
            request.from.clone(),
            request.body,
        );
        new_event.to = request.to;
        new_event.meta = request.meta;
        new_event
            .meta
            .insert(meta::CONFERENCE_ID.to_owned(), json!(record.id));
        new_event
            .meta
            .insert(PUSH_TARGETS.into(), json!(push_targets));
        check_may_change_state(&new_event).map_err(ConferenceError::BadRequest)?;

        self.settle_opening(&mut record).await?;
        let appended = self.commit(new_event).await?;
        // The guarded message append already admitted this floor update.
        consequence(self.save_conference(&gate, &record)).await?;
        self.settle_late_invites(&gate, &mut record).await;

        Ok(PostConferenceEventResponse {
            event: appended.event,
            duplicate: appended.duplicate,
            floor: record.floor,
            push_targets,
        })
    }

    pub(crate) async fn adjourn_conference(
        &self,
        person: &Name,
        id: &ConferenceId,
        mut request: AdjournConferenceRequest,
    ) -> Result<ConferenceSummary, ConferenceError> {
        let gate = self.conference_lock().await;
        let mut record = self.load_conference_for(id, person).await?;
        let roster = self.roster_now();
        if !self
            .can_person_access_conference(&record, person, &roster)
            .await?
        {
            return Err(ConferenceError::Forbidden(format!(
                "{person} is not a participant in conference {id}"
            )));
        }
        if record.state == ConferenceState::Adjourned {
            if record.publications.is_empty() && record.refused.is_empty() {
                return Err(ConferenceError::Conflict(format!(
                    "conference {id} is already adjourned"
                )));
            }
            // The stored adjournment stands. A person who asks again has
            // what a committee refused tried once more, which the server
            // does not do by itself. That needs fresh authority.
            admit(self).await?;
            if !record.refused.is_empty() {
                let refused = std::mem::take(&mut record.refused);
                record
                    .publications
                    .extend(refused.into_iter().map(|refused| refused.event));
                self.save_conference(&gate, &record).await?;
            }
            return self.conclude(gate, record).await;
        }

        let actor = self.review_actor(person, request.from.take()).await?;

        self.close_conference(&mut record, &actor, request, &roster)
            .await?;
        self.save_conference(&gate, &record).await?;
        self.conclude(gate, record).await
    }

    /// Let go of the gate, then finish what the room owes: the adjournment
    /// that every seat's approval decided, and the records of an
    /// adjournment. The answer is the room as stored after that.
    async fn conclude(
        &self,
        gate: DecisionGuard,
        record: ConferenceRecord,
    ) -> Result<ConferenceSummary, ConferenceError> {
        if !record.owes(Utc::now()) {
            return Ok(record.summary());
        }
        // Never wait for the closings lock while holding a gate.
        let turn = self.closings.take();
        drop(gate);
        let settled = self.settle_room(&record.id, turn).await;
        if !matches!(settled, Ok((_, None))) {
            // The task takes it from here.
            self.mark_room(&record.id);
        }
        match settled? {
            (summary, None) => Ok(summary),
            (_, Some(unknown)) => Err(unknown.into()),
        }
    }

    /// Decide the adjournment in `record`: the end, the report, and every
    /// event it owes. Nothing is stored or written here.
    async fn close_conference(
        &self,
        record: &mut ConferenceRecord,
        actor: &Address,
        request: AdjournConferenceRequest,
        roster: &Roster,
    ) -> Result<(), ConferenceError> {
        // Closing ends the creation: an opening still owed goes out first
        // with the publications, and unsent invites are dropped.
        record.publications.extend(record.opening.take());
        if let Some(event) = record.decision_record(
            actor,
            &request.decision,
            &request.summary,
            roster,
            self.locale(),
        )? {
            record.publications.push(event);
        }
        let report = ConferenceReport {
            summary: request.summary,
            decisions: request.decisions,
            action_items: request.action_items,
        };
        report.check().map_err(ConferenceError::BadRequest)?;

        let participants = record.push_participants();
        let committees = self.committees().await?;
        let mut committee_targets = Vec::new();
        let mut permanent = BTreeSet::from([record.convener.clone()]);
        let mut ephemeral_delegates = BTreeSet::new();

        for seat in &record.seats {
            if let SeatStatus::Seated {
                participant,
                delegated_by,
                ephemeral,
            } = &seat.status
            {
                permanent.extend(delegated_by.iter().cloned());
                if *ephemeral {
                    ephemeral_delegates.insert(participant.clone());
                } else {
                    permanent.insert(participant.clone());
                }
            }
            if let Some(committee) = &seat.committee
                && committees.contains(committee)
                && !committee_targets.iter().any(|(c, _)| c == committee)
            {
                let chair = self.chair(committee).await?.chair.map(Address::Senator);
                permanent.extend(chair.iter().cloned());
                committee_targets.push((committee.clone(), chair));
            }
        }

        let payload = ConferenceReportPayload {
            conference_id: record.id.clone(),
            topic: record.topic.clone(),
            convener: record.convener.clone(),
            participants: participants.clone(),
            report: report.clone(),
            ephemeral_delegates: ephemeral_delegates
                .difference(&permanent)
                .cloned()
                .collect(),
        };
        let payload_json =
            serde_json::to_value(&payload).map_err(|e| HubError::Other(Box::new(e)))?;

        record.state = ConferenceState::Adjourned;
        record.adjourned_at = Some(Utc::now());
        record.report = Some(report.clone());

        let mut report_body = format!(
            "Conference adjourned ({}) by {}: {}",
            record.topic, actor, report.summary
        );
        for decision in &report.decisions {
            report_body.push_str("\n- ");
            report_body.push_str(decision);
        }
        record.publications.push(
            NewEvent::new(
                record.id.as_committee_id(),
                Kind::Note,
                Address::Speaker,
                report_body.clone(),
            )
            .with_to(payload.participants.clone())
            .with_meta(meta::CONFERENCE_STATE, json!(record.state))
            .with_meta(meta::CONFERENCE_ID, json!(record.id))
            .with_meta(meta::CONFERENCE_REPORT, payload_json.clone()),
        );

        for (committee, recipient) in committee_targets {
            let mut note =
                NewEvent::new(committee, Kind::Note, Address::Speaker, report_body.clone())
                    .with_meta(meta::CONFERENCE_ID, json!(record.id))
                    .with_meta(meta::CONFERENCE_REPORT, payload_json.clone());
            if let Some(r) = recipient {
                // Keep the addressed write-back for older clients. Current
                // daemon sessions get the canonical copy from the room.
                if participants.contains(&r) && r.as_senator().is_some_and(|s| !roster.is_person(s))
                {
                    note = note.with_meta(PUSH_TARGETS, json!([r]));
                }
                note = note.with_to(vec![r]);
            }
            record.publications.push(note);
        }

        for linked in &record.linked_threads {
            let note = NewEvent::new(
                linked.committee.clone(),
                Kind::Note,
                Address::Speaker,
                report_body.clone(),
            )
            .in_thread(linked.root)
            .with_meta(meta::CONFERENCE_ID, json!(record.id))
            .with_meta(meta::CONFERENCE_REPORT, payload_json.clone());
            record.publications.push(note);
        }

        Ok(())
    }
}
