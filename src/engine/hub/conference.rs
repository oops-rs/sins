//! Server-side persistence, ACLs, write-back, and anti-loop floor enforcement
//! for cross-committee multi-party conferences.

#[cfg(feature = "host")]
mod review;

use std::collections::BTreeSet;

use crate::conference::{
    ConferenceId, ConferenceReport, ConferenceState, ConferenceSubscription, FloorState,
    InvitedSeat, LinkedThread, SeatStatus,
};
use crate::{Address, CommitteeId, HubError, Name, NewEvent, Roster, SenatorName};
#[cfg(feature = "host")]
use crate::{
    Kind, Locator,
    conference::{
        AdjournConferenceRequest, ConferenceDetail, ConferenceInvitePayload, ConferenceList,
        ConferenceReportPayload, ConferenceRsvpAction, ConferenceSummary, CreateConferenceRequest,
        MAX_TOPIC_CHARS, PUSH_TARGETS, PostConferenceEventRequest, PostConferenceEventResponse,
        Stance,
    },
    engine::{
        auth::{admit, consequence},
        rules::{SPEAKER_KEYS, check_may_change_state},
    },
    mention::Mention,
    meta,
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
#[cfg(feature = "host")]
use serde_json::json;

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
    // Persist the publication intent with the close. Appending by event ID is idempotent.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    publications: Vec<NewEvent>,
    #[serde(default)]
    decision_record: Option<crate::conference::DecisionReference>,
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
        }
    }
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
    senator.as_str() == person.as_str() || roster.owner_of(senator) == Some(person)
}

#[cfg(feature = "host")]
fn person_controls_address(roster: &Roster, person: &Name, addr: &Address) -> bool {
    actor_senator(addr).is_some_and(|s| person_controls_senator(roster, person, s))
}

#[cfg(feature = "host")]
fn extract_mentions(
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
        } else if let Mention::Locator(locator) = found.mention {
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
            return Err(ConferenceError::NotFound(format!(
                "no such conference {id}"
            )));
        };
        deserialize_record(val).map_err(Into::into)
    }

    async fn save_conference(&self, record: &ConferenceRecord) -> Result<(), ConferenceError> {
        let val = serde_json::to_value(record).map_err(|e| HubError::Other(Box::new(e)))?;
        // For registry-first transitions this is the admission point. Once
        // saved, completing the transition belongs to the server.
        admit(self).await?;
        self.store
            .put_registry(&registry_key(&record.id), Some(val))
            .await
            .map_err(log_error)?;
        Ok(())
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
    ) -> Result<(InvitedSeat, Option<Address>), ConferenceError> {
        match locator.address() {
            Address::Chair => {
                let Some(committee) = locator.committee().cloned() else {
                    return Err(ConferenceError::BadRequest(format!(
                        "chair seat must name a committee: {locator}"
                    )));
                };
                if !self
                    .store
                    .committees()
                    .await
                    .map_err(log_error)?
                    .contains(&committee)
                {
                    return Ok((
                        InvitedSeat {
                            target: locator.clone(),
                            signoffs: vec![],
                            committee: Some(committee),
                            status: SeatStatus::Absent,
                        },
                        None,
                    ));
                }
                let info = self.chair(&committee).await?;
                let Some(chair_senator) = info.chair else {
                    return Ok((
                        InvitedSeat {
                            target: locator.clone(),
                            signoffs: vec![],
                            committee: Some(committee),
                            status: SeatStatus::Absent,
                        },
                        None,
                    ));
                };
                let chair_addr = Address::Senator(chair_senator.clone());
                let online = roster.is_person(&chair_senator)
                    || self.presence.is_connected(&committee, &chair_senator);
                let status = if online {
                    SeatStatus::Pending
                } else {
                    SeatStatus::Absent
                };
                Ok((
                    InvitedSeat {
                        target: locator.clone(),
                        signoffs: vec![],
                        committee: Some(committee),
                        status,
                    },
                    online.then_some(chair_addr),
                ))
            }
            Address::Senator(senator) => {
                if !roster.knows(senator) {
                    return Err(ConferenceError::BadRequest(format!(
                        "{locator} is not a known senator in this Senate"
                    )));
                }
                let committee = locator.committee().cloned();
                let addr = Address::Senator(senator.clone());
                if &addr == convener {
                    return Ok((
                        InvitedSeat {
                            target: locator.clone(),
                            signoffs: vec![],
                            committee,
                            status: SeatStatus::Seated {
                                participant: addr,
                                delegated_by: None,
                                ephemeral: false,
                            },
                        },
                        None,
                    ));
                }
                let online = if roster.is_person(senator) {
                    true
                } else if let Some(ref c) = committee {
                    self.presence.is_connected(c, senator)
                } else {
                    self.agent_connected_anywhere(senator).await?
                };
                let status = if online {
                    SeatStatus::Pending
                } else {
                    SeatStatus::Absent
                };
                Ok((
                    InvitedSeat {
                        target: locator.clone(),
                        signoffs: vec![],
                        committee,
                        status,
                    },
                    online.then_some(addr),
                ))
            }
            _ => Err(ConferenceError::BadRequest(format!(
                "conference seats must name <committee>::chair or senator::<name>: {locator}"
            ))),
        }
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

    async fn send_committee_invite(
        &self,
        committee: &CommitteeId,
        recipient: &Address,
        record: &ConferenceRecord,
        target: &Locator,
    ) -> Result<(), ConferenceError> {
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
        let event = NewEvent::new(committee.clone(), Kind::Note, Address::Speaker, body)
            .with_to(vec![recipient.clone()])
            .with_meta(meta::CONFERENCE_ID, json!(record.id))
            .with_meta(meta::CONFERENCE_INVITE, invite_json);
        self.commit(event).await?;
        Ok(())
    }

    async fn refresh_absent_seats(
        &self,
        record: &mut ConferenceRecord,
    ) -> Result<bool, ConferenceError> {
        if record.state != ConferenceState::Convening {
            return Ok(false);
        }
        let roster = self.roster_now();
        let mut changed = false;
        let mut pending_invites: Vec<(usize, CommitteeId, Address, Locator)> = Vec::new();
        for idx in 0..record.seats.len() {
            if !matches!(record.seats[idx].status, SeatStatus::Absent) {
                continue;
            }
            let target = record.seats[idx].target.clone();
            let seat_committee = record.seats[idx].committee.clone();
            let (refreshed, notify_target) = match target.address() {
                Address::Chair => {
                    let Some(ref committee) = seat_committee else {
                        continue;
                    };
                    if !self
                        .store
                        .committees()
                        .await
                        .map_err(log_error)?
                        .contains(committee)
                    {
                        continue;
                    }
                    let Some(chair_senator) = self.chair(committee).await?.chair else {
                        continue;
                    };
                    let online = roster.is_person(&chair_senator)
                        || self.presence.is_connected(committee, &chair_senator);
                    (online, online.then_some(Address::Senator(chair_senator)))
                }
                Address::Senator(senator) => {
                    if !roster.knows(senator) {
                        continue;
                    }
                    let online = if roster.is_person(senator) {
                        true
                    } else if let Some(ref c) = seat_committee {
                        self.presence.is_connected(c, senator)
                    } else {
                        self.agent_connected_anywhere(senator).await?
                    };
                    (online, online.then_some(Address::Senator(senator.clone())))
                }
                _ => (false, None),
            };
            if refreshed {
                record.seats[idx].status = SeatStatus::Pending;
                changed = true;
                if !record.invited_indices.contains(&idx)
                    && let (Some(committee), Some(recipient)) = (seat_committee, notify_target)
                {
                    pending_invites.push((idx, committee, recipient, target));
                }
            }
        }
        let mut invites = pending_invites.into_iter();
        if let Some((idx, committee, recipient, target)) = invites.next() {
            // The first invite goes through the guarded writer. Finish the
            // refresh without rechecking its caller between durable effects.
            self.send_committee_invite(&committee, &recipient, record, &target)
                .await?;
            record.invited_indices.insert(idx);
            consequence(async {
                for (idx, committee, recipient, target) in invites {
                    self.send_committee_invite(&committee, &recipient, record, &target)
                        .await?;
                    record.invited_indices.insert(idx);
                }
                self.save_conference(record).await
            })
            .await?;
        } else if changed {
            self.save_conference(record).await?;
        }
        Ok(changed)
    }

    async fn commit_conference_state_note(
        &self,
        record: &ConferenceRecord,
        body: impl Into<String>,
        to: Vec<Address>,
        extra_meta: Option<(&str, serde_json::Value)>,
    ) -> Result<(), ConferenceError> {
        let state_val =
            serde_json::to_value(record.state).map_err(|e| HubError::Other(Box::new(e)))?;
        let mut event = NewEvent::new(
            record.id.as_committee_id(),
            Kind::Note,
            Address::Speaker,
            body,
        )
        .with_to(to)
        .with_meta(meta::CONFERENCE_ID, json!(record.id))
        .with_meta(meta::CONFERENCE_STATE, state_val);
        if let Some((k, v)) = extra_meta {
            event = event.with_meta(k, v);
        }
        // State notes always describe a transition already in the registry.
        consequence(self.commit(event)).await?;
        Ok(())
    }

    pub(crate) async fn convene_conference(
        &self,
        person: &Name,
        request: CreateConferenceRequest,
    ) -> Result<ConferenceSummary, ConferenceError> {
        let _guard = self.conference_gate.lock().await;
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
            Some(Address::Senator(ref senator)) => {
                self.act_as(person, senator)
                    .await
                    .map_err(|e| ConferenceError::Forbidden(e.to_string()))?;
                Address::Senator(senator.clone())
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

        let roster = self.roster_now();
        let id = ConferenceId::fresh();
        let mut seats = Vec::with_capacity(request.seats.len());
        let mut pending_invites: Vec<(usize, CommitteeId, Address, Locator)> = Vec::new();
        let mut seen_targets = BTreeSet::new();

        for input in request.seats {
            let key = input.target.to_string();
            if !seen_targets.insert(key) {
                continue;
            }
            let (seat, notify_recipient) = self
                .resolve_seat_initial(&input.target, &convener, &roster)
                .await?;
            if let Some(committee) = &seat.committee
                && self
                    .is_committee_private(committee)
                    .await
                    .map_err(ConferenceError::Hub)?
            {
                return Err(ConferenceError::Forbidden(
                    self.locale
                        .pick(
                            "私密委员会不能参与跨委员会会议。",
                            "Private committees cannot participate in conferences.",
                        )
                        .to_string(),
                ));
            }
            let idx = seats.len();
            if matches!(seat.status, SeatStatus::Pending)
                && let (Some(committee), Some(recipient)) =
                    (seat.committee.clone(), notify_recipient)
            {
                pending_invites.push((idx, committee, recipient, seat.target.clone()));
            }
            seats.push(seat);
        }

        let all_seated = seats
            .iter()
            .all(|s| matches!(s.status, SeatStatus::Seated { .. }));
        let initial_state = if all_seated {
            ConferenceState::InSession
        } else {
            ConferenceState::Convening
        };

        let created_at = Utc::now();
        let deadline = request
            .review
            .due_at(created_at)
            .map_err(|e| ConferenceError::BadRequest(e.into()))?;
        if let Some(origin) = &request.review.origin
            && !self.committees().await?.contains(origin)
        {
            return Err(ConferenceError::BadRequest(format!(
                "unknown convening committee {origin}"
            )));
        }
        let mut record = ConferenceRecord {
            profile: request.profile.filter(|profile| !profile.trim().is_empty()),
            deadline,
            origin: request.review.origin,
            publications: vec![],
            decision_record: None,
            id: id.clone(),
            topic: topic.clone(),
            convener: convener.clone(),
            state: initial_state,
            seats,
            linked_threads: request.linked_threads,
            floor: FloorState::default(),
            created_at,
            adjourned_at: None,
            report: None,
            invited_indices: pending_invites.iter().map(|(i, ..)| *i).collect(),
        };

        self.save_conference(&record).await?;
        let state_msg = if initial_state == ConferenceState::InSession {
            format!("Conference in session: {topic} — senate://conference/{id}")
        } else {
            format!("Conference convened: {topic}")
        };
        let targets = if initial_state == ConferenceState::InSession {
            record.push_participants()
        } else {
            vec![]
        };
        self.commit_conference_state_note(&record, state_msg, targets, None)
            .await?;
        self.conference_changes.send_replace(());

        consequence(async {
            for (_, committee, recipient, target) in pending_invites {
                self.send_committee_invite(&committee, &recipient, &record, &target)
                    .await?;
            }
            // Keep record fresh if committees just materialized.
            self.refresh_absent_seats(&mut record).await
        })
        .await?;
        Ok(record.summary())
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
            let mut record = deserialize_record(value)?;
            let _ = self.refresh_absent_seats(&mut record).await?;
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
        let roster = self.roster_now();
        let mut record = self.load_conference(id).await?;
        let _ = self.refresh_absent_seats(&mut record).await?;
        if !self
            .can_person_access_conference(&record, person, &roster)
            .await?
        {
            return Err(ConferenceError::Forbidden(format!(
                "{person} is not a participant in conference {id}"
            )));
        }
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
        let record = self.load_conference(id).await?;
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
        let _guard = self.conference_gate.lock().await;
        let mut record = self.load_conference(id).await?;
        let _ = self.refresh_absent_seats(&mut record).await?;
        let roster = self.roster_now();

        let requested_target = match &action {
            ConferenceRsvpAction::Attend { target, .. } => target.as_ref(),
            ConferenceRsvpAction::Delegate { target, .. } => target.as_ref(),
        };

        let mut matched_idx = None;
        for (idx, seat) in record.seats.iter().enumerate() {
            if let Some(t) = requested_target
                && &seat.target != t
            {
                continue;
            }
            if self.can_person_access_seat(seat, person, &roster).await? {
                matched_idx = Some(idx);
                break;
            }
        }

        let Some(idx) = matched_idx else {
            return Err(ConferenceError::Forbidden(format!(
                "{person} does not hold an invited seat matching this RSVP on conference {id}"
            )));
        };

        if record.state == ConferenceState::Adjourned {
            if !record.publications.is_empty() {
                return self.resume_adjournment(&mut record).await;
            }
            return Err(ConferenceError::Conflict(format!(
                "conference {id} is already adjourned"
            )));
        }

        let previous = record.seats[idx].status.clone();
        let seat_target = record.seats[idx].target.clone();
        let seat_committee = record.seats[idx].committee.clone();
        let holder = self
            .resolve_seat_holder(&record.seats[idx], &roster)
            .await?;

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
                    None => holder.unwrap_or_else(|| {
                        Address::Senator(
                            SenatorName::new(person.clone()).expect("person Name is SenatorName"),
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
        self.save_conference(&record).await?;
        if changed {
            self.conference_changes.send_replace(());
        }
        self.commit_conference_state_note(&record, note_body, seat_update, None)
            .await?;

        if transitioned {
            let seated_targets = record.push_participants();
            let session_msg = format!(
                "Conference in session (quorum reached): {} — senate://conference/{}",
                record.topic, record.id
            );
            self.commit_conference_state_note(&record, session_msg, seated_targets, None)
                .await?;
        }

        consequence(self.maybe_auto_adjourn(&mut record, &roster)).await
    }

    pub(crate) async fn start_conference(
        &self,
        person: &Name,
        id: &ConferenceId,
    ) -> Result<ConferenceSummary, ConferenceError> {
        let _guard = self.conference_gate.lock().await;
        let mut record = self.load_conference(id).await?;
        let roster = self.roster_now();
        if !person_controls_address(&roster, person, &record.convener) {
            return Err(ConferenceError::Forbidden(format!(
                "only the convener ({}) may start conference {id} early",
                record.convener
            )));
        }
        if record.state == ConferenceState::Adjourned {
            if !record.publications.is_empty() {
                return self.resume_adjournment(&mut record).await;
            }
            return Err(ConferenceError::Conflict(format!(
                "conference {id} is already adjourned"
            )));
        }
        if record.state == ConferenceState::InSession {
            return self.maybe_auto_adjourn(&mut record, &roster).await;
        }
        record.state = ConferenceState::InSession;
        self.save_conference(&record).await?;

        let seated_targets = record.push_participants();
        self.commit_conference_state_note(
            &record,
            format!(
                "Conference started by convener (bypassing absent/pending seats): {} — senate://conference/{}",
                record.topic, record.id
            ),
            seated_targets,
            None,
        )
        .await?;
        consequence(self.maybe_auto_adjourn(&mut record, &roster)).await
    }

    pub(crate) async fn post_conference_event(
        &self,
        person: &Name,
        id: &ConferenceId,
        request: PostConferenceEventRequest,
    ) -> Result<PostConferenceEventResponse, ConferenceError> {
        let _guard = self.conference_gate.lock().await;
        let mut record = self.load_conference(id).await?;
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

        let mentioned = extract_mentions(&request.body, &request.to, &seated_agents);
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
        for (k, v) in request.meta {
            if SPEAKER_KEYS.contains(&k.as_str())
                || matches!(
                    k.as_str(),
                    meta::CONFERENCE_ID
                        | meta::CONFERENCE_INVITE
                        | meta::CONFERENCE_DECISION
                        | meta::CONFERENCE_REPORT
                        | meta::CONFERENCE_STATE
                        | PUSH_TARGETS
                )
            {
                return Err(ConferenceError::Forbidden(format!(
                    "meta.{k} is reserved for the server"
                )));
            }
            new_event.meta.insert(k, v);
        }
        new_event
            .meta
            .insert(meta::CONFERENCE_ID.to_owned(), json!(record.id));
        new_event
            .meta
            .insert(PUSH_TARGETS.into(), json!(push_targets));
        check_may_change_state(&new_event).map_err(ConferenceError::BadRequest)?;

        let appended = self.commit(new_event).await?;
        // The guarded message append already admitted this floor update.
        consequence(self.save_conference(&record)).await?;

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
        let _guard = self.conference_gate.lock().await;
        let mut record = self.load_conference(id).await?;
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
            if !record.publications.is_empty() {
                return self.resume_adjournment(&mut record).await;
            }
            return Err(ConferenceError::Conflict(format!(
                "conference {id} is already adjourned"
            )));
        }

        let actor = self.review_actor(person, request.from.take()).await?;

        self.close_conference(&mut record, &actor, request, &roster)
            .await
    }

    async fn resume_adjournment(
        &self,
        record: &mut ConferenceRecord,
    ) -> Result<ConferenceSummary, ConferenceError> {
        // A retry needs fresh authority to trigger replay. The saved close
        // already determines every publication and its idempotency key.
        admit(self).await?;
        consequence(self.publish_adjournment(record)).await
    }

    async fn close_conference(
        &self,
        record: &mut ConferenceRecord,
        actor: &Address,
        request: AdjournConferenceRequest,
        roster: &Roster,
    ) -> Result<ConferenceSummary, ConferenceError> {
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

        self.save_conference(record).await?;
        consequence(self.publish_adjournment(record)).await
    }
}
