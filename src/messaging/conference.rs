//! Cross-committee multi-party `Conference` contracts, room metadata, and
//! deterministic anti-loop [`FloorState`] rules.

use std::collections::BTreeSet;
use std::fmt;
use std::str::FromStr;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::{Map, Value};
use ulid::Ulid;

use crate::address::Address;
use crate::event::{Event, Kind};
use crate::ids::{CommitteeId, IdError, Seq};
use crate::locator::Locator;

/// Prefix shared by every isolated conference stream id (`conf-<ulid>`).
pub const CONFERENCE_PREFIX: &str = "conf-";
/// Server-computed turn recipients, independent of the post's display addressees.
pub const PUSH_TARGETS: &str = crate::meta::CONFERENCE_PUSH_TARGETS;
/// Maximum topic length for a conference.
pub const MAX_TOPIC_CHARS: usize = 160;
/// Maximum decisions in a conference report.
pub const MAX_REPORT_DECISIONS: usize = 32;
/// Maximum action items in a conference report.
pub const MAX_REPORT_ACTION_ITEMS: usize = 32;

/// Unique identifier for a conference (`conf-<ulid>`).
///
/// Every `ConferenceId` is also a valid [`CommitteeId`] slug so the server can
/// back each conference room with an isolated append-only log stream without
/// altering storage schemas, while filtering `conf-*` out of regular committee
/// endpoints.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ConferenceId(String);

impl ConferenceId {
    /// Generate a fresh `conf-<ulid>` identifier.
    pub fn fresh() -> Self {
        Self(format!(
            "{CONFERENCE_PREFIX}{}",
            Ulid::new().to_string().to_ascii_lowercase()
        ))
    }

    /// Validate and construct a [`ConferenceId`].
    pub fn new(value: impl Into<String>) -> Result<Self, IdError> {
        let value = value.into();
        let rest = value.strip_prefix(CONFERENCE_PREFIX);
        let valid_rest = rest.is_some_and(|tail| !tail.is_empty() && tail.len() <= 58);
        if valid_rest && CommitteeId::new(value.clone()).is_ok() {
            Ok(Self(value))
        } else {
            Err(IdError::InvalidSlug {
                kind: "conference id",
                value,
            })
        }
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Underlying isolated log stream identifier for this conference.
    pub fn as_committee_id(&self) -> CommitteeId {
        CommitteeId::new(self.0.clone()).expect("ConferenceId is always a valid CommitteeId")
    }
}

/// A room this senator can follow. Closed rooms retain a replay boundary.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConferenceSubscription {
    pub id: ConferenceId,
    pub end: Option<Seq>,
}

/// Returns `true` if `committee` is an isolated conference room stream
/// (`conf-*`) rather than a regular Senate committee.
pub fn is_conference_stream(committee: &CommitteeId) -> bool {
    committee.as_str().starts_with(CONFERENCE_PREFIX)
}

impl fmt::Display for ConferenceId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl FromStr for ConferenceId {
    type Err = IdError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::new(s)
    }
}

impl AsRef<str> for ConferenceId {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl Serialize for ConferenceId {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.0)
    }
}

impl<'de> Deserialize<'de> for ConferenceId {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let s = String::deserialize(deserializer)?;
        Self::new(s).map_err(serde::de::Error::custom)
    }
}

/// Lifecycle state of a conference room.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConferenceState {
    Convening,
    InSession,
    Adjourned,
}

/// Attendance state of a single invited seat in a conference.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum SeatStatus {
    Pending,
    Absent,
    Seated {
        participant: Address,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        delegated_by: Option<Address>,
        #[serde(default)]
        ephemeral: bool,
    },
}

/// Position on the change under review. Attendance and sign-off are independent.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Stance {
    Approve,
    Concern,
    Abstain,
}

impl FromStr for Stance {
    type Err = &'static str;
    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "approve" => Ok(Self::Approve),
            "concern" => Ok(Self::Concern),
            "abstain" => Ok(Self::Abstain),
            _ => Err("expected approve, concern or abstain"),
        }
    }
}

impl Stance {
    pub fn label(self, locale: crate::Locale) -> &'static str {
        match self {
            Self::Approve => locale.pick("批准", "Approved"),
            Self::Concern => locale.pick("有异议", "Concern"),
            Self::Abstain => locale.pick("弃权", "Abstained"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Signoff {
    pub stance: Stance,
    pub by: Address,
    pub updated_at: DateTime<Utc>,
    pub note: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SignoffRequest {
    pub stance: Stance,
    pub note: Option<String>,
    pub target: Option<Locator>,
    pub from: Option<Address>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConferenceReview {
    pub origin: Option<CommitteeId>,
    pub sla_secs: Option<u64>,
    pub deadline: Option<DateTime<Utc>>,
}

impl ConferenceReview {
    pub fn due_at(&self, created_at: DateTime<Utc>) -> Result<Option<DateTime<Utc>>, &'static str> {
        match (self.sla_secs, self.deadline) {
            (Some(_), Some(_)) => Err("supply either sla_secs or deadline"),
            (Some(secs), None) => i64::try_from(secs)
                .ok()
                .and_then(chrono::TimeDelta::try_seconds)
                .and_then(|delta| created_at.checked_add_signed(delta))
                .map(Some)
                .ok_or("SLA exceeds the supported date range"),
            (None, deadline) => Ok(deadline),
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DecisionOptions {
    #[serde(default)]
    pub record_decision: bool,
    pub decision_summary: Option<String>,
}

/// One row of the current ledger. History is retained on the invited seat.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SignoffRow {
    pub target: Locator,
    pub current: Option<Signoff>,
    pub overdue: bool,
}

/// An invited seat in a conference.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InvitedSeat {
    pub target: Locator,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub committee: Option<CommitteeId>,
    pub status: SeatStatus,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub signoffs: Vec<Signoff>,
}

/// Optional originating task thread linked to a conference for write-back.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LinkedThread {
    pub committee: CommitteeId,
    pub root: Seq,
}

/// Follow-up action item recorded when a conference adjourns.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConferenceActionItem {
    #[serde(alias = "title", alias = "summary")]
    pub description: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<Address>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub committee: Option<CommitteeId>,
}

/// Structured conclusion published when a conference adjourns.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConferenceReport {
    pub summary: String,
    #[serde(default)]
    pub decisions: Vec<String>,
    #[serde(default)]
    pub action_items: Vec<ConferenceActionItem>,
}

impl ConferenceReport {
    /// Validate report invariants before adjourning.
    pub fn check(&self) -> Result<(), String> {
        if self.summary.trim().is_empty() {
            return Err("conference report summary cannot be empty".into());
        }
        if self.decisions.len() > MAX_REPORT_DECISIONS {
            return Err(format!(
                "conference report may contain at most {MAX_REPORT_DECISIONS} decisions"
            ));
        }
        if self.action_items.len() > MAX_REPORT_ACTION_ITEMS {
            return Err(format!(
                "conference report may contain at most {MAX_REPORT_ACTION_ITEMS} action items"
            ));
        }
        for item in &self.action_items {
            if item.description.trim().is_empty() {
                return Err("conference action item description cannot be empty".into());
            }
        }
        Ok(())
    }
}

/// Invitation metadata written to a committee thread or chair inbox.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConferenceInvitePayload {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub profile: Option<String>,
    pub conference_id: ConferenceId,
    pub topic: String,
    pub convener: Address,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target: Option<Locator>,
    #[serde(default)]
    pub linked_threads: Vec<LinkedThread>,
}

/// Report write-back metadata written to participating committees and linked threads.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConferenceReportPayload {
    pub conference_id: ConferenceId,
    pub topic: String,
    pub convener: Address,
    #[serde(default)]
    pub participants: Vec<Address>,
    pub report: ConferenceReport,
    #[serde(default)]
    pub ephemeral_delegates: Vec<Address>,
}

/// Deterministic anti-loop floor control for multi-party conferences.
///
/// A human post opens a fresh `round`, clears `spoken`, and resets
/// `agent_hops_remaining` to `1`. Explicit `@mention`s restrict delivery to
/// mentioned seated agents; unmentioned human posts grant at most one turn per
/// seated agent. Agent posts never re-trigger other agents unless an agent
/// explicitly `@mention`s an un-spoken seated agent while
/// `agent_hops_remaining > 0`, which consumes one hop and then forces silence
/// until a human speaks again.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FloorState {
    pub round: u64,
    #[serde(default)]
    pub addressed: Vec<Address>,
    #[serde(default)]
    pub spoken: BTreeSet<Address>,
    pub agent_hops_remaining: u8,
}

impl Default for FloorState {
    fn default() -> Self {
        Self {
            round: 0,
            addressed: Vec::new(),
            spoken: BTreeSet::new(),
            agent_hops_remaining: 1,
        }
    }
}

impl FloorState {
    /// Advance floor state for a message from `from` and return the subset of
    /// `seated_agents` that should receive a turn push.
    pub fn advance(
        &mut self,
        from: &Address,
        from_is_human: bool,
        mentioned_seats: &[Address],
        seated_agents: &[Address],
    ) -> Vec<Address> {
        let mut eligible_mentions = Vec::new();
        for addr in mentioned_seats {
            if addr != from && seated_agents.contains(addr) && !eligible_mentions.contains(addr) {
                eligible_mentions.push(addr.clone());
            }
        }

        if from_is_human {
            self.round = self.round.saturating_add(1);
            self.spoken.clear();
            self.agent_hops_remaining = 1;
            self.addressed = eligible_mentions;
            if !self.addressed.is_empty() {
                return self.addressed.clone();
            }
            let mut broadcast = Vec::new();
            for agent in seated_agents {
                if agent != from && !broadcast.contains(agent) {
                    broadcast.push(agent.clone());
                }
            }
            return broadcast;
        }

        self.spoken.insert(from.clone());
        if self.agent_hops_remaining == 0 {
            return Vec::new();
        }
        for target in eligible_mentions {
            if !self.spoken.contains(&target) {
                self.agent_hops_remaining = self.agent_hops_remaining.saturating_sub(1);
                return vec![target];
            }
        }
        Vec::new()
    }
}

/// Seat invite entry in [`CreateConferenceRequest`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConferenceSeatInput {
    pub target: Locator,
}

/// `POST /v1/conferences` request payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CreateConferenceRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub profile: Option<String>,
    #[serde(flatten)]
    pub review: ConferenceReview,
    pub topic: String,
    #[serde(default)]
    pub seats: Vec<ConferenceSeatInput>,
    #[serde(default)]
    pub linked_threads: Vec<LinkedThread>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from: Option<Address>,
}

/// Longest [`ConferenceCreateKey`], in bytes.
pub const MAX_CREATE_KEY_LEN: usize = 128;

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error(
    "a conference key must be 1-{MAX_CREATE_KEY_LEN} bytes of [A-Za-z0-9._:~-], starting with a letter or digit"
)]
pub struct CreateKeyError;

/// The caller's name for one intended conference. Pick it once and send it
/// unchanged on every retry. It is opaque here, case-sensitive, and scoped to
/// the person, the convening session and the origin committee.
///
/// Every key is also a safe URL path segment.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
#[serde(transparent)]
pub struct ConferenceCreateKey(String);

impl ConferenceCreateKey {
    pub fn new(value: impl Into<String>) -> Result<Self, CreateKeyError> {
        let value = value.into();
        let valid = value.len() <= MAX_CREATE_KEY_LEN
            && value.starts_with(|c: char| c.is_ascii_alphanumeric())
            && value
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"._:~-".contains(&b));
        valid.then_some(Self(value)).ok_or(CreateKeyError)
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl FromStr for ConferenceCreateKey {
    type Err = CreateKeyError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::new(s)
    }
}

impl<'de> Deserialize<'de> for ConferenceCreateKey {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Self::new(String::deserialize(deserializer)?).map_err(serde::de::Error::custom)
    }
}

/// Whether a keyed creation made the room or found it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum KeyedOutcome {
    Created,
    /// The room was already saved under this key, possibly by an attempt
    /// that failed before it could answer.
    Replayed,
}

/// Where one seat's invite stands after a keyed creation or a settle call.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum InviteDelivery {
    /// No invite is recorded and repeating the call now would not write one:
    /// the seat is already taken, names no committee to write to, is no
    /// longer eligible, its committee refused the invite, or the room closed.
    NotSent,
    /// The invite is in the seat's committee log. For a room made by 0.4 it
    /// may only mean that the old server marked the invite before sending it.
    Written,
    /// The seat has no holder online. Repeat the call once it has.
    AwaitingPresence,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SeatDelivery {
    pub target: Locator,
    pub invite: InviteDelivery,
}

/// Answer to a keyed creation. `delivery` follows the order of
/// `summary.seats`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct KeyedConference {
    pub outcome: KeyedOutcome,
    pub summary: ConferenceSummary,
    pub delivery: Vec<SeatDelivery>,
}

/// `POST /v1/conferences/{id}/rsvp` request payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case")]
pub enum ConferenceRsvpAction {
    Attend {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        target: Option<Locator>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        participant: Option<Address>,
    },
    Delegate {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        target: Option<Locator>,
        senator: Address,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        delegated_by: Option<Address>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        brief: Option<String>,
        #[serde(default)]
        ephemeral: bool,
    },
}

/// `POST /v1/conferences/{id}/events` request payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PostConferenceEventRequest {
    pub from: Address,
    pub body: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<Kind>,
    #[serde(default)]
    pub to: Vec<Address>,
    #[serde(default)]
    pub meta: Map<String, Value>,
}

/// `POST /v1/conferences/{id}/events` response payload.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PostConferenceEventResponse {
    pub event: Event,
    #[serde(default)]
    pub duplicate: bool,
    pub floor: FloorState,
    #[serde(default)]
    pub push_targets: Vec<Address>,
}

/// `POST /v1/conferences/{id}/adjourn` request payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AdjournConferenceRequest {
    #[serde(flatten)]
    pub decision: DecisionOptions,
    pub summary: String,
    #[serde(default)]
    pub decisions: Vec<String>,
    #[serde(default)]
    pub action_items: Vec<ConferenceActionItem>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from: Option<Address>,
}

/// Same-committee log sequences for the full record and its searchable Memory point.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DecisionReference {
    pub committee: CommitteeId,
    pub record_seq: Seq,
    pub memory_seq: Seq,
}

/// A committee that refused a record of an end, and why. The server does not
/// try such a record again. The person who repeats the adjournment or the
/// dissolution does.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Unrecorded {
    pub committee: CommitteeId,
    pub reason: String,
}

/// Summary view of a conference returned by list and mutation endpoints.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConferenceSummary {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub profile: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub decision_record: Option<DecisionReference>,
    #[serde(default)]
    pub origin: Option<CommitteeId>,
    #[serde(default)]
    pub deadline: Option<DateTime<Utc>>,
    #[serde(default)]
    pub signoffs: Vec<SignoffRow>,
    /// A live review has a concern or a missed sign-off deadline.
    #[serde(default)]
    pub needs_attention: bool,
    pub id: ConferenceId,
    pub topic: String,
    pub convener: Address,
    pub state: ConferenceState,
    pub seats: Vec<InvitedSeat>,
    #[serde(default)]
    pub linked_threads: Vec<LinkedThread>,
    pub floor: FloorState,
    pub created_at: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub adjourned_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub report: Option<ConferenceReport>,
    /// Committees whose log may not hold a record of the adjournment yet.
    /// The server goes on writing it.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub owed: Vec<CommitteeId>,
    /// Committees that refused a record of the adjournment.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unrecorded: Vec<Unrecorded>,
}

/// `GET /v1/conferences` response payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConferenceList {
    #[serde(default)]
    pub conferences: Vec<ConferenceSummary>,
}

/// `GET /v1/conferences/{id}` response payload.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ConferenceDetail {
    #[serde(flatten)]
    pub summary: ConferenceSummary,
    #[serde(default)]
    pub events: Vec<Event>,
}

pub fn conferences_path() -> &'static str {
    "/v1/conferences"
}

pub fn conference_path(id: &ConferenceId) -> String {
    format!("/v1/conferences/{id}")
}

pub fn conference_signoff_path(id: &ConferenceId) -> String {
    format!("/v1/conferences/{id}/signoff")
}

pub fn conference_escalate_path(id: &ConferenceId) -> String {
    format!("/v1/conferences/{id}/escalate-overdue")
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct EscalateOverdueRequest {
    pub from: Option<Address>,
}

pub fn conference_rsvp_path(id: &ConferenceId) -> String {
    format!("/v1/conferences/{id}/rsvp")
}

pub fn conference_start_path(id: &ConferenceId) -> String {
    format!("/v1/conferences/{id}/start")
}

pub fn conference_events_path(id: &ConferenceId) -> String {
    format!("/v1/conferences/{id}/events")
}

pub fn conference_stream_path(id: &ConferenceId) -> String {
    format!("/v1/conferences/{id}/stream")
}

pub fn conference_adjourn_path(id: &ConferenceId) -> String {
    format!("/v1/conferences/{id}/adjourn")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::SenatorName;

    fn agent(name: &str) -> Address {
        Address::Senator(name.parse::<SenatorName>().expect("valid agent"))
    }

    #[test]
    fn legacy_review_defaults_and_deadline_bounds() {
        let old: CreateConferenceRequest =
            serde_json::from_value(serde_json::json!({"topic":"Legacy"})).unwrap();
        let now = Utc::now();
        assert_eq!(old.review.due_at(now), Ok(None));
        let old: AdjournConferenceRequest =
            serde_json::from_value(serde_json::json!({"summary":"Closed"})).unwrap();
        assert!(!old.decision.record_decision);
        let mut review = ConferenceReview {
            sla_secs: Some(10),
            ..Default::default()
        };
        assert_eq!(
            review.due_at(now),
            Ok(Some(now + chrono::TimeDelta::seconds(10)))
        );
        review.deadline = Some(now);
        assert!(review.due_at(now).is_err());
        review.sla_secs = None;
        assert_eq!(review.due_at(now), Ok(Some(now)));
        review.deadline = None;
        review.sla_secs = Some(u64::MAX);
        assert!(review.due_at(now).is_err());
    }

    #[test]
    fn conference_id_round_trips_as_committee_stream() {
        let id = ConferenceId::fresh();
        assert!(id.as_str().starts_with(CONFERENCE_PREFIX));
        let stream = id.as_committee_id();
        assert!(is_conference_stream(&stream));

        let regular = CommitteeId::new("refund-v2").unwrap();
        assert!(!is_conference_stream(&regular));
        assert!(ConferenceId::new("refund-v2").is_err());
        assert!(ConferenceId::new("conf-").is_err());
    }

    #[test]
    fn create_keys_are_bounded_path_segments() {
        let longest = "k".repeat(MAX_CREATE_KEY_LEN);
        for good in ["a", "9", "S9.7:review~2-x", &longest] {
            assert_eq!(ConferenceCreateKey::new(good).unwrap().as_str(), good);
        }
        let too_long = "k".repeat(MAX_CREATE_KEY_LEN + 1);
        for bad in [
            "", ".", "..", "-a", "a/b", "a b", "a%2f", "键", "a\0", &too_long,
        ] {
            assert!(ConferenceCreateKey::new(bad).is_err(), "{bad:?}");
            assert!(serde_json::from_value::<ConferenceCreateKey>(bad.into()).is_err());
        }
    }

    #[test]
    fn floor_state_enforces_human_rounds_and_agent_hop_budget() {
        let human = agent("wendell");
        let agent_a = agent("codex");
        let agent_b = agent("claude");
        let seated = vec![agent_a.clone(), agent_b.clone()];
        let mut floor = FloorState::default();

        // Human unmentioned message opens round 1 and yields <= 1 turn per seated agent.
        let pushed = floor.advance(&human, true, &[], &seated);
        assert_eq!(floor.round, 1);
        assert_eq!(floor.agent_hops_remaining, 1);
        assert_eq!(pushed, vec![agent_a.clone(), agent_b.clone()]);

        // Agent A replies without @mention -> zero follow-up pushes.
        let pushed = floor.advance(&agent_a, false, &[], &seated);
        assert!(pushed.is_empty());
        assert!(floor.spoken.contains(&agent_a));

        // Agent A could instead @mention un-spoken Agent B -> consumes the single hop.
        let pushed = floor.advance(&agent_a, false, std::slice::from_ref(&agent_b), &seated);
        assert_eq!(pushed, vec![agent_b.clone()]);
        assert_eq!(floor.agent_hops_remaining, 0);

        // Agent B replies and tries to @mention another -> suppressed until human speaks.
        let agent_c = agent("gemini");
        let seated_three = vec![agent_a.clone(), agent_b.clone(), agent_c.clone()];
        let pushed = floor.advance(
            &agent_b,
            false,
            std::slice::from_ref(&agent_c),
            &seated_three,
        );
        assert!(pushed.is_empty());

        // Human speaks again with explicit @mention -> opens round 2 and pushes only mentioned.
        let pushed = floor.advance(&human, true, std::slice::from_ref(&agent_c), &seated_three);
        assert_eq!(floor.round, 2);
        assert_eq!(floor.agent_hops_remaining, 1);
        assert!(floor.spoken.is_empty());
        assert_eq!(pushed, vec![agent_c]);
    }
}
