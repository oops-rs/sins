//! The server's HTTP/SSE wire: appends and heartbeats over HTTPS, push over
//! SSE. Developer machines only ever make outbound connections.
//!
//! # Who is calling
//!
//! Every `/v1` route takes `Authorization: Bearer <token>`, and the token
//! names a **person** ([`Me::person`]). A machine never authenticates as an
//! agent. Each thing it does as an agent names that agent's flat
//! [`SenatorName`]: the `from` of an append, [`Heartbeat::agent`], the
//! `senator` of a stream or a cursor. The server accepts the name only when
//! [`Roster::may_act_as`](crate::Roster::may_act_as) does (the person
//! answers for the agent, or nobody does yet; else 403 `forbidden`), and
//! seats the agent on first contact under that person
//! ([`Roster::seat`](crate::Roster::seat)). One person may run several
//! agents this way, each with its own stream, cursors, presence and
//! checkpoints: a seat is a senator on a committee.
//!
//! Guests hold no token. They reach the log through a gateway inside the
//! server, which writes for them as `guest::<platform>/<id>`.
//!
//! # Routes
//!
//! | Method | Path | Body → Response |
//! | --- | --- | --- |
//! | GET  | `/healthz` | → `"ok"` (no auth) |
//! | GET  | `/v1/me` | → [`Me`] |
//! | GET  | `/v1/directory?query=&committee=` | → [`DirectoryReply`] |
//! | GET  | `/v1/memory/search?q=&committees=&limit=` | → [`FederationMemoryReply`] |
//! | POST | `/v1/committees/{committee}/events` | [`NewEvent`] → [`AppendResponse`] |
//! | GET  | `/v1/committees/{committee}/events?after=&limit=` | → [`EventsPage`] |
//! | GET  | `/v1/committees/{committee}/stream?after=&senator=` | → SSE, see below |
//! | GET  | `/v1/committees/{committee}/cursors/{name}?senator=` | → [`Cursor`] |
//! | PUT  | `/v1/committees/{committee}/cursors/{name}?senator=` | [`Cursor`] → [`Cursor`] |
//! | POST | `/v1/committees/{committee}/heartbeat` | [`Heartbeat`] → 204 |
//! | GET  | `/v1/committees/{committee}/search?q=&limit=` | → [`SearchResults`] |
//! | GET  | `/v1/committees/{committee}/brief` | → [`Brief`](crate::Brief) |
//! | GET  | `/v1/committees/{committee}/threads?state=&agent=` | → [`ThreadsPage`] |
//! | GET  | `/v1/committees/{committee}/presence` | → [`PresencePage`] |
//! | GET  | `/v1/committees/{committee}/checkpoints/latest?agent=` | → [`CheckpointRecord`](crate::CheckpointRecord) (404 `not_found` when none) |
//! | GET  | `/v1/committees/{committee}/pending?who=&news_after=` | → [`PendingPage`] |
//! | GET  | `/v1/committees/{committee}/docket` | → [`DocketPage`](crate::DocketPage) |
//! | GET  | `/v1/resolve?name=&committee=` | → [`Resolved`] |
//! | GET  | `/v1/committees/{committee}/chair` | → [`ChairInfo`] |
//! | PUT  | `/v1/committees/{committee}/chair` | [`SetChair`] → [`ChairInfo`] |
//! | GET  | `/v1/committees/{committee}/seat?senator=` | → [`CommitteeSeatStatus`] |
//! | PUT  | `/v1/committees/{committee}/seat` | [`SetCommitteeSeat`] → [`CommitteeSeatInfo`] |
//! | GET  | `/v1/secretaries` | → [`Secretaries`] |
//! | PUT  | `/v1/secretaries/{senator}` | [`SetSecretaries`] → [`Secretaries`] |
//! | PUT  | `/v1/secretary-teams/{person}/session` | [`SetSecretarySession`](crate::secretary_work::SetSecretarySession) → [`Secretaries`] |
//! | POST | `/v1/secretary-teams/work` | [`SecretaryWorkRequest`](crate::secretary_work::SecretaryWorkRequest) → [`SecretaryWorkReply`](crate::secretary_work::SecretaryWorkReply) |
//! | GET  | `/v1/children` | → [`Vec<ChildSenate>`](ChildSenate) |
//! | PUT  | `/v1/children/{name}` | [`RegisterChild`] → [`ChildSenate`] |
//! | PUT  | `/v1/children/{name}/seats` | [`ChildSeats`] → [`ChildSenate`] |
//!
//! A senator is named in a query, never in a path segment: `?agent=claude`.
//!
//! # Resolving a qualified name
//!
//! `GET /v1/resolve` answers for this Senate alone ([`ResolveQuery`],
//! [`Resolved`]): whether a qualified name ([`Locator`]) is here, and where;
//! or that it is not, so the caller asks the Senate above
//! ([`Resolved::Elsewhere`]). There is no central registry: a developer
//! machine walks outward, nearest first, asking each Senate it knows in
//! turn. A Senate's own name is [`Me::senate`].
//!
//! # Appends
//!
//! The `from` of an append is a senator the caller may act as. Every
//! senator in its `to` could sit in this Senate (a listed person, or an
//! agent no other person answers for); else 400 `bad_request`. Its `to`
//! may hold `senator::*`; the server resolves it against the agents on the
//! committee before the event is stored
//! ([`Roster::resolve_recipients_among`](crate::Roster::resolve_recipients_among)),
//! so the event that comes back names concrete senators. When several
//! agents could get it the append is refused with 409
//! [`code::AMBIGUOUS_RECIPIENT`] and the candidates in
//! [`ApiError::candidates`]: the sender names one and tries again.
//!
//! # Writing as the Speaker
//!
//! An append `from: speaker` is accepted only when the Speaker's seat
//! ([`Me::speaker`]) is held by a senator and the authenticated person
//! answers for it ([`Roster::seat_held_by`](crate::Roster::seat_held_by)):
//! the session presiding over the Senate does the Speaker's work over HTTP.
//! It may then write what only the Speaker writes (triage verdicts, the
//! output level, the brief's top, takeover, provisional answers) and speak
//! `on_behalf_of` a senator of this Senate or a guest; not work runs (the
//! built-in Speaker's alone), not a `decision` (people decide), and not
//! what only the server writes. Anyone else is 403 `forbidden`. The event
//! is stored `from: speaker`, exactly as the built-in Speaker's would be.
//!
//! # A message for whichever agent
//!
//! When `to` holds `senator::*`, several agents are on the committee, the
//! sender is not an agent (it cannot be expected to know them), and a
//! senator holds the Speaker's seat, the message is stored addressed to
//! `speaker` instead, with [`meta::PICK`](crate::meta::PICK) naming the
//! candidates: the Speaker routes it (see [`crate::docket`]). An agent
//! sender is refused with the candidates as below.
//!
//! Appends a senator may not make: `binding`, `presence` and `chat` (those
//! are written by server components), any event carrying
//! [`meta::BRIEF_TOP`](crate::meta::BRIEF_TOP),
//! [`meta::TRIAGE`](crate::meta::TRIAGE),
//! [`meta::OUTPUT_LEVEL`](crate::meta::OUTPUT_LEVEL),
//! [`meta::WORK`](crate::meta::WORK) or
//! [`meta::PROVISIONAL`](crate::meta::PROVISIONAL) (the Speaker's),
//! `decision` from an agent (agents propose a decision as a `note` with
//! [`meta::PROPOSAL`](crate::meta::PROPOSAL); people decide), and
//! `checkpoint` from anyone but an agent. Each is 403 `forbidden`.
//!
//! A `checkpoint` must carry a [`CheckpointPayload`](crate::CheckpointPayload)
//! in [`meta::CHECKPOINT`](crate::meta::CHECKPOINT) that passes its `check`
//! (branch and commit named, at most
//! [`MAX_CHECKPOINT_BYTES`](crate::continuity::MAX_CHECKPOINT_BYTES)); else
//! 400 `bad_request`. [`meta::COMPANION`](crate::meta::COMPANION) is accepted
//! only on an `answer` from an agent (400 otherwise).
//!
//! A `status` append must be in the thread of a task (a root `question` or
//! `request` addressed to an agent; else 400 `bad_request`), carry a
//! [`StatusPayload`](crate::task::StatusPayload) that passes its `check`
//! (else 400), and, from an agent, be in a thread addressed to that very
//! agent and carry no `takeover` (only people take over); else 403. An
//! escalation is such a status: `suspended` with `escalated_to`.
//!
//! # Presence
//!
//! Presence is the server's, and it is per agent: `presence` events come
//! from `committee`, one per transition, and `GET .../presence` gives each
//! agent's current state with `lag` = the committee's head minus the
//! delivered cursor of that agent's latest heartbeat.
//!
//! # The stream
//!
//! First every stored event with `seq > after` (or `> Last-Event-ID` when
//! the header is present, which wins), in order, then live events as they
//! commit. Each log event is an SSE message with `event: event`,
//! `id: <seq>`, `data: <Event JSON>`. A keepalive `event: ping` with
//! `data: <RFC 3339 server time>` is sent every [`SSE_PING_SECS`]. The
//! stream carries the whole committee log; the bridge decides what to push
//! (directed) and what waits for catch-up. A stream opened with `senator`
//! naming an agent is that agent's connection, and counts for its presence.
//!
//! The Speaker's office is in no committee's log, so the stream says it
//! beside the events: an `event: office` message with no `id` and
//! `data: <Office JSON, or null>`, first when the stream opens and again
//! whenever the office changes (the Speaker's secretaries set). It is what
//! [`Me::office`] would say at that moment; a client that keeps the rest of
//! `/v1/me` asks for it again when the office it is told differs from the
//! one it has. A client ignores the message types it does not know.
//!
//! # Epochs and cursors
//!
//! Every `/v1` response carries the log's epoch in the [`EPOCH_HEADER`]
//! header (also in [`Me::epoch`]). Seqs are only comparable within one epoch:
//! when it changes, the log was reset and a client must drop every cursor it
//! holds for it. A stream or page request whose `after` / `Last-Event-ID` is
//! beyond the committee's head is answered 409 `cursor_ahead`, which is the
//! same fact discovered from the other side.
//!
//! Cursors are per senator: `cursors/{name}` reads and writes the cursor
//! owned by the `senator` in the query (the authenticated person when it is
//! absent), so the `delivered` cursors of two agents of one person never
//! collide. A cursor never set reads as `{"seq": 0}`.
//!
//! Errors are a non-2xx status with an [`ApiError`] body.

pub mod worker;

mod discovery;
pub use discovery::*;
mod governance;
pub use governance::*;

mod routes;
pub use routes::*;

use serde::{Deserialize, Serialize};

use std::collections::BTreeSet;

use crate::address::Address;
use crate::chair::ChairSource;
use crate::continuity::{AgentPresence, PresenceState};
use crate::event::{Event, NewEvent, StatusState};
use crate::ids::{CommitteeId, Name, Seq};
use crate::locator::Locator;
use crate::roster::{DEFAULT_SENATE_NAME, Office, People, PersonNames, ResolveError, SpeakerSeat};
use crate::senate::SenatePath;
use crate::senator::SenatorName;
use crate::senator_id::SenatorId;
use crate::task::ThreadSummary;

/// `GET` / `PUT .../chair`: a committee's chair and how it was found
/// ([`crate::chair`]). `chair` is `None` for a committee with no event yet.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct ChairInfo {
    pub committee: CommitteeId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub chair: Option<SenatorName>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<ChairSource>,
    /// Every term in which a chair here could authorize work, oldest first.
    /// Work stamped with an ended one was authorized when it was assigned.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub appointments: Vec<crate::Appointment>,
    /// Every secretary the Speaker appointed for this committee, oldest first.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub secretaries: Vec<crate::SecretaryAppointment>,
}

impl ChairInfo {
    /// The appointment in force: `None` when the chair only coordinates.
    pub fn appointment(&self) -> Option<&crate::Appointment> {
        self.appointments.last().filter(|a| a.ended.is_none())
    }

    /// What to show whoever decides on a chair, and to send back as
    /// [`AppointChair::expected`].
    pub fn state(&self) -> crate::ChairState {
        crate::ChairState {
            chair: self.chair.clone(),
            latest: self.appointments.last().cloned(),
        }
    }

    /// The appointment `secretary` holds on this committee now.
    pub fn secretary(&self, secretary: &SenatorName) -> Option<&crate::SecretaryAppointment> {
        crate::secretary::current(&self.secretaries, secretary)
    }
}

/// Appoint `senator` chair of `committee`, with authority to assign its work.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AppointChair {
    /// Reuse it to retry. A retry returns what the first call did and never
    /// appoints again, even after that appointment has ended.
    pub id: crate::EventId,
    pub committee: CommitteeId,
    pub senator: SenatorName,
    /// The agent session that decided: a secretary of the committee, or a
    /// Speaker that is an agent. The host vouches for it. `None`: the calling
    /// person decided, as the Speaker.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub acted_by: Option<SenatorName>,
    /// The state the decision was made on ([`ChairInfo::state`]). The call is
    /// refused when the committee's log says otherwise by then.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected: Option<crate::ChairState>,
    /// The person decided and the host did not verify that they were present,
    /// for example because the machine's owner turned that off. The log says
    /// so. It changes no authority and no retry, and is refused with
    /// `acted_by`: a session is never a person's presence.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub unverified: bool,
}

/// Where a request handed to a chair ([`Handoff`](crate::Handoff)) stands. With
/// neither `accepted` nor `lapsed` it waits for the chair.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct HandoffInfo {
    pub handoff: crate::Handoff,
    /// The chair that may accept it or did. By the command chain
    /// ([`HandoffBasis::Chain`](crate::HandoffBasis::Chain)) that is whoever is
    /// appointed now, until one of them accepts it or answers.
    pub chair: SenatorName,
    /// `false`: recorded where it was sent, but the delivery was cut off.
    /// Repeating the request finishes it or says why it cannot be.
    pub delivered: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub accepted: Option<chrono::DateTime<chrono::Utc>>,
    /// Why the chair can no longer accept it, or go on with it once accepted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lapsed: Option<crate::HandoffLapse>,
}

/// What to list of what waits on a committee.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PendingQuery {
    /// Only what waits for this agent or person, also as the chair, as the Speaker
    /// or at its desk.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub who: Option<SenatorName>,
    /// Also what is there to read and was written after this
    /// ([`PendingReason::News`](crate::PendingReason::News)).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub news_after: Option<Seq>,
}

/// What waits on one committee.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct PendingPage {
    pub committee: CommitteeId,
    /// Oldest first, by the event that asks for it.
    pub items: Vec<crate::Pending>,
    /// The committee's last event when it was read: nothing before it is missing.
    pub head: Seq,
}

/// One request in a listing of those handed to or from a committee's chairs.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct HandoffEntry {
    /// Its root on the committee that was asked about.
    pub root: Seq,
    pub direction: HandoffDirection,
    /// The other committee. `None`: it was asked on the committee itself, by a
    /// secretary or by the command chain.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub peer: Option<CommitteeId>,
    /// The senator who asked.
    pub from: SenatorName,
    /// The first line of its text, shortened.
    pub title: String,
    pub info: HandoffInfo,
    /// When it was accepted or, if it ended for good, when it first did: its
    /// thread was closed, an appointment it depends on ended, or the mandate
    /// did. `None` while it waits, and where no record says when it lapsed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub settled: Option<chrono::DateTime<chrono::Utc>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum HandoffDirection {
    /// Put to this committee's chair.
    Received,
    /// Sent from here to the chair of another committee.
    Sent,
}

/// What an [`AppointChair`] came to.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct AppointedChair {
    /// The appointment the call made, or the one it found in force and kept.
    /// On a retry it may have ended since.
    pub appointment: crate::Appointment,
    /// The committee's chair now.
    pub chair: ChairInfo,
}

/// The whole set of committees `secretary` is to cover, as the Speaker
/// confirmed it. An empty set dismisses it.
///
/// Reuse `id` to retry. Committees that gain it record `id` as its
/// appointment there; one it already covers keeps the appointment it has.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SetSecretaryScope {
    pub id: crate::EventId,
    pub secretary: SenatorName,
    pub committees: Vec<CommitteeId>,
    /// The Speaker's own session, when the Speaker is an agent. The host
    /// vouches for it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub acted_by: Option<SenatorName>,
    /// What the Speaker was shown: [`SecretaryScope::state`], or the default
    /// for one that was never appointed. If it has changed since, the first
    /// arrival of this change is refused with [`code::STATE_CHANGED`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected: Option<ScopeState>,
    /// As in [`AppointChair::unverified`]. Recorded where the secretary is
    /// appointed and where it is removed.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub unverified: bool,
}

/// What a change of a secretary's committees is decided on. Two readings are
/// equal only when no change was asked for, and no appointment of the secretary
/// began or ended, between them.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScopeState {
    /// The latest change asked for: [`SecretaryScope::change`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub change: Option<crate::EventId>,
    /// The appointment in force on each committee.
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub appointments: std::collections::BTreeMap<CommitteeId, crate::EventId>,
}

/// Which committees a secretary covers, read from their logs.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct SecretaryScope {
    pub secretary: SenatorName,
    /// The latest change asked for.
    pub change: crate::EventId,
    pub committees: Vec<(CommitteeId, crate::SecretaryAppointment)>,
    /// Committees that have not recorded that change yet, or have not
    /// answered. Until one that loses the secretary leaves this list, the
    /// secretary may still act there. A completed change can list a removal:
    /// an appointment that it does not name. Repeat the change to end it.
    pub pending: Vec<PendingScope>,
    /// Chairs it appointed on committees it no longer covers. They stay in
    /// office until the Speaker or another secretary replaces them.
    pub chairs: Vec<(CommitteeId, crate::Appointment)>,
}

impl SecretaryScope {
    /// What to show whoever decides on a change, and to send back as
    /// [`SetSecretaryScope::expected`].
    pub fn state(&self) -> ScopeState {
        ScopeState {
            change: Some(self.change.clone()),
            appointments: self
                .committees
                .iter()
                .map(|(committee, held)| (committee.clone(), held.id.clone()))
                .collect(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct PendingScope {
    pub committee: CommitteeId,
    /// Whether the secretary is to be removed there, rather than added.
    pub removal: bool,
    /// Why the last attempt failed, when there was one since the server
    /// started.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

/// `PUT .../chair`: make `senator` the committee's chair. Allowed for a
/// principal of the Senate and for the Speaker's office.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SetChair {
    pub senator: SenatorName,
}

/// An explicit seat change by the agent's owner or the Speaker's office.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SetCommitteeSeat {
    pub senator: SenatorName,
    pub action: crate::CommitteeSeatAction,
    /// Reuse the id when retrying the operation.
    pub id: crate::EventId,
    /// The senator acting for the Speaker's office on this call.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub acted_by: Option<SenatorName>,
    /// With a join by the agent's owner: the duty the agent takes its seat
    /// with ([`crate::duty`]). Read only by a Senate whose
    /// [`crate::SeatDutyPolicy`] requires one, and only for a seat that is
    /// new to the committee and has no duty there: the server checks it
    /// ([`crate::check_duty_quality`]) and writes it as the seat's duty
    /// before seating the agent. A seat already known, and every other
    /// Senate, ignores it. `None` from an older client.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duty: Option<String>,
    /// With an unseat: keep the senator's aliases on this committee instead of
    /// releasing them. Defaults to `false` (unseating frees the seat's aliases
    /// on this committee so they do not stay occupied).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub keep_alias: bool,
}

/// The current explicit state, including after replay of an older operation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommitteeSeatInfo {
    pub committee: CommitteeId,
    pub senator: SenatorName,
    pub action: crate::CommitteeSeatAction,
    pub seq: Seq,
    pub duplicate: bool,
    /// Aliases on this committee released by an unseat.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub removed_aliases: Vec<SenatorName>,
}

/// `PUT /v1/committees/{committee}/archive`: archive or unarchive it. Only
/// the Speaker in person.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SetCommitteeArchive {
    pub archived: bool,
    /// Reuse the id when retrying the operation.
    pub id: crate::EventId,
}

/// A committee's archive state after [`SetCommitteeArchive`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommitteeArchiveInfo {
    pub committee: CommitteeId,
    pub archived: bool,
    /// The event that changed it; `None` when it already was so.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seq: Option<Seq>,
}

/// `PUT /v1/committees/{committee}/visibility`: set a committee's public vs
/// private visibility and allowlisted members.
///
/// Refused with [`code::STATE_CHANGED`] when the committee was opened or its
/// visibility changed while the request was on its way. Another call is decided
/// on the present state.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SetCommitteeVisibility {
    pub private: bool,
    /// Full allowlist while `private` is `true` (the owner is always kept).
    /// When `None` and already private, preserves the existing allowlist; when
    /// newly made private with `None`, defaults to `[caller]`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub members: Option<Vec<Name>>,
    /// Reuse the id when retrying the operation.
    pub id: crate::EventId,
}

/// A committee's visibility state (public vs private, owner, and allowlist).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommitteeVisibilityInfo {
    pub committee: CommitteeId,
    pub private: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<Name>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub members: Vec<Name>,
    /// The event that set this state; `None` when default public or unchanged.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seq: Option<Seq>,
}

/// Whether an explicit unseat currently bars the senator from this committee.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommitteeSeatStatus {
    pub unseated: bool,
}

/// `PUT /v1/committees/{committee}/seat-policy`: set or clear (`policy: None`)
/// a committee's runtime seat admission & duplicate-duty policy override.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SetCommitteeSeatPolicy {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub policy: Option<crate::CommitteeSeatPolicy>,
    /// Reuse the id when retrying the operation.
    pub id: crate::EventId,
}

/// `PUT /v1/committees/{committee}/bot-seats`: register (or re-register) an
/// external bot seat, or unseat one. The server stamps the authenticated
/// person as `registered_by` / `by`, and sets the generation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SetExternalBotSeat {
    pub change: crate::ExternalBotSeatChange,
    /// Reuse the id when retrying the operation.
    pub id: crate::EventId,
}

/// What a [`SetExternalBotSeat`] recorded.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExternalBotSeatInfo {
    pub committee: CommitteeId,
    /// The change as recorded (a registration with its generation).
    pub change: crate::ExternalBotSeatChange,
    pub seq: Seq,
    #[serde(default)]
    pub duplicate: bool,
}

/// `GET /v1/committees/{committee}/bot-seats`: the seated external bots,
/// expired ones included (each says when it expires).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExternalBotSeatsPage {
    pub committee: CommitteeId,
    #[serde(default)]
    pub seats: Vec<crate::ExternalBotSeat>,
}

/// The authenticated caller, only on an authorized seat-policy GET.
/// No credentials or other roster entries are included.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkspaceIdentity {
    pub senate: Name,
    pub person: Name,
    pub display_name: Option<String>,
}

/// Effective seat policy for one committee, alongside its runtime override and
/// static server default.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommitteeSeatPolicyInfo {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_identity: Option<WorkspaceIdentity>,
    /// Server presentation preference, independent of the alias template.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_display_template: Option<crate::committee_seat::WorkspaceDisplayTemplate>,
    pub committee: CommitteeId,
    pub effective: crate::CommitteeSeatPolicy,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub override_policy: Option<crate::CommitteeSeatPolicy>,
    pub default_policy: crate::CommitteeSeatPolicy,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub updated_by: Option<Name>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seq: Option<Seq>,
}

/// `GET /v1/secretaries`: every secretary relation, principal → its
/// secretaries in order.
pub type Secretaries = std::collections::BTreeMap<SenatorName, Vec<SenatorName>>;

/// `PUT /v1/secretaries/{senator}`: `senator`'s secretaries, in order
/// (empty removes them). `POST` at the same path appends new secretaries
/// in order. Allowed for the senator itself, the principal
/// that runs it, and the Speaker's office; refused for anyone else.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SetSecretaries {
    pub secretaries: Vec<SenatorName>,
    /// Writing for the Speaker's office: who acts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub acted_by: Option<SenatorName>,
}

/// How often a child uplink polls its parent and declares its seats.
pub const UPLINK_POLL: std::time::Duration = std::time::Duration::from_secs(2);

/// Longest reconnect backoff after a child fails to register with its parent.
pub const MAX_BACKOFF: std::time::Duration = std::time::Duration::from_secs(60);

/// A child Senate registered with this one: its name, and its Speaker (a
/// principal of this Senate, who registered it).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChildSenate {
    pub name: Name,
    pub speaker: SenatorName,
    /// The seats the child last declared ([`ChildSeats`]): every senator
    /// on each committee it shares with this Senate, with its duty and
    /// presence there. Only seats cross upward, never content.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub seats: Vec<ChildSeat>,
    /// When the child last declared its seats; `None` since this server
    /// started until it does, and nothing is known of it then. Older than
    /// [`PRESENCE_DISCONNECTED_SECS`](crate::continuity::PRESENCE_DISCONNECTED_SECS),
    /// the child is offline ([`ChildSenate::is_offline`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_seen: Option<chrono::DateTime<chrono::Utc>>,
}

impl ChildSenate {
    /// A child just registered: no seats declared yet.
    pub fn new(name: Name, speaker: SenatorName) -> Self {
        Self {
            name,
            speaker,
            seats: Vec::new(),
            last_seen: None,
        }
    }

    /// Whether the child has declared its seats recently enough to count
    /// as online at `now`.
    pub fn is_online(&self, now: chrono::DateTime<chrono::Utc>) -> bool {
        self.last_seen.is_some_and(|seen| {
            now.signed_duration_since(seen).num_seconds()
                < crate::continuity::PRESENCE_DISCONNECTED_SECS as i64
        })
    }

    /// Whether the child is known to be offline at `now`: it declared its
    /// seats once and has not for too long. One that never has (since this
    /// server started, or because it runs a build from before seats were
    /// declared) is neither online nor known to be offline.
    pub fn is_offline(&self, now: chrono::DateTime<chrono::Utc>) -> bool {
        self.last_seen.is_some() && !self.is_online(now)
    }
}

/// One seat a child Senate declares to its parent: a senator on one of
/// its committees, with its duty and presence there.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChildSeat {
    /// Basename only, never the session's full working path.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dir: Option<String>,
    /// Short git branch when HEAD is attached.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch: Option<String>,
    pub committee: CommitteeId,
    pub senator: SenatorName,
    /// The senator's alias on that committee in the child, when it has
    /// one: how people are shown the seat. Display only; a relay still
    /// names `senator`. A child from before aliases crossed sends none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub alias: Option<SenatorName>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duty: Option<String>,
    pub presence: PresenceState,
    /// The absent senator paused the session and is expected to resume it.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub paused: bool,
}

/// `PUT /v1/children/{name}/seats`: the child's whole set of declared
/// seats, sent by its machine on every poll, authenticated as its Speaker.
/// It replaces the last one and marks the child seen.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct ChildSeats {
    pub seats: Vec<ChildSeat>,
}

/// `PUT /v1/children/{name}`: register a child Senate, authenticated as
/// its Speaker. `speaker` is the child's Speaker as the child names it:
/// `/<this Senate's path>::senator::<principal>`; the principal must be on
/// this Senate's roster and be who authenticated.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RegisterChild {
    pub speaker: SenatorId,
}

/// `GET /v1/resolve`: is `name` here?
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResolveQuery {
    /// The qualified name, in its strict form.
    pub name: Locator,
    /// The committee the writer stands on: a name with no committee is
    /// on it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub committee: Option<CommitteeId>,
}

/// What one Senate answers for a qualified name.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "found", rename_all = "snake_case")]
pub enum Resolved {
    /// It is in this Senate: `address` on `committee`. `locator` is the
    /// name with this Senate's path and the committee filled in.
    Here {
        locator: Locator,
        committee: CommitteeId,
        address: Address,
    },
    /// It is not in this Senate: ask the Senate above, if there is one.
    Elsewhere,
    /// Several things here answer to it; name one of `candidates`.
    Ambiguous { candidates: Vec<Locator> },
    /// It names something here that does not exist (a senator nobody
    /// knows on a committee that does).
    Unknown { reason: String },
}

/// `GET .../presence`: every agent with a presence on the committee, by path.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PresencePage {
    pub agents: Vec<AgentPresence>,
    /// The committee's head the lags are measured against.
    pub head: Seq,
    /// Every seat's duty on the committee ([`crate::duty`]), including
    /// seats with no presence yet.
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub duties: std::collections::BTreeMap<SenatorName, String>,
}

/// `GET .../threads`. Without `state`, every task thread; with `agent`, only
/// those addressed to that agent.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct ThreadsQuery {
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub include_discussions: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub before: Option<Seq>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<usize>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub include_archived: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state: Option<StatusState>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent: Option<SenatorName>,
}

/// Longest in their state first (see [`TaskBoard::threads`](crate::TaskBoard::threads)).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ThreadsPage {
    pub threads: Vec<ThreadSummary>,
    /// The last seq folded in.
    pub head: Seq,
}

/// `POST .../events` body is a [`NewEvent`]; its `committee` must equal the
/// path's. Re-posting an event `id` already stored returns that event with
/// `duplicate: true`.
pub type AppendRequest = NewEvent;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AppendResponse {
    /// As stored: `to` holds concrete senators, whatever was sent.
    pub event: Event,
    pub duplicate: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct EventsQuery {
    #[serde(default)]
    pub after: Seq,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<usize>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EventsPage {
    pub events: Vec<Event>,
    /// True when more events exist after the last one returned.
    pub has_more: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct StreamQuery {
    #[serde(default)]
    pub after: Seq,
    /// The agent this stream is the connection of. Absent: the person is
    /// only reading, and no agent's presence follows from the stream.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub senator: Option<SenatorName>,
}

/// `GET` / `PUT .../cursors/{name}`: whose cursor.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct CursorQuery {
    /// Absent: the authenticated person's own.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub senator: Option<SenatorName>,
    /// Read the cursor without claiming ownership or taking a seat.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub peek: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Cursor {
    pub seq: Seq,
}

/// One agent's bridge saying it is alive. Leases and presence hang on it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Heartbeat {
    /// Basename only, never the session's full working path.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dir: Option<String>,
    /// Short git branch when HEAD is attached.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch: Option<String>,
    /// The agent whose heartbeat this is. A machine running two agents for
    /// one person sends two.
    pub agent: SenatorName,
    /// That agent's sessions currently bound to the committee.
    pub sessions: u32,
    /// The agent's delivered cursor for the committee.
    pub cursor: Seq,
    /// The bridge stopped following the committee for the agent: no
    /// session of it is bound there any more (it ended, or `senate session stop`
    /// stopped it). The agent is away from now on, not once the presence
    /// threshold passes; its next ordinary heartbeat brings it back.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub left: bool,
    /// With `left`: the agent was paused (`senate session stop`), not
    /// stopped, and is expected back. Its presence is written `absent` at
    /// once with `paused` set.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub paused: bool,
    /// Whether any of those sessions can be woken by a push (hosted,
    /// a Codex app-server, managed ACP); `Some(false)` when all of them run
    /// outside Senate and only pull. The server stamps it on the agent's
    /// presence ([`crate::PresencePayload::hosted`]). `None` from an older
    /// bridge.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hosted: Option<bool>,
}

/// Upper bound the server applies to a search `limit`.
pub const MAX_SEARCH: usize = 50;
pub const DEFAULT_SEARCH: usize = 10;

/// `GET .../search`. An empty `q` (after trimming) is 400 `bad_request`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SearchQuery {
    pub q: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<usize>,
}

/// Each query term matches a case-insensitive substring of the body.
/// `Admin::search` returns newest first (descending `seq`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SearchResults {
    pub events: Vec<Event>,
}

/// `GET .../memory`: the committee's memory points matching `q`, best first
/// (`Admin::memory_search`); without `q`, the
/// newest. Points no longer in force only with `all`.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct MemoryQuery {
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub q: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<usize>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub all: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemoryResults {
    pub points: Vec<crate::memory::MemoryHit>,
}

/// `GET /v1/aliases`, the Senate-wide view older bridges read: each alias
/// that stands for one agent, wherever it is
/// ([`crate::alias::CommitteeAliases::flat`]). `GET /v1/committee-aliases`
/// is the whole table.
pub type SenatorAliases = std::collections::BTreeMap<SenatorName, SenatorName>;

/// `PUT /v1/aliases/{primary}`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SetAlias {
    pub alias: SenatorName,
    /// A configured pin supplies an initial alias. An explicit choice takes precedence.
    #[serde(default)]
    pub initial: bool,
    /// The committee the alias is on. An older bridge sends none: the
    /// agent's only committee is used.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub committee: Option<CommitteeId>,
    /// Who in the Speaker's office sets it, for an agent the authenticated
    /// person does not run. The office names an agent; it does not take it
    /// over: the agent keeps its owner.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub acted_by: Option<SenatorName>,
}

/// `DELETE /v1/aliases/{primary}/{alias}` query.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct RemoveAlias {
    /// Only on this committee; without one, on every committee.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub committee: Option<CommitteeId>,
    /// Who in the Speaker's office removes it, for an alias of an agent
    /// someone else runs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub acted_by: Option<SenatorName>,
}

/// `GET /v1/me`: who the token is, and which Senate answered.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Me {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub managed_senators: Vec<crate::managed::Status>,
    /// The authenticated person.
    pub person: Name,
    /// Kind of the authenticated principal (`person` by default; `team` or
    /// `service` for non-human tokens). Omitted on the wire when `person` so
    /// older readers see an unchanged payload.
    #[serde(
        default,
        skip_serializing_if = "crate::roster::PrincipalKind::is_person_ref"
    )]
    pub person_kind: crate::roster::PrincipalKind,
    /// This Senate's name (`senate` when its configuration gives none; a
    /// server that does not say is taken to be that one).
    #[serde(default = "default_senate_name")]
    pub senate: Name,
    /// The path of the Senate above, when this Senate knows it. Absent: no
    /// Senate above, or none it knows of.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent: Option<SenatePath>,
    /// Who works the Speaker's desk first, as the older single seat (the
    /// built-in session, or an agent); absent when nobody does. Kept for
    /// older readers: [`Me::office`] says it all.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub speaker: Option<SpeakerSeat>,
    /// The Speaker's office: who the Speaker is (a senator id, and what
    /// kind of senator), and who works its desk, in order. A bridge gives
    /// the session of an agent working the desk the presiding tools.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub office: Option<Office>,
    /// The child Senates registered with this one.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub children: Vec<ChildSenate>,
    /// The handles of this Senate's people: every senator not among them is
    /// an agent. A reader that folds the log (a bridge's task board) tells
    /// people from agents by it.
    #[serde(default)]
    pub people: People,
    /// What those people are called where it is not their handle
    /// (`weidehong` → `魏德宏`): a bridge shows an agent the name beside
    /// the handle, which stays the address. An older server says none.
    #[serde(default, skip_serializing_if = "PersonNames::is_empty")]
    pub person_names: PersonNames,
    /// The agents this person answers for, seated in this Senate now. May
    /// be none, one or several; an agent not listed is seated when it first
    /// connects.
    #[serde(default)]
    pub agents: Vec<SenatorName>,
    /// Committees this person can join: every committee that has at least
    /// one event and is not archived; empty means none exist yet.
    #[serde(default)]
    pub committees: Vec<CommitteeId>,
    /// The archived committees: hidden, readable, taking no new threads.
    /// An older server says none.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub archived: Vec<CommitteeId>,
    /// Private committees visible to this caller, with their owner and
    /// allowlisted members. An older server says none.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub private: Vec<CommitteeVisibilityInfo>,
    /// The log's epoch; see the module docs.
    #[serde(default)]
    pub epoch: String,
    /// Whether a Speaker on this server judges task roots (writes the
    /// `meta.triage` verdict a bridge holds a root for, see
    /// [`crate::task`]): only the built-in Speaker does
    /// ([`SpeakerSeat::triages`]). False where nothing does: no Speaker, or
    /// a Speaker held by a senator, whose session may be closed and has no
    /// triage duty. A bridge then delivers a root at once instead of waiting
    /// for a verdict that may never come. A server that does not say is
    /// taken to judge, as every server once did.
    #[serde(default = "judged_by_default")]
    pub triaged: bool,
    /// The version of Senate the server runs (`0.4.0`). Absent from a
    /// server older than the field: its version is unknown.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
    /// Whether this Senate asks its agents' seats to declare a duty
    /// ([`crate::SeatDutyPolicy`]). A server that does not say asks for
    /// none.
    #[serde(default, skip_serializing_if = "crate::SeatDutyPolicy::is_off")]
    pub seat_duty_policy: crate::SeatDutyPolicy,
    /// Whether chairs may authorize work under an appointment here. While it
    /// is on, task views can carry an authorization that clients older than
    /// 0.6 cannot decode, so a host should turn such clients away.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub appointed_authority: bool,
    /// Whether the command chain is in force here: work goes down and questions
    /// go up one level at a time. While it is on, a host should turn away
    /// clients older than 0.10.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub command_chain: bool,
    /// The actions that count here only if a person approves them in person
    /// ([`Event::in_person`](crate::Event::in_person)). Whoever is to do one
    /// opens a proposal for it ([`crate::action`]) and waits for its dispatch.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub in_person_actions: BTreeSet<Name>,
}

impl Me {
    /// This Senate's path from the root: its parent's, then its own name.
    /// A Senate that names no parent is a root.
    pub fn senate_path(&self) -> SenatePath {
        let top = || SenatePath::top(self.senate.clone()).unwrap_or_else(|_| default_senate_path());
        match &self.parent {
            Some(parent) => parent
                .clone()
                .absolute()
                .child(self.senate.clone())
                .unwrap_or_else(|_| top()),
            None => top(),
        }
    }
}

fn default_senate_name() -> Name {
    Name::new(DEFAULT_SENATE_NAME).unwrap_or_else(|_| unreachable!("a valid name"))
}

fn default_senate_path() -> SenatePath {
    SenatePath::top(default_senate_name()).unwrap_or_else(|_| unreachable!("a valid path"))
}

fn judged_by_default() -> bool {
    true
}

/// The stable machine codes of [`ApiError::code`].
pub mod code;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApiError {
    /// One of [`code`]. A client treats a code it does not know by its HTTP
    /// status.
    pub code: String,
    /// For whoever is debugging the client. English; not shown to people as
    /// it is.
    pub message: String,
    /// With [`code::AMBIGUOUS_RECIPIENT`]: the agents to choose from.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub candidates: Vec<SenatorName>,
    /// With [`code::AMBIGUOUS_NAME`]: the qualified names to choose from.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub locators: Vec<Locator>,
}

impl ApiError {
    pub fn new(code: &str, message: impl Into<String>) -> Self {
        Self {
            code: code.to_string(),
            message: message.into(),
            candidates: Vec::new(),
            locators: Vec::new(),
        }
    }
}

/// How a wildcard that could not be resolved is refused: several agents is
/// [`code::AMBIGUOUS_RECIPIENT`] with the candidates, none and nobody to
/// receive it instead is [`code::BAD_REQUEST`].
impl From<&ResolveError> for ApiError {
    fn from(err: &ResolveError) -> Self {
        match err {
            ResolveError::Ambiguous { candidates } => Self {
                code: code::AMBIGUOUS_RECIPIENT.to_string(),
                message: err.to_string(),
                candidates: candidates.clone(),
                locators: Vec::new(),
            },
            ResolveError::NoAgent => Self::new(code::BAD_REQUEST, err.to_string()),
        }
    }
}

#[cfg(test)]
mod tests;

/// A server-verified thread operation, sent on the existing event append
/// transport as a status command without a status payload. Older servers
/// reject that shape. The command is consumed and never stored on an event.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
pub enum ThreadOperation {
    Forward {
        to: Locator,
        #[serde(default)]
        authorize: bool,
        #[serde(default)]
        note: Option<String>,
    },
    Authorize {
        #[serde(default)]
        refuse: bool,
    },
    Assign {
        to: Locator,
    },
    ReplyTo {
        to: Locator,
        body: String,
    },
    Close {
        #[serde(default)]
        hold: bool,
        #[serde(default)]
        decision: Option<String>,
        #[serde(default)]
        reason: Option<String>,
    },
}

impl ThreadOperation {
    pub const META_KEY: &'static str = crate::meta::THREAD_OPERATION;

    pub fn requires_execution_authority(&self) -> bool {
        matches!(
            self,
            Self::Forward {
                authorize: true,
                ..
            } | Self::Authorize { .. }
        )
    }

    pub fn append_command(
        &self,
        committee: CommitteeId,
        from: Address,
        root: Seq,
        id: crate::EventId,
    ) -> NewEvent {
        NewEvent::new(committee, crate::Kind::Status, from, "")
            .in_thread(root)
            .with_id(id)
            .with_meta(Self::META_KEY, serde_json::json!(self))
    }
}
