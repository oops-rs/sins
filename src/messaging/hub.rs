//! Event receipts, mirror references and deterministic log helpers.
use crate::continuity::presence_event;
use crate::{
    Address, AgentPresence, CommitteeId, Event, Name, NewEvent, People, PresencePayload,
    PresenceState, ResolveError, SenatorName, Seq,
};
use chrono::{DateTime, Utc};
#[cfg(any(test, feature = "fixture"))]
mod fixture;
#[cfg(any(test, feature = "fixture"))]
pub use fixture::FixtureBackend;
#[derive(Debug, thiserror::Error)]
pub enum HubError {
    #[error("event rejected: {0}")]
    Rejected(String),
    /// A `senator::*` recipient could not be made concrete. For
    /// [`ResolveError::Ambiguous`] the candidates are in the error.
    #[error("recipient not resolved: {0}")]
    Unresolved(#[from] ResolveError),
    #[error("not found: {0}")]
    NotFound(String),
    #[error("hub unavailable: {0}")]
    Unavailable(String),
    #[error(transparent)]
    Other(#[from] Box<dyn std::error::Error + Send + Sync>),
}

#[derive(Debug, Clone, PartialEq)]
pub struct Appended {
    pub event: Event,
    /// The event id was already stored; `event` is the original.
    pub duplicate: bool,
}

/// One outbound copy of a log event on a platform. Lets a person's reply in
/// a platform thread be tied back to the log thread it mirrors, and lets a
/// restarted Speaker skip copies it already posted.
///
/// An event may have several copies: a relay's acknowledgement in the
/// person's thread *and* the question as a root in the agent group.
/// `target` names which copy this is and is unique per `(committee, seq,
/// platform)`; the Speaker uses the group it posted into, plus a role suffix
/// when one group gets two copies (e.g. `refund-backend#ack`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MirrorRef {
    pub committee: CommitteeId,
    pub seq: Seq,
    pub platform: String,
    pub target: String,
    pub message_ref: String,
    pub thread_ref: Option<String>,
}

/// Why [`reassign_transition`] refused.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ReassignRefused {
    #[error("work moves from an agent to an agent, and {0} is a person")]
    NotAnAgent(SenatorName),
    #[error("{0} is not reassigned")]
    NotReassigned(SenatorName),
    #[error("{0}'s own work is reassigned; hand that back first")]
    OwnerReassigned(SenatorName),
}

impl From<ReassignRefused> for HubError {
    fn from(refused: ReassignRefused) -> Self {
        Self::Rejected(refused.to_string())
    }
}

/// What `Admin::reassign` should write, given the agents' presence now:
/// `Ok(None)` when nothing changes. Shared by the server and test hubs so
/// both apply the same rules.
pub fn reassign_transition(
    board: &[AgentPresence],
    people: &People,
    head: Seq,
    agent: &SenatorName,
    new_owner: &SenatorName,
    now: DateTime<Utc>,
) -> Result<Option<PresencePayload>, ReassignRefused> {
    for senator in [agent, new_owner] {
        if people.is_person(senator) {
            return Err(ReassignRefused::NotAnAgent(senator.clone()));
        }
    }
    let current = board.iter().find(|p| p.agent == *agent);
    let undo = new_owner == agent;
    if undo {
        match current {
            Some(p) if p.state == PresenceState::Reassigned => {}
            _ => return Err(ReassignRefused::NotReassigned(agent.clone())),
        }
    } else {
        if board
            .iter()
            .any(|p| p.agent == *new_owner && p.state == PresenceState::Reassigned)
        {
            return Err(ReassignRefused::OwnerReassigned(new_owner.clone()));
        }
        if let Some(p) = current
            && p.state == PresenceState::Reassigned
            && p.new_owner.as_ref() == Some(new_owner)
        {
            return Ok(None);
        }
    }
    Ok(Some(PresencePayload {
        dir: current.and_then(|p| p.dir.clone()),
        branch: current.and_then(|p| p.branch.clone()),
        hosted: current.and_then(|p| p.hosted),
        paused: false,
        agent: agent.clone(),
        state: if undo {
            PresenceState::Online
        } else {
            PresenceState::Reassigned
        },
        since: now,
        since_seq: head,
        previous: current.map(|p| p.state),
        last_seen: current.and_then(|p| p.last_seen),
        cursor: current.and_then(|p| p.cursor),
        lag: current
            .and_then(|p| p.cursor)
            .map(|c| head.0.saturating_sub(c.0)),
        new_owner: (!undo).then(|| new_owner.clone()),
    }))
}

/// [`presence_event`] for a reassignment, `on_behalf_of` the person who
/// asked for it.
pub fn reassign_event(committee: CommitteeId, payload: &PresencePayload, by: &Name) -> NewEvent {
    presence_event(committee, payload).on_behalf_of(Address::senior(by))
}

/// The lowercased whitespace-separated terms of a search query.
pub fn search_terms(query: &str) -> Vec<String> {
    query.split_whitespace().map(str::to_lowercase).collect()
}

/// Whether `body` contains every term (terms from [`search_terms`]). No terms
/// matches nothing.
pub fn matches_terms(body: &str, terms: &[String]) -> bool {
    if terms.is_empty() {
        return false;
    }
    let body = body.to_lowercase();
    terms.iter().all(|t| body.contains(t.as_str()))
}

/// Page size the default scans read with.
pub const SCAN_PAGE: usize = 500;

#[cfg(test)]
mod tests;
