//! Bounded one-level delegation. Only the authenticated server issues a
//! delegated execution envelope. A displayed parent link is never a grant.
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::{
    Address, Event, EventId, ExecutionAuthMode, ExecutionAuthPayload, Kind, Name, SenatorName, Seq,
};

/// Display-only link, also present on a child that still needs approval.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Delegation {
    pub parent: Seq,
    pub parent_id: EventId,
    pub scope: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub slot: Option<u8>,
    pub expires_at: DateTime<Utc>,
}

pub const DEFAULT_LIMIT: u8 = 8;
pub const DEFAULT_TTL_SECS: u32 = 86_400;

/// The server stamps this on a direct decision or personal root. Limits are immutable, even if
/// the server policy changes before a retry or after a restart.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct DelegationBudget {
    pub limit: u8,
    pub expires_at: DateTime<Utc>,
}

/// What the person was shown. This is a ceiling on an authorization,
/// never enough by itself to issue a grant.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuthorizationPreview {
    pub root_id: EventId,
    pub budget: Option<DelegationBudget>,
}

/// A historical receipt in the parent thread. The child root, not this
/// display record, occupies the slot.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DelegationUsage {
    pub grant_id: EventId,
    pub child: Seq,
    pub worker: SenatorName,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub slot: Option<u8>,
    pub used: u8,
    pub remaining: u8,
}

/// The current result of a server-side delivery check. Never persisted by
/// receivers. Revoking delegation leaves the direct parent approval intact.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct DelegationPermit {
    pub event_id: EventId,
    /// The grant, or the chair's [`Appointment`](crate::Appointment).
    pub grant_id: EventId,
    pub owner: Name,
    pub seat: SenatorName,
    /// Absent for work under an appointment, which lasts until it ends.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<DateTime<Utc>>,
}

/// A request a senator addressed only to itself: how a chair whose task
/// came from its terminal files the one mandate its person authorizes
/// before it delegates. The server admits one only from the current chair
/// as a new root; only the chair's owner in person may decide it.
pub fn is_self_request(kind: &Kind, from: &Address, to: &[Address]) -> bool {
    *kind == Kind::Request && from.as_senator().is_some() && to.contains(from)
}

/// ID of the committee event a permit rests on: the one that supplies the
/// budget, or the chair's appointment. For a request handed to a chair it is
/// the secretary's appointment on this committee. For personal requests this
/// is the root itself, distinct from the registry grant.
pub fn grant_id(event: &Event) -> Option<EventId> {
    if let Some(handoff) = crate::Handoff::of(event) {
        return Some(handoff.appointment);
    }
    match ExecutionAuthPayload::of(event)?.mode {
        ExecutionAuthMode::Delegated { grant_id, .. } => Some(grant_id),
        ExecutionAuthMode::Appointed { appointment, .. } => Some(appointment),
        ExecutionAuthMode::PersonalSecretary { secretary, .. }
            if event.kind == Kind::Request
                && event.thread.is_none()
                && event.from == Address::senator(&secretary)
                && event.meta.contains_key(crate::meta::DELEGATION_BUDGET) =>
        {
            Some(event.id.clone())
        }
        _ => None,
    }
}

impl DelegationPermit {
    pub fn allows(
        &self,
        event: &Event,
        seat: &SenatorName,
        owner: &Name,
        now: DateTime<Utc>,
    ) -> bool {
        self.event_id == event.id
            && grant_id(event).as_ref() == Some(&self.grant_id)
            && &self.owner == owner
            && &self.seat == seat
            && event.to == [Address::senator(seat)]
            && self.expires_at.is_none_or(|end| now < end)
    }
}
