//! Whether work that a chair's appointment covers may start now.
use serde::{Deserialize, Serialize};

use crate::{
    Address, Event, EventId, ExecutionAuthMode, ExecutionAuthPayload, Kind, Name, SenatorName,
};

/// The server's answer for one request, as things stand when it is asked.
/// Never persisted by receivers.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct DelegationPermit {
    pub event_id: EventId,
    /// The chair's [`Appointment`](crate::Appointment).
    pub grant_id: EventId,
    pub owner: Name,
    pub seat: SenatorName,
}

/// A request a senator addressed only to itself: how a chair asks its person
/// to approve a task it does itself. The server admits one only from the
/// current chair as a new root; only the chair's owner in person may decide it.
pub fn is_self_request(kind: &Kind, from: &Address, to: &[Address]) -> bool {
    *kind == Kind::Request && from.as_senator().is_some() && to.contains(from)
}

/// ID of the committee event a permit rests on: the chair's appointment, also
/// when the chair accepted the work from elsewhere.
pub fn grant_id(event: &Event) -> Option<EventId> {
    if let Some(handoff) = crate::Handoff::of(event) {
        return Some(handoff.term);
    }
    match ExecutionAuthPayload::of(event)?.mode {
        ExecutionAuthMode::Appointed { appointment, .. } => Some(appointment),
        _ => None,
    }
}

impl DelegationPermit {
    pub fn allows(&self, event: &Event, seat: &SenatorName, owner: &Name) -> bool {
        self.event_id == event.id
            && grant_id(event).as_ref() == Some(&self.grant_id)
            && &self.owner == owner
            && &self.seat == seat
            && event.to == [Address::senator(seat)]
    }
}
