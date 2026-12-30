//! Whether work that a chair or the Speaker answers for may start now.
use serde::{Deserialize, Serialize};

use crate::{
    Address, Event, EventId, ExecutionAuthMode, ExecutionAuthPayload, HandoffBasis, Kind, Name,
    SenatorName,
};

/// The server's answer for one request, as things stand when it is asked.
/// Never persisted by receivers.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct DelegationPermit {
    pub event_id: EventId,
    /// What [`grant_id`] names. For a request that the command chain put to
    /// the chair: the appointment of the one that took it on.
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
/// when the chair accepted the work from elsewhere. Work that the Speaker gave
/// an agent itself rests on nothing but the request.
///
/// Where there is one, a receiver asks for the permit before it starts. That
/// includes what a version before 0.6 authorized in another way: the server
/// gives no permit for it, so it does not start.
pub fn grant_id(event: &Event) -> Option<EventId> {
    if let Some(handoff) = crate::Handoff::of(event) {
        return Some(handoff.term);
    }
    match ExecutionAuthPayload::of(event)?.mode {
        ExecutionAuthMode::Appointed { appointment, .. } => Some(appointment),
        ExecutionAuthMode::Speaker { appointment } => {
            Some(appointment.unwrap_or_else(|| event.id.clone()))
        }
        ExecutionAuthMode::Delegated { grant_id, .. }
        | ExecutionAuthMode::PersonalSecretary { grant_id, .. } => Some(grant_id),
        ExecutionAuthMode::SecretaryProxy { .. } => Some(event.id.clone()),
        ExecutionAuthMode::Direct
        | ExecutionAuthMode::Joint { .. }
        | ExecutionAuthMode::Unknown(_) => None,
    }
}

impl DelegationPermit {
    pub fn allows(&self, event: &Event, seat: &SenatorName, owner: &Name) -> bool {
        // What the chain put to the chair is for whoever holds the office when it
        // is taken on, which may be a later one than the request names.
        let of_office =
            || crate::Handoff::of(event).is_some_and(|h| h.basis == HandoffBasis::Chain);
        let as_written = grant_id(event).as_ref() == Some(&self.grant_id)
            && event.to == [Address::senator(seat)];
        self.event_id == event.id
            && &self.owner == owner
            && &self.seat == seat
            && (as_written || of_office())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{CommitteeId, NewEvent, Seq};

    /// A machine compares the server's answer with the request it holds.
    #[test]
    fn a_permit_is_for_one_request_as_it_was_given() {
        let seat = |name: &str| name.parse::<SenatorName>().unwrap();
        let (worker, alice) = (seat("worker"), Name::new("alice").unwrap());
        let term = EventId::new();
        let stamp = ExecutionAuthPayload {
            authorized_by: alice.clone(),
            mode: ExecutionAuthMode::Appointed {
                chair: seat("lead"),
                appointment: term.clone(),
            },
            note: None,
            target_event_id: None,
        };
        let ios = CommitteeId::new("ios").unwrap();
        let lead = Address::senator(&seat("lead"));
        let work = NewEvent::new(ios, Kind::Request, lead, "build it")
            .to(Address::senator(&worker))
            .with_meta(crate::meta::EXECUTION_AUTH, stamp.value());
        let mut work = work.into_event(Seq(1), chrono::Utc::now());
        let mut permit = DelegationPermit {
            event_id: work.id.clone(),
            grant_id: term.clone(),
            owner: alice.clone(),
            seat: worker.clone(),
        };
        assert!(permit.allows(&work, &worker, &alice));
        permit.grant_id = EventId::new();
        assert!(!permit.allows(&work, &worker, &alice), "another term");
        permit.grant_id = term;
        work.to.push(Address::senator(&seat("other")));
        assert!(!permit.allows(&work, &worker, &alice), "for two");
    }
}
