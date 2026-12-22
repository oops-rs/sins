//! Who is secretary of a committee, and the work a secretary hands over.
//!
//! The Speaker appoints a secretary for named committees. Each of them
//! records it in its own log ([`SecretaryPayload`]), under one appointment ID,
//! so the log that a chair is appointed in also says who may appoint it.
//! Nothing else makes a secretary: the desk lists
//! ([`Secretaries`](crate::api::Secretaries)) say who answers for whom and
//! give no authority here.
//!
//! An appointment that has ended in a committee never resumes there, whatever
//! is written later. Appointing the same secretary again takes a new ID.
//!
//! A secretary moves work through chairs, with a [`Handoff`](crate::Handoff).

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::Address;
use crate::chair::AppointmentBasis;
use crate::committee_seat::{CommitteeSeatAction, CommitteeSeatChange};
use crate::event::{Event, meta};
use crate::ids::{EventId, Seq};
use crate::senator::SenatorName;

/// `meta["secretary_appointment"]` on a `note` from `committee`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct SecretaryPayload {
    /// The appointment, the same in every committee it covers.
    pub id: EventId,
    pub secretary: SenatorName,
    pub action: SecretaryAction,
    /// The authority it was made on. For an end, who removed the secretary; it
    /// ends the appointment whatever it says. An appointment without one this version
    /// accepts makes nobody secretary.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub basis: Option<AppointmentBasis>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum SecretaryAction {
    Appoint,
    End,
}

impl SecretaryPayload {
    pub const META_KEY: &'static str = meta::SECRETARY_APPOINTMENT;

    pub fn of(event: &Event) -> Option<Self> {
        if event.from != Address::Committee {
            return None;
        }
        serde_json::from_value(event.meta.get(Self::META_KEY)?.clone()).ok()
    }

    pub fn value(&self) -> Value {
        serde_json::to_value(self).unwrap_or(Value::Null)
    }
}

/// One secretary's term on one committee.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct SecretaryAppointment {
    pub id: EventId,
    pub secretary: SenatorName,
    /// The Speaker who made it, or the later one who last confirmed it.
    pub by: SenatorName,
    /// The host did not verify that a person was present when `by` made or
    /// confirmed it. A record only.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub unverified: bool,
    pub since: Seq,
    /// The event that ended it. An ended appointment never resumes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ended: Option<Seq>,
}

/// Every secretary appointment of one committee, folded from its log.
#[derive(Debug, Clone, Default)]
pub struct SecretaryFold {
    head: Seq,
    appointments: Vec<SecretaryAppointment>,
}

impl SecretaryFold {
    pub fn observe(&mut self, event: &Event) {
        if event.seq <= self.head {
            return;
        }
        self.head = event.seq;
        if let Some(change) = CommitteeSeatChange::of(event) {
            // Removed from the committee: its secretary no longer.
            if change.action == CommitteeSeatAction::Unseat {
                self.end(&change.senator, event.seq);
            }
            return;
        }
        let Some(change) = SecretaryPayload::of(event) else {
            return;
        };
        match (change.action, change.basis) {
            (SecretaryAction::End, _) => {
                if self
                    .current(&change.secretary)
                    .is_some_and(|a| a.id == change.id)
                {
                    self.end(&change.secretary, event.seq);
                }
            }
            (
                SecretaryAction::Appoint,
                Some(AppointmentBasis::Speaker {
                    speaker,
                    unverified,
                    ..
                }),
            ) => {
                if let Some(known) = self.appointments.iter_mut().find(|a| a.id == change.id) {
                    if known.ended.is_none() && known.secretary == change.secretary {
                        known.by = speaker;
                        known.unverified = unverified;
                    }
                } else if self.current(&change.secretary).is_none() {
                    self.appointments.push(SecretaryAppointment {
                        id: change.id,
                        secretary: change.secretary,
                        by: speaker,
                        unverified,
                        since: event.seq,
                        ended: None,
                    });
                }
            }
            (SecretaryAction::Appoint, _) => {}
        }
    }

    fn end(&mut self, secretary: &SenatorName, at: Seq) {
        for a in &mut self.appointments {
            if &a.secretary == secretary {
                a.ended.get_or_insert(at);
            }
        }
    }

    /// The appointment `secretary` holds here now.
    pub fn current(&self, secretary: &SenatorName) -> Option<&SecretaryAppointment> {
        current(&self.appointments, secretary)
    }

    /// Every appointment, oldest first.
    pub fn appointments(&self) -> &[SecretaryAppointment] {
        &self.appointments
    }
}

pub(crate) fn current<'a>(
    appointments: &'a [SecretaryAppointment],
    secretary: &SenatorName,
) -> Option<&'a SecretaryAppointment> {
    appointments
        .iter()
        .find(|a| a.ended.is_none() && &a.secretary == secretary)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{CommitteeId, Kind, NewEvent};

    fn name(s: &str) -> SenatorName {
        s.parse().unwrap()
    }

    fn event(seq: u64, payload: Value) -> Event {
        NewEvent::new(
            CommitteeId::new("core").unwrap(),
            Kind::Note,
            Address::Committee,
            "",
        )
        .with_meta(SecretaryPayload::META_KEY, payload)
        .into_event(Seq(seq), chrono::Utc::now())
    }

    fn change(seq: u64, id: &EventId, action: SecretaryAction, by: &str) -> Event {
        let payload = SecretaryPayload {
            id: id.clone(),
            secretary: name("clerk"),
            action,
            basis: Some(AppointmentBasis::Speaker {
                speaker: name(by),
                session: false,
                unverified: false,
            }),
        };
        event(seq, payload.value())
    }

    #[test]
    fn an_ended_appointment_never_resumes_and_a_confirmed_one_keeps_its_id() {
        use SecretaryAction::{Appoint, End};
        let (first, second) = (EventId::new(), EventId::new());
        let mut fold = SecretaryFold::default();
        fold.observe(&change(1, &first, Appoint, "alice"));
        fold.observe(&change(2, &first, Appoint, "bob"));
        let held = fold.current(&name("clerk")).unwrap().clone();
        assert_eq!((held.since, held.by), (Seq(1), name("bob")));
        // Another ID neither replaces nor ends it.
        fold.observe(&change(3, &second, Appoint, "alice"));
        fold.observe(&change(4, &second, End, "alice"));
        assert_eq!(fold.current(&name("clerk")).unwrap().id, first);
        fold.observe(&change(5, &first, End, "alice"));
        fold.observe(&change(6, &first, Appoint, "alice"));
        assert_eq!(fold.current(&name("clerk")), None);
        fold.observe(&change(7, &second, Appoint, "alice"));
        assert_eq!(fold.current(&name("clerk")).unwrap().id, second);
        assert_eq!(fold.appointments()[0].ended, Some(Seq(5)));
    }

    #[test]
    fn only_a_basis_this_version_accepts_makes_a_secretary() {
        let mut fold = SecretaryFold::default();
        let id = EventId::new();
        for (seq, basis) in (1..).zip([
            Value::Null,
            serde_json::json!({"kind": "from_later"}),
            serde_json::json!({"kind": "secretary", "secretary": "clerk", "appointment": id}),
        ]) {
            let mut payload =
                serde_json::json!({"id": id, "secretary": "clerk", "action": "appoint"});
            if !basis.is_null() {
                payload["basis"] = basis;
            }
            fold.observe(&event(seq, payload));
        }
        assert!(fold.appointments().is_empty());
        // Nor does anybody but the committee write one.
        let mut forged = change(9, &id, SecretaryAction::Appoint, "alice");
        forged.from = Address::Speaker;
        fold.observe(&forged);
        assert!(fold.appointments().is_empty());
    }
}
