//! What an execution stamp ([`crate::meta::EXECUTION_AUTH`]) on an event means.
//!
//! Two questions are easy to confuse, and only these functions answer them:
//!
//! - **Does the event carry a stamp at all?** [`is_stamped`] counts a stamp
//!   this version cannot decode. Use it to refuse, reserve or bind a stamp.
//! - **Does the stamp authorize the work?** [`authorizes`] and [`accepts`]
//!   count only a stamp this version decodes and accepts. Use them to let
//!   work proceed.

use crate::{Event, ExecutionAuthMode, ExecutionAuthPayload, Name};

/// Whether `auth` is a mode this version accepts as authorization. The match
/// has no wildcard, so a new mode cannot count as authorized by default.
pub(crate) fn accepts(auth: &ExecutionAuthPayload) -> bool {
    match auth.mode {
        ExecutionAuthMode::Direct
        | ExecutionAuthMode::PersonalSecretary { .. }
        | ExecutionAuthMode::Delegated { .. }
        | ExecutionAuthMode::Joint { .. }
        | ExecutionAuthMode::SecretaryProxy { .. }
        | ExecutionAuthMode::Appointed { .. }
        | ExecutionAuthMode::Speaker { .. } => true,
        ExecutionAuthMode::Unknown(_) => false,
    }
}

/// The person who approved this piece of work, whose task it therefore is.
/// Nobody approved work that a chair or the Speaker assigned.
pub(crate) fn approver(auth: &ExecutionAuthPayload) -> Option<&Name> {
    match auth.mode {
        ExecutionAuthMode::Direct
        | ExecutionAuthMode::PersonalSecretary { .. }
        | ExecutionAuthMode::Delegated { .. }
        | ExecutionAuthMode::Joint { .. }
        | ExecutionAuthMode::SecretaryProxy { .. } => Some(&auth.authorized_by),
        ExecutionAuthMode::Appointed { .. }
        | ExecutionAuthMode::Speaker { .. }
        | ExecutionAuthMode::Unknown(_) => None,
    }
}

/// Whether `event` carries a stamp that authorizes it. The server checked the
/// stamp when it was written; this does not say its grant is still current.
pub(crate) fn authorizes(event: &Event) -> bool {
    ExecutionAuthPayload::of(event).is_some()
}

/// Whether `event` decides on the request its thread is about: it authorizes or
/// refuses it. A request has one decision, whoever made it.
#[cfg(feature = "memory")]
pub(crate) fn is_decision(event: &Event) -> bool {
    ExecutionAuthPayload::grant_of(event).is_some()
        || event.meta.contains_key(crate::meta::EXECUTION_REFUSED)
}

/// Whether `event_meta` carries a stamp, even one that cannot be decoded.
#[cfg(feature = "memory")]
pub(crate) fn is_stamped(event_meta: &serde_json::Map<String, serde_json::Value>) -> bool {
    event_meta.contains_key(crate::meta::EXECUTION_AUTH)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Address, EventId, Kind, NewEvent, Seq, meta};
    use serde_json::json;

    fn stamped(stamp: serde_json::Value) -> Result<Event, Box<dyn std::error::Error>> {
        Ok(NewEvent::new(
            crate::CommitteeId::new("core")?,
            Kind::Request,
            Address::Speaker,
            "work",
        )
        .with_id(EventId::new())
        .with_meta(meta::EXECUTION_AUTH, stamp)
        .into_event(Seq(1), chrono::Utc::now()))
    }

    #[test]
    fn a_stamp_this_version_cannot_decode_is_present_but_authorizes_nothing()
    -> Result<(), Box<dyn std::error::Error>> {
        let known = stamped(json!({"authorized_by": "alice", "mode": {"kind": "direct"}}))?;
        assert!(authorizes(&known));

        let future = stamped(json!({"authorized_by": "alice", "mode": {"kind": "from_later"}}))?;
        assert!(!authorizes(&future));
        // Passing it on keeps what the later version wrote.
        let kept = ExecutionAuthPayload::decode(&future.meta).ok_or("not decoded")?;
        assert_eq!(Some(&kept.value()), future.meta.get(meta::EXECUTION_AUTH));
        assert_eq!(approver(&kept), None);
        #[cfg(feature = "memory")]
        assert!(is_stamped(&known.meta) && is_stamped(&future.meta));
        Ok(())
    }
}
