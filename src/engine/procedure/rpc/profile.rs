//! Directional profile negotiation for an already authenticated connection.
//! Version 1 has no extension fields. Reject extra constraints rather than
//! agreeing to a contract whose requirements we cannot enforce.
use serde::{Deserialize, Serialize};

/// Submit, resolve and read a task. The suffix is part of the exact wire ID.
pub use crate::procedure::TASK_EXCHANGE_V1 as TASK_EXCHANGE;

/// Session-only variant. Requires an explicit opt-in and has no restart guarantee.
pub const SESSION_EXCHANGE: &str = "task-exchange-session/1";

/// A capability offered to this peer. Unknown profiles and roles are inert.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Offer {
    pub profile: String,
    pub role: String,
}

/// The receiver's current log epoch and explicitly exported operations.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Discovery {
    pub epoch: String,
    pub offers: Vec<Offer>,
}

/// Persist with the request and peer identity before sending. A retry must
/// retain this selection even if the receiver advertises a newer profile.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Negotiated {
    pub profile: String,
    pub epoch: String,
}

impl Discovery {
    /// Select a contract for a **new** request. Nothing is enabled by default.
    /// Both the sender's allowlist and the receiver's offer must include the
    /// exact supported version. This does not authorize an operation.
    pub fn negotiate(&self, allowed: &[&str]) -> Option<Negotiated> {
        if self.epoch.trim().is_empty() {
            return None;
        }
        allowed
            .iter()
            .find(|&&name| {
                matches!(name, TASK_EXCHANGE | SESSION_EXCHANGE)
                    && self
                        .offers
                        .iter()
                        .any(|offer| offer.profile == name && offer.role == "receive")
            })
            .map(|name| Negotiated {
                profile: (*name).to_owned(),
                epoch: self.epoch.clone(),
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn selection_requires_a_supported_profile_direction_and_epoch() {
        let mut peer = Discovery {
            epoch: "a".into(),
            offers: vec![Offer {
                profile: TASK_EXCHANGE.into(),
                role: "receive".into(),
            }],
        };
        let allowed = &[TASK_EXCHANGE];
        let pinned = peer.negotiate(allowed).unwrap();
        assert_eq!(
            serde_json::to_value(&pinned).unwrap(),
            json!({"profile":"task-exchange/1","epoch":"a"})
        );
        assert_eq!(peer.negotiate(&[]), None);
        assert_eq!(peer.negotiate(&["task-exchange/2"]), None);
        peer.epoch = "b".into();
        assert_ne!(peer.negotiate(allowed).unwrap(), pinned);
        peer.epoch = " ".into();
        assert_eq!(peer.negotiate(allowed), None);
        peer.epoch = "a".into();
        peer.offers[0].role = "send".into();
        assert_eq!(peer.negotiate(allowed), None);
        peer.offers[0].role = "receive".into();
        peer.offers[0].profile = "task-exchange/2".into();
        assert_eq!(peer.negotiate(&["task-exchange/2", TASK_EXCHANGE]), None);
        peer.offers.clear();
        assert_eq!(peer.negotiate(allowed), None);
    }

    #[test]
    fn malformed_discovery_cannot_discard_an_unknown_constraint() {
        let offer = json!({"profile":TASK_EXCHANGE,"role":"receive"});
        let valid = json!({"epoch":"a","offers":[offer]});
        let mut top = valid.clone();
        top["requires"] = json!(["future"]);
        let mut nested = valid.clone();
        nested["offers"][0]["requires"] = json!(["future"]);
        assert!(serde_json::from_value::<Discovery>(valid).is_ok());
        for invalid in [top, nested, json!({"epoch":"a"}), json!({"offers":[offer]})] {
            assert!(serde_json::from_value::<Discovery>(invalid).is_err());
        }
    }
}
