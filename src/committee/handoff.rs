//! A request put to a committee's appointed chair, who decides on it.
//!
//! It comes from a secretary of that committee, or from another committee that
//! shares a secretary or a standing mandate with it. While the command chain is
//! on, it is every request that nobody above its sender gave. The server marks it
//! with a [`Handoff`]. That is no authorization to execute: work starts only once
//! the chair has accepted, while everything the request rests on still stood.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::event::{Event, Kind, NewEvent, StatusState, meta};
use crate::ids::{CommitteeId, EventId};
use crate::senator::SenatorName;
use crate::task::StatusPayload;

/// `meta["handoff"]` on a request a chair may accept. Written by the server
/// only, after the committee's writer checked it against its own log.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Handoff {
    /// Why it may be put to that chair without the Speaker's desk.
    pub basis: HandoffBasis,
    /// The appointment of the chair it was put to. No later one accepts it,
    /// not even of the same chair, unless it came by the [command
    /// chain](HandoffBasis::Chain).
    pub term: EventId,
    /// Whom the sender named, when that was not the chair.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub asked_for: Option<SenatorName>,
    /// Where it was sent from, on the copy another committee received.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<HandoffSource>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
#[non_exhaustive]
pub enum HandoffBasis {
    /// A secretary the Speaker appointed for the committee, or for both.
    Secretary {
        secretary: SenatorName,
        /// Its appointment in the receiving committee.
        appointment: EventId,
        /// Its appointment in the sending committee, when that is another. The
        /// receiving one cannot see whether it ended after the delivery.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        sending: Option<EventId>,
    },
    /// A standing mandate ([`JointMandate`](crate::joint::JointMandate))
    /// between the two committees.
    Joint { name: CommitteeId },
    /// The command chain. It waits for the office, not for one chair: when the
    /// chair changes before it was accepted, the next one decides.
    Chain,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct HandoffSource {
    pub committee: CommitteeId,
    pub sent: DateTime<Utc>,
}

/// Why a request handed to a chair can no longer be accepted, or worked on
/// once accepted. To go on, the sender asks again.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum HandoffLapse {
    /// The chair it was put to left office, even if appointed again since.
    ChairReplaced,
    /// Nobody is appointed chair now. The next one may accept it; until then it
    /// is on the Speaker's desk.
    NoChair,
    /// The secretary was removed before the chair accepted.
    SecretaryRemoved,
    /// The standing mandate was dissolved or expired before the chair accepted.
    JointEnded,
    /// The thread was archived, refused or taken over.
    Closed,
    /// The committee is archived.
    Archived,
    /// The committee became private before the chair accepted.
    Private,
    /// The chair has no seat there now, or another person runs it.
    Ineligible,
    /// Appointed authority is off in this Senate, or the command chain that it
    /// came by.
    SwitchedOff,
    /// A reason a later version gives.
    #[serde(other)]
    Unknown,
}

impl std::fmt::Display for HandoffLapse {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::ChairReplaced => "the chair it was put to is no longer in that office",
            Self::NoChair => "no chair is appointed there now",
            Self::SecretaryRemoved => "the secretary it rests on no longer covers this committee",
            Self::JointEnded => "the standing mandate it rests on has ended",
            Self::Closed => "its thread is closed",
            Self::Archived => "the committee is archived",
            Self::Private => "a private committee takes no part in requests between committees",
            Self::Ineligible => "its chair cannot take it",
            Self::SwitchedOff => "the authority it rests on is switched off in this Senate",
            Self::Unknown => "it has lapsed",
        })
    }
}

/// Whether `event` archives, refuses or takes over the thread it is in.
pub(crate) fn closes(event: &Event) -> bool {
    event.meta.contains_key(meta::EXECUTION_REFUSED)
        || StatusPayload::of(event)
            .is_some_and(|s| s.state == StatusState::Archived || s.takeover.is_some())
}

impl Handoff {
    pub const META_KEY: &'static str = meta::HANDOFF;

    pub fn of(event: &Event) -> Option<Self> {
        (event.kind == Kind::Request && event.thread.is_none()).then_some(())?;
        serde_json::from_value(event.meta.get(Self::META_KEY)?.clone()).ok()
    }

    pub fn of_new(event: &NewEvent) -> Option<Self> {
        (event.kind == Kind::Request && event.thread.is_none()).then_some(())?;
        serde_json::from_value(event.meta.get(Self::META_KEY)?.clone()).ok()
    }

    pub fn value(&self) -> Value {
        serde_json::to_value(self).unwrap_or(Value::Null)
    }

    #[cfg(feature = "memory")]
    pub(crate) fn new(basis: HandoffBasis, term: EventId) -> Self {
        Self {
            basis,
            term,
            asked_for: None,
            source: None,
        }
    }

    /// The mark of the copy that `sent`, which carries this one, is delivered as.
    #[cfg(feature = "memory")]
    pub(crate) fn delivered(mut self, sent: &Event) -> Self {
        self.source = Some(HandoffSource {
            committee: sent.committee.clone(),
            sent: sent.ts,
        });
        self
    }
}
