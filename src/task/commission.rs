//! Commission priority and notification signals.

use super::*;

/// Unified commission priority bucket (`Blocked → PendingAcceptance → CompletedUnread → InProgress`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CommissionBucket {
    Blocked = 0,
    /// Reserved hook for Phase C W3 (`awaiting_acceptance`).
    PendingAcceptance = 1,
    CompletedUnread = 2,
    InProgress = 3,
    CompletedRead = 4,
}

impl CommissionBucket {
    pub fn wire(self) -> &'static str {
        match self {
            Self::Blocked => "blocked",
            Self::PendingAcceptance => "pending_acceptance",
            Self::CompletedUnread => "completed_unread",
            Self::InProgress => "in_progress",
            Self::CompletedRead => "completed_read",
        }
    }
}

/// Notification signal kind emitted for a sponsored task thread.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CommissionSignalKind {
    Blocked,
    Completed,
}

/// Root metadata cached by the bridge to classify sponsored task events.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommissionRoot {
    pub from: Address,
    pub desk_person: Option<Name>,
    pub execution_auth: Option<crate::ExecutionAuthPayload>,
    pub origin: Option<crate::Origin>,
    pub answered: bool,
}

impl CommissionRoot {
    pub fn from_event(root: &Event) -> Self {
        Self {
            from: root.from.clone(),
            desk_person: desk_person(root),
            execution_auth: crate::ExecutionAuthPayload::of(root),
            origin: crate::Origin::of(root),
            answered: false,
        }
    }

    pub fn is_sponsored_by(&self, person: &Name) -> bool {
        is_root_sponsored_by(
            &self.from,
            self.desk_person.as_ref(),
            self.execution_auth.as_ref(),
            person,
        )
    }
}

/// A deduplicated notification signal for the human sponsor of a task thread.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommissionSignal {
    pub kind: CommissionSignalKind,
    /// Canonical thread key: origin `(committee, thread)` when forwarded across
    /// committees, otherwise `(committee, root)`.
    pub origin_committee: crate::CommitteeId,
    pub origin_root: Seq,
    /// Per-signal dedup key (blocker seq for `Blocked`, canonical downstream
    /// answer `EventId` for `Completed`).
    pub discriminator: String,
    pub text: String,
}

/// Classify `event` in a thread rooted at `root` for `person`:
/// - `StatusState::Suspended` -> `Blocked`, unless somebody took it over or it
///   waits for a chair, the Speaker or an agent to decide
/// - First non-provisional `Kind::Answer` -> `Completed`
/// - Progress / `Processing` / unrelated threads -> `None`
pub fn commission_signal(
    event: &Event,
    root: &CommissionRoot,
    person: &Name,
    already_answered: bool,
) -> Option<CommissionSignal> {
    if !root.is_sponsored_by(person)
        || person_of(&event.from).as_ref() == Some(person)
        || is_provisional(event)
    {
        return None;
    }
    let (origin_committee, origin_root) = root
        .origin
        .as_ref()
        .and_then(|o| o.locator.committee().map(|c| (c.clone(), o.thread)))
        .unwrap_or_else(|| (event.committee.clone(), event.thread.unwrap_or(event.seq)));

    match event.kind {
        Kind::Status => {
            let status = StatusPayload::of(event)?;
            if status.state == StatusState::Suspended
                && status.takeover.is_none()
                && status.waiting_on.is_none()
            {
                Some(CommissionSignal {
                    kind: CommissionSignalKind::Blocked,
                    origin_committee,
                    origin_root,
                    discriminator: event.seq.0.to_string(),
                    text: status.reason.unwrap_or_default(),
                })
            } else {
                None
            }
        }
        Kind::Answer if !already_answered => {
            let discriminator = event
                .meta
                .get(meta::RELAYED_EVENT_ID)
                .and_then(Value::as_str)
                .map(str::to_owned)
                .unwrap_or_else(|| event.id.to_string());
            Some(CommissionSignal {
                kind: CommissionSignalKind::Completed,
                origin_committee,
                origin_root,
                discriminator,
                text: event.body.clone(),
            })
        }
        _ => None,
    }
}
