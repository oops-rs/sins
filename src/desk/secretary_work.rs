//! Explicit work shared by a principal and its appointed secretary sessions,
//! plus replaceable intelligent tasks delegated by Senate.

use std::collections::BTreeSet;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::{
    CommitteeId, DigestPoint, EventId, SenatorName, Seq, StatusState, Step, TriageVerdict,
};

/// Default lease duration for an intelligent task claim (2 minutes).
pub const DEFAULT_INTELLIGENT_LEASE_SECS: u64 = 120;
/// Maximum lease duration for an intelligent task claim (15 minutes).
pub const MAX_INTELLIGENT_LEASE_SECS: u64 = 900;

/// The committee is part of a thread's identity.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkThread {
    pub committee: CommitteeId,
    pub root: Seq,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SetSecretarySession {
    pub senator: SenatorName,
    pub appointed: bool,
}

/// Human-issued authority for one owned personal session to originate bounded
/// requests to one owned Chair. An ID identifies immutable terms for one
/// appointment. Replacing the terms or reappointing requires a fresh ID.
#[derive(Clone, Debug, Serialize, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct SecretaryGrant {
    pub id: EventId,
    pub principal: crate::Name,
    pub secretary: SenatorName,
    pub committee: CommitteeId,
    pub chair: SenatorName,
    pub expires_at: DateTime<Utc>,
    /// Number of distinct root requests across this grant's lifetime.
    pub max_requests: u32,
    /// Maximum children per root, zero for roots without onward delegation.
    pub max_children: u8,
}

/// Which intelligent capability a delegated task requires.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IntelligentTaskKind {
    SemanticTriage,
    RouteSelection,
    MemoryDigest,
    BriefTop,
    AgreementCheck,
    OfflineCover,
}

/// Lifecycle state of an intelligent task managed by Senate.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IntelligentTaskState {
    Pending,
    Claimed,
    Completed,
    Failed,
    Cancelled,
}

/// An active or expired lease on an intelligent task.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IntelligentTaskClaim {
    pub worker: SenatorName,
    pub attempt: u32,
    pub claimed_at: DateTime<Utc>,
    pub lease_until: DateTime<Utc>,
}

impl IntelligentTaskClaim {
    pub fn is_active(&self, now: DateTime<Utc>) -> bool {
        self.lease_until > now
    }
}

/// One candidate memory point submitted by a secretary for Senate validation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IntelligentMemoryDraft {
    pub text: String,
    #[serde(default)]
    pub refs: Vec<Seq>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub supersedes: Vec<Seq>,
}

/// Scoped authorization allowing an external agent worker to claim and submit
/// specific [`IntelligentTaskKind`]s without granting broader Speaker powers.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct IntelligentTaskGrant {
    #[serde(default)]
    pub kinds: BTreeSet<IntelligentTaskKind>,
    /// `None` means any committee the worker's owning person may access.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub committees: Option<BTreeSet<CommitteeId>>,
}

impl IntelligentTaskGrant {
    /// Whether this allows nothing that `held` does not.
    #[cfg(feature = "memory")]
    pub(crate) fn within(&self, held: &Self) -> bool {
        self.kinds.is_subset(&held.kinds)
            && held.committees.as_ref().is_none_or(|held| {
                self.committees
                    .as_ref()
                    .is_some_and(|wanted| wanted.is_subset(held))
            })
    }

    pub fn allows(&self, kind: IntelligentTaskKind, committee: &CommitteeId) -> bool {
        self.kinds.contains(&kind)
            && self
                .committees
                .as_ref()
                .is_none_or(|allowed| allowed.contains(committee))
    }
}

/// Minimal durable representation of an intelligent task requested by Senate.
///
/// Stores reconstructible event references and revisions rather than full
/// prompts or raw session transcripts.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IntelligentTaskItem {
    pub id: EventId,
    pub kind: IntelligentTaskKind,
    pub committee: CommitteeId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thread: Option<Seq>,
    pub input_revision: Seq,
    pub from_seq: Seq,
    pub through_seq: Seq,
    #[serde(default)]
    pub input_refs: Vec<Seq>,
    pub state: IntelligentTaskState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub claim: Option<IntelligentTaskClaim>,
    #[serde(default)]
    pub attempts: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub completed_by: Option<SenatorName>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result_seq: Option<Seq>,
    #[serde(default)]
    pub payload: serde_json::Value,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

/// Candidate result submitted by a worker for Senate verification.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum IntelligentTaskSubmission {
    SemanticTriage {
        verdict: TriageVerdict,
        #[serde(default)]
        reason: String,
    },
    RouteSelection {
        #[serde(default)]
        targets: Vec<SenatorName>,
        #[serde(default)]
        reason: String,
    },
    MemoryDigest {
        #[serde(default)]
        points: Vec<DigestPoint>,
        #[serde(default)]
        memory: Vec<IntelligentMemoryDraft>,
    },
    BriefTop {
        text: String,
    },
    AgreementCheck {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        summary: Option<String>,
        #[serde(default)]
        refs: Vec<Seq>,
    },
    OfflineCover {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        answer: Option<String>,
    },
}

impl IntelligentTaskSubmission {
    pub fn kind(&self) -> IntelligentTaskKind {
        match self {
            Self::SemanticTriage { .. } => IntelligentTaskKind::SemanticTriage,
            Self::RouteSelection { .. } => IntelligentTaskKind::RouteSelection,
            Self::MemoryDigest { .. } => IntelligentTaskKind::MemoryDigest,
            Self::BriefTop { .. } => IntelligentTaskKind::BriefTop,
            Self::AgreementCheck { .. } => IntelligentTaskKind::AgreementCheck,
            Self::OfflineCover { .. } => IntelligentTaskKind::OfflineCover,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SecretaryWorkRequest {
    /// The principal speaking as itself, or a member's stable senator id.
    pub actor: SenatorName,
    /// Defaults to the person, or to the session's sole team.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub principal: Option<SenatorName>,
    #[serde(flatten)]
    pub operation: SecretaryWorkOp,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case")]
pub enum SecretaryWorkOp {
    Members,
    List {
        #[serde(default)]
        after: Option<EventId>,
    },
    Read {
        item: EventId,
        #[serde(default)]
        offset: usize,
    },
    Create {
        id: EventId,
        title: String,
        #[serde(default)]
        thread: Option<WorkThread>,
    },
    Change {
        item: EventId,
        id: EventId,
        update: SecretaryWorkUpdate,
    },
    ListIntelligentTasks {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        committee: Option<CommitteeId>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        kind: Option<IntelligentTaskKind>,
        #[serde(default)]
        include_closed: bool,
    },
    ClaimIntelligentTask {
        task: EventId,
        id: EventId,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        lease_secs: Option<u64>,
    },
    SubmitIntelligentTask {
        task: EventId,
        id: EventId,
        attempt: u32,
        submission: IntelligentTaskSubmission,
    },
    FailIntelligentTask {
        task: EventId,
        id: EventId,
        attempt: u32,
        error: String,
    },
    SetIntelligentGrant {
        worker: SenatorName,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        grant: Option<IntelligentTaskGrant>,
    },
}

impl SecretaryWorkOp {
    pub fn is_intelligent_task(&self) -> bool {
        matches!(
            self,
            Self::ListIntelligentTasks { .. }
                | Self::ClaimIntelligentTask { .. }
                | Self::SubmitIntelligentTask { .. }
                | Self::FailIntelligentTask { .. }
                | Self::SetIntelligentGrant { .. }
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum SecretaryWorkUpdate {
    Claim,
    Assign {
        to: SenatorName,
    },
    Progress {
        state: StatusState,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        steps: Option<Vec<Step>>,
    },
    Note {
        text: String,
    },
    /// With no destination, the item is available for another member to claim.
    Handoff {
        #[serde(default)]
        to: Option<SenatorName>,
        text: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SecretaryWorkItem {
    pub id: EventId,
    pub title: String,
    pub thread: Option<WorkThread>,
    pub created_by: SenatorName,
    pub created_at: DateTime<Utc>,
    pub state: StatusState,
    pub owner: Option<SenatorName>,
    pub steps: Vec<Step>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SecretaryWorkEntry {
    pub id: EventId,
    pub by: SenatorName,
    pub at: DateTime<Utc>,
    pub update: SecretaryWorkUpdate,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "result", rename_all = "snake_case")]
pub enum SecretaryWorkReply {
    Members {
        principal: SenatorName,
        members: Vec<SenatorName>,
    },
    List {
        items: Vec<SecretaryWorkItem>,
        next: Option<EventId>,
    },
    History {
        item: SecretaryWorkItem,
        entries: Vec<SecretaryWorkEntry>,
        next: Option<usize>,
    },
    Saved {
        item: SecretaryWorkItem,
        duplicate: bool,
    },
    IntelligentTasks {
        tasks: Vec<IntelligentTaskItem>,
    },
    IntelligentTaskSaved {
        task: IntelligentTaskItem,
        duplicate: bool,
    },
    IntelligentGrantSaved {
        worker: SenatorName,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        grant: Option<IntelligentTaskGrant>,
    },
}

/// Contains enough to find the item from the assigned session.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct SecretaryReminder {
    pub principal: SenatorName,
    pub item: EventId,
    pub id: EventId,
    pub to: SenatorName,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn legacy_and_intelligent_work_requests_round_trip() {
        let legacy: SecretaryWorkRequest = serde_json::from_value(serde_json::json!({
            "actor": "alice",
            "action": "list"
        }))
        .expect("legacy list");
        assert!(!legacy.operation.is_intelligent_task());

        let claim: SecretaryWorkRequest = serde_json::from_value(serde_json::json!({
            "actor": "codex",
            "action": "claim_intelligent_task",
            "task": EventId::new(),
            "id": EventId::new(),
            "lease_secs": 90
        }))
        .expect("intelligent claim");
        assert!(claim.operation.is_intelligent_task());

        let submit: SecretaryWorkRequest = serde_json::from_value(serde_json::json!({
            "actor": "codex",
            "action": "submit_intelligent_task",
            "task": EventId::new(),
            "id": EventId::new(),
            "attempt": 1,
            "submission": {
                "kind": "memory_digest",
                "points": [{"text": "Release moved to Monday", "refs": [3, 4]}],
                "memory": [{"text": "Monday is release day", "refs": [4], "supersedes": [1]}]
            }
        }))
        .expect("intelligent submit");
        let encoded = serde_json::to_value(&submit).expect("encode");
        let decoded: SecretaryWorkRequest = serde_json::from_value(encoded).expect("decode");
        assert_eq!(decoded, submit);
    }
}
