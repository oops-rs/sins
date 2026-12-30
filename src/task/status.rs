//! Status cards, artifacts and linked task summaries.

use super::*;

/// Most steps a [`StatusPayload`] may carry.
pub const MAX_STEPS: usize = 20;
/// Most links a [`StatusPayload`] may carry.
pub const MAX_LINKS: usize = 8;
/// Longest step label or link label, in characters.
pub const MAX_LABEL_CHARS: usize = 80;
/// Longest task title, in characters.
pub const MAX_TITLE_CHARS: usize = 80;
/// Longest phase label on a status card, in characters.
pub const MAX_PHASE_CHARS: usize = 40;
/// Most artifacts a [`StatusPayload`] may carry.
pub const MAX_ARTIFACTS: usize = 8;
/// Longest artifact label, in characters.
pub const MAX_ARTIFACT_LABEL_CHARS: usize = 24;
/// Longest artifact value, in characters.
pub const MAX_ARTIFACT_VALUE_CHARS: usize = 80;

/// One line of a task's checklist ("read the log · checked
/// gateway/src/idem.rs · drafting the answer"). The label is the agent's
/// own words, in whatever language it wrote them.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Step {
    /// Stable within the thread, so a later status advances the same step.
    pub id: String,
    pub label: String,
    #[serde(default)]
    pub done: bool,
}

/// A link on a task's card: branch, PR, preview, document.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Link {
    pub label: String,
    pub url: String,
}

/// Structured delivery evidence attached to a task card (`commit`, `tag`, `host`, `pr`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArtifactRef {
    pub label: String,
    pub value: String,
}

/// Authorization and completion as observed in a forwarded request's thread.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ForwardedRequestState {
    AwaitingAuthorization,
    Authorized,
    Completed,
}

impl ForwardedRequestState {
    pub fn label(self, locale: crate::Locale) -> &'static str {
        match self {
            Self::AwaitingAuthorization => {
                locale.pick("等待人员授权", "awaiting person authorization")
            }
            Self::Authorized => locale.pick("已获执行授权", "execution authorized"),
            Self::Completed => locale.pick("已完成", "completed"),
        }
    }
}

/// Read-only mirror of a cross-committee downstream task card, projected
/// onto the origin thread when the reader also has access to `committee`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LinkedTaskSummary {
    pub committee: crate::CommitteeId,
    pub root: Seq,
    pub state: StatusState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub phase: Option<String>,
    pub steps_done: u32,
    pub steps_total: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub escalation: Option<Escalation>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub artifacts: Vec<ArtifactRef>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_owner: Option<Address>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub awaiting_acceptance: bool,
    pub updated: Seq,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub forwarded_request_state: Option<ForwardedRequestState>,
}

impl LinkedTaskSummary {
    pub fn from_thread(committee: crate::CommitteeId, thread: &ThreadSummary) -> Self {
        let steps_total = u32::try_from(thread.steps.len()).unwrap_or(u32::MAX);
        let steps_done =
            u32::try_from(thread.steps.iter().filter(|s| s.done).count()).unwrap_or(u32::MAX);
        Self {
            committee,
            root: thread.root,
            state: thread.state,
            phase: thread.phase.clone(),
            steps_done,
            steps_total,
            escalation: thread.escalation.clone(),
            artifacts: thread.artifacts.clone(),
            next_owner: thread.next_owner.clone(),
            awaiting_acceptance: thread.awaiting_acceptance,
            updated: thread.updated,
            forwarded_request_state: thread.forwarded_request_state(),
        }
    }
}

/// `meta["status"]` of a [`Kind::Status`] event, in the thread of a task.
///
/// Every field but `state` is optional, and `None` means "unchanged".
/// `steps`, `links`, and `artifacts`, when present, replace the previous list.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StatusPayload {
    pub state: StatusState,
    /// The task's name, given by the agent that takes it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub steps: Option<Vec<Step>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub links: Option<Vec<Link>>,
    /// Short engineering phase badge (`<= 40` chars, single-line).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub phase: Option<String>,
    /// Key structured delivery artifacts (`<= 8` items).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub artifacts: Vec<ArtifactRef>,
    /// Who owns the next handoff or verification step.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_owner: Option<Address>,
    /// True when the agent delivered an answer/handoff that awaits explicit acceptance.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub awaiting_acceptance: bool,
    /// The bridge session that owns the thread: one thread, one session in
    /// charge. Set by the bridge on its agent's first status in the thread;
    /// follow-ups in the thread go to this session only. The id is the
    /// bridge's own, so it is read together with the event's `from`
    /// ([`TaskOwner`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session: Option<String>,
    /// An escalation: the person the request now waits on.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub escalated_to: Option<Name>,
    /// Who decides what the thread now waits on, when that is no person: the
    /// committee's `chair`, the `speaker` or an agent. Versions before 0.10
    /// ignore it and show the thread as suspended.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub waiting_on: Option<Address>,
    /// The person who took the thread over: they replied before any answer,
    /// or took it explicitly. Bridges cancel any queued delivery of the
    /// thread when they see it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub takeover: Option<Name>,
    /// Why, in one line, as its writer put it: the triage rule, the
    /// escalation reason, who stopped it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// Withdraws the escalation in force, or what the thread waits on
    /// ([`waiting_on`](Self::waiting_on)), when the author of this status is
    /// the one who made it. An ordinary progress update never does.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub withdraw: bool,
}

impl StatusPayload {
    pub const META_KEY: &'static str = meta::STATUS;

    pub fn new(state: StatusState) -> Self {
        Self {
            state,
            title: None,
            steps: None,
            links: None,
            phase: None,
            artifacts: Vec::new(),
            next_owner: None,
            awaiting_acceptance: false,
            session: None,
            escalated_to: None,
            waiting_on: None,
            takeover: None,
            reason: None,
            withdraw: false,
        }
    }

    /// The payload of a `status` event, if it is one and it parses.
    pub fn of(event: &Event) -> Option<Self> {
        if event.kind != Kind::Status {
            return None;
        }
        serde_json::from_value(event.meta.get(meta::STATUS)?.clone()).ok()
    }

    /// The payload of a `status` that is not stored yet.
    #[cfg(feature = "memory")]
    pub(crate) fn of_new(event: &crate::NewEvent) -> Option<Self> {
        if event.kind != Kind::Status {
            return None;
        }
        Self::deserialize(event.meta.get(meta::STATUS)?).ok()
    }

    /// The payload as a `meta` value.
    pub fn value(&self) -> Value {
        serde_json::to_value(self).unwrap_or(Value::Null)
    }

    /// What is wrong with it as a senator's append, if anything: limits on
    /// steps, links, phase, artifacts and labels.
    pub fn check(&self) -> Result<(), String> {
        if self.withdraw
            && (self.escalated_to.is_some()
                || self.takeover.is_some()
                || self.state == StatusState::Suspended)
        {
            return Err(
                "a withdrawal names the state the thread goes back to (not suspended) and \
                 neither escalates nor takes over"
                    .to_string(),
            );
        }
        if self.waiting_on.is_some()
            && (self.escalated_to.is_some()
                || self.takeover.is_some()
                || self.withdraw
                || self.state == StatusState::Archived)
        {
            return Err(
                "waiting_on says who decides next: it goes with no escalation, takeover, \
                 withdrawal or archive"
                    .to_string(),
            );
        }
        let long = |s: &str, max: usize| s.chars().count() > max;
        let multiline = |s: &str| s.contains('\n') || s.contains('\r');
        if self
            .title
            .as_deref()
            .is_some_and(|t| long(t, MAX_TITLE_CHARS))
        {
            return Err(format!("title is over {MAX_TITLE_CHARS} characters"));
        }
        if let Some(phase) = self.phase.as_deref() {
            if multiline(phase) {
                return Err("phase must be a single line".to_string());
            }
            if long(phase, MAX_PHASE_CHARS) {
                return Err(format!("phase is over {MAX_PHASE_CHARS} characters"));
            }
        }
        if self.artifacts.len() > MAX_ARTIFACTS {
            return Err(format!("more than {MAX_ARTIFACTS} artifacts"));
        }
        for artifact in &self.artifacts {
            let label = artifact.label.trim();
            let value = artifact.value.trim();
            if label.is_empty() || value.is_empty() {
                return Err("artifact label and value must not be empty".to_string());
            }
            if multiline(&artifact.label) || multiline(&artifact.value) {
                return Err("artifact label and value must be single-line".to_string());
            }
            if long(&artifact.label, MAX_ARTIFACT_LABEL_CHARS) {
                return Err(format!(
                    "an artifact label is over {MAX_ARTIFACT_LABEL_CHARS} characters"
                ));
            }
            if long(&artifact.value, MAX_ARTIFACT_VALUE_CHARS) {
                return Err(format!(
                    "an artifact value is over {MAX_ARTIFACT_VALUE_CHARS} characters"
                ));
            }
        }
        if let Some(steps) = &self.steps {
            if steps.len() > MAX_STEPS {
                return Err(format!("more than {MAX_STEPS} steps"));
            }
            if steps.iter().any(|s| long(&s.label, MAX_LABEL_CHARS)) {
                return Err(format!("a step label is over {MAX_LABEL_CHARS} characters"));
            }
        }
        if let Some(links) = &self.links {
            if links.len() > MAX_LINKS {
                return Err(format!("more than {MAX_LINKS} links"));
            }
            if links.iter().any(|l| long(&l.label, MAX_LABEL_CHARS)) {
                return Err(format!("a link label is over {MAX_LABEL_CHARS} characters"));
            }
        }
        Ok(())
    }
}
