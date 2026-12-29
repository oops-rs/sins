//! Startup policy for direct task requests by a local Service Speaker.

use super::config::ConfigError;
use crate::{CommitteeId, Name, Roster, SenatorKind, SenatorName};
use chrono::Duration;
use std::collections::BTreeSet;

/// The longest that a service may act on one policy, all its budget windows
/// included.
pub(super) const MAX_POLICY_DAYS: i64 = 90;

/// Permits one named service to dispatch to one specific chair per committee.
/// The runtime owner opts in on each startup. This grants no execution
/// approval, delegation budget, or administrative rights.
#[derive(Clone, Debug)]
pub struct ServiceSpeakerPolicy {
    service: Name,
    routes: Vec<(CommitteeId, SenatorName)>,
}

pub(super) fn named_service<'a>(roster: &'a Roster, person: &Name) -> Option<&'a SenatorName> {
    roster
        .named_speaker()
        .filter(|s| s.name() == person && roster.kind_of(s) == SenatorKind::Service)
}

impl super::ops::Context {
    // The route permits dispatch only. Execution additionally requires ownership.
    pub(super) fn permits_dispatch(
        &self,
        service: &Name,
        caller: Option<&CommitteeId>,
        committee: &CommitteeId,
        chair: &SenatorName,
    ) -> bool {
        caller.is_none_or(|c| c == committee)
            && self
                .service_speaker
                .as_ref()
                .is_some_and(|policy| policy.permits(service, committee, chair))
    }
}

impl ServiceSpeakerPolicy {
    /// Supply local primary agent names. Startup rejects empty or duplicate
    /// committee routes, even if the repeated entries agree. A committee may
    /// elect its chair later. The live chair must still match at dispatch.
    pub fn new(
        service: Name,
        routes: impl IntoIterator<Item = (CommitteeId, SenatorName)>,
    ) -> Self {
        Self {
            service,
            routes: routes.into_iter().collect(),
        }
    }

    pub(super) fn validate(&self, roster: &Roster) -> Result<(), ConfigError> {
        if named_service(roster, &self.service).is_none() {
            return Err(ConfigError::Invalid(format!(
                "service speaker policy requires {} to be the local Service Speaker",
                self.service
            )));
        }
        if self.routes.is_empty() {
            return Err(ConfigError::Invalid(
                "service speaker policy requires at least one committee route".into(),
            ));
        }
        let mut seen = BTreeSet::new();
        for (committee, chair) in &self.routes {
            if !seen.insert(committee) {
                return Err(ConfigError::Invalid(format!(
                    "duplicate service speaker route for {committee}"
                )));
            }
            // A recovered name reservation alone does not identify an agent.
            if roster.kind_of(chair) != SenatorKind::Agent || roster.owner_of(chair).is_none() {
                return Err(ConfigError::Invalid(format!(
                    "service speaker route for {committee} requires a local agent with an owner: {chair}"
                )));
            }
        }
        Ok(())
    }

    fn permits(&self, service: &Name, committee: &CommitteeId, chair: &SenatorName) -> bool {
        service == &self.service
            && self
                .routes
                .iter()
                .any(|(id, target)| id == committee && target == chair)
    }
}

/// One runtime owner's authorization to run a fixed prompt on a service's own
/// chair. Retain the id and terms on restart to preserve the same run budget.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ServiceExecutionPolicy {
    pub id: crate::EventId,
    pub committee: CommitteeId,
    pub chair: SenatorName,
    pub prompt: String,
    pub expires_at: chrono::DateTime<chrono::Utc>,
    pub max_runs: u8,
}

/// The admitted run delivered to the host. Use the work id for downstream
/// idempotency. The prompt comes from the owner's policy.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ServiceWork {
    pub id: crate::EventId,
    pub slot: u8,
    pub service: Name,
    pub policy: ServiceExecutionPolicy,
}

/// A task-bound invocation. The host resolves the validated reference
/// against its private case store and keeps using work.id for retries.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TaskWork {
    pub task: crate::procedure::TaskRef,
    pub work: ServiceWork,
}

/// A host-approved task. A parent has no delegation link. For children
/// the link identifies the worker and the parent that supplied the budget.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DelegatedWork {
    pub task: TaskWork,
    pub delegation: Option<crate::procedure::DelegationLink>,
}

type RunFuture = futures::future::BoxFuture<'static, Result<String, String>>;

enum Callback {
    Fixed(Box<dyn Fn(ServiceWork) -> RunFuture + Send + Sync>),
    Bound(Box<dyn Fn(TaskWork) -> RunFuture + Send + Sync>),
    Delegable {
        workers: BTreeSet<SenatorName>,
        run: Box<dyn Fn(DelegatedWork) -> RunFuture + Send + Sync>,
    },
}

pub(super) struct ServiceExecutor {
    pub(super) policy: ServiceExecutionPolicy,
    pub(super) window: Option<std::sync::Arc<super::BudgetWindow>>,
    /// The deadline had passed when this Senate started. Kept apart from the
    /// clock, so that setting the clock back cannot revive the grant.
    pub(super) lapsed: bool,
    callback: Callback,
}

impl ServiceExecutor {
    pub(super) fn new<F, Fut>(policy: ServiceExecutionPolicy, callback: F) -> Self
    where
        F: Fn(ServiceWork) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<String, String>> + Send + 'static,
    {
        Self {
            policy,
            window: None,
            lapsed: false,
            callback: Callback::Fixed(Box::new(move |work| Box::pin(callback(work)))),
        }
    }

    pub(super) fn bound<F, Fut>(policy: ServiceExecutionPolicy, callback: F) -> Self
    where
        F: Fn(TaskWork) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<String, String>> + Send + 'static,
    {
        Self {
            policy,
            window: None,
            lapsed: false,
            callback: Callback::Bound(Box::new(move |work| Box::pin(callback(work)))),
        }
    }

    pub(super) fn delegable<F, Fut>(
        policy: ServiceExecutionPolicy,
        workers: impl IntoIterator<Item = SenatorName>,
        callback: F,
    ) -> Result<Self, ConfigError>
    where
        F: Fn(DelegatedWork) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<String, String>> + Send + 'static,
    {
        let mut allowed = BTreeSet::new();
        for worker in workers {
            if !allowed.insert(worker) {
                return Err(ConfigError::Invalid("duplicate delegation worker".into()));
            }
        }
        if allowed.is_empty() || policy.max_runs < 2 {
            return Err(ConfigError::Invalid(
                "delegation needs at least one worker and two shared slots".into(),
            ));
        }
        Ok(Self {
            policy,
            window: None,
            lapsed: false,
            callback: Callback::Delegable {
                workers: allowed,
                run: Box::new(move |work| Box::pin(callback(work))),
            },
        })
    }

    pub(super) fn workers(&self) -> Option<&BTreeSet<SenatorName>> {
        match &self.callback {
            Callback::Delegable { workers, .. } => Some(workers),
            _ => None,
        }
    }

    pub(super) fn revocation_scope(&self) -> &crate::EventId {
        self.window
            .as_ref()
            .map_or(&self.policy.id, |w| &w.family_id)
    }

    /// The end of the whole grant. A scheduled policy ends with its series.
    pub(super) fn end(&self) -> chrono::DateTime<chrono::Utc> {
        self.window
            .as_ref()
            .map_or(self.policy.expires_at, |w| w.series_end)
    }

    pub(super) fn expired(&self) -> bool {
        self.lapsed || crate::storage::now() >= self.policy.expires_at
    }

    pub(super) fn in_window(&self) -> bool {
        !self.expired()
            && self
                .window
                .as_ref()
                .is_none_or(|w| w.contains(chrono::Utc::now()))
    }

    pub(super) fn task_bound(&self) -> bool {
        !matches!(&self.callback, Callback::Fixed(_))
    }

    pub(super) fn run(
        &self,
        work: ServiceWork,
        task: Option<crate::procedure::TaskRef>,
        delegation: Option<crate::procedure::DelegationLink>,
    ) -> RunFuture {
        match (&self.callback, task, delegation) {
            (Callback::Fixed(run), None, None) => run(work),
            (Callback::Bound(run), Some(task), None) => run(TaskWork { task, work }),
            (Callback::Delegable { run, .. }, Some(task), delegation) => run(DelegatedWork {
                task: TaskWork { task, work },
                delegation,
            }),
            _ => Box::pin(std::future::ready(Err(
                "executor and task binding disagree".into(),
            ))),
        }
    }

    pub(super) fn validate(
        &self,
        roster: &Roster,
        speaker: Option<&ServiceSpeakerPolicy>,
        service_run_limit: u8,
    ) -> Result<(), ConfigError> {
        let policy = &self.policy;
        let Some(owner) = speaker
            .filter(|s| {
                s.permits(&s.service, &policy.committee, &policy.chair)
                    && roster.owner_of(&policy.chair) == Some(&s.service)
            })
            .map(|s| &s.service)
        else {
            return Err(ConfigError::Invalid(
                "service execution requires a matching Speaker route to the service's own chair"
                    .into(),
            ));
        };
        if let Some(workers) = self.workers() {
            for worker in workers {
                if worker == &policy.chair
                    || roster.kind_of(worker) != SenatorKind::Agent
                    || roster.owner_of(worker) != Some(owner)
                    || super::authority::privileged(roster, owner, worker)
                {
                    return Err(ConfigError::Invalid(format!(
                        "delegation worker {worker} must be a separate unprivileged agent owned by {owner}"
                    )));
                }
            }
        }
        crate::governance::check_block(
            "service execution prompt",
            &policy.prompt,
            crate::standing_order::MAX_ORDER_PROMPT_CHARS,
        )
        .map_err(ConfigError::Invalid)?;
        if policy.max_runs == 0 || policy.max_runs > service_run_limit {
            return Err(ConfigError::Invalid(format!(
                "service execution requires a positive run budget within the configured limit ({service_run_limit})"
            )));
        }
        // The registry judges a deadline in the past: a store may already
        // hold the policy.
        if self.end() - crate::storage::now() > Duration::days(MAX_POLICY_DAYS) {
            return Err(ConfigError::Invalid(format!(
                "service execution must expire within {} days",
                MAX_POLICY_DAYS
            )));
        }
        Ok(())
    }
}

impl ServiceExecutor {
    // A grant id always describes the same authority, even across restarts.
    // Only its fingerprint is stored, never the prompt or callback output.
    pub(super) fn fingerprint(
        &self,
        speaker: &ServiceSpeakerPolicy,
    ) -> (String, serde_json::Value) {
        use sha2::{Digest, Sha256};
        let p = &self.policy;
        let key = format!("service-execution:v1:{}", p.id);
        let terms = serde_json::json!([
            speaker.service,
            p.committee,
            p.chair,
            p.prompt,
            p.expires_at,
            p.max_runs
        ]);
        // Keep the legacy bytes and registry key. A mode change under the
        // same policy id must conflict with the previous fingerprint.
        let terms = if let Some(workers) = self.workers() {
            serde_json::json!(["delegable-v1", terms, workers])
        } else if self.task_bound() {
            serde_json::json!(["task-bound-v1", terms])
        } else {
            terms
        };
        let terms = if let Some(w) = &self.window {
            serde_json::json!([
                "budget-window-v1",
                terms,
                w.family_id,
                w.index,
                w.starts_at,
                w.series_end
            ])
        } else {
            terms
        };
        let fingerprint = serde_json::Value::String(hex::encode(Sha256::digest(terms.to_string())));
        (key, fingerprint)
    }
}
