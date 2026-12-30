//! Immutable for the lifetime of one Senate. Only policy IDs select callbacks.
use super::{
    ConfigError, ServerError, ServiceSpeakerPolicy,
    procedure::{Mandate, outcome_id},
    service::{MAX_POLICY_DAYS, ServiceExecutor},
};
use crate::{CommitteeId, EventId, Roster, SenatorName, storage::LogStore};
use std::collections::{BTreeMap, BTreeSet};

/// Read-only owner view. Prompts, credentials and callbacks stay private.
/// A configured entry is not proof of authority at execution time.
#[derive(Debug, Clone, Copy)]
pub struct RegisteredMandate<'a> {
    pub window: Option<&'a super::BudgetWindow>,
    pub id: &'a EventId,
    pub committee: &'a CommitteeId,
    pub chair: &'a SenatorName,
    pub task_bound: bool,
    /// Present only for a mandate that explicitly permits delegation.
    pub workers: Option<&'a BTreeSet<SenatorName>>,
    pub max_runs: u8,
    pub expires_at: chrono::DateTime<chrono::Utc>,
}

impl<'a> From<&'a ServiceExecutor> for RegisteredMandate<'a> {
    fn from(executor: &'a ServiceExecutor) -> Self {
        let p = &executor.policy;
        Self {
            window: executor.window.as_deref(),
            id: &p.id,
            committee: &p.committee,
            chair: &p.chair,
            task_bound: executor.task_bound(),
            workers: executor.workers(),
            max_runs: p.max_runs,
            expires_at: p.expires_at,
        }
    }
}

/// Execution policies installed by the runtime owner at startup. Multiple
/// policies may share a committee and chair, never a policy ID or receipt.
#[derive(Default)]
pub struct MandateRegistry {
    entries: BTreeMap<EventId, ServiceExecutor>,
    // An owner may revoke the entire series by its family ID, never execute it.
    families: BTreeMap<EventId, EventId>,
    reserved: BTreeMap<CommitteeId, BTreeSet<EventId>>,
}

impl MandateRegistry {
    pub fn len(&self) -> usize {
        self.entries.len()
    }
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
    pub fn get(&self, id: &EventId) -> Option<RegisteredMandate<'_>> {
        self.entries.get(id).map(Into::into)
    }
    /// Iterate in stable policy ID order, independent of registration order.
    pub fn iter(&self) -> impl ExactSizeIterator<Item = RegisteredMandate<'_>> {
        self.entries.values().map(RegisteredMandate::from)
    }

    /// The entries whose deadline has passed. They grant nothing. A policy
    /// already past its deadline when the Senate started stays in this list
    /// until the next start, even if the clock is set back. One that expires
    /// later follows the clock.
    pub fn expired(&self) -> impl Iterator<Item = RegisteredMandate<'_>> {
        self.entries
            .values()
            .filter(|e| e.expired())
            .map(RegisteredMandate::from)
    }

    pub(super) fn executor(&self, id: &EventId) -> Option<&ServiceExecutor> {
        self.entries.get(id)
    }
    pub(super) fn governing_id<'a>(&'a self, id: &'a EventId) -> &'a EventId {
        self.families.get(id).unwrap_or(id)
    }
    pub(super) fn reserved(&self, room: &CommitteeId, id: &EventId) -> bool {
        self.reserved.get(room).is_some_and(|ids| ids.contains(id))
    }
    pub(super) fn register(&mut self, executor: ServiceExecutor) -> Result<(), ConfigError> {
        let p = &executor.policy;
        if self.entries.contains_key(&p.id) || self.families.contains_key(&p.id) {
            return Err(ConfigError::Invalid(format!(
                "duplicate mandate id {}",
                p.id
            )));
        }
        let first = executor.window.as_ref().is_none_or(|w| w.index == 0);
        if let Some(w) = &executor.window
            && first
            && (w.family_id == p.id
                || self.entries.contains_key(&w.family_id)
                || self
                    .families
                    .insert(w.family_id.clone(), p.id.clone())
                    .is_some())
        {
            return Err(ConfigError::Invalid("duplicate budget family id".into()));
        }
        // Existing deterministic IDs are part of the persisted S2.1 contract.
        // Protect sibling policies' completion IDs as well as this one's.
        let ids = self.reserved.entry(p.committee.clone()).or_default();
        if first
            && executor.workers().is_some()
            && !ids.insert(super::procedure::revocation_id(executor.revocation_scope()))
        {
            return Err(ConfigError::Invalid(
                "overlapping mandate revocation id".into(),
            ));
        }
        for slot in 0..p.max_runs {
            let claim = Mandate {
                policy_id: p.id.clone(),
                slot,
            }
            .execution_id();
            if !ids.insert(outcome_id(&claim)) || !ids.insert(claim) {
                return Err(ConfigError::Invalid(
                    "overlapping mandate receipt ids".into(),
                ));
            }
        }
        self.entries.insert(p.id.clone(), executor);
        Ok(())
    }
    /// Check the terms with no store to ask. A deadline in the past is refused,
    /// because nothing shows that the policy was accepted before.
    pub(super) fn validate(
        &self,
        roster: &Roster,
        speaker: Option<&ServiceSpeakerPolicy>,
        service_run_limit: u8,
    ) -> Result<(), ConfigError> {
        self.check(roster, speaker, service_run_limit)?;
        let now = crate::storage::now();
        match self.entries.values().find(|e| e.end() <= now) {
            Some(entry) => Err(past_deadline(entry)),
            None => Ok(()),
        }
    }
    /// Check everything but a deadline in the past, which [`Self::bind`]
    /// judges by what the store holds.
    pub(super) fn check(
        &self,
        roster: &Roster,
        speaker: Option<&ServiceSpeakerPolicy>,
        service_run_limit: u8,
    ) -> Result<(), ConfigError> {
        for entry in self.entries.values() {
            entry.validate(roster, speaker, service_run_limit).map_err(
                |ConfigError::Invalid(reason)| refused(entry.revocation_scope(), &reason),
            )?;
        }
        Ok(())
    }
    /// Fix every policy's terms in the store. Terms the store already holds
    /// may be past their deadline: they start, but grant nothing. Anything
    /// refused here leaves the store's bindings as they were.
    pub(super) async fn bind(
        &mut self,
        store: &dyn LogStore,
        speaker: &ServiceSpeakerPolicy,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<(), ServerError> {
        if self.is_empty() {
            return Ok(());
        }
        use sha2::{Digest, Sha256};
        let mut entries = Vec::with_capacity(self.len() + self.families.len());
        let mut groups = BTreeMap::new();
        let mut lapsed = BTreeMap::new();
        // Preserve the original per-policy fingerprints and hash each series
        // once, in stable ID order, so terms cannot change across restarts.
        for entry in self.entries.values_mut() {
            let binding = entry.fingerprint(speaker);
            let id = entry.revocation_scope().clone();
            let known = known(store, &id, &binding).await?;
            entry.lapsed = entry.end() <= now;
            if entry.lapsed && !known {
                return Err(past_deadline(entry).into());
            }
            if entry.lapsed {
                lapsed.insert(id, entry.end());
            }
            if let Some(window) = &entry.window {
                let digest = groups
                    .entry(&window.family_id)
                    .or_insert_with(|| Sha256::new_with_prefix(b"sins:budget-family:v1"));
                digest.update(binding.1.to_string().as_bytes());
            }
            entries.push(binding);
        }
        for (family, digest) in groups {
            let binding = (
                format!("service-execution:v1:{family}"),
                serde_json::Value::String(hex::encode(digest.finalize())),
            );
            known(store, family, &binding).await?;
            entries.push(binding);
        }
        if !store.bind_registry(&entries).await? {
            return Err(ConfigError::Invalid(
                "a service execution policy id is already bound to different terms".into(),
            )
            .into());
        }
        for (id, deadline) in lapsed {
            tracing::warn!(policy = %id, %deadline, "service execution policy has expired and grants nothing. Remove its registration, or issue a new policy ID");
        }
        Ok(())
    }
}

/// Whether the store holds exactly these terms. Other terms under the same ID
/// are an error.
async fn known(
    store: &dyn LogStore,
    id: &EventId,
    (key, terms): &(String, serde_json::Value),
) -> Result<bool, ServerError> {
    match store.registry_value(key).await? {
        None => Ok(false),
        Some(stored) if &stored == terms => Ok(true),
        Some(_) => Err(refused(
            id,
            "already bound to different terms. The deadline counts at full precision",
        )
        .into()),
    }
}

/// Name the policy as the host configured it: a budget window by its family.
fn refused(id: &EventId, reason: &str) -> ConfigError {
    ConfigError::Invalid(format!("service execution policy {id}: {reason}"))
}

fn past_deadline(entry: &ServiceExecutor) -> ConfigError {
    refused(
        entry.revocation_scope(),
        &format!(
            "its deadline {} has passed. Leave it out to start, or issue a new ID with a future deadline within {} days",
            entry.end(),
            MAX_POLICY_DAYS
        ),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::{BudgetSchedule, ServiceExecutionPolicy};
    use crate::storage::MemoryStore;
    use chrono::{DateTime, Duration, Utc};

    fn speaker() -> ServiceSpeakerPolicy {
        ServiceSpeakerPolicy::new(
            crate::Name::new("ci").unwrap(),
            [("ios".parse().unwrap(), "lead".parse().unwrap())],
        )
    }

    fn policy(expires_at: DateTime<Utc>) -> ServiceExecutionPolicy {
        ServiceExecutionPolicy {
            id: EventId::new(),
            committee: "ios".parse().unwrap(),
            chair: "lead".parse().unwrap(),
            prompt: "Count reports".into(),
            expires_at,
            max_runs: 2,
        }
    }

    fn fixed(policy: &ServiceExecutionPolicy) -> MandateRegistry {
        let mut registry = MandateRegistry::default();
        registry
            .register(ServiceExecutor::new(policy.clone(), |_| async {
                Ok(String::new())
            }))
            .unwrap();
        registry
    }

    fn scheduled(policy: &ServiceExecutionPolicy, schedule: BudgetSchedule) -> MandateRegistry {
        let mut registry = MandateRegistry::default();
        for w in schedule.windows(policy).unwrap() {
            let terms = ServiceExecutionPolicy {
                id: w.policy_id.clone(),
                expires_at: w.expires_at,
                ..policy.clone()
            };
            let mut executor =
                ServiceExecutor::delegable(terms, ["dev".parse().unwrap()], |_| async {
                    Ok(String::new())
                })
                .unwrap();
            executor.window = Some(std::sync::Arc::new(w));
            registry.register(executor).unwrap();
        }
        registry
    }

    /// The clock reads `now` at the start and an hour before the deadline
    /// ever after, as if somebody had set it back.
    #[tokio::test]
    async fn setting_the_clock_back_does_not_revive_an_expired_policy() {
        let store = MemoryStore::new();
        let start = Utc::now();
        let policy = policy(start + Duration::hours(1));

        // While the clock is ahead a new policy is refused, and not bound.
        let mut registry = fixed(&policy);
        let late = policy.expires_at;
        assert!(registry.bind(&store, &speaker(), late).await.is_err());
        assert!(store.registry("").await.unwrap().is_empty());

        let mut registry = fixed(&policy);
        registry.bind(&store, &speaker(), start).await.unwrap();
        assert!(registry.executor(&policy.id).unwrap().in_window());
        assert_eq!(registry.expired().count(), 0);

        let mut registry = fixed(&policy);
        registry.bind(&store, &speaker(), late).await.unwrap();
        assert!(!registry.executor(&policy.id).unwrap().in_window());
        let expired: Vec<_> = registry.expired().map(|m| m.id).collect();
        assert_eq!(expired, [&policy.id]);
    }

    #[tokio::test]
    async fn a_plain_policy_cannot_become_a_series() {
        let store = MemoryStore::new();
        let start = Utc::now();
        let policy = policy(start + Duration::hours(1));
        let mut plain = fixed(&policy);
        plain.bind(&store, &speaker(), start).await.unwrap();
        let schedule = BudgetSchedule {
            starts_at: start,
            periods: 3,
        };
        let mut series = scheduled(&policy, schedule);
        let error = series.bind(&store, &speaker(), start).await.unwrap_err();
        assert!(error.to_string().contains(&policy.id.to_string()));
    }

    #[tokio::test]
    async fn a_known_series_opens_after_its_end_and_a_changed_one_does_not() {
        let store = MemoryStore::new();
        let start = Utc::now() - Duration::minutes(30);
        let policy = policy(start + Duration::hours(1));
        let schedule = BudgetSchedule {
            starts_at: start,
            periods: 3,
        };
        let end = policy.expires_at;
        let named = |error: ServerError| {
            let error = error.to_string();
            assert!(error.contains(&policy.id.to_string()), "{error}");
        };

        let mut new = scheduled(&policy, schedule);
        named(new.bind(&store, &speaker(), end).await.unwrap_err());
        assert!(store.registry("").await.unwrap().is_empty());

        // An ended window of a series that still runs stops nothing.
        let mut open = scheduled(&policy, schedule);
        open.bind(&store, &speaker(), Utc::now()).await.unwrap();
        assert_eq!(open.expired().count(), 1);
        assert_eq!(open.entries.values().filter(|e| e.in_window()).count(), 1);

        let mut ended = scheduled(&policy, schedule);
        ended.bind(&store, &speaker(), end).await.unwrap();
        assert_eq!(ended.expired().count(), 3);
        assert!(ended.entries.values().all(|e| !e.in_window()));

        for now in [start, end] {
            let changed = BudgetSchedule {
                periods: 2,
                ..schedule
            };
            let mut changed = scheduled(&policy, changed);
            named(changed.bind(&store, &speaker(), now).await.unwrap_err());
            // The family's ID cannot become a plain policy either.
            named(
                fixed(&policy)
                    .bind(&store, &speaker(), now)
                    .await
                    .unwrap_err(),
            );
        }
    }
}
