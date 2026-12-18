//! Immutable for the lifetime of one Senate. Only policy IDs select callbacks.
use super::{
    ConfigError, ServerError, ServiceSpeakerPolicy,
    procedure::{Mandate, outcome_id},
    service::ServiceExecutor,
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
    pub(super) fn validate(
        &self,
        roster: &Roster,
        speaker: Option<&ServiceSpeakerPolicy>,
        service_run_limit: u8,
    ) -> Result<(), ConfigError> {
        for entry in self.entries.values() {
            entry.validate(roster, speaker, service_run_limit)?;
        }
        Ok(())
    }
    pub(super) async fn bind(
        &self,
        store: &dyn LogStore,
        speaker: &ServiceSpeakerPolicy,
    ) -> Result<(), ServerError> {
        if self.is_empty() {
            return Ok(());
        }
        use sha2::{Digest, Sha256};
        let mut entries = Vec::with_capacity(self.len() + self.families.len());
        let mut groups = BTreeMap::new();
        // Preserve the original per-policy fingerprints and hash each series
        // once, in stable ID order, so terms cannot change across restarts.
        for entry in self.entries.values() {
            let binding = entry.fingerprint(speaker);
            if let Some(window) = &entry.window {
                let digest = groups
                    .entry(&window.family_id)
                    .or_insert_with(|| Sha256::new_with_prefix(b"sins:budget-family:v1"));
                digest.update(binding.1.to_string().as_bytes());
            }
            entries.push(binding);
        }
        for (family, digest) in groups {
            entries.push((
                format!("service-execution:v1:{family}"),
                serde_json::Value::String(hex::encode(digest.finalize())),
            ));
        }
        if !store.bind_registry(&entries).await? {
            return Err(ConfigError::Invalid(
                "service execution policy id already bound to different terms".into(),
            )
            .into());
        }
        Ok(())
    }
}
